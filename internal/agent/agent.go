// Package agent реализует клиента-агента netmon: подключается к серверу,
// проходит регистрацию по токену, периодически отправляет метрики
// (SUBMIT_METRICS), отвечает на серверные команды PING_FROM_SERVER,
// REPORT_NOW и FETCH_DIAGNOSTIC.
package agent

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/KarabaseBarabase/netmon/internal/binframe"
	"github.com/KarabaseBarabase/netmon/internal/ntpcheck"
	"github.com/KarabaseBarabase/netmon/internal/protocol"
	"github.com/shirou/gopsutil/v3/cpu"
	"github.com/shirou/gopsutil/v3/disk"
	"github.com/shirou/gopsutil/v3/mem"
)

// Config — настройки агента.
type Config struct {
	ServerAddr     string
	AgentID        string
	AgentToken     string
	ReportInterval time.Duration
	NTPServer      string
}

// Agent отвечает за один процесс-агент.
type Agent struct {
	cfg    Config
	seqNum atomic.Uint32
	ntp    *ntpcheck.Checker

	connMu sync.Mutex
	conn   *binframe.Conn
	netC   net.Conn
}

// New создаёт агента, проверяет обязательные поля.
func New(cfg Config) *Agent {
	if cfg.ReportInterval == 0 {
		cfg.ReportInterval = protocol.AgentReportInterval
	}
	if cfg.AgentID == "" {
		if h, err := os.Hostname(); err == nil {
			cfg.AgentID = h
		} else {
			cfg.AgentID = "agent-unknown"
		}
	}
	if cfg.NTPServer == "" {
		cfg.NTPServer = "pool.ntp.org"
	}
	return &Agent{
		cfg: cfg,
		ntp: ntpcheck.NewChecker(
			cfg.NTPServer,
			time.Duration(protocol.NTPSyncThresholdMs)*time.Millisecond,
			protocol.AgentNTPInterval,
		),
	}
}

// Run — главный цикл агента с экспоненциальным бэкоффом при сбоях.
func (a *Agent) Run(ctx context.Context) error {
	a.ntp.Start()
	defer a.ntp.Stop()

	backoff := time.Second
	const maxBackoff = 30 * time.Second

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fmt.Printf("[agent %s] connecting to %s...\n", a.cfg.AgentID, a.cfg.ServerAddr)
		netC, err := net.DialTimeout("tcp", a.cfg.ServerAddr, 5*time.Second)
		if err != nil {
			fmt.Printf("[agent %s] connect failed: %v (retry in %s)\n",
				a.cfg.AgentID, err, backoff)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
			if backoff < maxBackoff {
				backoff *= 2
			}
			continue
		}
		backoff = time.Second
		fmt.Printf("[agent %s] connected\n", a.cfg.AgentID)
		a.serveConn(ctx, netC)
		_ = netC.Close()
		fmt.Printf("[agent %s] disconnected\n", a.cfg.AgentID)
	}
}

// serveConn выполняет HELLO, REGISTER_AGENT, затем запускает рабочие
// горутины и читает кадры от сервера до разрыва.
func (a *Agent) serveConn(ctx context.Context, netC net.Conn) {
	frame := binframe.NewConn(netC)
	a.connMu.Lock()
	a.conn = frame
	a.netC = netC
	a.connMu.Unlock()
	defer func() {
		a.connMu.Lock()
		a.conn = nil
		a.netC = nil
		a.connMu.Unlock()
	}()

	// HELLO
	if err := writeJSON(frame, protocol.Envelope{
		ID: 1, Op: protocol.OpHello,
		Data: protocol.HelloReq{Version: protocol.Version, Kind: "agent", ClientID: a.cfg.AgentID},
	}); err != nil {
		return
	}
	if _, err := readJSON(frame); err != nil { // ожидаем HELLO resp
		return
	}

	// REGISTER_AGENT
	if err := writeJSON(frame, protocol.Envelope{
		ID: 2, Op: protocol.OpRegisterAgent,
		Data: protocol.RegisterAgentReq{
			AgentToken: a.cfg.AgentToken,
			AgentID:    a.cfg.AgentID,
			Hostname:   hostname(),
			OS:         runtime.GOOS,
		},
	}); err != nil {
		return
	}
	regResp, err := readJSON(frame)
	if err != nil {
		return
	}
	if regResp.OK == nil || !*regResp.OK {
		fmt.Printf("[agent %s] registration rejected: %s\n", a.cfg.AgentID, regResp.Err)
		return
	}

	a.seqNum.Store(0) // нумерация с 1 при каждой регистрации
	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	// Поток отправки метрик
	wg.Add(1)
	go func() {
		defer wg.Done()
		t := time.NewTicker(a.cfg.ReportInterval)
		defer t.Stop()
		if err := a.sendMetrics(frame); err != nil {
			cancel()
			return
		}
		for {
			select {
			case <-connCtx.Done():
				return
			case <-t.C:
				if err := a.sendMetrics(frame); err != nil {
					cancel()
					return
				}
			}
		}
	}()

	// Поток чтения команд от сервера
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			f, err := frame.ReadFrame()
			if err != nil {
				cancel()
				return
			}
			if f.Type != binframe.TypeJSON && f.Type != binframe.TypeErr {
				continue
			}
			env := protocol.Envelope{}
			if err := json.Unmarshal(f.Payload, &env); err != nil {
				continue
			}
			a.handleServerEnvelope(frame, env, cancel)
		}
	}()

	wg.Wait()
}

func (a *Agent) handleServerEnvelope(frame *binframe.Conn, env protocol.Envelope, cancel context.CancelFunc) {
	switch env.Op {
	case protocol.OpBye:
		fmt.Printf("[agent %s] server said BYE\n", a.cfg.AgentID)
		cancel()
	case protocol.OpReportNowToAgent:
		_ = a.sendMetrics(frame)
	case protocol.OpPingFromServer:
		var p protocol.ServerPingReq
		if err := decodeData(env.Data, &p); err != nil {
			return
		}
		t2 := time.Now().UnixNano()
		// небольшая работа агента между t2 и t3 учитывается в формуле RTT
		t3 := time.Now().UnixNano()
		_ = writeJSON(frame, protocol.Envelope{
			ID: env.ID, Op: protocol.OpPongFromAgent,
			Data: protocol.AgentPongReq{T1NS: p.T1NS, T2NS: t2, T3NS: t3},
		})
	case protocol.OpFetchDiagnostic:
		go a.handleDiagnostic(frame, env)
	default:
		// игнор успешных ответов на наши запросы (например OK от SUBMIT_METRICS)
	}
}

// handleDiagnostic собирает диагностический архив и отправляет двумя
// кадрами: сначала JSON-метаданные, потом байты zip-архива.
//
// В архив кладутся:
//   - hostinfo.txt с базовой инфой об ОС/архитектуре/времени;
//   - metrics.json — текущий snapshot метрик хоста;
//   - env.txt — переменные окружения (без значений, только имена) для демонстрации и без утечки секретов
func (a *Agent) handleDiagnostic(frame *binframe.Conn, env protocol.Envelope) {
	zipBytes, err := buildDiagnostic(a.cfg.AgentID)
	if err != nil {
		_ = writeJSON(frame, protocol.Envelope{
			ID: env.ID, Op: protocol.OpFetchDiagnostic,
			OK: ptrBool(false), Err: err.Error(),
		})
		return
	}
	// 1) meta как JSON
	_ = writeJSON(frame, protocol.Envelope{
		ID: env.ID, Op: protocol.OpFetchDiagnostic,
		Data: protocol.FetchDiagnosticResp{
			Filename:  fmt.Sprintf("%s-diag.zip", a.cfg.AgentID),
			SizeBytes: int64(len(zipBytes)),
		},
	})
	// 2) сам бинарный кадр
	_ = frame.WriteFrame(binframe.Frame{Type: binframe.TypeBin, Payload: zipBytes})
}

func buildDiagnostic(agentID string) ([]byte, error) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)

	add := func(name, content string) error {
		w, err := zw.Create(name)
		if err != nil {
			return err
		}
		_, err = w.Write([]byte(content))
		return err
	}

	host, _ := os.Hostname()
	info := fmt.Sprintf("agent_id=%s\nhostname=%s\nos=%s\narch=%s\ntime=%s\n",
		agentID, host, runtime.GOOS, runtime.GOARCH, time.Now().Format(time.RFC3339))
	if err := add("hostinfo.txt", info); err != nil {
		return nil, err
	}

	// snapshot метрик
	cpuPct, _ := cpu.Percent(0, false)
	vmem, _ := mem.VirtualMemory()
	root := "/"
	if runtime.GOOS == "windows" {
		root = `C:\`
	}
	du, _ := disk.Usage(root)
	type snap struct {
		CPUPercent  float64 `json:"cpu_percent"`
		RAMUsedMB   float64 `json:"ram_used_mb"`
		RAMTotalMB  float64 `json:"ram_total_mb"`
		DiskUsedGB  float64 `json:"disk_used_gb"`
		DiskTotalGB float64 `json:"disk_total_gb"`
	}
	var cpuVal float64
	if len(cpuPct) > 0 {
		cpuVal = cpuPct[0]
	}
	s := snap{
		CPUPercent: cpuVal,
	}
	if vmem != nil {
		s.RAMUsedMB = float64(vmem.Used) / 1024 / 1024
		s.RAMTotalMB = float64(vmem.Total) / 1024 / 1024
	}
	if du != nil {
		s.DiskUsedGB = float64(du.Used) / 1024 / 1024 / 1024
		s.DiskTotalGB = float64(du.Total) / 1024 / 1024 / 1024
	}
	b, _ := json.MarshalIndent(s, "", "  ")
	if err := add("metrics.json", string(b)); err != nil {
		return nil, err
	}

	// имена env-переменных, без значений
	var envNames []string
	for _, kv := range os.Environ() {
		for i, ch := range kv {
			if ch == '=' {
				envNames = append(envNames, kv[:i])
				break
			}
		}
	}
	if err := add("env_names.txt", joinLines(envNames)); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func joinLines(ss []string) string {
	var b bytes.Buffer
	for _, s := range ss {
		b.WriteString(s)
		b.WriteByte('\n')
	}
	return b.String()
}

// sendMetrics собирает и отправляет SUBMIT_METRICS.
func (a *Agent) sendMetrics(frame *binframe.Conn) error {
	m, err := a.collect()
	if err != nil {
		return err
	}
	return writeJSON(frame, protocol.Envelope{
		ID: nextID(a), Op: protocol.OpSubmitMetrics, Data: m,
	})
}

func (a *Agent) collect() (protocol.SubmitMetricsReq, error) {
	seq := a.seqNum.Add(1)

	cpuPct, err := cpu.Percent(0, false)
	if err != nil {
		return protocol.SubmitMetricsReq{}, err
	}
	var cpuVal float64
	if len(cpuPct) > 0 {
		cpuVal = cpuPct[0]
	}
	vmem, err := mem.VirtualMemory()
	if err != nil {
		return protocol.SubmitMetricsReq{}, err
	}
	root := "/"
	if runtime.GOOS == "windows" {
		root = `C:\`
	}
	du, err := disk.Usage(root)
	if err != nil {
		return protocol.SubmitMetricsReq{}, err
	}
	nt := a.ntp.Last()
	return protocol.SubmitMetricsReq{
		SeqNum:        seq,
		AgentSendTime: time.Now().UTC(),
		CPUPercent:    round2(cpuVal),
		RAMUsedMB:     round2(float64(vmem.Used) / 1024 / 1024),
		RAMTotalMB:    round2(float64(vmem.Total) / 1024 / 1024),
		DiskUsedGB:    round2(float64(du.Used) / 1024 / 1024 / 1024),
		DiskTotalGB:   round2(float64(du.Total) / 1024 / 1024 / 1024),
		NTPSynced:     nt.Synced,
		NTPOffsetUS:   nt.OffsetUS,
	}, nil
}

// helpers

func writeJSON(c *binframe.Conn, env protocol.Envelope) error {
	buf, err := json.Marshal(env)
	if err != nil {
		return err
	}
	return c.WriteFrame(binframe.Frame{Type: binframe.TypeJSON, Payload: buf})
}

func readJSON(c *binframe.Conn) (protocol.Envelope, error) {
	f, err := c.ReadFrame()
	if err != nil {
		return protocol.Envelope{}, err
	}
	env := protocol.Envelope{}
	if err := json.Unmarshal(f.Payload, &env); err != nil {
		return protocol.Envelope{}, err
	}
	return env, nil
}

func decodeData(data any, out any) error {
	if data == nil {
		return nil
	}
	buf, err := json.Marshal(data)
	if err != nil {
		return err
	}
	return json.Unmarshal(buf, out)
}

func round2(f float64) float64 {
	return float64(int64(f*100+0.5)) / 100
}

func ptrBool(v bool) *bool { return &v }

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "?"
	}
	return h
}

// nextID — простой генератор id для запросов от агента.
// На стороне агента id используется только чтобы матчить «OK» на наш
// SUBMIT_METRICS, никаких пересечений быть не должно.
var idCounter atomic.Uint32

func nextID(_ *Agent) uint32 {
	return idCounter.Add(1) + 1000 // диапазон агента
}
