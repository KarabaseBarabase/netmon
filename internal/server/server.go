// Package server реализует серверную часть netmon.
//
// Сервер:
//   - принимает TCP-соединения от агентов и клиентов (операторов);
//   - мультиплексирует на одном соединении JSON-запросы и бинарные
//     ответы (см. binframe);
//   - аутентифицирует операторов по логину/паролю, агентов — по токену;
//   - хранит метрики и пользователей в PostgreSQL;
//   - предоставляет 13 RPC-функций (см. protocol.Op*);
//   - выполняет периодическую проверку таймаутов агентов (WARNING/DOWN);
//   - корректно завершает работу по сигналу.
package server

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/KarabaseBarabase/netmon/internal/binframe"
	"github.com/KarabaseBarabase/netmon/internal/db"
	"github.com/KarabaseBarabase/netmon/internal/protocol"
)

// Config — параметры сервера.
type Config struct {
	Addr   string // ":5050"
	Store  *db.Store
	Logger Logger
}

// Logger — интерфейс лога. Реализация — в logger.go.
type Logger interface {
	Infof(format string, args ...any)
	Warnf(format string, args ...any)
	Errorf(format string, args ...any)
	Okf(format string, args ...any)
}

// agentState хранит «онлайновое» состояние одного агента.
// БД хранит исторические данные, состояние — текущее.
type agentState struct {
	AgentID     string
	Status      string // protocol.StatusOK / WARNING / DOWN / OFFLINE
	LastRecv    time.Time
	LastMetrics protocol.AgentSummary
	ExpectedSeq uint32
	LostPackets uint64
	NTPWarned   bool
	ReportTo    *clientConn // если был REQUEST_REPORT_NOW — сюда летят данные
	conn        *agentConn  // активное TCP-соединение, может быть nil
}

// agentConn — соединение, отождествлённое с зарегистрированным агентом.
type agentConn struct {
	frame      *binframe.Conn
	netConn    net.Conn
	agentID    string
	seqCounter atomic.Uint32 // не используется на сервере, только для дебага

	// Ожидание ответа на PING_FROM_SERVER — по id.
	pendingPings   map[uint32]chan pongResult
	pendingPingsMu sync.Mutex

	// Ожидание ответа на FETCH_DIAGNOSTIC: сначала JSON-метаданные,
	// затем сразу следом BIN-кадр того же id. Канал получает по два
	// значения: первое — meta, второе — байты.
	pendingDiag   map[uint32]chan diagPiece
	pendingDiagMu sync.Mutex
}

// clientConn — соединение, отождествлённое с залогиненным оператором.
type clientConn struct {
	frame   *binframe.Conn
	netConn net.Conn
	userID  int64
	role    string
}

type pongResult struct {
	rttUS int64
	err   error
}

// diagPiece — единица результата диагностики, передаётся через канал
// в две стадии: сначала с meta!=nil, потом — с bin!=nil.
type diagPiece struct {
	meta *protocol.FetchDiagnosticResp
	bin  []byte
	err  error
}

// Server — корневой объект.
type Server struct {
	cfg Config
	lis net.Listener

	// Защита кэшей состояния агентов.
	stMu       sync.RWMutex
	agents     map[string]*agentState // agent_id -> state
	agentConns map[string]*agentConn  // agent_id -> active conn

	// Подписки клиентов на нотификации AGENT_STATUS_CHANGED.
	clientsMu sync.RWMutex
	clients   map[*clientConn]struct{}

	wg       sync.WaitGroup
	stopping atomic.Bool
}

// New создаёт сервер.
func New(cfg Config) *Server {
	return &Server{
		cfg:        cfg,
		agents:     make(map[string]*agentState),
		agentConns: make(map[string]*agentConn),
		clients:    make(map[*clientConn]struct{}),
	}
}

// Start биндится на TCP и запускает фоновые горутины.
func (s *Server) Start(ctx context.Context) error {
	lis, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.cfg.Addr, err)
	}
	s.lis = lis
	s.cfg.Logger.Infof("Сервер мониторинга запущен на %s", s.cfg.Addr)

	s.wg.Add(1)
	go s.acceptLoop(ctx)

	s.wg.Add(1)
	go s.healthLoop(ctx)

	s.wg.Add(1)
	go s.sessionGCLoop(ctx)

	return nil
}

// Shutdown останавливает приём, рассылает BYE, ждёт горутины.
func (s *Server) Shutdown() {
	if !s.stopping.CompareAndSwap(false, true) {
		return
	}
	if s.lis != nil {
		_ = s.lis.Close()
	}
	// Рассылаем BYE всем активным соединениям.
	s.stMu.RLock()
	for _, ac := range s.agentConns {
		_ = writeError(ac.frame, 0, protocol.OpBye, "server shutdown")
		_ = ac.netConn.Close()
	}
	s.stMu.RUnlock()
	s.clientsMu.RLock()
	for cc := range s.clients {
		_ = writeError(cc.frame, 0, protocol.OpBye, "server shutdown")
		_ = cc.netConn.Close()
	}
	s.clientsMu.RUnlock()

	s.wg.Wait()
	s.cfg.Logger.Infof("Сервер остановлен")
}

func (s *Server) acceptLoop(ctx context.Context) {
	defer s.wg.Done()
	for {
		conn, err := s.lis.Accept()
		if err != nil {
			if s.stopping.Load() {
				return
			}
			s.cfg.Logger.Errorf("accept: %v", err)
			continue
		}
		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			defer c.Close()
			s.handleConn(ctx, c)
		}(conn)
	}
}

// healthLoop переводит молчащих агентов в WARNING/DOWN.
func (s *Server) healthLoop(ctx context.Context) {
	defer s.wg.Done()
	t := time.NewTicker(1 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if s.stopping.Load() {
				return
			}
			s.checkHealth()
		}
	}
}

func (s *Server) checkHealth() {
	now := time.Now()
	var changes []struct{ id, newStatus string }

	s.stMu.Lock()
	for id, st := range s.agents {
		if st.Status == protocol.StatusOffline {
			continue
		}
		age := now.Sub(st.LastRecv)
		var ns string
		switch {
		case age >= protocol.ServerDownTimeout:
			ns = protocol.StatusDown
		case age >= protocol.ServerWarnTimeout:
			ns = protocol.StatusWarning
		default:
			ns = protocol.StatusOK
		}
		if ns != st.Status {
			st.Status = ns
			changes = append(changes, struct{ id, newStatus string }{id, ns})
		}
	}
	s.stMu.Unlock()

	for _, c := range changes {
		switch c.newStatus {
		case protocol.StatusWarning:
			s.cfg.Logger.Warnf("Агент %s давно молчит — WARNING", c.id)
		case protocol.StatusDown:
			s.cfg.Logger.Errorf("Агент %s в статусе DOWN", c.id)
		}
		s.notifyAgentStatus(c.id, c.newStatus)
	}
}

// sessionGCLoop раз в минуту удаляет истёкшие сессии из БД.
func (s *Server) sessionGCLoop(ctx context.Context) {
	defer s.wg.Done()
	t := time.NewTicker(1 * time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if s.stopping.Load() {
				return
			}
			n, err := s.cfg.Store.PurgeExpiredSessions(ctx)
			if err != nil {
				s.cfg.Logger.Errorf("purge sessions: %v", err)
			} else if n > 0 {
				s.cfg.Logger.Infof("Удалено истёкших сессий: %d", n)
			}
		}
	}
}

// notifyAgentStatus рассылает всем подписанным клиентам нотификацию о
// смене статуса агента.
func (s *Server) notifyAgentStatus(agentID, status string) {
	notif := protocol.AgentStatusChangedNotif{AgentID: agentID, Status: status}
	s.clientsMu.RLock()
	defer s.clientsMu.RUnlock()
	for cc := range s.clients {
		// id=0 == notification без ответа
		_ = writeNotif(cc.frame, protocol.OpAgentStatusChanged, notif)
	}
}

// snapshotAgents — для LIST_AGENTS. Создаёт копию данных под RLock.
func (s *Server) snapshotAgents() []protocol.AgentSummary {
	s.stMu.RLock()
	defer s.stMu.RUnlock()
	out := make([]protocol.AgentSummary, 0, len(s.agents))
	for _, st := range s.agents {
		v := st.LastMetrics
		v.AgentID = st.AgentID
		v.Status = st.Status
		v.LastSeen = st.LastRecv
		v.LostPackets = st.LostPackets
		out = append(out, v)
	}
	return out
}

// agentByID — для GET_AGENT_INFO.
func (s *Server) agentByID(id string) (protocol.AgentSummary, bool) {
	s.stMu.RLock()
	defer s.stMu.RUnlock()
	st, ok := s.agents[id]
	if !ok {
		return protocol.AgentSummary{}, false
	}
	v := st.LastMetrics
	v.AgentID = st.AgentID
	v.Status = st.Status
	v.LastSeen = st.LastRecv
	v.LostPackets = st.LostPackets
	return v, true
}

// addClient/removeClient управляют списком подписок на нотификации.
func (s *Server) addClient(cc *clientConn) {
	s.clientsMu.Lock()
	defer s.clientsMu.Unlock()
	s.clients[cc] = struct{}{}
}

func (s *Server) removeClient(cc *clientConn) {
	s.clientsMu.Lock()
	defer s.clientsMu.Unlock()
	delete(s.clients, cc)
}

// markReportTarget устанавливает, какому клиенту прислать следующее
// сообщение метрик от агента (REPORT_NOW pipeline).
func (s *Server) markReportTarget(agentID string, cc *clientConn) bool {
	s.stMu.Lock()
	defer s.stMu.Unlock()
	st, ok := s.agents[agentID]
	if !ok {
		return false
	}
	st.ReportTo = cc
	return true
}
