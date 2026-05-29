// Package client — клиентская библиотека для общения с сервером netmon.
// Используется как из GUI (cmd/client), так и потенциально из тестов.
//
// Внутри запускается одна горутина-читатель, которая разбирает входящие
// кадры и раскидывает их по in-flight RPC через корреляционный id.
// Это даёт честный полнодуплексный канал: пока клиент ждёт ответ на
// LIST_AGENTS, сервер может прислать нотификацию AGENT_STATUS_CHANGED,
// и обе стороны не блокируют друг друга.
package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/KarabaseBarabase/netmon/internal/binframe"
	"github.com/KarabaseBarabase/netmon/internal/protocol"
)

// Client — клиентское соединение.
type Client struct {
	frame *binframe.Conn
	conn  net.Conn

	id atomic.Uint32

	mu      sync.Mutex
	pending map[uint32]chan inboundFrame // ответы по id
	notifCh chan protocol.AgentStatusChangedNotif
	closed  bool

	token string
	role  string
}

type inboundFrame struct {
	env protocol.Envelope
	bin []byte // если следом за JSON пришёл BIN-кадр того же id
	err error
}

// Dial устанавливает TCP-соединение и проходит HELLO (kind=operator).
func Dial(ctx context.Context, addr string) (*Client, error) {
	d := net.Dialer{Timeout: 5 * time.Second}
	c, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	cl := &Client{
		frame:   binframe.NewConn(c),
		conn:    c,
		pending: make(map[uint32]chan inboundFrame),
		notifCh: make(chan protocol.AgentStatusChangedNotif, 32),
	}
	cl.id.Store(1) // 0 зарезервирован под нотификации
	go cl.readLoop()

	// HELLO
	if _, err := cl.call(protocol.OpHello, protocol.HelloReq{
		Version: protocol.Version, Kind: "operator",
	}); err != nil {
		_ = cl.Close()
		return nil, fmt.Errorf("hello: %w", err)
	}
	return cl, nil
}

// Close закрывает соединение.
func (c *Client) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	return c.conn.Close()
}

// Notifications возвращает канал нотификаций о смене статуса агентов.
func (c *Client) Notifications() <-chan protocol.AgentStatusChangedNotif {
	return c.notifCh
}

// Token возвращает текущий сессионный токен (после Login).
func (c *Client) Token() string { c.mu.Lock(); defer c.mu.Unlock(); return c.token }

// Role возвращает роль пользователя (после Login).
func (c *Client) Role() string { c.mu.Lock(); defer c.mu.Unlock(); return c.role }

// Login выполняет RPC-запрос LOGIN и сохраняет токен в Client.
func (c *Client) Login(ctx context.Context, user, pass string) (protocol.LoginResp, error) {
	env, err := c.call(protocol.OpLogin, protocol.LoginReq{
		Username: user,
		Password: pass,
	})
	if err != nil {
		return protocol.LoginResp{}, err
	}
	var r protocol.LoginResp
	if err := decodeData(env.Data, &r); err != nil {
		return protocol.LoginResp{}, err
	}
	c.mu.Lock()
	c.token = r.Token
	c.role = r.Role
	c.mu.Unlock()
	return r, nil
}

// Logout инвалидирует токен.
func (c *Client) Logout() error {
	_, err := c.callAuth(protocol.OpLogout, struct{}{})
	c.mu.Lock()
	c.token = ""
	c.role = ""
	c.mu.Unlock()
	return err
}

// === Типизированные RPC ===

func (c *Client) ListAgents() ([]protocol.AgentSummary, error) {
	env, err := c.callAuth(protocol.OpListAgents, struct{}{})
	if err != nil {
		return nil, err
	}
	var r protocol.ListAgentsResp
	return r.Agents, decodeData(env.Data, &r)
}

func (c *Client) GetAgentInfo(id string) (protocol.AgentSummary, error) {
	env, err := c.callAuth(protocol.OpGetAgentInfo, protocol.GetAgentInfoReq{AgentID: id})
	if err != nil {
		return protocol.AgentSummary{}, err
	}
	var r protocol.GetAgentInfoResp
	if err := decodeData(env.Data, &r); err != nil {
		return protocol.AgentSummary{}, err
	}
	return r.Agent, nil
}

func (c *Client) GetHistory(id string, from, to time.Time, maxRows int) ([]protocol.HistoryRow, error) {
	env, err := c.callAuth(protocol.OpGetHistory, protocol.GetHistoryReq{
		AgentID: id, From: from, To: to, MaxRows: maxRows,
	})
	if err != nil {
		return nil, err
	}
	var r protocol.GetHistoryResp
	return r.Rows, decodeData(env.Data, &r)
}

func (c *Client) GetNTPStatus() ([]protocol.NTPRow, error) {
	env, err := c.callAuth(protocol.OpGetNTPStatus, struct{}{})
	if err != nil {
		return nil, err
	}
	var r protocol.GetNTPStatusResp
	return r.Rows, decodeData(env.Data, &r)
}

func (c *Client) ListUsers() ([]protocol.UserRow, error) {
	env, err := c.callAuth(protocol.OpListUsers, struct{}{})
	if err != nil {
		return nil, err
	}
	var r protocol.ListUsersResp
	return r.Users, decodeData(env.Data, &r)
}

func (c *Client) PingAgent(id string) (time.Duration, error) {
	env, err := c.callAuth(protocol.OpPingAgent, protocol.PingAgentReq{AgentID: id})
	if err != nil {
		return 0, err
	}
	var r protocol.PingAgentResp
	if err := decodeData(env.Data, &r); err != nil {
		return 0, err
	}
	return time.Duration(r.RTTUS) * time.Microsecond, nil
}

func (c *Client) RequestReportNow(id string) error {
	_, err := c.callAuth(protocol.OpRequestReportNow, protocol.RequestReportNowReq{AgentID: id})
	return err
}

// FetchDiagnostic возвращает (filename, content_bytes) — реально
// принятые бинарные данные, не base64.
func (c *Client) FetchDiagnostic(id string) (string, []byte, error) {
	myID := c.id.Add(1)
	ch := c.registerPending(myID)
	defer c.unregisterPending(myID)

	if err := c.sendAuthEnv(myID, protocol.OpFetchDiagnostic,
		protocol.FetchDiagnosticReq{AgentID: id}); err != nil {
		return "", nil, err
	}
	// ждём в одном канале сразу два кадра: meta+bin.
	// читатель упаковывает оба в один inboundFrame.
	select {
	case res := <-ch:
		if res.err != nil {
			return "", nil, res.err
		}
		if res.env.OK != nil && !*res.env.OK {
			return "", nil, errors.New(res.env.Err)
		}
		var meta protocol.FetchDiagnosticResp
		if err := decodeData(res.env.Data, &meta); err != nil {
			return "", nil, err
		}
		return meta.Filename, res.bin, nil
	case <-time.After(30 * time.Second):
		return "", nil, errors.New("diag timeout")
	}
}

// === ВНУТРЕННЕЕ ===

// call отправляет запрос без токена (для HELLO и LOGIN) и ждёт ответ.
func (c *Client) call(op string, data any) (protocol.Envelope, error) {
	myID := c.id.Add(1)
	ch := c.registerPending(myID)
	defer c.unregisterPending(myID)
	if err := c.sendEnv(myID, op, data, nil); err != nil {
		return protocol.Envelope{}, err
	}
	select {
	case res := <-ch:
		if res.err != nil {
			return protocol.Envelope{}, res.err
		}
		if res.env.OK != nil && !*res.env.OK {
			return protocol.Envelope{}, errors.New(res.env.Err)
		}
		return res.env, nil
	case <-time.After(10 * time.Second):
		return protocol.Envelope{}, errors.New("rpc timeout")
	}
}

// callAuth — то же, но добавляет token в data автоматически.
func (c *Client) callAuth(op string, data any) (protocol.Envelope, error) {
	myID := c.id.Add(1)
	ch := c.registerPending(myID)
	defer c.unregisterPending(myID)
	if err := c.sendAuthEnv(myID, op, data); err != nil {
		return protocol.Envelope{}, err
	}
	select {
	case res := <-ch:
		if res.err != nil {
			return protocol.Envelope{}, res.err
		}
		if res.env.OK != nil && !*res.env.OK {
			return protocol.Envelope{}, errors.New(res.env.Err)
		}
		return res.env, nil
	case <-time.After(10 * time.Second):
		return protocol.Envelope{}, errors.New("rpc timeout")
	}
}

func (c *Client) registerPending(id uint32) chan inboundFrame {
	ch := make(chan inboundFrame, 2)
	c.mu.Lock()
	c.pending[id] = ch
	c.mu.Unlock()
	return ch
}

func (c *Client) unregisterPending(id uint32) {
	c.mu.Lock()
	delete(c.pending, id)
	c.mu.Unlock()
}

// sendEnv добавляет в data поле token (если задано в extra) — отправляет.
func (c *Client) sendEnv(id uint32, op string, data any, extra map[string]any) error {
	merged := mergeData(data, extra)
	env := protocol.Envelope{ID: id, Op: op, Data: merged}
	buf, err := json.Marshal(env)
	if err != nil {
		return err
	}
	return c.frame.WriteFrame(binframe.Frame{Type: binframe.TypeJSON, Payload: buf})
}

// sendAuthEnv добавляет token в data.
func (c *Client) sendAuthEnv(id uint32, op string, data any) error {
	c.mu.Lock()
	tok := c.token
	c.mu.Unlock()
	return c.sendEnv(id, op, data, map[string]any{"token": tok})
}

func mergeData(data any, extra map[string]any) any {
	if extra == nil {
		return data
	}
	// сериализуем data в map, докидываем extra.
	if data == nil {
		return extra
	}
	buf, err := json.Marshal(data)
	if err != nil {
		return extra
	}
	m := map[string]any{}
	if err := json.Unmarshal(buf, &m); err != nil {
		// data — не объект (например, struct{}); просто отдаём extra
		return extra
	}
	for k, v := range extra {
		m[k] = v
	}
	return m
}

// readLoop читает кадры и раскидывает их по получателям.
func (c *Client) readLoop() {
	var pendingBinFor uint32 // id, по которому следующим ожидается BIN
	var pendingEnv *protocol.Envelope

	flush := func() {
		if pendingEnv == nil {
			return
		}
		c.mu.Lock()
		ch, ok := c.pending[pendingBinFor]
		c.mu.Unlock()
		if ok {
			ch <- inboundFrame{env: *pendingEnv, bin: nil}
		}
		pendingEnv = nil
		pendingBinFor = 0
	}

	for {
		f, err := c.frame.ReadFrame()
		if err != nil {
			flush()
			c.mu.Lock()
			c.closed = true
			pend := c.pending
			c.pending = make(map[uint32]chan inboundFrame)
			c.mu.Unlock()
			for _, ch := range pend {
				ch <- inboundFrame{err: err}
			}
			return
		}

		switch f.Type {
		case binframe.TypeBin:
			if pendingEnv != nil {
				c.mu.Lock()
				ch, ok := c.pending[pendingBinFor]
				c.mu.Unlock()
				if ok {
					ch <- inboundFrame{env: *pendingEnv, bin: f.Payload}
				}
				pendingEnv = nil
				pendingBinFor = 0
			}
		case binframe.TypeJSON, binframe.TypeErr:
			env := protocol.Envelope{}
			if err := json.Unmarshal(f.Payload, &env); err != nil {
				continue
			}
			if env.ID == 0 {
				// нотификация
				if env.Op == protocol.OpAgentStatusChanged {
					var n protocol.AgentStatusChangedNotif
					_ = decodeData(env.Data, &n)
					select {
					case c.notifCh <- n:
					default:
					}
				}
				continue
			}
			if env.Op == protocol.OpFetchDiagnostic && env.OK != nil && *env.OK {
				// это meta, после неё ожидается BIN того же id
				flush()
				envCopy := env
				pendingEnv = &envCopy
				pendingBinFor = env.ID
				continue
			}
			// обычный ответ
			c.mu.Lock()
			ch, ok := c.pending[env.ID]
			c.mu.Unlock()
			if ok {
				ch <- inboundFrame{env: env}
			}
		}
	}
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
