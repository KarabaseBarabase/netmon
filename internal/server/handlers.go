package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"time"

	"github.com/KarabaseBarabase/netmon/internal/auth"
	"github.com/KarabaseBarabase/netmon/internal/binframe"
	"github.com/KarabaseBarabase/netmon/internal/db"
	"github.com/KarabaseBarabase/netmon/internal/protocol"
)

// handleConn обслуживает одно TCP-соединение. Тип (агент/клиент)
// определяется первым кадром HELLO.
func (s *Server) handleConn(ctx context.Context, conn net.Conn) {
	frame := binframe.NewConn(conn)

	// Чтение HELLO с таймаутом, чтобы зависший клиент не висел вечно.
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	hf, err := frame.ReadFrame()
	if err != nil {
		return
	}
	_ = conn.SetReadDeadline(time.Time{}) // снять таймаут

	env := &protocol.Envelope{}
	if err := json.Unmarshal(hf.Payload, env); err != nil || env.Op != protocol.OpHello {
		_ = writeError(frame, env.ID, protocol.OpHello, "first frame must be HELLO")
		return
	}
	var hello protocol.HelloReq
	if err := decodeData(env.Data, &hello); err != nil {
		_ = writeError(frame, env.ID, protocol.OpHello, "bad HELLO payload")
		return
	}
	if hello.Version != protocol.Version {
		_ = writeError(frame, env.ID, protocol.OpHello,
			fmt.Sprintf("unsupported version %d (need %d)", hello.Version, protocol.Version))
		return
	}
	if err := writeResp(frame, env.ID, protocol.OpHello,
		protocol.HelloResp{Version: protocol.Version, Motd: "netmon"}); err != nil {
		return
	}

	switch hello.Kind {
	case "agent":
		s.serveAgent(ctx, conn, frame)
	case "operator":
		s.serveOperator(ctx, conn, frame)
	default:
		_ = writeError(frame, 0, protocol.OpHello, "unknown kind")
	}
}

// Обслуживание оператора (клиент GUI)

func (s *Server) serveOperator(ctx context.Context, conn net.Conn, frame *binframe.Conn) {
	cc := &clientConn{frame: frame, netConn: conn}
	s.addClient(cc)
	defer s.removeClient(cc)

	for {
		if s.stopping.Load() {
			return
		}
		f, err := frame.ReadFrame()
		if err != nil {
			return
		}
		if f.Type != binframe.TypeJSON {
			_ = writeError(frame, 0, "", "expected JSON frame")
			continue
		}
		env := &protocol.Envelope{}
		if err := json.Unmarshal(f.Payload, env); err != nil {
			_ = writeError(frame, 0, "", "bad JSON envelope")
			continue
		}
		s.dispatchOperator(ctx, cc, env)
	}
}

// dispatchOperator маршрутизирует RPC от оператора.
// Все операции, кроме LOGIN, требуют валидной сессии.
func (s *Server) dispatchOperator(ctx context.Context, cc *clientConn, env *protocol.Envelope) {
	// LOGIN не требует авторизации.
	if env.Op == protocol.OpLogin {
		s.opLogin(ctx, cc, env)
		return
	}

	// Все остальные требуют header "token" внутри data.
	var ah struct {
		Token string `json:"token"`
	}
	_ = decodeData(env.Data, &ah)
	if ah.Token == "" {
		_ = writeError(cc.frame, env.ID, env.Op, "auth required")
		return
	}
	sess, err := s.cfg.Store.LookupSession(ctx, ah.Token)
	if err != nil {
		_ = writeError(cc.frame, env.ID, env.Op, "invalid or expired token")
		return
	}
	cc.userID = sess.UserID
	cc.role = sess.Role

	switch env.Op {
	case protocol.OpLogout:
		s.opLogout(ctx, cc, env, sess.Token)
	case protocol.OpListAgents:
		s.opListAgents(cc, env)
	case protocol.OpGetAgentInfo:
		s.opGetAgentInfo(cc, env)
	case protocol.OpGetHistory:
		s.opGetHistory(ctx, cc, env)
	case protocol.OpGetNTPStatus:
		s.opGetNTPStatus(cc, env)
	case protocol.OpListUsers:
		s.opListUsers(ctx, cc, env)
	case protocol.OpPingAgent:
		s.opPingAgent(cc, env)
	case protocol.OpRequestReportNow:
		s.opRequestReportNow(cc, env)
	case protocol.OpFetchDiagnostic:
		s.opFetchDiagnostic(cc, env)
	default:
		_ = writeError(cc.frame, env.ID, env.Op, "unknown operation")
	}
}

// Обслуживание агента

// serveAgent читает кадры от агента и диспетчеризует их.
// Помимо JSON-сообщений (REGISTER_AGENT, SUBMIT_METRICS, ответы на наши
// серверные RPC), сюда же может прийти BIN-кадр — это «вторая часть»
// ответа на FETCH_DIAGNOSTIC: сначала JSON-метаданные, потом сразу
// бинарное содержимое того же запроса.
func (s *Server) serveAgent(ctx context.Context, conn net.Conn, frame *binframe.Conn) {
	var registered *agentConn

	for {
		if s.stopping.Load() {
			return
		}
		f, err := frame.ReadFrame()
		if err != nil {
			if registered != nil {
				s.cfg.Logger.Infof("Агент %s отключился", registered.agentID)
				s.stMu.Lock()
				delete(s.agentConns, registered.agentID)
				if st, ok := s.agents[registered.agentID]; ok {
					st.Status = protocol.StatusOffline
					st.conn = nil
				}
				s.stMu.Unlock()
				s.notifyAgentStatus(registered.agentID, protocol.StatusOffline)
			}
			return
		}

		// BIN-кадр — продолжение ответа на FETCH_DIAGNOSTIC.
		// Договорённость: в один момент времени может быть только один
		// in-flight FETCH_DIAGNOSTIC, и BIN относится к нему.
		if f.Type == binframe.TypeBin {
			if registered == nil {
				continue
			}
			registered.pendingDiagMu.Lock()
			var ch chan diagPiece
			for id, c := range registered.pendingDiag {
				ch = c
				delete(registered.pendingDiag, id)
				break
			}
			registered.pendingDiagMu.Unlock()
			if ch != nil {
				ch <- diagPiece{bin: f.Payload}
			}
			continue
		}

		if f.Type != binframe.TypeJSON && f.Type != binframe.TypeErr {
			_ = writeError(frame, 0, "", "unexpected frame type")
			continue
		}
		env := &protocol.Envelope{}
		if err := json.Unmarshal(f.Payload, env); err != nil {
			_ = writeError(frame, 0, "", "bad JSON envelope")
			continue
		}

		if registered == nil {
			if env.Op != protocol.OpRegisterAgent {
				_ = writeError(frame, env.ID, env.Op, "REGISTER_AGENT required first")
				continue
			}
			ac, ok := s.handleRegisterAgent(ctx, conn, frame, env)
			if !ok {
				return
			}
			registered = ac
			continue
		}

		switch env.Op {
		case protocol.OpSubmitMetrics:
			s.handleSubmitMetrics(ctx, registered, env)
		case protocol.OpPongFromAgent:
			s.handleAgentPong(registered, env)
		case protocol.OpFetchDiagnostic:
			// Это ответ агента на наш RPC.
			s.handleAgentDiagMeta(registered, env)
		default:
			_ = writeError(frame, env.ID, env.Op, "unknown op for agent")
		}
	}
}

// handleAgentDiagMeta — получили meta-ответ от агента; кладём в канал
// «ожидающего» серверного метода.
func (s *Server) handleAgentDiagMeta(ac *agentConn, env *protocol.Envelope) {
	var resp protocol.FetchDiagnosticResp
	if err := decodeData(env.Data, &resp); err != nil {
		return
	}
	ac.pendingDiagMu.Lock()
	ch, ok := ac.pendingDiag[env.ID]
	ac.pendingDiagMu.Unlock()
	if !ok {
		return
	}
	ch <- diagPiece{meta: &resp}
}

// handleRegisterAgent проверяет токен и регистрирует соединение.
func (s *Server) handleRegisterAgent(ctx context.Context, conn net.Conn, frame *binframe.Conn, env *protocol.Envelope) (*agentConn, bool) {
	var req protocol.RegisterAgentReq
	if err := decodeData(env.Data, &req); err != nil {
		_ = writeError(frame, env.ID, env.Op, "bad payload")
		return nil, false
	}
	a, err := s.cfg.Store.GetAgentByToken(ctx, req.AgentToken)
	if err != nil {
		_ = writeError(frame, env.ID, env.Op, "unknown agent token")
		return nil, false
	}
	if a.AgentID != req.AgentID {
		_ = writeError(frame, env.ID, env.Op, "agent_id mismatch")
		return nil, false
	}
	if err := s.cfg.Store.UpdateAgentMeta(ctx, a.AgentID, req.Hostname, req.OS); err != nil {
		s.cfg.Logger.Warnf("update agent meta: %v", err)
	}

	ac := &agentConn{
		frame:        frame,
		netConn:      conn,
		agentID:      a.AgentID,
		pendingPings: make(map[uint32]chan pongResult),
		pendingDiag:  make(map[uint32]chan diagPiece),
	}

	s.stMu.Lock()
	st, ok := s.agents[a.AgentID]
	if !ok {
		st = &agentState{AgentID: a.AgentID}
		s.agents[a.AgentID] = st
	}
	st.Status = protocol.StatusOK
	st.LastRecv = time.Now()
	st.ExpectedSeq = 1
	st.LostPackets = 0
	st.conn = ac
	s.agentConns[a.AgentID] = ac
	s.stMu.Unlock()

	if err := writeResp(frame, env.ID, env.Op, protocol.RegisterAgentResp{Accepted: true}); err != nil {
		return nil, false
	}
	s.cfg.Logger.Okf("Агент %s зарегистрирован (%s, %s)", a.AgentID, req.Hostname, req.OS)
	s.notifyAgentStatus(a.AgentID, protocol.StatusOK)
	return ac, true
}

// handleSubmitMetrics принимает очередной отчёт от агента, обновляет
// in-memory кэш и пишет в БД.
func (s *Server) handleSubmitMetrics(ctx context.Context, ac *agentConn, env *protocol.Envelope) {
	var m protocol.SubmitMetricsReq
	if err := decodeData(env.Data, &m); err != nil {
		_ = writeError(ac.frame, env.ID, env.Op, "bad payload")
		return
	}
	recvAt := time.Now()

	delay := recvAt.Sub(m.AgentSendTime)
	if delay < 0 {
		delay = -delay
	}

	var reportTarget *clientConn

	s.stMu.Lock()
	st := s.agents[ac.agentID]
	if st == nil {
		s.stMu.Unlock()
		return
	}
	if m.SeqNum > st.ExpectedSeq {
		lost := uint64(m.SeqNum - st.ExpectedSeq)
		st.LostPackets += lost
		s.cfg.Logger.Warnf("[%s] потеря пакетов: ожидали seq=%d, получили %d (потеряно %d)",
			ac.agentID, st.ExpectedSeq, m.SeqNum, lost)
	}
	st.ExpectedSeq = m.SeqNum + 1

	if !m.NTPSynced {
		if !st.NTPWarned {
			s.cfg.Logger.Warnf("[%s] NTP не синхронизирован (offset≈%dµs) — задержка ненадёжна",
				ac.agentID, m.NTPOffsetUS)
			st.NTPWarned = true
		}
	} else {
		st.NTPWarned = false
	}

	st.LastRecv = recvAt
	st.LastMetrics = protocol.AgentSummary{
		AgentID:     ac.agentID,
		Status:      protocol.StatusOK,
		LastSeen:    recvAt,
		CPUPercent:  m.CPUPercent,
		RAMUsedMB:   m.RAMUsedMB,
		RAMTotalMB:  m.RAMTotalMB,
		OneWayUS:    delay.Microseconds(),
		LostPackets: st.LostPackets,
		NTPSynced:   m.NTPSynced,
	}
	st.Status = protocol.StatusOK
	reportTarget = st.ReportTo
	st.ReportTo = nil
	s.stMu.Unlock()

	// Сохранение в БД делается асинхронно, чтобы не блокировать обработчик.
	go func() {
		dbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.cfg.Store.InsertMetrics(dbCtx, db.MetricsRow{
			AgentID: ac.agentID, Ts: recvAt,
			CPUPercent: m.CPUPercent, RAMUsedMB: m.RAMUsedMB, RAMTotalMB: m.RAMTotalMB,
			DiskUsedGB: m.DiskUsedGB, DiskTotalGB: m.DiskTotalGB,
			OneWayUS:    delay.Microseconds(),
			NTPSynced:   m.NTPSynced,
			NTPOffsetUS: m.NTPOffsetUS,
		}); err != nil {
			s.cfg.Logger.Errorf("insert metrics: %v", err)
		}
	}()

	// Если был запрос REPORT_NOW от клиента — отправим ему ответ.
	if reportTarget != nil {
		_ = writeNotif(reportTarget.frame, "REPORT_DELIVERED", st.LastMetrics)
	}

	// Подтверждение агенту: пустой OK.
	_ = writeResp(ac.frame, env.ID, env.Op, struct{}{})
}

// handleAgentPong — ответ агента на наш PING_FROM_SERVER.
func (s *Server) handleAgentPong(ac *agentConn, env *protocol.Envelope) {
	var p protocol.AgentPongReq
	if err := decodeData(env.Data, &p); err != nil {
		return
	}
	t4 := time.Now().UnixNano()
	rttNS := (t4 - p.T1NS) - (p.T3NS - p.T2NS)
	if rttNS < 0 {
		rttNS = 0
	}
	rttUS := rttNS / 1000

	ac.pendingPingsMu.Lock()
	ch, ok := ac.pendingPings[env.ID]
	if ok {
		delete(ac.pendingPings, env.ID)
	}
	ac.pendingPingsMu.Unlock()
	if ok {
		ch <- pongResult{rttUS: rttUS}
	}

	s.stMu.Lock()
	if st, ok := s.agents[ac.agentID]; ok {
		st.LastMetrics.LastRTTUS = rttUS
	}
	s.stMu.Unlock()
}

// Реализация RPC от клиента

func (s *Server) opLogin(ctx context.Context, cc *clientConn, env *protocol.Envelope) {
	var req protocol.LoginReq
	if err := decodeData(env.Data, &req); err != nil {
		_ = writeError(cc.frame, env.ID, env.Op, "bad payload")
		return
	}
	u, err := s.cfg.Store.GetUserByName(ctx, req.Username)
	if err != nil {
		// специально размытое сообщение, чтобы не выдавать существование юзера
		_ = writeError(cc.frame, env.ID, env.Op, "invalid credentials")
		return
	}
	if err := auth.CheckPassword(u.PassHash, req.Password); err != nil {
		_ = writeError(cc.frame, env.ID, env.Op, "invalid credentials")
		return
	}
	tok, err := auth.GenerateToken()
	if err != nil {
		_ = writeError(cc.frame, env.ID, env.Op, "token gen failed")
		return
	}
	exp, err := s.cfg.Store.CreateSession(ctx, u.ID, tok, protocol.SessionTTL)
	if err != nil {
		_ = writeError(cc.frame, env.ID, env.Op, "session insert failed")
		return
	}
	cc.userID = u.ID
	cc.role = u.Role
	s.cfg.Logger.Infof("Логин: %s (role=%s)", u.Username, u.Role)
	_ = writeResp(cc.frame, env.ID, env.Op, protocol.LoginResp{
		Token: tok, Role: u.Role, UserID: u.ID, ExpireAt: exp.Unix(),
	})
}

func (s *Server) opLogout(ctx context.Context, cc *clientConn, env *protocol.Envelope, token string) {
	if err := s.cfg.Store.DeleteSession(ctx, token); err != nil {
		_ = writeError(cc.frame, env.ID, env.Op, err.Error())
		return
	}
	_ = writeResp(cc.frame, env.ID, env.Op, struct{}{})
}

func (s *Server) opListAgents(cc *clientConn, env *protocol.Envelope) {
	_ = writeResp(cc.frame, env.ID, env.Op,
		protocol.ListAgentsResp{Agents: s.snapshotAgents()})
}

func (s *Server) opGetAgentInfo(cc *clientConn, env *protocol.Envelope) {
	var req protocol.GetAgentInfoReq
	if err := decodeData(env.Data, &req); err != nil {
		_ = writeError(cc.frame, env.ID, env.Op, "bad payload")
		return
	}
	a, ok := s.agentByID(req.AgentID)
	if !ok {
		_ = writeError(cc.frame, env.ID, env.Op, "agent not found")
		return
	}
	_ = writeResp(cc.frame, env.ID, env.Op, protocol.GetAgentInfoResp{Agent: a})
}

func (s *Server) opGetHistory(ctx context.Context, cc *clientConn, env *protocol.Envelope) {
	var req protocol.GetHistoryReq
	if err := decodeData(env.Data, &req); err != nil {
		_ = writeError(cc.frame, env.ID, env.Op, "bad payload")
		return
	}
	rows, err := s.cfg.Store.GetHistory(ctx, req.AgentID, req.From, req.To, req.MaxRows)
	if err != nil {
		_ = writeError(cc.frame, env.ID, env.Op, err.Error())
		return
	}
	out := make([]protocol.HistoryRow, 0, len(rows))
	for _, r := range rows {
		out = append(out, protocol.HistoryRow{
			Ts: r.Ts, CPUPercent: r.CPUPercent,
			RAMUsedMB: r.RAMUsedMB, DiskUsedGB: r.DiskUsedGB,
			OneWayUS: r.OneWayUS,
		})
	}
	_ = writeResp(cc.frame, env.ID, env.Op, protocol.GetHistoryResp{Rows: out})
}

func (s *Server) opGetNTPStatus(cc *clientConn, env *protocol.Envelope) {
	s.stMu.RLock()
	rows := make([]protocol.NTPRow, 0, len(s.agents))
	for _, st := range s.agents {
		rows = append(rows, protocol.NTPRow{
			AgentID:   st.AgentID,
			Synced:    st.LastMetrics.NTPSynced,
			OffsetUS:  0, // в кэше офсет не хранится; для упрощения пускай 0
			UpdatedAt: st.LastRecv.Unix(),
		})
	}
	s.stMu.RUnlock()
	_ = writeResp(cc.frame, env.ID, env.Op, protocol.GetNTPStatusResp{Rows: rows})
}

func (s *Server) opListUsers(ctx context.Context, cc *clientConn, env *protocol.Envelope) {
	if cc.role != protocol.RoleAdmin {
		_ = writeError(cc.frame, env.ID, env.Op, "admin only")
		return
	}
	users, err := s.cfg.Store.ListUsers(ctx)
	if err != nil {
		_ = writeError(cc.frame, env.ID, env.Op, err.Error())
		return
	}
	out := make([]protocol.UserRow, 0, len(users))
	for _, u := range users {
		out = append(out, protocol.UserRow{
			ID: u.ID, Username: u.Username, Role: u.Role, Created: u.Created.Unix(),
		})
	}
	_ = writeResp(cc.frame, env.ID, env.Op, protocol.ListUsersResp{Users: out})
}

func (s *Server) opPingAgent(cc *clientConn, env *protocol.Envelope) {
	var req protocol.PingAgentReq
	if err := decodeData(env.Data, &req); err != nil {
		_ = writeError(cc.frame, env.ID, env.Op, "bad payload")
		return
	}
	s.stMu.RLock()
	ac := s.agentConns[req.AgentID]
	s.stMu.RUnlock()
	if ac == nil {
		_ = writeError(cc.frame, env.ID, env.Op, "agent not connected")
		return
	}

	// Отправим PING_FROM_SERVER с тем же id и подождём PONG.
	t1 := time.Now().UnixNano()
	ch := make(chan pongResult, 1)
	ac.pendingPingsMu.Lock()
	ac.pendingPings[env.ID] = ch
	ac.pendingPingsMu.Unlock()

	if err := writeReq(ac.frame, env.ID, protocol.OpPingFromServer,
		protocol.ServerPingReq{T1NS: t1}); err != nil {
		_ = writeError(cc.frame, env.ID, env.Op, "send ping: "+err.Error())
		return
	}

	select {
	case res := <-ch:
		_ = writeResp(cc.frame, env.ID, env.Op, protocol.PingAgentResp{RTTUS: res.rttUS})
	case <-time.After(5 * time.Second):
		ac.pendingPingsMu.Lock()
		delete(ac.pendingPings, env.ID)
		ac.pendingPingsMu.Unlock()
		_ = writeError(cc.frame, env.ID, env.Op, "ping timeout")
	}
}

func (s *Server) opRequestReportNow(cc *clientConn, env *protocol.Envelope) {
	var req protocol.RequestReportNowReq
	if err := decodeData(env.Data, &req); err != nil {
		_ = writeError(cc.frame, env.ID, env.Op, "bad payload")
		return
	}
	s.stMu.RLock()
	ac := s.agentConns[req.AgentID]
	s.stMu.RUnlock()
	if ac == nil {
		_ = writeError(cc.frame, env.ID, env.Op, "agent not connected")
		return
	}
	s.markReportTarget(req.AgentID, cc)
	// Уведомление агенту (id=0).
	_ = writeNotif(ac.frame, protocol.OpReportNowToAgent, struct{}{})
	_ = writeResp(cc.frame, env.ID, env.Op, protocol.RequestReportNowResp{Accepted: true})
}

// opFetchDiagnostic делает RPC к агенту: посылает запрос, ждёт от
// него meta-кадр (JSON) и bin-кадр (TypeBin), затем пересылает оба
// клиенту. Время ожидания ограничено.
func (s *Server) opFetchDiagnostic(cc *clientConn, env *protocol.Envelope) {
	var req protocol.FetchDiagnosticReq
	if err := decodeData(env.Data, &req); err != nil {
		_ = writeError(cc.frame, env.ID, env.Op, "bad payload")
		return
	}
	s.stMu.RLock()
	ac := s.agentConns[req.AgentID]
	s.stMu.RUnlock()
	if ac == nil {
		_ = writeError(cc.frame, env.ID, env.Op, "agent not connected")
		return
	}

	// Канал для приёма двух частей ответа: meta и bin.
	ch := make(chan diagPiece, 2)
	ac.pendingDiagMu.Lock()
	ac.pendingDiag[env.ID] = ch
	ac.pendingDiagMu.Unlock()

	// Шлём запрос агенту.
	if err := writeReq(ac.frame, env.ID, protocol.OpFetchDiagnostic, req); err != nil {
		ac.pendingDiagMu.Lock()
		delete(ac.pendingDiag, env.ID)
		ac.pendingDiagMu.Unlock()
		_ = writeError(cc.frame, env.ID, env.Op, "send to agent: "+err.Error())
		return
	}

	// Ждём meta, потом bin.
	var meta *protocol.FetchDiagnosticResp
	var bin []byte
	timeout := time.After(20 * time.Second)
loop:
	for {
		select {
		case p := <-ch:
			if p.meta != nil {
				meta = p.meta
			} else if p.bin != nil {
				bin = p.bin
				break loop
			}
		case <-timeout:
			ac.pendingDiagMu.Lock()
			delete(ac.pendingDiag, env.ID)
			ac.pendingDiagMu.Unlock()
			_ = writeError(cc.frame, env.ID, env.Op, "diag timeout")
			return
		}
	}
	if meta == nil {
		_ = writeError(cc.frame, env.ID, env.Op, "agent returned no metadata")
		return
	}
	// Пересылаем клиенту: meta как JSON, затем бинарный кадр того же id.
	_ = writeResp(cc.frame, env.ID, env.Op, *meta)
	_ = cc.frame.WriteFrame(binframe.Frame{Type: binframe.TypeBin, Payload: bin})
}

// Хелперы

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

func writeResp(f *binframe.Conn, id uint32, op string, data any) error {
	tru := true
	env := protocol.Envelope{ID: id, Op: op, Data: data, OK: &tru}
	buf, err := json.Marshal(env)
	if err != nil {
		return err
	}
	return f.WriteFrame(binframe.Frame{Type: binframe.TypeJSON, Payload: buf})
}

func writeReq(f *binframe.Conn, id uint32, op string, data any) error {
	env := protocol.Envelope{ID: id, Op: op, Data: data}
	buf, err := json.Marshal(env)
	if err != nil {
		return err
	}
	return f.WriteFrame(binframe.Frame{Type: binframe.TypeJSON, Payload: buf})
}

func writeNotif(f *binframe.Conn, op string, data any) error {
	return writeReq(f, 0, op, data) // id=0 — уведомление, ответ не ожидается
}

func writeError(f *binframe.Conn, id uint32, op, msg string) error {
	fal := false
	env := protocol.Envelope{ID: id, Op: op, OK: &fal, Err: msg}
	buf, err := json.Marshal(env)
	if err != nil {
		return err
	}
	return f.WriteFrame(binframe.Frame{Type: binframe.TypeErr, Payload: buf})
}
