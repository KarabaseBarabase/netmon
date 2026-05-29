// Package protocol описывает протокол сетевого приложения "netmon".
//
// Транспорт — TCP. Поверх TCP передаются кадры (см. binframe).
// Прикладной слой использует RPC-подобную модель: запрос-ответ
// с корреляционным id, как в JSON-RPC. Это позволяет асинхронно
// мультиплексировать несколько одновременных запросов поверх одного
// TCP-соединения.
//
// Помимо текстовых JSON-сообщений поддерживается передача бинарных
// данных: ответ на FETCH_DIAGNOSTIC возвращается двумя кадрами —
// сначала JSON-метаданными (имя файла, размер), затем кадром BIN
// с самим содержимым файла.
package protocol

import "time"

// Версия протокола. Передаётся в HELLO для совместимости.
const Version = 1

// Коды операций (поле "op" в Envelope).
const (
	// Системные
	OpHello = "HELLO" // согласование версии
	OpBye   = "BYE"   // конец сессии (любая сторона)
	OpError = "ERROR" // ответ с описанием ошибки

	// Аутентификация — операторов (клиент GUI)
	OpLogin  = "LOGIN"  // логин/пароль -> сессионный токен
	OpLogout = "LOGOUT" // инвалидировать токен

	// Регистрация и метрики — для агентов
	OpRegisterAgent = "REGISTER_AGENT" // агент представляется по agent_token
	OpSubmitMetrics = "SUBMIT_METRICS" // агент шлёт очередной отчёт

	// Чтение состояния — для клиентов
	OpListAgents   = "LIST_AGENTS"
	OpGetAgentInfo = "GET_AGENT_INFO"
	OpGetHistory   = "GET_HISTORY"
	OpGetNTPStatus = "GET_NTP_STATUS"
	OpListUsers    = "LIST_USERS" // только admin

	// Управление агентами — для клиентов
	OpPingAgent        = "PING_AGENT"         // измерить RTT
	OpRequestReportNow = "REQUEST_REPORT_NOW" // внеплановая метрика
	OpFetchDiagnostic  = "FETCH_DIAGNOSTIC"   // вытащить diag-архив

	// Серверные нотификации (без ответа)
	OpAgentStatusChanged = "AGENT_STATUS_CHANGED" // сервер -> клиент
	OpPingFromServer     = "PING_FROM_SERVER"     // сервер -> агент (для RTT)
	OpPongFromAgent      = "PONG_FROM_AGENT"      // агент -> сервер
	OpReportNowToAgent   = "REPORT_NOW"           // сервер -> агент
)

// Роли пользователей.
const (
	RoleAdmin    = "admin"
	RoleOperator = "operator"
)

// Envelope — обёртка любого JSON-кадра.
// id == 0 означает «уведомление», ответа не ожидается.
type Envelope struct {
	ID   uint32      `json:"id"`
	Op   string      `json:"op"`
	Data interface{} `json:"data,omitempty"` // в запросах
	OK   *bool       `json:"ok,omitempty"`   // ставится только в ответах
	Err  string      `json:"err,omitempty"`  // если OK==false
}

// === Структуры payload ===

// HELLO
type HelloReq struct {
	Version  int    `json:"version"`
	ClientID string `json:"client_id,omitempty"` // произвольный идентификатор клиента
	Kind     string `json:"kind"`                // "agent" | "operator"
}

type HelloResp struct {
	Version int    `json:"version"`
	Motd    string `json:"motd,omitempty"`
}

// LOGIN
type LoginReq struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type LoginResp struct {
	Token    string `json:"token"`
	Role     string `json:"role"`
	UserID   int64  `json:"user_id"`
	ExpireAt int64  `json:"expire_at"` // unix seconds
}

// REGISTER_AGENT
type RegisterAgentReq struct {
	AgentToken string `json:"agent_token"`
	AgentID    string `json:"agent_id"`
	Hostname   string `json:"hostname"`
	OS         string `json:"os"`
}

type RegisterAgentResp struct {
	Accepted bool `json:"accepted"`
}

// SUBMIT_METRICS — то, что раньше было полем Metrics.
type SubmitMetricsReq struct {
	SeqNum        uint32    `json:"seq_num"`
	AgentSendTime time.Time `json:"agent_send_time"`
	CPUPercent    float64   `json:"cpu_percent"`
	RAMUsedMB     float64   `json:"ram_used_mb"`
	RAMTotalMB    float64   `json:"ram_total_mb"`
	DiskUsedGB    float64   `json:"disk_used_gb"`
	DiskTotalGB   float64   `json:"disk_total_gb"`
	NTPSynced     bool      `json:"ntp_synced"`
	NTPOffsetUS   int64     `json:"ntp_offset_us"`
}

// LIST_AGENTS
type AgentSummary struct {
	AgentID     string    `json:"agent_id"`
	Hostname    string    `json:"hostname"`
	OS          string    `json:"os"`
	Status      string    `json:"status"` // OK / WARNING / DOWN / OFFLINE
	LastSeen    time.Time `json:"last_seen"`
	CPUPercent  float64   `json:"cpu_percent"`
	RAMUsedMB   float64   `json:"ram_used_mb"`
	RAMTotalMB  float64   `json:"ram_total_mb"`
	OneWayUS    int64     `json:"one_way_us"`
	LastRTTUS   int64     `json:"last_rtt_us"`
	LostPackets uint64    `json:"lost_packets"`
	NTPSynced   bool      `json:"ntp_synced"`
}

type ListAgentsResp struct {
	Agents []AgentSummary `json:"agents"`
}

// GET_AGENT_INFO
type GetAgentInfoReq struct {
	AgentID string `json:"agent_id"`
}

type GetAgentInfoResp struct {
	Agent AgentSummary `json:"agent"`
}

// GET_HISTORY
type GetHistoryReq struct {
	AgentID string    `json:"agent_id"`
	From    time.Time `json:"from"`
	To      time.Time `json:"to"`
	MaxRows int       `json:"max_rows"` // 0 == default 500
}

type HistoryRow struct {
	Ts         time.Time `json:"ts"`
	CPUPercent float64   `json:"cpu_percent"`
	RAMUsedMB  float64   `json:"ram_used_mb"`
	DiskUsedGB float64   `json:"disk_used_gb"`
	OneWayUS   int64     `json:"one_way_us"`
}

type GetHistoryResp struct {
	Rows []HistoryRow `json:"rows"`
}

// GET_NTP_STATUS
type NTPRow struct {
	AgentID   string `json:"agent_id"`
	Synced    bool   `json:"synced"`
	OffsetUS  int64  `json:"offset_us"`
	UpdatedAt int64  `json:"updated_at"`
}

type GetNTPStatusResp struct {
	Rows []NTPRow `json:"rows"`
}

// LIST_USERS (admin)
type UserRow struct {
	ID       int64  `json:"id"`
	Username string `json:"username"`
	Role     string `json:"role"`
	Created  int64  `json:"created"`
}

type ListUsersResp struct {
	Users []UserRow `json:"users"`
}

// PING_AGENT
type PingAgentReq struct {
	AgentID string `json:"agent_id"`
}

type PingAgentResp struct {
	RTTUS int64 `json:"rtt_us"`
}

// REQUEST_REPORT_NOW
type RequestReportNowReq struct {
	AgentID string `json:"agent_id"`
}

type RequestReportNowResp struct {
	Accepted bool `json:"accepted"`
}

// FETCH_DIAGNOSTIC — после этого ответа сразу идёт BIN-кадр того же id.
type FetchDiagnosticReq struct {
	AgentID string `json:"agent_id"`
}

type FetchDiagnosticResp struct {
	Filename  string `json:"filename"`
	SizeBytes int64  `json:"size_bytes"`
	// Сами байты приходят следующим кадром типа BIN, с тем же id.
}

// Внутри обмена сервер↔агент: команда PING_FROM_SERVER
type ServerPingReq struct {
	T1NS int64 `json:"t1_ns"`
}

// Ответ агента
type AgentPongReq struct {
	T1NS int64 `json:"t1_ns"`
	T2NS int64 `json:"t2_ns"`
	T3NS int64 `json:"t3_ns"`
}

// Серверная нотификация клиентам.
type AgentStatusChangedNotif struct {
	AgentID string `json:"agent_id"`
	Status  string `json:"status"`
}

// Константы таймаутов и порогов.
const (
	DefaultPort         = 5050
	AgentReportInterval = 5 * time.Second
	AgentNTPInterval    = 60 * time.Second
	ServerWarnTimeout   = 15 * time.Second
	ServerDownTimeout   = 30 * time.Second
	NTPSyncThresholdMs  = 100
	SessionTTL          = 24 * time.Hour
)

// Статусы агента.
const (
	StatusOK      = "OK"
	StatusWarning = "WARNING"
	StatusDown    = "DOWN"
	StatusOffline = "OFFLINE"
)
