package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	_ "github.com/lib/pq" // драйвер PostgreSQL
)

// Store — обёртка над *sql.DB с методами для всех нужных запросов.
type Store struct {
	db *sql.DB
}

// ErrNotFound — типичная ошибка «запись отсутствует».
var ErrNotFound = errors.New("not found")

// Open подключается к PostgreSQL по DSN вида
//
//	"postgres://user:pass@host:5432/dbname?sslmode=disable"
//
// и проверяет связь Ping'ом.
func Open(ctx context.Context, dsn string) (*Store, error) {
	d, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("sql.Open: %w", err)
	}
	d.SetMaxOpenConns(20)
	d.SetMaxIdleConns(5)
	d.SetConnMaxLifetime(30 * time.Minute)

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := d.PingContext(pingCtx); err != nil {
		_ = d.Close()
		return nil, fmt.Errorf("ping: %w", err)
	}
	return &Store{db: d}, nil
}

// Close закрывает соединения с БД.
func (s *Store) Close() error { return s.db.Close() }

// Migrate создаёт нужные таблицы, если их ещё нет.
// Идемпотентна: вызвать можно при каждом запуске сервера.
func (s *Store) Migrate(ctx context.Context) error {
	const schema = `
CREATE TABLE IF NOT EXISTS users (
    id          BIGSERIAL PRIMARY KEY,
    username    TEXT NOT NULL UNIQUE,
    pass_hash   TEXT NOT NULL,
    role        TEXT NOT NULL CHECK (role IN ('admin','operator')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sessions (
    token       TEXT PRIMARY KEY,
    user_id     BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at  TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sessions_user ON sessions(user_id);

CREATE TABLE IF NOT EXISTS agents (
    agent_id    TEXT PRIMARY KEY,
    token       TEXT NOT NULL UNIQUE,
    hostname    TEXT NOT NULL DEFAULT '',
    os          TEXT NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen   TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS metrics (
    id            BIGSERIAL PRIMARY KEY,
    agent_id      TEXT NOT NULL REFERENCES agents(agent_id) ON DELETE CASCADE,
    ts            TIMESTAMPTZ NOT NULL,
    cpu_percent   REAL NOT NULL,
    ram_used_mb   REAL NOT NULL,
    ram_total_mb  REAL NOT NULL,
    disk_used_gb  REAL NOT NULL,
    disk_total_gb REAL NOT NULL,
    one_way_us    BIGINT NOT NULL,
    ntp_synced    BOOL NOT NULL,
    ntp_offset_us BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_metrics_agent_ts ON metrics(agent_id, ts DESC);
`
	if _, err := s.db.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	return nil
}

// USERS

// User — модель пользователя.
type User struct {
	ID       int64
	Username string
	PassHash string
	Role     string
	Created  time.Time
}

// CreateUser добавляет пользователя.
// Используется CLI-командой сервера `useradd`.
func (s *Store) CreateUser(ctx context.Context, username, passHash, role string) (int64, error) {
	var id int64
	err := s.db.QueryRowContext(ctx,
		`INSERT INTO users(username, pass_hash, role) VALUES($1,$2,$3) RETURNING id`,
		username, passHash, role,
	).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("insert user: %w", err)
	}
	return id, nil
}

// GetUserByName возвращает пользователя по имени.
func (s *Store) GetUserByName(ctx context.Context, username string) (*User, error) {
	u := &User{}
	err := s.db.QueryRowContext(ctx,
		`SELECT id, username, pass_hash, role, created_at FROM users WHERE username=$1`,
		username,
	).Scan(&u.ID, &u.Username, &u.PassHash, &u.Role, &u.Created)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return u, nil
}

// ListUsers — для админа.
func (s *Store) ListUsers(ctx context.Context) ([]User, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, username, role, created_at FROM users ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []User
	for rows.Next() {
		u := User{}
		if err := rows.Scan(&u.ID, &u.Username, &u.Role, &u.Created); err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}

// SESSIONS

// CreateSession сохраняет токен с TTL и возвращает его и время истечения.
func (s *Store) CreateSession(ctx context.Context, userID int64, token string, ttl time.Duration) (time.Time, error) {
	expires := time.Now().Add(ttl)
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO sessions(token, user_id, expires_at) VALUES($1,$2,$3)`,
		token, userID, expires)
	if err != nil {
		return time.Time{}, fmt.Errorf("insert session: %w", err)
	}
	return expires, nil
}

// Session — то, что лежит в БД + связанный пользователь.
type Session struct {
	Token     string
	UserID    int64
	Username  string
	Role      string
	ExpiresAt time.Time
}

// LookupSession ищет действующий токен. Истёкшие токены не возвращаются.
func (s *Store) LookupSession(ctx context.Context, token string) (*Session, error) {
	sess := &Session{Token: token}
	err := s.db.QueryRowContext(ctx, `
SELECT s.user_id, u.username, u.role, s.expires_at
FROM sessions s JOIN users u ON u.id = s.user_id
WHERE s.token = $1 AND s.expires_at > now()`, token).
		Scan(&sess.UserID, &sess.Username, &sess.Role, &sess.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return sess, nil
}

// DeleteSession инвалидирует токен (logout).
func (s *Store) DeleteSession(ctx context.Context, token string) error {
	_, err := s.db.ExecContext(ctx,
		`DELETE FROM sessions WHERE token=$1`, token)
	return err
}

// PurgeExpiredSessions удаляет истёкшие токены. Вызывается планировщиком.
func (s *Store) PurgeExpiredSessions(ctx context.Context) (int64, error) {
	res, err := s.db.ExecContext(ctx,
		`DELETE FROM sessions WHERE expires_at <= now()`)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// AGENTS

// AgentRow — запись об агенте.
type AgentRow struct {
	AgentID  string
	Token    string
	Hostname string
	OS       string
	Created  time.Time
	LastSeen sql.NullTime
}

// RegisterAgentEntry создаёт запись агента (если ещё нет).
// Используется CLI-командой `agentadd`.
func (s *Store) RegisterAgentEntry(ctx context.Context, agentID, token string) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO agents(agent_id, token) VALUES($1,$2)
		 ON CONFLICT (agent_id) DO NOTHING`,
		agentID, token)
	return err
}

// GetAgentByToken находит агента по его токену.
func (s *Store) GetAgentByToken(ctx context.Context, token string) (*AgentRow, error) {
	r := &AgentRow{}
	err := s.db.QueryRowContext(ctx,
		`SELECT agent_id, token, hostname, os, created_at, last_seen
		 FROM agents WHERE token=$1`, token,
	).Scan(&r.AgentID, &r.Token, &r.Hostname, &r.OS, &r.Created, &r.LastSeen)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return r, err
}

// UpdateAgentMeta обновляет hostname/os при REGISTER_AGENT.
func (s *Store) UpdateAgentMeta(ctx context.Context, agentID, hostname, osStr string) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE agents SET hostname=$1, os=$2, last_seen=now() WHERE agent_id=$3`,
		hostname, osStr, agentID)
	return err
}

// ListAgents возвращает всех зарегистрированных агентов.
func (s *Store) ListAgents(ctx context.Context) ([]AgentRow, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT agent_id, token, hostname, os, created_at, last_seen
		 FROM agents ORDER BY agent_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AgentRow
	for rows.Next() {
		r := AgentRow{}
		if err := rows.Scan(&r.AgentID, &r.Token, &r.Hostname, &r.OS, &r.Created, &r.LastSeen); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// METRICS

// MetricsRow — для INSERT.
type MetricsRow struct {
	AgentID     string
	Ts          time.Time
	CPUPercent  float64
	RAMUsedMB   float64
	RAMTotalMB  float64
	DiskUsedGB  float64
	DiskTotalGB float64
	OneWayUS    int64
	NTPSynced   bool
	NTPOffsetUS int64
}

// InsertMetrics добавляет одну запись.
// Сервер обновляет одновременно last_seen у агента.
func (s *Store) InsertMetrics(ctx context.Context, m MetricsRow) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO metrics(agent_id, ts, cpu_percent, ram_used_mb, ram_total_mb,
		 disk_used_gb, disk_total_gb, one_way_us, ntp_synced, ntp_offset_us)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
		m.AgentID, m.Ts, m.CPUPercent, m.RAMUsedMB, m.RAMTotalMB,
		m.DiskUsedGB, m.DiskTotalGB, m.OneWayUS, m.NTPSynced, m.NTPOffsetUS); err != nil {
		return fmt.Errorf("insert metrics: %w", err)
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE agents SET last_seen=$1 WHERE agent_id=$2`,
		m.Ts, m.AgentID); err != nil {
		return fmt.Errorf("update last_seen: %w", err)
	}
	return tx.Commit()
}

// HistoryRowDB — для GET_HISTORY.
type HistoryRowDB struct {
	Ts         time.Time
	CPUPercent float64
	RAMUsedMB  float64
	DiskUsedGB float64
	OneWayUS   int64
}

// GetHistory возвращает метрики агента за период, не более maxRows записей.
func (s *Store) GetHistory(ctx context.Context, agentID string, from, to time.Time, maxRows int) ([]HistoryRowDB, error) {
	if maxRows <= 0 || maxRows > 10000 {
		maxRows = 500
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT ts, cpu_percent, ram_used_mb, disk_used_gb, one_way_us
FROM metrics
WHERE agent_id = $1 AND ts BETWEEN $2 AND $3
ORDER BY ts DESC
LIMIT $4`, agentID, from, to, maxRows)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []HistoryRowDB
	for rows.Next() {
		r := HistoryRowDB{}
		if err := rows.Scan(&r.Ts, &r.CPUPercent, &r.RAMUsedMB, &r.DiskUsedGB, &r.OneWayUS); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// DeleteUser удаляет пользователя по имени.
// Возвращает ErrNotFound, если такого пользователя нет.
func (s *Store) DeleteUser(ctx context.Context, username string) error {
	res, err := s.db.ExecContext(ctx,
		`DELETE FROM users WHERE username=$1`, username)
	if err != nil {
		return fmt.Errorf("delete user: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// GetAgentToken возвращает токен агента по его ID.
func (s *Store) GetAgentToken(ctx context.Context, agentID string) (string, error) {
	var tok string
	err := s.db.QueryRowContext(ctx,
		`SELECT token FROM agents WHERE agent_id=$1`, agentID,
	).Scan(&tok)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	return tok, err
}
