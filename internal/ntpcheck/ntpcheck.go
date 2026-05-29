// Package ntpcheck опрашивает публичный NTP-сервер и возвращает
// смещение локальных часов относительно эталона.
//
// Используется только для отчётности — реальная синхронизация
// выполняется средствами ОС (systemd-timesyncd, chrony, w32time).
package ntpcheck

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/beevik/ntp"
)

// Result — последний известный результат проверки NTP.
type Result struct {
	Synced   bool
	OffsetUS int64
	At       time.Time
	LastErr  error
}

// Checker периодически опрашивает NTP-сервер и хранит последний результат.
type Checker struct {
	server    string
	threshold time.Duration // |offset| больше => несинхронизирован
	interval  time.Duration

	mu     sync.RWMutex
	last   Result
	stop   chan struct{}
	closed atomic.Bool
}

// NewChecker создаёт чекер. server — например, "pool.ntp.org".
// threshold — например, 100 * time.Millisecond.
func NewChecker(server string, threshold, interval time.Duration) *Checker {
	return &Checker{
		server:    server,
		threshold: threshold,
		interval:  interval,
		stop:      make(chan struct{}),
	}
}

// Start запускает фоновую проверку. Первая попытка выполняется синхронно
// (чтобы при старте уже было какое-то значение), дальше — по таймеру.
func (c *Checker) Start() {
	c.checkOnce()
	go func() {
		t := time.NewTicker(c.interval)
		defer t.Stop()
		for {
			select {
			case <-c.stop:
				return
			case <-t.C:
				c.checkOnce()
			}
		}
	}()
}

// Stop останавливает фоновую проверку. Безопасен к повторному вызову.
func (c *Checker) Stop() {
	if c.closed.CompareAndSwap(false, true) {
		close(c.stop)
	}
}

// Last возвращает последний результат.
func (c *Checker) Last() Result {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.last
}

func (c *Checker) checkOnce() {
	resp, err := ntp.Query(c.server)
	res := Result{At: time.Now()}
	if err != nil {
		res.LastErr = err
		res.Synced = false
		// OffsetUS оставляем 0 — нет данных
	} else {
		off := resp.ClockOffset
		if off < 0 {
			res.OffsetUS = -(-off).Microseconds()
		} else {
			res.OffsetUS = off.Microseconds()
		}
		res.Synced = absDuration(off) <= c.threshold
	}
	c.mu.Lock()
	c.last = res
	c.mu.Unlock()
}

func absDuration(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
}
