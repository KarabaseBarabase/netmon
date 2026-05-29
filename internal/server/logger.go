package server

import (
	"fmt"
	"sync"

	"github.com/fatih/color"
)

// ColorLogger — реализация Logger, выводящая в stdout с цветом.
type ColorLogger struct {
	mu   sync.Mutex
	info *color.Color
	warn *color.Color
	errC *color.Color
	ok   *color.Color
}

// NewColorLogger создаёт стандартный логгер для сервера.
func NewColorLogger() *ColorLogger {
	return &ColorLogger{
		info: color.New(color.FgCyan),
		warn: color.New(color.FgYellow),
		errC: color.New(color.FgRed),
		ok:   color.New(color.FgGreen),
	}
}

func (l *ColorLogger) line(c *color.Color, prefix, s string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if c == nil {
		fmt.Println(prefix + s)
		return
	}
	_, _ = c.Println(prefix + s)
}

func (l *ColorLogger) Infof(f string, a ...any)  { l.line(l.info, "[i] ", fmt.Sprintf(f, a...)) }
func (l *ColorLogger) Warnf(f string, a ...any)  { l.line(l.warn, "[!] ", fmt.Sprintf(f, a...)) }
func (l *ColorLogger) Errorf(f string, a ...any) { l.line(l.errC, "[x] ", fmt.Sprintf(f, a...)) }
func (l *ColorLogger) Okf(f string, a ...any)    { l.line(l.ok, "[+] ", fmt.Sprintf(f, a...)) }
