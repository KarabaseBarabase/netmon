// cmd/agent — точка входа агента netmon.
//
// Пример:
//
//	./agent -server 127.0.0.1:5050 -id web-01 -token <agent_token>
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/KarabaseBarabase/netmon/internal/agent"
)

func main() {
	var (
		serverAddr = flag.String("server", "127.0.0.1:5050", "адрес сервера")
		agentID    = flag.String("id", "", "идентификатор агента (по умолчанию hostname)")
		token      = flag.String("token", "", "токен агента, выданный сервером (agentadd)")
		interval   = flag.Duration("interval", 5*time.Second, "интервал отправки метрик")
		ntpServer  = flag.String("ntp", "pool.ntp.org", "NTP-сервер для проверки")
	)
	flag.Parse()
	if *token == "" {
		fmt.Fprintln(os.Stderr, "-token обязателен; получите его на сервере командой agentadd")
		os.Exit(2)
	}

	a := agent.New(agent.Config{
		ServerAddr:     *serverAddr,
		AgentID:        *agentID,
		AgentToken:     *token,
		ReportInterval: *interval,
		NTPServer:      *ntpServer,
	})

	ctx, cancel := signal.NotifyContext(context.Background(),
		os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if err := a.Run(ctx); err != nil && err != context.Canceled {
		fmt.Fprintln(os.Stderr, "agent stopped:", err)
		os.Exit(1)
	}
	fmt.Println("agent stopped")
}
