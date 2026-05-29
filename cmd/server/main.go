// cmd/server — точка входа сервера netmon.
//
// Пример запуска:
//
//	./server -addr :5050 \
//	    -dsn 'postgres://netmon:netmon@localhost:5432/netmon?sslmode=disable'
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/KarabaseBarabase/netmon/internal/db"
	"github.com/KarabaseBarabase/netmon/internal/server"
)

func main() {
	var (
		addr  = flag.String("addr", ":5050", "адрес для прослушивания")
		dsn   = flag.String("dsn", "postgres://netmon:netmon@localhost:5432/netmon?sslmode=disable", "PostgreSQL DSN")
		noCLI = flag.Bool("no-cli", false, "не запускать админ-CLI")
	)
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(),
		os.Interrupt, syscall.SIGTERM)
	defer cancel()

	store, err := db.Open(ctx, *dsn)
	if err != nil {
		fmt.Fprintln(os.Stderr, "не удалось подключиться к БД:", err)
		os.Exit(1)
	}
	defer store.Close()
	if err := store.Migrate(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "ошибка миграции:", err)
		os.Exit(1)
	}

	logger := server.NewColorLogger()
	srv := server.New(server.Config{Addr: *addr, Store: store, Logger: logger})
	if err := srv.Start(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	if *noCLI {
		<-ctx.Done()
	} else {
		done := make(chan struct{})
		go func() {
			srv.RunCLI(ctx, os.Stdin)
			close(done)
		}()
		select {
		case <-ctx.Done():
		case <-done:
		}
	}
	srv.Shutdown()
}
