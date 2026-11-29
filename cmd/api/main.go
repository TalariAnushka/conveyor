// Command api runs a stateless Conveyor API node.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/TalariAnushka/conveyor/internal/api"
	"github.com/TalariAnushka/conveyor/internal/config"
)

func main() {
	config.Logger()
	b := config.Broker()
	host, _ := os.Hostname()
	srv := &http.Server{
		Addr: config.Str("ADDR", ":8080"),
		Handler: api.NewWithOptions(b, config.Str("NODE_ID", host), api.Options{
			AdminToken:   os.Getenv("ADMIN_TOKEN"),
			PublicTypes:  config.List("PUBLIC_TYPES", []string{"echo", "sleep", "flaky"}),
			PublicQueues: config.List("PUBLIC_QUEUES", []string{"default", "demo"}),
		}).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		slog.Info("api listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("listen", "err", err)
			os.Exit(1)
		}
	}()
	<-ctx.Done()
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(sctx)
	slog.Info("api stopped")
}
