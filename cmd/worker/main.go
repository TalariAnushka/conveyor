// Command worker runs a Conveyor worker node (job executor + reaper candidate).
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/TalariAnushka/conveyor/internal/config"
	"github.com/TalariAnushka/conveyor/internal/handlers"
	"github.com/TalariAnushka/conveyor/internal/metrics"
	"github.com/TalariAnushka/conveyor/internal/worker"
)

func main() {
	config.Logger()
	b := config.Broker()
	reg := worker.Registry{}
	handlers.Register(reg)

	host, _ := os.Hostname()
	w := worker.New(b, reg, worker.Config{
		ID:              config.Str("WORKER_ID", host),
		Queues:          config.List("QUEUES", []string{"default"}),
		Concurrency:     config.Int("CONCURRENCY", 8),
		JobTimeout:      config.Dur("JOB_TIMEOUT", 5*time.Minute),
		ShutdownTimeout: config.Dur("SHUTDOWN_TIMEOUT", 30*time.Second),
		LeaderTTL:       config.Dur("LEADER_TTL", 10*time.Second),
	})

	// Metrics + health on a side port.
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics.Handler(nil))
	mux.HandleFunc("GET /healthz", func(rw http.ResponseWriter, _ *http.Request) { rw.Write([]byte("ok")) })
	go func() {
		addr := config.Str("METRICS_ADDR", ":9090")
		if err := http.ListenAndServe(addr, mux); err != nil {
			slog.Error("metrics server", "err", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	w.Run(ctx)
}
