// Package worker runs jobs: a pool of goroutines that lease jobs from the
// broker, heartbeat while running them, and ack or nack the result. Every
// worker also campaigns for reaper leadership; only the leader reclaims
// expired leases.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TalariAnushka/conveyor/internal/broker"
	"github.com/TalariAnushka/conveyor/internal/leader"
	"github.com/TalariAnushka/conveyor/internal/metrics"
)

// HandlerFunc runs one job attempt. Returning an error triggers a retry.
type HandlerFunc func(ctx context.Context, j *broker.Job) (json.RawMessage, error)

// Registry maps job type -> handler.
type Registry map[string]HandlerFunc

// Config tunes a worker. Zero values get defaults.
type Config struct {
	ID              string
	Queues          []string      // polled round-robin, default ["default"]
	Concurrency     int           // goroutines, default 8
	PollMin         time.Duration // idle poll interval after a miss, default 50ms
	PollMax         time.Duration // idle poll interval cap, default 1s
	JobTimeout      time.Duration // per-attempt deadline, default 5m
	ShutdownTimeout time.Duration // grace period for running jobs, default 30s
	ReapInterval    time.Duration // default 1s
	LeaderTTL       time.Duration // default 10s
	DisableReaper   bool
}

// Worker is one worker process.
type Worker struct {
	b    *broker.Broker
	cfg  Config
	reg  Registry
	busy atomic.Int64
	el   *leader.Elector
}

// New creates a worker.
func New(b *broker.Broker, reg Registry, cfg Config) *Worker {
	if cfg.ID == "" {
		cfg.ID = "worker-" + broker.NewID()[12:20]
	}
	if len(cfg.Queues) == 0 {
		cfg.Queues = []string{"default"}
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 8
	}
	if cfg.PollMin <= 0 {
		cfg.PollMin = 50 * time.Millisecond
	}
	if cfg.PollMax <= 0 {
		cfg.PollMax = time.Second
	}
	if cfg.JobTimeout <= 0 {
		cfg.JobTimeout = 5 * time.Minute
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 30 * time.Second
	}
	if cfg.ReapInterval <= 0 {
		cfg.ReapInterval = time.Second
	}
	if cfg.LeaderTTL <= 0 {
		cfg.LeaderTTL = 10 * time.Second
	}
	w := &Worker{b: b, cfg: cfg, reg: reg}
	w.el = leader.New(b.Redis(), b.Prefix()+":leader:reaper", cfg.ID, cfg.LeaderTTL, func(v bool) {
		if v {
			metrics.IsLeader.Set(1)
		} else {
			metrics.IsLeader.Set(0)
		}
	})
	return w
}

// ID returns the worker id.
func (w *Worker) ID() string { return w.cfg.ID }

// IsLeader reports whether this worker is the reaper leader.
func (w *Worker) IsLeader() bool { return w.el.IsLeader() }

// Run processes jobs until ctx is cancelled, then drains gracefully:
// no new jobs are taken, running jobs get ShutdownTimeout to finish.
func (w *Worker) Run(ctx context.Context) {
	slog.Info("worker starting", "id", w.cfg.ID, "queues", w.cfg.Queues, "concurrency", w.cfg.Concurrency)
	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()

	var wg sync.WaitGroup
	for i := 0; i < w.cfg.Concurrency; i++ {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			w.loop(ctx, workCtx, slot)
		}(i)
	}
	if !w.cfg.DisableReaper {
		wg.Add(2)
		go func() { defer wg.Done(); w.el.Run(ctx) }()
		go func() { defer wg.Done(); w.reapLoop(ctx) }()
	}

	<-ctx.Done()
	slog.Info("worker draining", "id", w.cfg.ID, "running", w.busy.Load())
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(w.cfg.ShutdownTimeout):
		slog.Warn("shutdown timeout: cancelling running jobs; the reaper will retry them")
		cancelWork()
		<-done
	}
	slog.Info("worker stopped", "id", w.cfg.ID)
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

func (w *Worker) loop(ctx, workCtx context.Context, slot int) {
	idle := w.cfg.PollMin
	qi := slot // spread slots across queues
	n := len(w.cfg.Queues)
	for ctx.Err() == nil {
		var job *broker.Job
		var err error
		for k := 0; k < n && job == nil && err == nil; k++ {
			// Use a context that is not cancelled by shutdown: if the script ran,
			// we own the lease and must see the reply.
			dctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			job, err = w.b.Dequeue(dctx, w.cfg.Queues[(qi+k)%n], w.cfg.ID)
			cancel()
		}
		qi++
		if err != nil {
			slog.Error("dequeue failed", "err", err)
			sleepCtx(ctx, w.cfg.PollMax)
			continue
		}
		if job == nil {
			sleepCtx(ctx, idle)
			idle = min(idle*2, w.cfg.PollMax)
			continue
		}
		idle = w.cfg.PollMin
		w.process(workCtx, job)
	}
}

func (w *Worker) call(ctx context.Context, h HandlerFunc, j *broker.Job) (res json.RawMessage, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panic: %v", r)
			slog.Error("handler panic", "job", j.ID, "panic", r, "stack", string(debug.Stack()))
		}
	}()
	if h == nil {
		return nil, fmt.Errorf("no handler registered for type %q", j.Type)
	}
	return h(ctx, j)
}

func (w *Worker) process(workCtx context.Context, j *broker.Job) {
	w.busy.Add(1)
	metrics.InFlight.Set(float64(w.busy.Load()))
	defer func() {
		w.busy.Add(-1)
		metrics.InFlight.Set(float64(w.busy.Load()))
	}()

	jctx, cancel := context.WithTimeout(workCtx, w.cfg.JobTimeout)
	defer cancel()

	// Heartbeat: extend the lease every VT/3 while the handler runs.
	var lost atomic.Bool
	hbDone := make(chan struct{})
	go func() {
		t := time.NewTicker(w.b.VisibilityTimeout() / 3)
		defer t.Stop()
		for {
			select {
			case <-hbDone:
				return
			case <-t.C:
				hctx, hcancel := context.WithTimeout(context.Background(), 2*time.Second)
				err := w.b.Heartbeat(hctx, j)
				hcancel()
				if errors.Is(err, broker.ErrLeaseLost) {
					lost.Store(true)
					cancel() // stop work someone else now owns
					return
				}
				if err != nil {
					slog.Warn("heartbeat failed", "job", j.ID, "err", err)
				}
			}
		}
	}()

	start := time.Now()
	res, herr := w.call(jctx, w.reg[j.Type], j)
	close(hbDone)
	metrics.JobDuration.Observe(time.Since(start).Seconds(), j.Queue, j.Type)

	log := slog.With("job", j.ID, "type", j.Type, "queue", j.Queue, "attempt", j.Attempts, "token", j.LeaseToken)
	rctx, rcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer rcancel()

	if lost.Load() {
		metrics.LeaseLost.Inc(j.Queue)
		log.Warn("lease lost during execution; result discarded")
		return
	}
	if herr == nil {
		if err := w.b.Ack(rctx, j, res); err != nil {
			if errors.Is(err, broker.ErrLeaseLost) {
				metrics.LeaseLost.Inc(j.Queue)
			}
			log.Warn("ack failed", "err", err)
			return
		}
		metrics.JobsDone.Inc(j.Queue, j.Type, "succeeded")
		log.Info("job succeeded", "ms", time.Since(start).Milliseconds())
		return
	}
	dead, err := w.b.Nack(rctx, j, herr)
	if err != nil {
		if errors.Is(err, broker.ErrLeaseLost) {
			metrics.LeaseLost.Inc(j.Queue)
		}
		log.Warn("nack failed", "err", err)
		return
	}
	outcome := "retry"
	if dead {
		outcome = "dead"
	}
	metrics.JobsDone.Inc(j.Queue, j.Type, outcome)
	log.Warn("job failed", "err", herr, "outcome", outcome)
}

func (w *Worker) reapLoop(ctx context.Context) {
	t := time.NewTicker(w.cfg.ReapInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if !w.el.IsLeader() {
			continue
		}
		w.ReapOnce(ctx)
	}
}

// ReapOnce reclaims expired leases on every known queue.
func (w *Worker) ReapOnce(ctx context.Context) {
	qs, err := w.b.Queues(ctx)
	if err != nil {
		slog.Error("reaper: list queues", "err", err)
		return
	}
	for _, q := range qs {
		r, d, err := w.b.Reap(ctx, q, 500)
		if err != nil {
			slog.Error("reaper", "queue", q, "err", err)
			continue
		}
		if r+d > 0 {
			metrics.Reclaimed.Add(float64(r), q, "requeued")
			metrics.Reclaimed.Add(float64(d), q, "dead")
			slog.Warn("reaper reclaimed expired leases", "queue", q, "requeued", r, "dead", d)
		}
	}
}
