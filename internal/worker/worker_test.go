package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/TalariAnushka/conveyor/internal/broker"
	"github.com/TalariAnushka/conveyor/internal/testutil"
	"github.com/TalariAnushka/conveyor/internal/worker"
)

func waitFor(t *testing.T, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}

func allSucceeded(b *broker.Broker, ids []string) func() bool {
	return func() bool {
		for _, id := range ids {
			j, err := b.Get(context.Background(), id)
			if err != nil || j.Status != broker.StatusSucceeded {
				return false
			}
		}
		return true
	}
}

func TestWorkersProcessEveryJob(t *testing.T) {
	b := testutil.Broker(t, broker.Options{VisibilityTimeout: 2 * time.Second})
	ctx := context.Background()
	var runs atomic.Int64
	reg := worker.Registry{"echo": func(ctx context.Context, j *broker.Job) (json.RawMessage, error) {
		runs.Add(1)
		return j.Payload, nil
	}}
	var ids []string
	for i := 0; i < 200; i++ {
		j, _, err := b.Enqueue(ctx, broker.EnqueueRequest{Type: "echo"})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, j.ID)
	}
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for i := 0; i < 3; i++ { // three worker "nodes"
		go worker.New(b, reg, worker.Config{Concurrency: 4, PollMax: 50 * time.Millisecond}).Run(rctx)
	}
	waitFor(t, 10*time.Second, allSucceeded(b, ids))
	if runs.Load() != 200 {
		t.Fatalf("handler ran %d times for 200 jobs", runs.Load())
	}
}

func TestRetryUntilSuccess(t *testing.T) {
	b := testutil.Broker(t, broker.Options{VisibilityTimeout: 2 * time.Second, BackoffBase: 10 * time.Millisecond})
	ctx := context.Background()
	var calls atomic.Int64
	reg := worker.Registry{"flaky": func(ctx context.Context, j *broker.Job) (json.RawMessage, error) {
		if calls.Add(1) < 3 {
			return nil, errors.New("transient")
		}
		return json.RawMessage(`"ok"`), nil
	}}
	j, _, _ := b.Enqueue(ctx, broker.EnqueueRequest{Type: "flaky", MaxAttempts: 5})
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go worker.New(b, reg, worker.Config{Concurrency: 1, PollMax: 20 * time.Millisecond}).Run(rctx)
	waitFor(t, 5*time.Second, allSucceeded(b, []string{j.ID}))
	got, _ := b.Get(ctx, j.ID)
	if got.Attempts != 3 {
		t.Fatalf("attempts = %d, want 3", got.Attempts)
	}
}

func TestPanicAndUnknownTypeGoToDLQ(t *testing.T) {
	b := testutil.Broker(t, broker.Options{VisibilityTimeout: 2 * time.Second, BackoffBase: 5 * time.Millisecond})
	ctx := context.Background()
	reg := worker.Registry{"panics": func(ctx context.Context, j *broker.Job) (json.RawMessage, error) {
		panic("bug in handler")
	}}
	b.Enqueue(ctx, broker.EnqueueRequest{Type: "panics", MaxAttempts: 2})
	b.Enqueue(ctx, broker.EnqueueRequest{Type: "nope", MaxAttempts: 1})
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go worker.New(b, reg, worker.Config{Concurrency: 2, PollMax: 20 * time.Millisecond}).Run(rctx)
	waitFor(t, 5*time.Second, func() bool {
		dl, _ := b.Dead(ctx, "default", 10)
		return len(dl) == 2
	})
}

// A worker leases a job and dies without acking. Another worker's reaper
// must notice the expired lease and the job must still complete.
func TestCrashedWorkerJobIsRecovered(t *testing.T) {
	b := testutil.Broker(t, broker.Options{VisibilityTimeout: 300 * time.Millisecond})
	ctx := context.Background()
	j, _, _ := b.Enqueue(ctx, broker.EnqueueRequest{Type: "echo"})
	if ghost, _ := b.Dequeue(ctx, "default", "crashed"); ghost == nil {
		t.Fatal("ghost could not lease")
	} // ...and never heartbeats or acks.

	reg := worker.Registry{"echo": func(ctx context.Context, j *broker.Job) (json.RawMessage, error) { return nil, nil }}
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go worker.New(b, reg, worker.Config{
		Concurrency: 1, PollMax: 20 * time.Millisecond,
		ReapInterval: 50 * time.Millisecond, LeaderTTL: time.Second,
	}).Run(rctx)
	waitFor(t, 5*time.Second, allSucceeded(b, []string{j.ID}))
	got, _ := b.Get(ctx, j.ID)
	if got.Attempts != 2 {
		t.Fatalf("attempts = %d, want 2 (crash + recovery)", got.Attempts)
	}
}

// A slow job outlives several visibility timeouts but is never reclaimed,
// because its worker heartbeats.
func TestHeartbeatProtectsLongJobs(t *testing.T) {
	b := testutil.Broker(t, broker.Options{VisibilityTimeout: 150 * time.Millisecond})
	ctx := context.Background()
	var runs atomic.Int64
	reg := worker.Registry{"slow": func(ctx context.Context, j *broker.Job) (json.RawMessage, error) {
		runs.Add(1)
		time.Sleep(700 * time.Millisecond) // ~5 visibility timeouts
		return nil, nil
	}}
	j, _, _ := b.Enqueue(ctx, broker.EnqueueRequest{Type: "slow"})
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for i := 0; i < 2; i++ {
		go worker.New(b, reg, worker.Config{
			Concurrency: 2, PollMax: 20 * time.Millisecond,
			ReapInterval: 20 * time.Millisecond, LeaderTTL: time.Second,
		}).Run(rctx)
	}
	waitFor(t, 5*time.Second, allSucceeded(b, []string{j.ID}))
	if runs.Load() != 1 {
		t.Fatalf("slow job ran %d times; heartbeat should have prevented redelivery", runs.Load())
	}
}

func TestGracefulShutdownFinishesRunningJob(t *testing.T) {
	b := testutil.Broker(t, broker.Options{VisibilityTimeout: 5 * time.Second})
	ctx := context.Background()
	started := make(chan struct{})
	reg := worker.Registry{"slow": func(ctx context.Context, j *broker.Job) (json.RawMessage, error) {
		close(started)
		time.Sleep(300 * time.Millisecond)
		return nil, nil
	}}
	j, _, _ := b.Enqueue(ctx, broker.EnqueueRequest{Type: "slow"})
	rctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		worker.New(b, reg, worker.Config{Concurrency: 1, PollMax: 20 * time.Millisecond, DisableReaper: true}).Run(rctx)
		close(done)
	}()
	<-started
	cancel() // SIGTERM while the job is running
	<-done
	got, _ := b.Get(ctx, j.ID)
	if got.Status != broker.StatusSucceeded {
		t.Fatalf("job status after drain = %s", got.Status)
	}
}
