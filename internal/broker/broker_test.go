package broker_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/TalariAnushka/conveyor/internal/broker"
	"github.com/TalariAnushka/conveyor/internal/testutil"
)

var ctx = context.Background()

func setup(t *testing.T) (*broker.Broker, *testutil.Clock) {
	clk := testutil.NewClock()
	b := testutil.Broker(t, broker.Options{
		VisibilityTimeout: 10 * time.Second,
		BackoffBase:       time.Second,
		BackoffMax:        time.Minute,
		Now:               clk.Now,
	})
	return b, clk
}

func enqueue(t *testing.T, b *broker.Broker, req broker.EnqueueRequest) *broker.Job {
	t.Helper()
	j, created, err := b.Enqueue(ctx, req)
	if err != nil || !created {
		t.Fatalf("enqueue: created=%v err=%v", created, err)
	}
	return j
}

func mustDequeue(t *testing.T, b *broker.Broker, q, w string) *broker.Job {
	t.Helper()
	j, err := b.Dequeue(ctx, q, w)
	if err != nil || j == nil {
		t.Fatalf("dequeue: job=%v err=%v", j, err)
	}
	return j
}

func TestEnqueueDequeueAck(t *testing.T) {
	b, _ := setup(t)
	j := enqueue(t, b, broker.EnqueueRequest{Type: "echo", Payload: json.RawMessage(`{"a":1}`)})
	if j.Status != broker.StatusQueued || j.Queue != "default" || j.MaxAttempts != 3 {
		t.Fatalf("unexpected job %+v", j)
	}
	got := mustDequeue(t, b, "default", "w1")
	if got.ID != j.ID || got.Status != broker.StatusRunning || got.Attempts != 1 || got.LeaseToken == 0 {
		t.Fatalf("unexpected leased job %+v", got)
	}
	if again, _ := b.Dequeue(ctx, "default", "w2"); again != nil {
		t.Fatal("leased job was handed out twice")
	}
	if err := b.Ack(ctx, got, json.RawMessage(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	done, _ := b.Get(ctx, j.ID)
	if done.Status != broker.StatusSucceeded || string(done.Result) != `{"ok":true}` {
		t.Fatalf("unexpected final job %+v", done)
	}
	st, _ := b.Stats(ctx)
	if len(st) != 1 || st[0].Ready+st[0].Inflight+st[0].Dead != 0 {
		t.Fatalf("queue should be empty: %+v", st)
	}
}

func TestIdempotentEnqueue(t *testing.T) {
	b, _ := setup(t)
	req := broker.EnqueueRequest{Type: "echo", IdempotencyKey: "order-42"}
	j1, c1, err := b.Enqueue(ctx, req)
	if err != nil || !c1 {
		t.Fatal(err)
	}
	j2, c2, err := b.Enqueue(ctx, req)
	if err != nil || c2 || j2.ID != j1.ID {
		t.Fatalf("expected replay of %s, got created=%v id=%s err=%v", j1.ID, c2, j2.ID, err)
	}
	st, _ := b.Stats(ctx)
	if st[0].Ready != 1 {
		t.Fatalf("expected exactly one job, got %+v", st)
	}
}

func TestDelayedJob(t *testing.T) {
	b, clk := setup(t)
	enqueue(t, b, broker.EnqueueRequest{Type: "echo", DelaySeconds: 60})
	if j, _ := b.Dequeue(ctx, "default", "w"); j != nil {
		t.Fatal("delayed job ran early")
	}
	clk.Advance(61 * time.Second)
	mustDequeue(t, b, "default", "w")
}

func TestFIFOOrder(t *testing.T) {
	b, clk := setup(t)
	var ids []string
	for i := 0; i < 5; i++ {
		ids = append(ids, enqueue(t, b, broker.EnqueueRequest{Type: "echo"}).ID)
		clk.Advance(time.Millisecond)
	}
	for _, want := range ids {
		if got := mustDequeue(t, b, "default", "w"); got.ID != want {
			t.Fatalf("got %s want %s", got.ID, want)
		}
	}
}

func TestConcurrentDequeueNoDuplicates(t *testing.T) {
	b, _ := setup(t)
	const n = 300
	for i := 0; i < n; i++ {
		enqueue(t, b, broker.EnqueueRequest{Type: "echo"})
	}
	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	for w := 0; w < 25; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				j, err := b.Dequeue(ctx, "default", "w")
				if err != nil {
					t.Error(err)
					return
				}
				if j == nil {
					return
				}
				mu.Lock()
				seen[j.ID]++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(seen) != n {
		t.Fatalf("leased %d distinct jobs, want %d", len(seen), n)
	}
	for id, c := range seen {
		if c != 1 {
			t.Fatalf("job %s leased %d times", id, c)
		}
	}
}

func TestNackRetriesWithBackoffThenDeadLetters(t *testing.T) {
	b, clk := setup(t)
	j := enqueue(t, b, broker.EnqueueRequest{Type: "flaky", MaxAttempts: 2})

	a1 := mustDequeue(t, b, "default", "w")
	dead, err := b.Nack(ctx, a1, errors.New("boom 1"))
	if err != nil || dead {
		t.Fatalf("first failure should retry: dead=%v err=%v", dead, err)
	}
	if got, _ := b.Dequeue(ctx, "default", "w"); got != nil {
		t.Fatal("retry ran before its backoff elapsed")
	}
	clk.Advance(2 * time.Second) // > base 1s * 1.2 jitter
	a2 := mustDequeue(t, b, "default", "w")
	if a2.Attempts != 2 || a2.LastError != "boom 1" {
		t.Fatalf("unexpected second attempt %+v", a2)
	}
	dead, err = b.Nack(ctx, a2, errors.New("boom 2"))
	if err != nil || !dead {
		t.Fatalf("second failure should dead-letter: dead=%v err=%v", dead, err)
	}
	dl, _ := b.Dead(ctx, "default", 10)
	if len(dl) != 1 || dl[0].ID != j.ID || dl[0].Status != broker.StatusDead {
		t.Fatalf("unexpected DLQ %+v", dl)
	}

	// Operator retries it from the DLQ with a fresh budget.
	r, err := b.RetryDead(ctx, j.ID)
	if err != nil || r.Status != broker.StatusQueued || r.Attempts != 0 {
		t.Fatalf("retry dead: %+v %v", r, err)
	}
	if _, err := b.RetryDead(ctx, j.ID); !errors.Is(err, broker.ErrNotDead) {
		t.Fatalf("want ErrNotDead, got %v", err)
	}
	mustDequeue(t, b, "default", "w")
}

func TestReaperReclaimsExpiredLease(t *testing.T) {
	b, clk := setup(t)
	j := enqueue(t, b, broker.EnqueueRequest{Type: "echo"})
	mustDequeue(t, b, "default", "crashed-worker")

	if r, d, _ := b.Reap(ctx, "default", 100); r+d != 0 {
		t.Fatal("reaped a live lease")
	}
	clk.Advance(11 * time.Second) // past the 10s visibility timeout
	r, d, err := b.Reap(ctx, "default", 100)
	if err != nil || r != 1 || d != 0 {
		t.Fatalf("reap: r=%d d=%d err=%v", r, d, err)
	}
	got := mustDequeue(t, b, "default", "healthy-worker")
	if got.ID != j.ID || got.Attempts != 2 || got.LastError != "lease expired" {
		t.Fatalf("unexpected reclaimed job %+v", got)
	}
}

func TestFencingTokenRejectsStaleWorker(t *testing.T) {
	b, clk := setup(t)
	enqueue(t, b, broker.EnqueueRequest{Type: "echo"})
	stale := mustDequeue(t, b, "default", "A") // A leases, then stalls (GC pause, partition...)

	clk.Advance(11 * time.Second)
	b.Reap(ctx, "default", 100)
	fresh := mustDequeue(t, b, "default", "B")
	if fresh.LeaseToken <= stale.LeaseToken {
		t.Fatalf("token must increase: %d -> %d", stale.LeaseToken, fresh.LeaseToken)
	}

	// A wakes up and tries to finish. Every write must be rejected.
	if err := b.Heartbeat(ctx, stale); !errors.Is(err, broker.ErrLeaseLost) {
		t.Fatalf("stale heartbeat: %v", err)
	}
	if err := b.Ack(ctx, stale, json.RawMessage(`"stale"`)); !errors.Is(err, broker.ErrLeaseLost) {
		t.Fatalf("stale ack: %v", err)
	}
	if _, err := b.Nack(ctx, stale, errors.New("x")); !errors.Is(err, broker.ErrLeaseLost) {
		t.Fatalf("stale nack: %v", err)
	}
	if err := b.Ack(ctx, fresh, json.RawMessage(`"fresh"`)); err != nil {
		t.Fatal(err)
	}
	final, _ := b.Get(ctx, fresh.ID)
	if string(final.Result) != `"fresh"` {
		t.Fatalf("stale worker overwrote result: %s", final.Result)
	}
}

func TestStaleAckRejectedEvenBeforeRelease(t *testing.T) {
	b, clk := setup(t)
	enqueue(t, b, broker.EnqueueRequest{Type: "echo"})
	stale := mustDequeue(t, b, "default", "A")
	clk.Advance(11 * time.Second)
	b.Reap(ctx, "default", 100) // job is back in the queue, nobody holds it yet
	if err := b.Ack(ctx, stale, nil); !errors.Is(err, broker.ErrLeaseLost) {
		t.Fatalf("want ErrLeaseLost, got %v", err)
	}
}

func TestHeartbeatKeepsLeaseAlive(t *testing.T) {
	b, clk := setup(t)
	enqueue(t, b, broker.EnqueueRequest{Type: "sleep"})
	j := mustDequeue(t, b, "default", "w")
	for i := 0; i < 5; i++ { // 5 x 5s = 25s of work on a 10s lease
		clk.Advance(5 * time.Second)
		if err := b.Heartbeat(ctx, j); err != nil {
			t.Fatal(err)
		}
		if r, d, _ := b.Reap(ctx, "default", 100); r+d != 0 {
			t.Fatal("reaper took a job that was heartbeating")
		}
	}
	if err := b.Ack(ctx, j, nil); err != nil {
		t.Fatal(err)
	}
}

func TestReaperDeadLettersWhenOutOfAttempts(t *testing.T) {
	b, clk := setup(t)
	enqueue(t, b, broker.EnqueueRequest{Type: "echo", MaxAttempts: 1})
	mustDequeue(t, b, "default", "w")
	clk.Advance(11 * time.Second)
	if r, d, _ := b.Reap(ctx, "default", 100); r != 0 || d != 1 {
		t.Fatalf("r=%d d=%d", r, d)
	}
}

func TestBackoffGrowsAndCaps(t *testing.T) {
	b, _ := setup(t)
	for attempt, base := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second} {
		d := b.Backoff(attempt + 1)
		if d < base*8/10 || d > base*12/10 {
			t.Fatalf("attempt %d: %v not within 20%% of %v", attempt+1, d, base)
		}
	}
	if d := b.Backoff(30); d > time.Minute*12/10 {
		t.Fatalf("backoff not capped: %v", d)
	}
}

func TestValidation(t *testing.T) {
	b, _ := setup(t)
	for _, req := range []broker.EnqueueRequest{
		{},
		{Type: "x", Payload: json.RawMessage(`{bad`)},
		{Type: "x", MaxAttempts: 1000},
		{Type: "x", DelaySeconds: -1},
	} {
		if _, _, err := b.Enqueue(ctx, req); err == nil {
			t.Fatalf("expected validation error for %+v", req)
		}
	}
}

func TestCountersTrackEveryTransition(t *testing.T) {
	b, clk := setup(t)
	for i := 0; i < 3; i++ {
		enqueue(t, b, broker.EnqueueRequest{Type: "x", MaxAttempts: 1})
	}
	// One success, one failure straight to the DLQ (1 attempt), one lost lease reaped to the DLQ.
	if err := b.Ack(ctx, mustDequeue(t, b, "default", "w"), nil); err != nil {
		t.Fatal(err)
	}
	if dead, err := b.Nack(ctx, mustDequeue(t, b, "default", "w"), errors.New("boom")); err != nil || !dead {
		t.Fatalf("nack: dead=%v err=%v", dead, err)
	}
	mustDequeue(t, b, "default", "w")
	clk.Advance(11 * time.Second)
	if _, _, err := b.Reap(ctx, "default", 10); err != nil {
		t.Fatal(err)
	}
	// A retry with attempts left counts as "retried", not "dead".
	enqueue(t, b, broker.EnqueueRequest{Type: "x", MaxAttempts: 2})
	if dead, _ := b.Nack(ctx, mustDequeue(t, b, "default", "w"), errors.New("boom")); dead {
		t.Fatal("job with attempts left was dead-lettered")
	}

	st, err := b.Stats(ctx)
	if err != nil || len(st) != 1 {
		t.Fatalf("stats: %v %v", st, err)
	}
	want := map[string]int64{"enqueued": 4, "succeeded": 1, "dead": 2, "retried": 1, "reclaimed": 0}
	for k, v := range want {
		if st[0].Totals[k] != v {
			t.Errorf("%s = %d, want %d (all: %v)", k, st[0].Totals[k], v, st[0].Totals)
		}
	}
}
