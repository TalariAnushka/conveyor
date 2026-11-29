package leader_test

import (
	"context"
	"testing"
	"time"

	"github.com/TalariAnushka/conveyor/internal/broker"
	"github.com/TalariAnushka/conveyor/internal/leader"
	"github.com/TalariAnushka/conveyor/internal/testutil"
)

func TestOnlyOneLeaderAndFailover(t *testing.T) {
	rdb := testutil.Redis(t)
	ctx := context.Background()
	key := "cvtest:leader:" + broker.NewID()
	t.Cleanup(func() { rdb.Do(ctx, "DEL", key) })

	ttl := 300 * time.Millisecond
	a := leader.New(rdb, key, "A", ttl, nil)
	b := leader.New(rdb, key, "B", ttl, nil)
	c := leader.New(rdb, key, "C", ttl, nil)

	a.Tick(ctx)
	b.Tick(ctx)
	c.Tick(ctx)
	if !a.IsLeader() || b.IsLeader() || c.IsLeader() {
		t.Fatalf("want only A leading: A=%v B=%v C=%v", a.IsLeader(), b.IsLeader(), c.IsLeader())
	}

	// A keeps renewing: still sole leader after several TTLs.
	for i := 0; i < 5; i++ {
		time.Sleep(ttl / 3)
		a.Tick(ctx)
		b.Tick(ctx)
	}
	if !a.IsLeader() || b.IsLeader() {
		t.Fatal("renewal failed")
	}

	// A "crashes" (stops renewing). After the TTL, B takes over.
	time.Sleep(ttl + 50*time.Millisecond)
	b.Tick(ctx)
	if !b.IsLeader() {
		t.Fatal("B did not take over after A's lease expired")
	}
	// A wakes up: its renew must fail and it must step down.
	a.Tick(ctx)
	if a.IsLeader() {
		t.Fatal("stale leader A did not step down")
	}
}

func TestRunReleasesOnShutdown(t *testing.T) {
	rdb := testutil.Redis(t)
	key := "cvtest:leader:" + broker.NewID()
	ctx, cancel := context.WithCancel(context.Background())
	a := leader.New(rdb, key, "A", 10*time.Second, nil)
	done := make(chan struct{})
	go func() { a.Run(ctx); close(done) }()
	time.Sleep(50 * time.Millisecond)
	if !a.IsLeader() {
		t.Fatal("A should lead")
	}
	cancel()
	<-done
	b := leader.New(rdb, key, "B", 10*time.Second, nil)
	b.Tick(context.Background())
	if !b.IsLeader() {
		t.Fatal("lock was not released on shutdown; B had to wait for TTL")
	}
	rdb.Do(context.Background(), "DEL", key)
}
