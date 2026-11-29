// Package testutil provides a Redis-backed broker for tests.
package testutil

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/TalariAnushka/conveyor/internal/broker"
	"github.com/TalariAnushka/conveyor/internal/redisx"
)

// Clock is a manually advanced clock.
type Clock struct {
	mu sync.Mutex
	t  time.Time
}

// NewClock starts at a fixed instant.
func NewClock() *Clock { return &Clock{t: time.UnixMilli(1_700_000_000_000)} }

// Now returns the current fake time.
func (c *Clock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }

// Advance moves the clock forward.
func (c *Clock) Advance(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }

// Redis connects to REDIS_TEST_ADDR (default localhost:6379) or skips the test.
func Redis(t testing.TB) *redisx.Client {
	t.Helper()
	addr := os.Getenv("REDIS_TEST_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	c := redisx.New(redisx.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := c.Do(ctx, "PING"); err != nil {
		t.Skipf("redis not available at %s: %v", addr, err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// Broker returns a broker on a unique key prefix, cleaned up after the test.
func Broker(t testing.TB, opt broker.Options) *broker.Broker {
	t.Helper()
	c := Redis(t)
	if opt.Prefix == "" {
		opt.Prefix = "cvtest:" + broker.NewID()
	}
	t.Cleanup(func() {
		ctx := context.Background()
		keys, _ := redisx.Strings(c.Do(ctx, "KEYS", opt.Prefix+":*"))
		for _, k := range keys {
			c.Do(ctx, "DEL", k)
		}
	})
	return broker.New(c, opt)
}
