// Package leader implements lease-based leader election on a single Redis key.
//
// A node becomes leader with SET key owner NX PX ttl and stays leader by
// renewing the TTL (compare-and-extend in Lua) before it runs out. If the
// leader crashes, the key expires and another node takes over within ttl.
package leader

import (
	"context"
	_ "embed"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/TalariAnushka/conveyor/internal/redisx"
)

//go:embed renew.lua
var renewSrc string

//go:embed release.lua
var releaseSrc string

var (
	renewScript   = redisx.NewScript(renewSrc)
	releaseScript = redisx.NewScript(releaseSrc)
)

// Elector competes for leadership of one named role.
type Elector struct {
	rdb      *redisx.Client
	key      string
	owner    string
	ttl      time.Duration
	interval time.Duration
	leading  atomic.Bool
	onChange func(bool)
}

// New creates an elector. interval should be well under ttl (e.g. ttl/3).
func New(rdb *redisx.Client, key, owner string, ttl time.Duration, onChange func(bool)) *Elector {
	return &Elector{rdb: rdb, key: key, owner: owner, ttl: ttl, interval: ttl / 3, onChange: onChange}
}

// IsLeader reports whether this node currently holds the lease.
func (e *Elector) IsLeader() bool { return e.leading.Load() }

func (e *Elector) set(v bool) {
	if e.leading.Swap(v) != v {
		slog.Info("leadership changed", "key", e.key, "owner", e.owner, "leader", v)
		if e.onChange != nil {
			e.onChange(v)
		}
	}
}

// Tick makes one acquire-or-renew attempt. Exported for tests.
func (e *Elector) Tick(ctx context.Context) {
	if e.leading.Load() {
		n, err := redisx.Int(renewScript.Run(ctx, e.rdb, []string{e.key}, e.owner, e.ttl.Milliseconds()))
		if err != nil || n == 0 {
			// Either we lost the key or cannot reach Redis; step down to be safe.
			e.set(false)
		}
		return
	}
	_, err := e.rdb.Do(ctx, "SET", e.key, e.owner, "NX", "PX", e.ttl.Milliseconds())
	if err == nil {
		e.set(true)
	} else if !errors.Is(err, redisx.Nil) {
		slog.Warn("leader election error", "err", err)
	}
}

// Run campaigns until ctx is cancelled, then releases the lease if held.
func (e *Elector) Run(ctx context.Context) {
	e.Tick(ctx)
	t := time.NewTicker(e.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			if e.leading.Load() {
				rctx, cancel := context.WithTimeout(context.Background(), time.Second)
				_, _ = releaseScript.Run(rctx, e.rdb, []string{e.key}, e.owner)
				cancel()
				e.set(false)
			}
			return
		case <-t.C:
			e.Tick(ctx)
		}
	}
}
