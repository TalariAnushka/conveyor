// Package config reads settings from environment variables.
package config

import (
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/TalariAnushka/conveyor/internal/broker"
	"github.com/TalariAnushka/conveyor/internal/redisx"
)

// Str returns env var k or def.
func Str(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// Int returns env var k as int or def.
func Int(k string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

// Dur returns env var k as a duration ("30s", "500ms") or def.
func Dur(k string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

// List returns a comma-separated env var as a slice, or def.
func List(k string, def []string) []string {
	v := os.Getenv(k)
	if v == "" {
		return def
	}
	var out []string
	for _, s := range strings.Split(v, ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// Logger installs a JSON slog logger; LOG_LEVEL=debug for more output.
func Logger() {
	lvl := slog.LevelInfo
	if strings.EqualFold(os.Getenv("LOG_LEVEL"), "debug") {
		lvl = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl})))
}

// Broker builds a broker from REDIS_ADDR, REDIS_PASSWORD, CONVEYOR_PREFIX,
// VISIBILITY_TIMEOUT, BACKOFF_BASE and BACKOFF_MAX.
func Broker() *broker.Broker {
	rdb := redisx.New(redisx.Options{
		Addr:     Str("REDIS_ADDR", "localhost:6379"),
		Password: os.Getenv("REDIS_PASSWORD"),
		PoolSize: Int("REDIS_POOL", 32),
	})
	return broker.New(rdb, broker.Options{
		Prefix:            Str("CONVEYOR_PREFIX", "cv"),
		VisibilityTimeout: Dur("VISIBILITY_TIMEOUT", 30*time.Second),
		BackoffBase:       Dur("BACKOFF_BASE", time.Second),
		BackoffMax:        Dur("BACKOFF_MAX", 5*time.Minute),
	})
}
