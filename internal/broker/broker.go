// Package broker implements Conveyor's job storage and state machine on Redis.
//
// Every state transition is a single Lua script, so it is atomic even with
// many API nodes and workers talking to Redis concurrently.
package broker

import (
	"context"
	"crypto/rand"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	mrand "math/rand/v2"
	"sort"
	"strconv"
	"time"

	"github.com/TalariAnushka/conveyor/internal/redisx"
)

//go:embed lua/*.lua
var luaFS embed.FS

func script(name string) *redisx.Script {
	b, err := luaFS.ReadFile("lua/" + name + ".lua")
	if err != nil {
		panic(err)
	}
	return redisx.NewScript(string(b))
}

var (
	enqueueScript   = script("enqueue")
	dequeueScript   = script("dequeue")
	heartbeatScript = script("heartbeat")
	ackScript       = script("ack")
	nackScript      = script("nack")
	reapScript      = script("reap")
	retryDeadScript = script("retry_dead")
)

// Status is a job's lifecycle state.
type Status string

const (
	StatusQueued    Status = "queued"
	StatusRunning   Status = "running"
	StatusSucceeded Status = "succeeded"
	StatusDead      Status = "dead"
)

var (
	ErrNotFound  = errors.New("job not found")
	ErrLeaseLost = errors.New("lease lost: job was reclaimed by another worker")
	ErrNotDead   = errors.New("job is not in the dead-letter queue")
)

// Job is the unit of work.
type Job struct {
	ID          string          `json:"id"`
	Queue       string          `json:"queue"`
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	Status      Status          `json:"status"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	RunAt       time.Time       `json:"run_at"`
	LeaseToken  int64           `json:"lease_token,omitempty"`
	LeaseUntil  *time.Time      `json:"lease_until,omitempty"`
	WorkerID    string          `json:"worker_id,omitempty"`
	LastError   string          `json:"last_error,omitempty"`
	Result      json.RawMessage `json:"result,omitempty"`
}

// Options tunes broker behaviour. Zero values get sensible defaults.
type Options struct {
	Prefix            string        // key namespace, default "cv"
	VisibilityTimeout time.Duration // lease length, default 30s
	Retention         time.Duration // how long succeeded jobs are kept, default 7 days
	BackoffBase       time.Duration // first retry delay, default 1s
	BackoffMax        time.Duration // cap on retry delay, default 5m
	IdempotencyTTL    time.Duration // default 24h
	Now               func() time.Time
}

// Broker is safe for concurrent use.
type Broker struct {
	rdb *redisx.Client
	opt Options
}

// New creates a broker.
func New(rdb *redisx.Client, opt Options) *Broker {
	if opt.Prefix == "" {
		opt.Prefix = "cv"
	}
	if opt.VisibilityTimeout <= 0 {
		opt.VisibilityTimeout = 30 * time.Second
	}
	if opt.Retention <= 0 {
		opt.Retention = 7 * 24 * time.Hour
	}
	if opt.BackoffBase <= 0 {
		opt.BackoffBase = time.Second
	}
	if opt.BackoffMax <= 0 {
		opt.BackoffMax = 5 * time.Minute
	}
	if opt.IdempotencyTTL <= 0 {
		opt.IdempotencyTTL = 24 * time.Hour
	}
	if opt.Now == nil {
		opt.Now = time.Now
	}
	return &Broker{rdb: rdb, opt: opt}
}

// VisibilityTimeout returns the configured lease length.
func (b *Broker) VisibilityTimeout() time.Duration { return b.opt.VisibilityTimeout }

// Redis exposes the underlying client (used for leader election and health checks).
func (b *Broker) Redis() *redisx.Client { return b.rdb }

// Prefix returns the key namespace.
func (b *Broker) Prefix() string { return b.opt.Prefix }

// ---- key layout ----

func (b *Broker) jobPrefix() string            { return b.opt.Prefix + ":job:" }
func (b *Broker) jobKey(id string) string      { return b.jobPrefix() + id }
func (b *Broker) scheduledKey(q string) string { return b.opt.Prefix + ":q:" + q + ":scheduled" }
func (b *Broker) inflightKey(q string) string  { return b.opt.Prefix + ":q:" + q + ":inflight" }
func (b *Broker) deadKey(q string) string      { return b.opt.Prefix + ":q:" + q + ":dead" }
func (b *Broker) countersKey(q string) string  { return b.opt.Prefix + ":q:" + q + ":counters" }
func (b *Broker) queuesKey() string            { return b.opt.Prefix + ":queues" }
func (b *Broker) fenceKey() string             { return b.opt.Prefix + ":fence" }
func (b *Broker) idemKey(k string) string      { return b.opt.Prefix + ":idem:" + k }

func ms(t time.Time) int64 { return t.UnixMilli() }

// NewID returns a 128-bit random hex id prefixed with a millisecond timestamp,
// so ids sort roughly by creation time.
func NewID() string {
	var r [8]byte
	_, _ = rand.Read(r[:])
	return fmt.Sprintf("%012x%s", time.Now().UnixMilli(), hex.EncodeToString(r[:]))
}

// EnqueueRequest describes a new job.
type EnqueueRequest struct {
	Queue          string          `json:"queue"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	MaxAttempts    int             `json:"max_attempts"`
	DelaySeconds   int             `json:"delay_seconds"`
	IdempotencyKey string          `json:"-"`
}

// Validate fills defaults and rejects bad input.
func (r *EnqueueRequest) Validate() error {
	if r.Queue == "" {
		r.Queue = "default"
	}
	if r.Type == "" {
		return errors.New("type is required")
	}
	if len(r.Queue) > 64 || len(r.Type) > 128 {
		return errors.New("queue or type too long")
	}
	if len(r.Payload) == 0 {
		r.Payload = json.RawMessage("{}")
	}
	if !json.Valid(r.Payload) {
		return errors.New("payload must be valid JSON")
	}
	if r.MaxAttempts <= 0 {
		r.MaxAttempts = 3
	}
	if r.MaxAttempts > 100 {
		return errors.New("max_attempts must be <= 100")
	}
	if r.DelaySeconds < 0 {
		return errors.New("delay_seconds must be >= 0")
	}
	return nil
}

// Enqueue stores a job. created is false when an idempotency key matched an
// existing job, in which case that job is returned.
func (b *Broker) Enqueue(ctx context.Context, req EnqueueRequest) (job *Job, created bool, err error) {
	if err := req.Validate(); err != nil {
		return nil, false, err
	}
	now := b.opt.Now()
	runAt := now.Add(time.Duration(req.DelaySeconds) * time.Second)
	id := NewID()
	useIdem := "0"
	if req.IdempotencyKey != "" {
		useIdem = "1"
	}
	v, err := enqueueScript.Run(ctx, b.rdb,
		[]string{b.jobKey(id), b.scheduledKey(req.Queue), b.queuesKey(), b.idemKey(req.IdempotencyKey),
			b.countersKey(req.Queue)},
		id, req.Queue, req.Type, string(req.Payload), req.MaxAttempts, ms(now), ms(runAt),
		int64(b.opt.IdempotencyTTL/time.Second), useIdem)
	if err != nil {
		return nil, false, err
	}
	arr, ok := v.([]any)
	if !ok || len(arr) != 2 {
		return nil, false, fmt.Errorf("enqueue: unexpected reply %v", v)
	}
	flag, _ := redisx.Int(arr[0], nil)
	gotID, _ := redisx.Str(arr[1], nil)
	j, err := b.Get(ctx, gotID)
	return j, flag == 1, err
}

// Get loads a job by id.
func (b *Broker) Get(ctx context.Context, id string) (*Job, error) {
	m, err := redisx.StringMap(b.rdb.Do(ctx, "HGETALL", b.jobKey(id)))
	if err != nil {
		return nil, err
	}
	if len(m) == 0 {
		return nil, ErrNotFound
	}
	return jobFromHash(m), nil
}

func parseMS(s string) time.Time {
	n, _ := strconv.ParseInt(s, 10, 64)
	if n == 0 {
		return time.Time{}
	}
	return time.UnixMilli(n).UTC()
}

func jobFromHash(m map[string]string) *Job {
	j := &Job{
		ID:        m["id"],
		Queue:     m["queue"],
		Type:      m["type"],
		Payload:   json.RawMessage(m["payload"]),
		Status:    Status(m["status"]),
		WorkerID:  m["worker_id"],
		LastError: m["last_error"],
		CreatedAt: parseMS(m["created_at"]),
		UpdatedAt: parseMS(m["updated_at"]),
		RunAt:     parseMS(m["run_at"]),
	}
	j.Attempts, _ = strconv.Atoi(m["attempts"])
	j.MaxAttempts, _ = strconv.Atoi(m["max_attempts"])
	j.LeaseToken, _ = strconv.ParseInt(m["lease_token"], 10, 64)
	if s, ok := m["lease_until"]; ok && s != "" {
		t := parseMS(s)
		j.LeaseUntil = &t
	}
	if r := m["result"]; r != "" {
		j.Result = json.RawMessage(r)
	}
	return j
}

// Dequeue leases the oldest due job from queue, or returns (nil, nil) if none.
func (b *Broker) Dequeue(ctx context.Context, queue, workerID string) (*Job, error) {
	now := b.opt.Now()
	m, err := redisx.StringMap(dequeueScript.Run(ctx, b.rdb,
		[]string{b.scheduledKey(queue), b.inflightKey(queue), b.fenceKey()},
		ms(now), ms(now.Add(b.opt.VisibilityTimeout)), workerID, b.jobPrefix()))
	if errors.Is(err, redisx.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return jobFromHash(m), nil
}

// Heartbeat extends the job's lease. Returns ErrLeaseLost if it was reclaimed.
func (b *Broker) Heartbeat(ctx context.Context, j *Job) error {
	n, err := redisx.Int(heartbeatScript.Run(ctx, b.rdb,
		[]string{b.jobKey(j.ID), b.inflightKey(j.Queue)},
		j.LeaseToken, ms(b.opt.Now().Add(b.opt.VisibilityTimeout)), j.ID))
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrLeaseLost
	}
	return nil
}

// Ack marks the job succeeded. Returns ErrLeaseLost for a stale worker.
func (b *Broker) Ack(ctx context.Context, j *Job, result json.RawMessage) error {
	if len(result) == 0 {
		result = json.RawMessage("null")
	}
	n, err := redisx.Int(ackScript.Run(ctx, b.rdb,
		[]string{b.jobKey(j.ID), b.inflightKey(j.Queue), b.countersKey(j.Queue)},
		j.LeaseToken, j.ID, ms(b.opt.Now()), string(result), int64(b.opt.Retention/time.Second)))
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrLeaseLost
	}
	return nil
}

// Backoff returns the retry delay after the given attempt number (1-based):
// min(base * 2^(attempt-1), max), with +/-20% jitter.
func (b *Broker) Backoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := float64(b.opt.BackoffBase) * math.Pow(2, float64(attempt-1))
	if d > float64(b.opt.BackoffMax) {
		d = float64(b.opt.BackoffMax)
	}
	jitter := 0.8 + 0.4*mrand.Float64()
	return time.Duration(d * jitter)
}

// Nack records a failed attempt. dead is true when the job moved to the DLQ.
func (b *Broker) Nack(ctx context.Context, j *Job, cause error) (dead bool, err error) {
	now := b.opt.Now()
	msg := "unknown error"
	if cause != nil {
		msg = cause.Error()
	}
	if len(msg) > 2000 {
		msg = msg[:2000]
	}
	retryAt := now.Add(b.Backoff(j.Attempts))
	n, err := redisx.Int(nackScript.Run(ctx, b.rdb,
		[]string{b.jobKey(j.ID), b.inflightKey(j.Queue), b.scheduledKey(j.Queue), b.deadKey(j.Queue),
			b.countersKey(j.Queue)},
		j.LeaseToken, j.ID, ms(now), msg, ms(retryAt)))
	if err != nil {
		return false, err
	}
	switch n {
	case -1:
		return false, ErrLeaseLost
	case 1:
		return true, nil
	}
	return false, nil
}

// Reap reclaims up to limit jobs in queue whose lease has expired.
func (b *Broker) Reap(ctx context.Context, queue string, limit int) (requeued, dead int, err error) {
	now := b.opt.Now()
	v, err := reapScript.Run(ctx, b.rdb,
		[]string{b.inflightKey(queue), b.scheduledKey(queue), b.deadKey(queue), b.countersKey(queue)},
		ms(now), b.jobPrefix(), limit, ms(now))
	if err != nil {
		return 0, 0, err
	}
	arr, ok := v.([]any)
	if !ok || len(arr) != 2 {
		return 0, 0, fmt.Errorf("reap: unexpected reply %v", v)
	}
	r, _ := redisx.Int(arr[0], nil)
	d, _ := redisx.Int(arr[1], nil)
	return int(r), int(d), nil
}

// Queues lists known queue names, sorted.
func (b *Broker) Queues(ctx context.Context) ([]string, error) {
	qs, err := redisx.Strings(b.rdb.Do(ctx, "SMEMBERS", b.queuesKey()))
	if err != nil {
		return nil, err
	}
	sort.Strings(qs)
	return qs, nil
}

// QueueStats is a point-in-time count of jobs per state.
type QueueStats struct {
	Queue    string `json:"queue"`
	Ready    int64  `json:"ready"`    // due now
	Delayed  int64  `json:"delayed"`  // scheduled for the future (delays and retry backoff)
	Inflight int64  `json:"inflight"` // leased by a worker
	Dead     int64  `json:"dead"`
	// Running totals since the queue was created, updated atomically with each state change.
	Totals map[string]int64 `json:"totals"`
}

// Stats returns counts for every queue.
func (b *Broker) Stats(ctx context.Context) ([]QueueStats, error) {
	qs, err := b.Queues(ctx)
	if err != nil {
		return nil, err
	}
	now := ms(b.opt.Now())
	out := make([]QueueStats, 0, len(qs))
	for _, q := range qs {
		s := QueueStats{Queue: q}
		total, err := redisx.Int(b.rdb.Do(ctx, "ZCARD", b.scheduledKey(q)))
		if err != nil {
			return nil, err
		}
		s.Ready, _ = redisx.Int(b.rdb.Do(ctx, "ZCOUNT", b.scheduledKey(q), "-inf", now))
		s.Delayed = total - s.Ready
		s.Inflight, _ = redisx.Int(b.rdb.Do(ctx, "ZCARD", b.inflightKey(q)))
		s.Dead, _ = redisx.Int(b.rdb.Do(ctx, "ZCARD", b.deadKey(q)))
		s.Totals = map[string]int64{"enqueued": 0, "succeeded": 0, "retried": 0, "reclaimed": 0, "dead": 0}
		if m, err := redisx.StringMap(b.rdb.Do(ctx, "HGETALL", b.countersKey(q))); err == nil {
			for k, v := range m {
				if n, err := strconv.ParseInt(v, 10, 64); err == nil {
					s.Totals[k] = n
				}
			}
		}
		out = append(out, s)
	}
	return out, nil
}

// Dead lists up to limit dead-lettered jobs in queue, newest first.
func (b *Broker) Dead(ctx context.Context, queue string, limit int) ([]*Job, error) {
	ids, err := redisx.Strings(b.rdb.Do(ctx, "ZREVRANGE", b.deadKey(queue), 0, limit-1))
	if err != nil {
		return nil, err
	}
	out := make([]*Job, 0, len(ids))
	for _, id := range ids {
		j, err := b.Get(ctx, id)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, nil
}

// RetryDead moves a dead job back to its queue with a fresh attempt budget.
func (b *Broker) RetryDead(ctx context.Context, id string) (*Job, error) {
	j, err := b.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	n, err := redisx.Int(retryDeadScript.Run(ctx, b.rdb,
		[]string{b.jobKey(id), b.deadKey(j.Queue), b.scheduledKey(j.Queue)},
		id, ms(b.opt.Now())))
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, ErrNotDead
	}
	return b.Get(ctx, id)
}

// Ping checks Redis connectivity.
func (b *Broker) Ping(ctx context.Context) error {
	_, err := b.rdb.Do(ctx, "PING")
	return err
}
