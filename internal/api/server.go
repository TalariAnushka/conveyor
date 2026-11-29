// Package api is Conveyor's stateless HTTP front end. Run as many replicas
// as you like behind a load balancer; all state lives in the broker.
package api

import (
	"context"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/TalariAnushka/conveyor/internal/broker"
	"github.com/TalariAnushka/conveyor/internal/metrics"
)

//go:embed dashboard.html
var dashboardHTML []byte

// Options controls who may do what. The zero value leaves the API fully open,
// which is what you want on a laptop.
type Options struct {
	// AdminToken, when set, is required (as "Authorization: Bearer <token>")
	// for anything that is not a public action. Reads stay open.
	AdminToken string
	// PublicTypes and PublicQueues list the job types and queues anyone may
	// enqueue to without the token, so a public demo cannot reach jobs that
	// cost money (llm.summarize) or retry dead jobs.
	PublicTypes  []string
	PublicQueues []string
	// MaxBatch caps POST /v1/jobs/batch (default 500; 100 for public callers).
	MaxBatch int
}

// Server holds the HTTP handlers.
type Server struct {
	b      *broker.Broker
	nodeID string
	opt    Options
}

// New creates an open server. nodeID is echoed in the X-Conveyor-Node header
// so you can see load balancing across replicas.
func New(b *broker.Broker, nodeID string) *Server { return NewWithOptions(b, nodeID, Options{}) }

// NewWithOptions creates a server with an access policy.
func NewWithOptions(b *broker.Broker, nodeID string, opt Options) *Server {
	if opt.MaxBatch <= 0 {
		opt.MaxBatch = 500
	}
	return &Server{b: b, nodeID: nodeID, opt: opt}
}

// isAdmin reports whether the request may do anything.
func (s *Server) isAdmin(r *http.Request) bool {
	if s.opt.AdminToken == "" {
		return true
	}
	got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return ok && subtle.ConstantTimeCompare([]byte(got), []byte(s.opt.AdminToken)) == 1
}

// publicLimits are applied to jobs enqueued without the admin token.
const (
	publicMaxAttempts  = 10
	publicMaxDelaySecs = 3600
	publicMaxBatch     = 100
)

// checkPublic returns an error if a non-admin caller may not enqueue req.
func (s *Server) checkPublic(req *broker.EnqueueRequest) error {
	if !slices.Contains(s.opt.PublicTypes, req.Type) {
		return fmt.Errorf("job type %q needs the admin token (public types: %s)",
			req.Type, strings.Join(s.opt.PublicTypes, ", "))
	}
	if !slices.Contains(s.opt.PublicQueues, req.Queue) {
		return fmt.Errorf("queue %q needs the admin token (public queues: %s)",
			req.Queue, strings.Join(s.opt.PublicQueues, ", "))
	}
	if req.MaxAttempts > publicMaxAttempts || req.DelaySeconds > publicMaxDelaySecs {
		return fmt.Errorf("public jobs allow max_attempts <= %d and delay_seconds <= %d",
			publicMaxAttempts, publicMaxDelaySecs)
	}
	return nil
}

// Handler returns the routed http.Handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.dashboard)
	mux.HandleFunc("POST /v1/jobs", s.enqueue)
	mux.HandleFunc("POST /v1/jobs/batch", s.enqueueBatch)
	mux.HandleFunc("GET /v1/jobs/{id}", s.getJob)
	mux.HandleFunc("POST /v1/jobs/{id}/retry", s.retryDead)
	mux.HandleFunc("GET /v1/queues", s.queues)
	mux.HandleFunc("GET /v1/queues/{queue}/dead", s.dead)
	mux.HandleFunc("GET /healthz", s.health)
	mux.Handle("GET /metrics", metrics.Handler(s.refreshDepth))
	return s.middleware(mux)
}

func (s *Server) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		w.Header().Set("X-Conveyor-Node", s.nodeID)
		next.ServeHTTP(w, r)
		if r.URL.Path != "/metrics" && r.URL.Path != "/healthz" {
			slog.Debug("http", "method", r.Method, "path", r.URL.Path, "ms", time.Since(start).Milliseconds())
		}
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func (s *Server) brokerErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, broker.ErrNotFound):
		writeErr(w, http.StatusNotFound, err.Error())
	case errors.Is(err, broker.ErrNotDead):
		writeErr(w, http.StatusConflict, err.Error())
	default:
		slog.Error("broker error", "err", err)
		writeErr(w, http.StatusServiceUnavailable, "broker unavailable")
	}
}

func (s *Server) enqueue(w http.ResponseWriter, r *http.Request) {
	var req broker.EnqueueRequest
	body := http.MaxBytesReader(w, r.Body, 1<<20) // 1 MiB payload cap
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		writeErr(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	req.IdempotencyKey = r.Header.Get("Idempotency-Key")
	if len(req.IdempotencyKey) > 200 {
		writeErr(w, http.StatusBadRequest, "Idempotency-Key too long")
		return
	}
	if err := req.Validate(); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if !s.isAdmin(r) {
		if err := s.checkPublic(&req); err != nil {
			writeErr(w, http.StatusForbidden, err.Error())
			return
		}
	}
	job, created, err := s.b.Enqueue(r.Context(), req)
	if err != nil {
		s.brokerErr(w, err)
		return
	}
	if created {
		metrics.JobsEnqueued.Inc(job.Queue, job.Type)
		writeJSON(w, http.StatusAccepted, job)
		return
	}
	w.Header().Set("Idempotent-Replayed", "true")
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	j, err := s.b.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		s.brokerErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, j)
}

// enqueueBatch accepts {"jobs": [...]} and enqueues each one. Every job is
// validated before any is stored, so a bad batch stores nothing. Each job is
// enqueued atomically on its own; the batch as a whole is not a transaction.
func (s *Server) enqueueBatch(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Jobs []broker.EnqueueRequest `json:"jobs"`
	}
	body := http.MaxBytesReader(w, r.Body, 8<<20) // 8 MiB for the whole batch
	if err := json.NewDecoder(body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	admin := s.isAdmin(r)
	limit := s.opt.MaxBatch
	if !admin {
		limit = min(limit, publicMaxBatch)
	}
	if len(req.Jobs) == 0 || len(req.Jobs) > limit {
		writeErr(w, http.StatusBadRequest, fmt.Sprintf("send between 1 and %d jobs", limit))
		return
	}
	for i := range req.Jobs {
		if err := req.Jobs[i].Validate(); err != nil {
			writeErr(w, http.StatusBadRequest, fmt.Sprintf("job %d: %v", i, err))
			return
		}
		if !admin {
			if err := s.checkPublic(&req.Jobs[i]); err != nil {
				writeErr(w, http.StatusForbidden, fmt.Sprintf("job %d: %v", i, err))
				return
			}
		}
	}
	ids := make([]string, 0, len(req.Jobs))
	for _, jr := range req.Jobs {
		job, _, err := s.b.Enqueue(r.Context(), jr)
		if err != nil {
			s.brokerErr(w, err)
			return
		}
		metrics.JobsEnqueued.Inc(job.Queue, job.Type)
		ids = append(ids, job.ID)
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"ids": ids})
}

func (s *Server) dashboard(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	_, _ = w.Write(dashboardHTML)
}

func (s *Server) retryDead(w http.ResponseWriter, r *http.Request) {
	if !s.isAdmin(r) {
		writeErr(w, http.StatusForbidden, "retrying dead jobs needs the admin token")
		return
	}
	j, err := s.b.RetryDead(r.Context(), r.PathValue("id"))
	if err != nil {
		s.brokerErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, j)
}

func (s *Server) queues(w http.ResponseWriter, r *http.Request) {
	st, err := s.b.Stats(r.Context())
	if err != nil {
		s.brokerErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"queues": st})
}

func (s *Server) dead(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	jobs, err := s.b.Dead(r.Context(), r.PathValue("queue"), limit)
	if err != nil {
		s.brokerErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if err := s.b.Ping(ctx); err != nil {
		writeErr(w, http.StatusServiceUnavailable, "redis: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "node": s.nodeID})
}

func (s *Server) refreshDepth() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	st, err := s.b.Stats(ctx)
	if err != nil {
		return
	}
	for _, q := range st {
		metrics.QueueDepth.Set(float64(q.Ready), q.Queue, "ready")
		metrics.QueueDepth.Set(float64(q.Delayed), q.Queue, "delayed")
		metrics.QueueDepth.Set(float64(q.Inflight), q.Queue, "inflight")
		metrics.QueueDepth.Set(float64(q.Dead), q.Queue, "dead")
	}
}
