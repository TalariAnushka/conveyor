// Package api is Conveyor's stateless HTTP front end. Run as many replicas
// as you like behind a load balancer; all state lives in the broker.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/TalariAnushka/conveyor/internal/broker"
	"github.com/TalariAnushka/conveyor/internal/metrics"
)

// Server holds the HTTP handlers.
type Server struct {
	b      *broker.Broker
	nodeID string
}

// New creates a server. nodeID is echoed in the X-Conveyor-Node header so
// you can see load balancing across replicas.
func New(b *broker.Broker, nodeID string) *Server { return &Server{b: b, nodeID: nodeID} }

// Handler returns the routed http.Handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/jobs", s.enqueue)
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

func (s *Server) retryDead(w http.ResponseWriter, r *http.Request) {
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
