// Package metrics is a tiny Prometheus text-format exporter (counters,
// gauges and histograms with labels), so Conveyor needs no dependencies.
package metrics

import (
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
)

type metric interface {
	write(w io.Writer)
}

var (
	regMu    sync.Mutex
	registry []metric
)

func register(m metric) {
	regMu.Lock()
	registry = append(registry, m)
	regMu.Unlock()
}

func labelKey(names, values []string) string {
	if len(names) != len(values) {
		panic(fmt.Sprintf("metrics: want %d label values, got %d", len(names), len(values)))
	}
	parts := make([]string, len(names))
	for i := range names {
		v := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(values[i])
		parts[i] = fmt.Sprintf(`%s="%s"`, names[i], v)
	}
	return strings.Join(parts, ",")
}

func braces(lk string) string {
	if lk == "" {
		return ""
	}
	return "{" + lk + "}"
}

func sortedKeys[V any](m map[string]V) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

// ---- counters and gauges ----

// Vec is a labelled counter or gauge.
type Vec struct {
	name, help, typ string
	labels          []string
	mu              sync.Mutex
	vals            map[string]float64
}

// NewCounter registers a counter with the given label names.
func NewCounter(name, help string, labels ...string) *Vec {
	v := &Vec{name: name, help: help, typ: "counter", labels: labels, vals: map[string]float64{}}
	register(v)
	return v
}

// NewGauge registers a gauge with the given label names.
func NewGauge(name, help string, labels ...string) *Vec {
	v := &Vec{name: name, help: help, typ: "gauge", labels: labels, vals: map[string]float64{}}
	register(v)
	return v
}

// Add adds delta to the series identified by label values.
func (v *Vec) Add(delta float64, labelValues ...string) {
	k := labelKey(v.labels, labelValues)
	v.mu.Lock()
	v.vals[k] += delta
	v.mu.Unlock()
}

// Inc adds 1.
func (v *Vec) Inc(labelValues ...string) { v.Add(1, labelValues...) }

// Set sets a gauge value.
func (v *Vec) Set(val float64, labelValues ...string) {
	k := labelKey(v.labels, labelValues)
	v.mu.Lock()
	v.vals[k] = val
	v.mu.Unlock()
}

// Value returns the current value (for tests).
func (v *Vec) Value(labelValues ...string) float64 {
	k := labelKey(v.labels, labelValues)
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.vals[k]
}

func (v *Vec) write(w io.Writer) {
	v.mu.Lock()
	defer v.mu.Unlock()
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", v.name, v.help, v.name, v.typ)
	for _, k := range sortedKeys(v.vals) {
		fmt.Fprintf(w, "%s%s %g\n", v.name, braces(k), v.vals[k])
	}
}

// ---- histograms ----

// Histogram is a labelled histogram with fixed buckets.
type Histogram struct {
	name, help string
	labels     []string
	buckets    []float64
	mu         sync.Mutex
	series     map[string]*hseries
}

type hseries struct {
	counts []uint64
	sum    float64
	count  uint64
}

// NewHistogram registers a histogram.
func NewHistogram(name, help string, buckets []float64, labels ...string) *Histogram {
	h := &Histogram{name: name, help: help, labels: labels, buckets: buckets, series: map[string]*hseries{}}
	register(h)
	return h
}

// Observe records a value.
func (h *Histogram) Observe(val float64, labelValues ...string) {
	k := labelKey(h.labels, labelValues)
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.series[k]
	if s == nil {
		s = &hseries{counts: make([]uint64, len(h.buckets))}
		h.series[k] = s
	}
	for i, b := range h.buckets {
		if val <= b {
			s.counts[i]++
		}
	}
	s.sum += val
	s.count++
}

func (h *Histogram) write(w io.Writer) {
	h.mu.Lock()
	defer h.mu.Unlock()
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s histogram\n", h.name, h.help, h.name)
	for _, k := range sortedKeys(h.series) {
		s := h.series[k]
		sep := ""
		if k != "" {
			sep = ","
		}
		for i, b := range h.buckets {
			fmt.Fprintf(w, "%s_bucket{%s%sle=\"%g\"} %d\n", h.name, k, sep, b, s.counts[i])
		}
		fmt.Fprintf(w, "%s_bucket{%s%sle=\"+Inf\"} %d\n", h.name, k, sep, s.count)
		fmt.Fprintf(w, "%s_sum%s %g\n%s_count%s %d\n", h.name, braces(k), s.sum, h.name, braces(k), s.count)
	}
}

// DefBuckets are latency buckets in seconds.
var DefBuckets = []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60}

// WriteAll writes every registered metric in Prometheus text format.
func WriteAll(w io.Writer) {
	regMu.Lock()
	ms := append([]metric(nil), registry...)
	regMu.Unlock()
	for _, m := range ms {
		m.write(w)
	}
}

// Handler serves /metrics. extra, if non-nil, is called to refresh gauges first.
func Handler(extra func()) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if extra != nil {
			extra()
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		WriteAll(w)
	})
}

// ---- Conveyor's metrics ----

var (
	JobsEnqueued = NewCounter("conveyor_jobs_enqueued_total", "Jobs accepted by the API.", "queue", "type")
	JobsDone     = NewCounter("conveyor_jobs_processed_total", "Job attempts finished by workers.", "queue", "type", "outcome")
	JobDuration  = NewHistogram("conveyor_job_duration_seconds", "Handler run time per attempt.", DefBuckets, "queue", "type")
	Reclaimed    = NewCounter("conveyor_reaper_reclaimed_total", "Expired leases reclaimed by the reaper.", "queue", "outcome")
	LeaseLost    = NewCounter("conveyor_lease_lost_total", "Acks/nacks rejected because the lease was lost.", "queue")
	IsLeader     = NewGauge("conveyor_reaper_leader", "1 if this node is the reaper leader.")
	QueueDepth   = NewGauge("conveyor_queue_jobs", "Jobs per queue and state.", "queue", "state")
	InFlight     = NewGauge("conveyor_worker_busy", "Handlers currently running on this worker.")
)
