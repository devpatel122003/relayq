// Package obs has a small Prometheus text-format registry and optional JSON
// trace spans. Labels are queue/outcome style values only: never job IDs, so
// series count stays bounded by the number of queues.
package obs

import (
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"sync"
)

// Registry holds metric families and renders them in exposition format 0.0.4.
type Registry struct {
	mu       sync.Mutex
	families []family
}

type family interface {
	write(w io.Writer)
}

func labelString(names, values []string) string {
	if len(names) == 0 {
		return ""
	}
	parts := make([]string, len(names))
	for i, n := range names {
		v := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(values[i])
		parts[i] = fmt.Sprintf(`%s="%s"`, n, v)
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func key(values []string) string { return strings.Join(values, "\xff") }

// CounterVec is a counter with labels.
type CounterVec struct {
	name, help string
	labels     []string
	mu         sync.Mutex
	vals       map[string]float64
	lv         map[string][]string
}

// NewCounter registers a counter family.
func (r *Registry) NewCounter(name, help string, labels ...string) *CounterVec {
	c := &CounterVec{name: name, help: help, labels: labels, vals: map[string]float64{}, lv: map[string][]string{}}
	r.mu.Lock()
	r.families = append(r.families, c)
	r.mu.Unlock()
	return c
}

// Add adds v to the series with the given label values.
func (c *CounterVec) Add(v float64, values ...string) {
	k := key(values)
	c.mu.Lock()
	c.vals[k] += v
	c.lv[k] = values
	c.mu.Unlock()
}

// Inc adds one.
func (c *CounterVec) Inc(values ...string) { c.Add(1, values...) }

// Value returns the current value (for tests).
func (c *CounterVec) Value(values ...string) float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.vals[key(values)]
}

func (c *CounterVec) write(w io.Writer) {
	c.mu.Lock()
	defer c.mu.Unlock()
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n", c.name, c.help, c.name)
	for _, k := range sortedKeys(c.vals) {
		fmt.Fprintf(w, "%s%s %s\n", c.name, labelString(c.labels, c.lv[k]), num(c.vals[k]))
	}
}

// GaugeVec is a gauge with labels.
type GaugeVec struct {
	CounterVec
}

// NewGauge registers a gauge family.
func (r *Registry) NewGauge(name, help string, labels ...string) *GaugeVec {
	g := &GaugeVec{CounterVec{name: name, help: help, labels: labels, vals: map[string]float64{}, lv: map[string][]string{}}}
	r.mu.Lock()
	r.families = append(r.families, g)
	r.mu.Unlock()
	return g
}

// Set sets the series value.
func (g *GaugeVec) Set(v float64, values ...string) {
	k := key(values)
	g.mu.Lock()
	g.vals[k] = v
	g.lv[k] = values
	g.mu.Unlock()
}

// Reset removes all series (used before refilling a snapshot).
func (g *GaugeVec) Reset() {
	g.mu.Lock()
	g.vals = map[string]float64{}
	g.lv = map[string][]string{}
	g.mu.Unlock()
}

func (g *GaugeVec) write(w io.Writer) {
	g.mu.Lock()
	defer g.mu.Unlock()
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n", g.name, g.help, g.name)
	for _, k := range sortedKeys(g.vals) {
		fmt.Fprintf(w, "%s%s %s\n", g.name, labelString(g.labels, g.lv[k]), num(g.vals[k]))
	}
}

// HistogramVec is a histogram with fixed buckets.
type HistogramVec struct {
	name, help string
	labels     []string
	buckets    []float64
	mu         sync.Mutex
	series     map[string]*hseries
}

type hseries struct {
	values []string
	counts []uint64
	sum    float64
	n      uint64
}

// DefaultSeconds are latency buckets from 1 ms to 5 min.
var DefaultSeconds = []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300}

// NewHistogram registers a histogram family.
func (r *Registry) NewHistogram(name, help string, buckets []float64, labels ...string) *HistogramVec {
	h := &HistogramVec{name: name, help: help, labels: labels, buckets: buckets, series: map[string]*hseries{}}
	r.mu.Lock()
	r.families = append(r.families, h)
	r.mu.Unlock()
	return h
}

// Observe records one value.
func (h *HistogramVec) Observe(v float64, values ...string) {
	k := key(values)
	h.mu.Lock()
	defer h.mu.Unlock()
	s, ok := h.series[k]
	if !ok {
		s = &hseries{values: values, counts: make([]uint64, len(h.buckets))}
		h.series[k] = s
	}
	for i, b := range h.buckets {
		if v <= b {
			s.counts[i]++
		}
	}
	s.sum += v
	s.n++
}

func (h *HistogramVec) write(w io.Writer) {
	h.mu.Lock()
	defer h.mu.Unlock()
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s histogram\n", h.name, h.help, h.name)
	keys := make([]string, 0, len(h.series))
	for k := range h.series {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		s := h.series[k]
		names := append(append([]string{}, h.labels...), "le")
		for i, b := range h.buckets {
			fmt.Fprintf(w, "%s_bucket%s %d\n", h.name, labelString(names, append(append([]string{}, s.values...), num(b))), s.counts[i])
		}
		fmt.Fprintf(w, "%s_bucket%s %d\n", h.name, labelString(names, append(append([]string{}, s.values...), "+Inf")), s.n)
		fmt.Fprintf(w, "%s_sum%s %s\n", h.name, labelString(h.labels, s.values), num(s.sum))
		fmt.Fprintf(w, "%s_count%s %d\n", h.name, labelString(h.labels, s.values), s.n)
	}
}

// Write renders every family.
func (r *Registry) Write(w io.Writer) {
	r.mu.Lock()
	fams := append([]family{}, r.families...)
	r.mu.Unlock()
	for _, f := range fams {
		f.write(w)
	}
}

func sortedKeys(m map[string]float64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func num(v float64) string {
	if math.IsInf(v, 1) {
		return "+Inf"
	}
	return fmt.Sprintf("%g", v)
}

// WorkerMetrics are the per-process worker series.
type WorkerMetrics struct {
	Reg             *Registry
	Claims          *CounterVec   // queue
	Finished        *CounterVec   // queue, outcome
	LeaseLost       *CounterVec   // queue
	StaleAcks       *CounterVec   // queue
	HeartbeatFails  *CounterVec   // queue
	DBErrors        *CounterVec   // op
	Reaped          *CounterVec   // (none)
	Statements      *CounterVec   // op: claim, complete
	ClaimsRecovered *CounterVec   // (none)
	InFlight        *GaugeVec     // queue
	QueueWait       *HistogramVec // queue
	HandlerSeconds  *HistogramVec // queue
}

// NewWorkerMetrics registers worker metrics on a new registry.
func NewWorkerMetrics() *WorkerMetrics {
	r := &Registry{}
	return &WorkerMetrics{
		Reg:             r,
		Claims:          r.NewCounter("relayq_claims_total", "Jobs claimed by this process.", "queue"),
		Finished:        r.NewCounter("relayq_attempts_finished_total", "Attempts finished by outcome.", "queue", "outcome"),
		LeaseLost:       r.NewCounter("relayq_lease_lost_total", "Handlers cancelled because the lease was lost.", "queue"),
		StaleAcks:       r.NewCounter("relayq_stale_ack_rejected_total", "Completion or failure writes rejected by the lease token.", "queue"),
		HeartbeatFails:  r.NewCounter("relayq_heartbeat_errors_total", "Lease renewals that failed with a database error.", "queue"),
		DBErrors:        r.NewCounter("relayq_db_errors_total", "Database errors seen by the worker loop.", "op"),
		Reaped:          r.NewCounter("relayq_reaped_total", "Expired leases recovered by this process's reaper."),
		Statements:      r.NewCounter("relayq_write_statements_total", "Claim and complete statements sent; with batching, one statement covers several jobs.", "op"),
		ClaimsRecovered: r.NewCounter("relayq_claims_recovered_total", "Jobs released right away after a claim failed with its outcome unknown (for example, the reply was lost)."),
		InFlight:        r.NewGauge("relayq_in_flight", "Handlers currently running in this process.", "queue"),
		QueueWait:       r.NewHistogram("relayq_queue_wait_seconds", "Claim time minus due time, by database clock.", DefaultSeconds, "queue"),
		HandlerSeconds:  r.NewHistogram("relayq_handler_seconds", "Handler run time.", DefaultSeconds, "queue"),
	}
}
