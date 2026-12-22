// Package httpapi serves the job API, the operations page and metrics.
package httpapi

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lib/pq"

	"github.com/devpatel122003/relayq/internal/obs"
	"github.com/devpatel122003/relayq/internal/store"
)

//go:embed ui
var uiFS embed.FS

// MaxBody is the largest accepted request body.
const MaxBody = 64 << 10

// Server is the HTTP API.
type Server struct {
	s      *store.Store
	log    *slog.Logger
	window time.Duration

	reg      *obs.Registry
	requests *obs.CounterVec
	jobs     *obs.GaugeVec
	dueAge   *obs.GaugeVec
	workers  *obs.GaugeVec
	hbAge    *obs.GaugeVec
	receipts *obs.GaugeVec

	mu       sync.Mutex
	promMu   sync.Mutex // one scrape at a time: gauges are reset, refilled, then written
	cached   *store.Overview
	cachedAt time.Time
}

// New builds a server. window is the queue-wait percentile window.
func New(s *store.Store, log *slog.Logger, window time.Duration) *Server {
	if log == nil {
		log = slog.Default()
	}
	if window <= 0 {
		window = 15 * time.Minute
	}
	r := &obs.Registry{}
	return &Server{s: s, log: log, window: window, reg: r,
		requests: r.NewCounter("relayq_http_requests_total", "HTTP requests by route pattern and status code.", "route", "code"),
		jobs:     r.NewGauge("relayq_jobs", "Jobs by queue and status.", "queue", "status"),
		dueAge:   r.NewGauge("relayq_oldest_due_age_seconds", "Age of the oldest due job that is not yet claimed.", "queue"),
		workers:  r.NewGauge("relayq_workers", "Registered worker processes."),
		hbAge:    r.NewGauge("relayq_worker_heartbeat_age_max_seconds", "Oldest worker heartbeat age."),
		receipts: r.NewGauge("relayq_receipts", "Rows in the demo receipts table."),
	}
}

type apiError struct {
	status int
	code   string
	msg    string
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, e apiError) {
	if e.status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "1")
	}
	writeJSON(w, e.status, map[string]any{"error": map[string]string{"code": e.code, "message": e.msg}})
}

func (a *Server) dbErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeErr(w, apiError{404, "not_found", "no job with that id"})
	case errors.Is(err, context.Canceled):
		// client went away; nothing useful to send
	case isDataError(err):
		writeErr(w, apiError{400, "invalid_request", "value rejected by the database: " + err.Error()})
	case store.IsTransient(err):
		a.log.Warn("database unavailable", "err", err)
		writeErr(w, apiError{503, "unavailable", "database unavailable; retry with the same idempotency key"})
	default:
		a.log.Error("request failed", "err", err)
		writeErr(w, apiError{500, "internal", "internal error"})
	}
}

// isDataError reports PostgreSQL class 22 (data exception): out-of-range
// numbers or timestamps, NUL characters in text or JSON. Those are client input
// problems, not server faults.
func isDataError(err error) bool {
	var pe *pq.Error
	return errors.As(err, &pe) && pe.Code.Class() == "22"
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (r *statusRecorder) WriteHeader(c int) { r.code = c; r.ResponseWriter.WriteHeader(c) }

// Handler returns the routes.
func (a *Server) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("POST /jobs", a.enqueue)
	m.HandleFunc("GET /jobs", a.list)
	m.HandleFunc("GET /jobs/{id}", a.get)
	m.HandleFunc("GET /jobs/{id}/timeline", a.timeline)
	m.HandleFunc("POST /jobs/{id}/cancel", a.cancel)
	m.HandleFunc("DELETE /jobs/{id}", a.cancel)
	m.HandleFunc("POST /jobs/{id}/redrive", a.redrive)
	m.HandleFunc("GET /api/overview", a.overview)
	m.HandleFunc("GET /metrics", a.metrics)
	m.HandleFunc("GET /healthz", a.health)
	sub, _ := fs.Sub(uiFS, "ui")
	files := http.FileServer(http.FS(sub))
	m.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		files.ServeHTTP(w, r)
	})
	m.Handle("GET /ui/", http.StripPrefix("/ui/", files))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, code: 200}
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'self'; script-src 'self'; frame-ancestors 'self'")
		m.ServeHTTP(rec, r)
		_, pattern := m.Handler(r)
		if pattern == "" {
			pattern = "unmatched"
		}
		a.requests.Inc(pattern, strconv.Itoa(rec.code))
	})
}

var queueName = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,63}$`)

type enqueueRequest struct {
	Queue       string          `json:"queue"`
	Key         string          `json:"key"`
	Payload     json.RawMessage `json:"payload"`
	Priority    int             `json:"priority"`
	DelayMS     int64           `json:"delay_ms"`
	RunAt       *time.Time      `json:"run_at"`
	MaxAttempts int             `json:"max_attempts"`
}

func (a *Server) enqueue(w http.ResponseWriter, r *http.Request) {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBody))
	if err != nil {
		writeErr(w, apiError{413, "payload_too_large", "request body over 64 KiB"})
		return
	}
	var req enqueueRequest
	if err := json.Unmarshal(data, &req); err != nil {
		writeErr(w, apiError{400, "invalid_request", "body must be a JSON object"})
		return
	}
	switch {
	case !queueName.MatchString(req.Queue):
		writeErr(w, apiError{400, "invalid_request", "queue must match " + queueName.String()})
		return
	case req.Key == "" || len(req.Key) > 200:
		writeErr(w, apiError{400, "invalid_request", "key is required (1 to 200 bytes); reuse it when retrying"})
		return
	case len(req.Payload) == 0 || string(req.Payload) == "null":
		writeErr(w, apiError{400, "invalid_request", "payload is required"})
		return
	case req.Priority < -1000000 || req.Priority > 1000000:
		writeErr(w, apiError{400, "invalid_request", "priority must be between -1000000 and 1000000"})
		return
	case strings.ContainsRune(req.Key, 0):
		writeErr(w, apiError{400, "invalid_request", "key must not contain NUL"})
		return
	case req.MaxAttempts < 0 || req.MaxAttempts > 100:
		writeErr(w, apiError{400, "invalid_request", "max_attempts must be 1 to 100"})
		return
	case req.DelayMS < 0 || req.DelayMS > 366*24*3600*1000:
		writeErr(w, apiError{400, "invalid_request", "delay_ms out of range"})
		return
	}
	res, err := a.s.Enqueue(r.Context(), store.EnqueueParams{Queue: req.Queue, Key: req.Key, Payload: req.Payload,
		Priority: req.Priority, RunAt: req.RunAt, Delay: time.Duration(req.DelayMS) * time.Millisecond, MaxAttempts: req.MaxAttempts})
	if errors.Is(err, store.ErrConflict) {
		writeJSON(w, 409, map[string]any{"id": res.ID, "error": map[string]string{"code": "conflict",
			"message": "this queue/key already exists with a different payload"}})
		return
	}
	if err != nil {
		a.dbErr(w, err)
		return
	}
	writeJSON(w, 200, res)
}

func pathID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeErr(w, apiError{404, "not_found", "no job with that id"})
		return 0, false
	}
	return id, true
}

func (a *Server) get(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	j, err := a.s.Get(r.Context(), id)
	if err != nil {
		a.dbErr(w, err)
		return
	}
	writeJSON(w, 200, j)
}

func (a *Server) timeline(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	t, err := a.s.Timeline(r.Context(), id)
	if err != nil {
		a.dbErr(w, err)
		return
	}
	writeJSON(w, 200, t)
}

func (a *Server) list(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	after, _ := strconv.ParseInt(q.Get("after"), 10, 64)
	limit, _ := strconv.Atoi(q.Get("limit"))
	st := q.Get("status")
	if st != "" && !validStatus(st) {
		writeErr(w, apiError{400, "invalid_request", "unknown status"})
		return
	}
	jobs, err := a.s.List(r.Context(), store.ListParams{Status: st, Queue: q.Get("queue"), AfterID: after, Limit: limit})
	if err != nil {
		a.dbErr(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"jobs": jobs})
}

func validStatus(s string) bool {
	for _, v := range store.Statuses {
		if v == s {
			return true
		}
	}
	return false
}

func (a *Server) cancel(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	st, err := a.s.Cancel(r.Context(), id)
	if errors.Is(err, store.ErrFinished) {
		writeJSON(w, 409, map[string]any{"id": id, "status": st, "error": map[string]string{"code": "already_finished",
			"message": "job is already " + st}})
		return
	}
	if err != nil {
		a.dbErr(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"id": id, "status": st, "cancel_requested": true})
}

type redriveRequest struct {
	ConfirmID int64  `json:"confirm_id"`
	Reason    string `json:"reason"`
	Actor     string `json:"actor"`
}

func (a *Server) redrive(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	var req redriveRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req); err != nil {
		writeErr(w, apiError{400, "invalid_request", "body must be JSON with confirm_id and reason"})
		return
	}
	req.Reason = strings.TrimSpace(req.Reason)
	if req.ConfirmID != id {
		writeErr(w, apiError{400, "confirmation_required", "confirm_id must equal the job id"})
		return
	}
	if req.Reason == "" || len(req.Reason) > 500 {
		writeErr(w, apiError{400, "invalid_request", "reason is required (up to 500 characters)"})
		return
	}
	if req.Actor == "" {
		req.Actor = "http"
	}
	err := a.s.Redrive(r.Context(), id, req.Actor, req.Reason)
	if errors.Is(err, store.ErrNotDead) {
		writeErr(w, apiError{409, "not_dead", "only dead jobs can be redriven"})
		return
	}
	if err != nil {
		a.dbErr(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"id": id, "status": store.Ready})
}

func (a *Server) snapshot(ctx context.Context) (store.Overview, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cached != nil && time.Since(a.cachedAt) < time.Second {
		return *a.cached, nil
	}
	o, err := a.s.Overview(ctx, a.window)
	if err != nil {
		return o, err
	}
	a.cached, a.cachedAt = &o, time.Now()
	return o, nil
}

func (a *Server) overview(w http.ResponseWriter, r *http.Request) {
	o, err := a.snapshot(r.Context())
	if err != nil {
		a.dbErr(w, err)
		return
	}
	writeJSON(w, 200, o)
}

// legacyMetrics is the JSON shape /metrics returned before v2, kept for
// clients that do not ask for Prometheus text.
func legacyMetrics(o store.Overview) map[string]any {
	c := map[string]int{}
	var age float64
	for _, q := range o.Queues {
		for k, v := range q.Counts {
			c[k] += v
		}
		age = max(age, q.OldestDueAge)
	}
	total := 0
	for _, v := range c {
		total += v
	}
	return map[string]any{"total": total, "ready": c[store.Ready] + c[store.Scheduled], "running": c[store.Running],
		"completed": c[store.Succeeded], "succeeded": c[store.Succeeded], "dead": c[store.Dead],
		"cancelled": c[store.Cancelled], "receipts": o.Receipts, "age": age}
}

func (a *Server) metrics(w http.ResponseWriter, r *http.Request) {
	o, err := a.snapshot(r.Context())
	if err != nil {
		a.dbErr(w, err)
		return
	}
	accept := r.Header.Get("Accept")
	format := r.URL.Query().Get("format")
	prom := format == "prometheus" || (format == "" && (strings.Contains(accept, "text/plain") || strings.Contains(accept, "openmetrics")))
	if !prom {
		writeJSON(w, 200, legacyMetrics(o))
		return
	}
	a.promMu.Lock()
	defer a.promMu.Unlock()
	a.jobs.Reset()
	a.dueAge.Reset()
	for _, q := range o.Queues {
		for st, n := range q.Counts {
			a.jobs.Set(float64(n), q.Queue, st)
		}
		a.dueAge.Set(q.OldestDueAge, q.Queue)
	}
	a.workers.Set(float64(len(o.Workers)))
	var oldest float64
	for _, wk := range o.Workers {
		oldest = max(oldest, wk.HeartbeatAge)
	}
	a.hbAge.Set(oldest)
	a.receipts.Set(float64(o.Receipts))
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	a.reg.Write(w)
}

func (a *Server) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := a.s.DB.PingContext(ctx); err != nil {
		writeErr(w, apiError{503, "unavailable", "database unreachable"})
		return
	}
	writeJSON(w, 200, map[string]string{"status": "ok"})
}

// NewHTTPServer wraps h with conservative timeouts.
func NewHTTPServer(addr string, h http.Handler) *http.Server {
	return &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10}
}
