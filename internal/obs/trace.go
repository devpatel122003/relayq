package obs

import (
	"encoding/json"
	"io"
	"sync"
	"time"
)

// Tracer writes one JSON line per finished attempt when enabled
// (RELAYQ_TRACE=stderr). It is a plain span log, not OTLP; job IDs are fine
// here because traces are not aggregated into metric series.
type Tracer struct {
	mu sync.Mutex
	w  io.Writer
}

// NewTracer returns a tracer writing to w, or nil (disabled) if w is nil.
func NewTracer(w io.Writer) *Tracer {
	if w == nil {
		return nil
	}
	return &Tracer{w: w}
}

// Span is one attempt.
type Span struct {
	Name      string    `json:"name"`
	TraceID   string    `json:"trace_id"` // queue/key: stable across attempts
	JobID     int64     `json:"job_id"`
	Attempt   int       `json:"attempt"`
	Queue     string    `json:"queue"`
	Worker    string    `json:"worker"`
	Start     time.Time `json:"start"`
	DurationM float64   `json:"duration_ms"`
	QueueWait float64   `json:"queue_wait_ms"`
	Outcome   string    `json:"outcome"`
	Error     string    `json:"error,omitempty"`
}

// Emit writes a span. Safe on a nil tracer.
func (t *Tracer) Emit(s Span) {
	if t == nil {
		return
	}
	b, _ := json.Marshal(s)
	t.mu.Lock()
	t.w.Write(append(b, '\n'))
	t.mu.Unlock()
}
