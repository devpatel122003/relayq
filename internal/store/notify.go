package store

import (
	"context"
	"strings"
	"sync"
	"time"
)

// notifier limits enqueue notifications. PostgreSQL makes transactions that
// sent a NOTIFY take turns at commit, so one NOTIFY per enqueue capped
// parallel single-row enqueues (BENCHMARKS.md). Instead, at most one enqueue
// per queue per `every` carries the NOTIFY inside its own statement; an
// enqueue inside that window marks the queue pending, and one notification
// is sent on its own when the window ends. That one is sent after the
// enqueue has committed, so a woken worker always finds the job. Workers
// woken by one notification keep claiming until the queue is empty, so a
// burst needs only the first wake-up.
type notifier struct {
	every   time.Duration
	send    func(queue string)
	mu      sync.Mutex
	last    map[string]time.Time
	pending map[string]bool
}

// take reports whether this enqueue should carry the NOTIFY itself.
func (n *notifier) take(queue string) bool {
	if n.every < 0 {
		return true
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	now := time.Now()
	if now.Sub(n.last[queue]) >= n.every {
		n.last[queue] = now
		return true
	}
	return false
}

// later schedules one notification for queue at the end of the current
// window, unless one is already scheduled. Call it after the enqueue that
// skipped its NOTIFY has committed. It may stand for several jobs, so it
// wakes every idle slot (the " *" suffix), not just one.
func (n *notifier) later(queue string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.pending[queue] {
		return
	}
	n.pending[queue] = true
	wait := n.every - time.Since(n.last[queue])
	time.AfterFunc(max(wait, 0), func() {
		n.mu.Lock()
		n.pending[queue] = false
		n.last[queue] = time.Now()
		n.mu.Unlock()
		payload := queue
		if !strings.HasSuffix(payload, " *") {
			payload += " *"
		}
		n.send(payload)
	})
}

func (s *Store) sendNotify(payload string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s.DB.ExecContext(ctx, `select pg_notify($1, $2)`, s.Schema, payload)
}
