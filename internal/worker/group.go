package worker

import "sync"

// group batches database writes from many slots into one statement, the way
// PostgreSQL's own group commit batches WAL flushes. Up to par batches can be
// in flight at once. A caller whose write arrives while all of them are busy
// queues it; when a batch is done, the first queued caller writes everything
// queued so far. There is no background goroutine and no timer: when the
// database is idle a write goes out alone at once, and batches only form
// while statements are already running.
type group[In, Out any] struct {
	max   int                              // largest batch written at once
	par   int                              // batches in flight at once (at least 1)
	write func(batch []*groupReq[In, Out]) // must set out or err on every request

	mu      sync.Mutex
	active  int // batches being written; requests only queue when active == par
	pending []*groupReq[In, Out]
}

type groupReq[In, Out any] struct {
	in   In
	out  Out
	err  error
	lead chan bool // true: you write the next batch; false: your result is ready
}

func (g *group[In, Out]) do(in In) (Out, error) {
	r := &groupReq[In, Out]{in: in, lead: make(chan bool, 1)}
	g.mu.Lock()
	if g.active >= max(g.par, 1) {
		g.pending = append(g.pending, r)
		g.mu.Unlock()
		if !<-r.lead {
			return r.out, r.err
		}
		// A finished writer removed r from pending and handed its turn to r;
		// active is unchanged.
		g.mu.Lock()
	} else {
		g.active++
	}
	n := min(len(g.pending), max(g.max, 1)-1)
	batch := append([]*groupReq[In, Out]{r}, g.pending[:n]...)
	g.pending = append([]*groupReq[In, Out](nil), g.pending[n:]...)
	g.mu.Unlock()

	g.write(batch)
	for _, b := range batch[1:] {
		b.lead <- false
	}
	g.mu.Lock()
	if len(g.pending) == 0 {
		g.active--
		g.mu.Unlock()
	} else {
		// Remove the next writer under the lock, so two writers finishing at
		// the same time can never hand off to the same request.
		next := g.pending[0]
		g.pending = g.pending[1:]
		g.mu.Unlock()
		next.lead <- true
	}
	return r.out, r.err
}
