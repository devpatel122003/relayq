package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/devpatel122003/relayq/internal/obs"
	"github.com/devpatel122003/relayq/internal/store"
	"github.com/devpatel122003/relayq/internal/testdb"
)

// testPool builds a pool without a database; tests replace p.renew.
func testPool(t *testing.T, lease time.Duration, fraction float64) *Pool {
	t.Helper()
	p, err := New(&store.Store{}, Config{Queues: []string{"q"}, Lease: lease, HeartbeatFraction: fraction,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Metrics: obs.NewWorkerMetrics()},
		map[string]Handler{"*": func(context.Context, *Job) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// When every renewal fails with a database error, the handler must be
// cancelled when the local lease deadline passes, not at the next retry
// after it. Lease 2s, renew every 1.8s, retry failures every 450ms: without
// the cap the second attempt would wake at 2.25s, after the database could
// already have given the job to another worker.
func TestHeartbeatCancelsAtDeadlineWhenRenewalsFail(t *testing.T) {
	lease := 2 * time.Second
	p := testPool(t, lease, 0.9)
	p.renew = func(context.Context, *store.Lease, time.Duration) (bool, error) {
		return false, errors.New("connection refused")
	}
	start := time.Now()
	ctx, cancel := context.WithCancelCause(context.Background())
	stop, done := make(chan struct{}), make(chan struct{})
	go p.heartbeat(&store.Lease{ID: 1, Queue: "q"}, start, cancel, &attempt{}, stop, done)
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("handler never cancelled")
	}
	took := time.Since(start)
	<-done
	if !errors.Is(context.Cause(ctx), ErrLeaseLost) {
		t.Fatalf("cause %v", context.Cause(ctx))
	}
	if took < lease || took > lease+150*time.Millisecond {
		t.Fatalf("cancelled after %v, want just after the %v deadline", took, lease)
	}
}

// Once shutdown starts, a slot must not claim from the next queue in its
// rotation, even if it was part-way through checking its queues.
func TestNoClaimAfterShutdownStarts(t *testing.T) {
	p := testPool(t, time.Second, 0)
	p.cfg.Queues = []string{"a", "b", "c"}
	ctx, cancel := context.WithCancel(context.Background())
	var claimed []string
	p.claimFn = func(q string) (*store.Lease, error) {
		claimed = append(claimed, q)
		cancel() // shutdown begins while this slot is checking queue a
		return nil, store.ErrNoJob
	}
	done := make(chan struct{})
	go func() { p.slot(ctx, context.Background(), 0); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("slot did not stop")
	}
	if len(claimed) != 1 || claimed[0] != "a" {
		t.Fatalf("claims after shutdown started: %v", claimed)
	}
}

// A claim whose reply is lost after it committed must not leave the job
// stuck until its lease expires. Here the first claim statement commits and
// then reports a connection error; with a 30 second lease the pool still has
// to finish within a few seconds.
func TestLostClaimReplyIsReleasedAtOnce(t *testing.T) {
	s := testdb.New(t, 4)
	r, err := s.Enqueue(context.Background(), store.EnqueueParams{Queue: "q", Key: "k", Payload: []byte(`1`)})
	if err != nil {
		t.Fatal(err)
	}
	for _, batched := range []bool{false, true} {
		if batched {
			if r, err = s.Enqueue(context.Background(), store.EnqueueParams{Queue: "q", Key: "k2", Payload: []byte(`1`)}); err != nil {
				t.Fatal(err)
			}
		}
		p, err := New(s, Config{Queues: []string{"q"}, Concurrency: 2, Lease: 30 * time.Second, PollInterval: 20 * time.Millisecond,
			ExitWhenIdle: true, NoClaimBatch: !batched, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))},
			map[string]Handler{"*": func(context.Context, *Job) error { return nil }})
		if err != nil {
			t.Fatal(err)
		}
		var lost atomic.Bool
		p.claimN = func(ctx context.Context, q string, o store.ClaimOptions, n int) ([]*store.Lease, error) {
			ls, err := s.ClaimN(ctx, q, o, n)
			if err == nil && len(ls) > 0 && lost.CompareAndSwap(false, true) {
				return nil, errors.New("read tcp: connection reset by peer")
			}
			return ls, err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := p.Run(ctx); err != nil {
			t.Fatal(err)
		}
		timedOut := ctx.Err() != nil
		cancel()
		if timedOut {
			t.Fatalf("batched=%v: pool waited for the lost claim's lease", batched)
		}
		j, err := s.Get(context.Background(), r.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !lost.Load() || j.Status != store.Succeeded || j.Attempts != 1 || j.AttemptSeq != 2 {
			t.Fatalf("batched=%v: lost=%v %s attempts=%d seq=%d", batched, lost.Load(), j.Status, j.Attempts, j.AttemptSeq)
		}
		if got := p.m.ClaimsRecovered.Value(); got != 1 {
			t.Fatalf("batched=%v: claims recovered %v", batched, got)
		}
	}
}

// If the database cannot be reached when a claim reply is lost, the worker
// keeps the tokens and retries the release in the background, so the jobs
// still come back without waiting for the 30 second lease and without
// spending an attempt.
func TestLostClaimReplyReleasedOnceDatabaseAnswers(t *testing.T) {
	s := testdb.New(t, 4)
	r, err := s.Enqueue(context.Background(), store.EnqueueParams{Queue: "q", Key: "k", Payload: []byte(`1`)})
	if err != nil {
		t.Fatal(err)
	}
	p, err := New(s, Config{Queues: []string{"q"}, Concurrency: 1, Lease: 30 * time.Second, PollInterval: 20 * time.Millisecond,
		ReapInterval: 100 * time.Millisecond, ExitWhenIdle: true, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))},
		map[string]Handler{"*": func(context.Context, *Job) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	var lost atomic.Bool
	p.claimN = func(ctx context.Context, q string, o store.ClaimOptions, n int) ([]*store.Lease, error) {
		ls, err := s.ClaimN(ctx, q, o, n)
		if err == nil && len(ls) > 0 && lost.CompareAndSwap(false, true) {
			return nil, errors.New("read tcp: connection reset by peer")
		}
		return ls, err
	}
	var calls atomic.Int32
	p.releaseFn = func(ctx context.Context, toks []string, reason string) (int, error) {
		if calls.Add(1) <= 6 { // the 3 immediate tries and 3 background ones fail
			return 0, errors.New("dial tcp: connection refused")
		}
		return s.ReleaseClaims(ctx, toks, reason)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := p.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if ctx.Err() != nil {
		t.Fatal("pool waited for the lease instead of retrying the release")
	}
	j, err := s.Get(context.Background(), r.ID)
	if err != nil {
		t.Fatal(err)
	}
	if j.Status != store.Succeeded || j.Attempts != 1 || j.AttemptSeq != 2 || calls.Load() < 7 {
		t.Fatalf("%s attempts=%d seq=%d release calls=%d", j.Status, j.Attempts, j.AttemptSeq, calls.Load())
	}
}
