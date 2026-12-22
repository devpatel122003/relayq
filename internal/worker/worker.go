// Package worker runs handlers for leased jobs: claim, heartbeat, finish,
// reap, schedule and drain on shutdown.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"os"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/devpatel122003/relayq/internal/obs"
	"github.com/devpatel122003/relayq/internal/store"
)

// Causes attached to a handler's context when it is cancelled.
var (
	ErrLeaseLost       = errors.New("lease lost")
	ErrCancelRequested = errors.New("cancel requested")
	ErrShutdown        = errors.New("worker shutting down")
)

type permanentError struct{ err error }

func (p permanentError) Error() string { return "permanent: " + p.err.Error() }
func (p permanentError) Unwrap() error { return p.err }

// Permanent marks an error as not worth retrying: the job goes straight to dead.
func Permanent(err error) error { return permanentError{err} }

// IsPermanent reports whether err was wrapped with Permanent.
func IsPermanent(err error) bool { var p permanentError; return errors.As(err, &p) }

// Job is what a handler receives.
type Job struct {
	*store.Lease
	s *store.Store
}

// Store gives handlers access to the database (the demo writes receipts).
func (j *Job) Store() *store.Store { return j.s }

// Progress records a JSON progress value. It fails with store.ErrLeaseLost
// once another worker owns the job.
func (j *Job) Progress(ctx context.Context, v any) error { return j.s.Progress(ctx, j.Lease, v) }

// Handler processes one job. Return nil for success, Permanent(err) for a
// failure that should not be retried, any other error to retry with backoff.
// Handlers must watch ctx: it is cancelled when the lease is lost, a cancel is
// requested, or shutdown passes its drain timeout.
type Handler func(ctx context.Context, j *Job) error

// Config tunes a Pool. Zero values get the defaults noted.
type Config struct {
	ID          string         // default host-pid-random
	Queues      []string       // required
	Concurrency int            // total in-flight handlers, default 4
	QueueLimits map[string]int // optional per-queue in-flight cap

	Lease             time.Duration // default 30s
	HeartbeatFraction float64       // renew every Lease*fraction, default 1/3
	PollInterval      time.Duration // idle sleep, default 250ms
	ReapInterval      time.Duration // default min(Lease/4, 1s)
	ReapBatch         int           // default 500
	RetryBase         time.Duration // default 1s
	RetryCap          time.Duration // default 5m
	DrainTimeout      time.Duration // default 30s
	FairnessEvery     int           // every Nth claim ignores priority; default 10, <0 disables
	Schedules         bool          // run the recurring-schedule loop
	ExitWhenIdle      bool          // stop once the queues have nothing ready, running or due within IdleHorizon
	IdleHorizon       time.Duration // with ExitWhenIdle: wait for scheduled jobs due this soon; default RetryCap
	// NoListen turns off the LISTEN connection that wakes idle slots as soon
	// as a job is enqueued; slots then find new work only by polling every
	// PollInterval. Polling stays on either way, for jobs that become due
	// later (scheduled, retried) and for notifications lost in a reconnect.
	NoListen bool

	// Claims and completions from different slots are batched into one
	// statement each while another such statement is in flight (see group.go).
	// These switch batching off, for comparison.
	NoClaimBatch    bool
	NoCompleteBatch bool
	BatchWriters    int // claim (and complete) batches in flight at once; default 2

	// AfterHandler runs after the handler returns and heartbeats stop, before
	// the result is written. Tests use it to stall a worker; the demo does not.
	AfterHandler func(l *store.Lease)

	Logger  *slog.Logger
	Metrics *obs.WorkerMetrics
	Tracer  *obs.Tracer
	Seed    uint64 // jitter seed; 0 = random
}

// Pool is a set of worker slots sharing one store.
type Pool struct {
	cfg       Config
	s         *store.Store
	handlers  map[string]Handler
	log       *slog.Logger
	m         *obs.WorkerMetrics
	sems      map[string]chan struct{}
	inFlight  atomic.Int64
	claims    atomic.Uint64
	stopping  atomic.Bool
	abandon   chan struct{} // closed when Run gives up on handlers that ignore cancellation
	claimG    *group[string, *store.Lease]
	doneG     *group[*store.Lease, struct{}]
	wakeups   chan struct{}                                                    // pending wake-ups, one per idle slot to wake
	renew     func(context.Context, *store.Lease, time.Duration) (bool, error) // s.Renew; replaced in tests
	claimFn   func(q string) (*store.Lease, error)                             // p.claim; replaced in tests
	releaseFn func(context.Context, []string, string) (int, error)             // s.ReleaseClaims; replaced in tests
	pmu       sync.Mutex
	pending   []pendingRelease                                                               // claims to release once the database answers again
	claimN    func(context.Context, string, store.ClaimOptions, int) ([]*store.Lease, error) // s.ClaimN; replaced in tests

	rmu sync.Mutex
	rng *rand.Rand
}

// New builds a pool. handlers maps queue name to handler; key "*" is the fallback.
func New(s *store.Store, cfg Config, handlers map[string]Handler) (*Pool, error) {
	if len(cfg.Queues) == 0 {
		return nil, errors.New("worker: no queues configured")
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 4
	}
	if cfg.Lease <= 0 {
		cfg.Lease = 30 * time.Second
	}
	if cfg.HeartbeatFraction <= 0 || cfg.HeartbeatFraction >= 1 {
		cfg.HeartbeatFraction = 1.0 / 3
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 250 * time.Millisecond
	}
	if cfg.ReapInterval <= 0 {
		cfg.ReapInterval = min(cfg.Lease/4, time.Second)
	}
	if cfg.RetryBase <= 0 {
		cfg.RetryBase = time.Second
	}
	if cfg.RetryCap <= 0 {
		cfg.RetryCap = 5 * time.Minute
	}
	if cfg.IdleHorizon <= 0 {
		cfg.IdleHorizon = cfg.RetryCap
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = 30 * time.Second
	}
	if cfg.FairnessEvery == 0 {
		cfg.FairnessEvery = 10
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	if cfg.Metrics == nil {
		cfg.Metrics = obs.NewWorkerMetrics()
	}
	if cfg.ID == "" {
		host, _ := os.Hostname()
		cfg.ID = fmt.Sprintf("%s-%d-%04x", host, os.Getpid(), rand.IntN(1<<16))
	}
	for _, q := range cfg.Queues {
		if handlers[q] == nil && handlers["*"] == nil {
			return nil, fmt.Errorf("worker: no handler for queue %q", q)
		}
	}
	seed := cfg.Seed
	if seed == 0 {
		seed = rand.Uint64()
	}
	p := &Pool{cfg: cfg, s: s, handlers: handlers, log: cfg.Logger.With("worker", cfg.ID), m: cfg.Metrics,
		sems: map[string]chan struct{}{}, abandon: make(chan struct{}), wakeups: make(chan struct{}, max(cfg.Concurrency, 1)), rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))}
	for q, n := range cfg.QueueLimits {
		if n > 0 {
			p.sems[q] = make(chan struct{}, n)
		}
	}
	if cfg.BatchWriters <= 0 {
		cfg.BatchWriters = 2
		p.cfg.BatchWriters = 2
	}
	p.renew = s.Renew
	p.claimFn = p.claim
	p.claimN = s.ClaimN
	p.releaseFn = s.ReleaseClaims
	batch := max(cfg.Concurrency, 1)
	p.claimG = &group[string, *store.Lease]{max: batch, par: cfg.BatchWriters, write: p.claimBatch}
	p.doneG = &group[*store.Lease, struct{}]{max: batch, par: cfg.BatchWriters, write: p.completeBatch}
	return p, nil
}

// ID returns the worker ID.
func (p *Pool) ID() string { return p.cfg.ID }

// Metrics returns the pool's metrics.
func (p *Pool) Metrics() *obs.WorkerMetrics { return p.m }

func (p *Pool) jitter(d time.Duration, spread float64) time.Duration {
	p.rmu.Lock()
	f := 1 - spread + 2*spread*p.rng.Float64()
	p.rmu.Unlock()
	return time.Duration(float64(d) * f)
}

// RetryDelay is capped exponential backoff with equal jitter:
// min(cap, base*2^(attempt-1)) * U[0.5, 1).
func RetryDelay(attempt int, base, cap time.Duration, u float64) time.Duration {
	exp := float64(base) * math.Pow(2, float64(max(attempt-1, 0)))
	d := math.Min(float64(cap), exp)
	return time.Duration(d * (0.5 + 0.5*u))
}

func (p *Pool) retryDelay(attempt int) time.Duration {
	p.rmu.Lock()
	u := p.rng.Float64()
	p.rmu.Unlock()
	return RetryDelay(attempt, p.cfg.RetryBase, p.cfg.RetryCap, u)
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// Run blocks until ctx is cancelled (or, with ExitWhenIdle, the queues are
// empty), then drains: no new claims, in-flight handlers get DrainTimeout to
// finish with heartbeats still running, then their contexts are cancelled
// with ErrShutdown and interrupted jobs are released back to ready.
func (p *Pool) Run(ctx context.Context) error {
	claimCtx, stopClaims := context.WithCancel(ctx)
	defer stopClaims()
	handlerCtx, cancelHandlers := context.WithCancelCause(context.Background())
	defer cancelHandlers(nil)
	bgCtx, stopBg := context.WithCancel(context.Background())
	var bg sync.WaitGroup
	loops := []func(context.Context){p.reapLoop, p.registryLoop}
	if p.cfg.Schedules {
		loops = append(loops, p.scheduleLoop)
	}
	if p.cfg.ExitWhenIdle {
		loops = append(loops, func(c context.Context) { p.idleLoop(c, stopClaims) })
	}
	for _, f := range loops {
		bg.Add(1)
		go func() { defer bg.Done(); f(bgCtx) }()
	}
	if !p.cfg.NoListen {
		stopListen, err := p.s.Listen(p.wake)
		if err != nil {
			p.log.Warn("LISTEN failed; finding new jobs by polling only", "err", err)
		} else {
			defer stopListen()
		}
	}
	p.log.Info("worker started", "queues", p.cfg.Queues, "concurrency", p.cfg.Concurrency, "lease", p.cfg.Lease)

	var slots sync.WaitGroup
	for i := 0; i < p.cfg.Concurrency; i++ {
		slots.Add(1)
		go func() { defer slots.Done(); p.slot(claimCtx, handlerCtx, i) }()
	}
	<-claimCtx.Done()
	p.stopping.Store(true)
	done := make(chan struct{})
	go func() { slots.Wait(); close(done) }()
	var err error
	select {
	case <-done:
	case <-time.After(p.cfg.DrainTimeout):
		p.log.Warn("drain timeout; cancelling handlers", "in_flight", p.inFlight.Load())
		cancelHandlers(ErrShutdown)
		select {
		case <-done:
		case <-time.After(p.cfg.Lease):
			close(p.abandon) // stop renewing: let the leases expire so other workers can take the jobs
			err = errors.New("handlers ignored cancellation; heartbeats stopped, their leases will expire and be reaped")
		}
	}
	stopBg()
	bg.Wait()
	rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = p.s.RemoveWorker(rctx, p.cfg.ID)
	p.log.Info("worker stopped")
	return err
}

func (p *Pool) acquire(q string) bool {
	sem := p.sems[q]
	if sem == nil {
		return true
	}
	select {
	case sem <- struct{}{}:
		return true
	default:
		return false
	}
}

func (p *Pool) release(q string) {
	if sem := p.sems[q]; sem != nil {
		<-sem
	}
}

// wake is called by the LISTEN connection when jobs arrive on one of this
// pool's queues. One new job wakes one idle slot; a batch (or a reconnect,
// after which notifications may have been missed) wakes every slot. Waking
// every slot for a single job sent several empty claims per job. Wake-ups
// wait in a buffer, so one sent while every slot is busy is used by the
// next slot to go idle instead of being lost.
func (p *Pool) wake(queue string, many bool) {
	if queue != "" && !slices.Contains(p.cfg.Queues, queue) {
		return
	}
	n := 1
	if many {
		n = cap(p.wakeups)
	}
	for range n {
		select {
		case p.wakeups <- struct{}{}:
		default:
			return // enough are already pending
		}
	}
}

// slot claims and runs one job at a time, rotating across queues.
func (p *Pool) slot(ctx, hctx context.Context, i int) {
	n := len(p.cfg.Queues)
	next := i % n
	var dbWait time.Duration
	for ctx.Err() == nil {
		ran, failed := false, false
		for k := 0; k < n && !ran && !failed; k++ {
			if ctx.Err() != nil {
				return // shutdown started: claim nothing more
			}
			q := p.cfg.Queues[(next+k)%n]
			if !p.acquire(q) {
				continue
			}
			started := time.Now()
			l, err := p.claimFn(q)
			switch {
			case errors.Is(err, store.ErrNoJob):
				p.release(q)
			case err != nil:
				p.release(q)
				p.m.DBErrors.Inc("claim")
				dbWait = min(max(dbWait*2, 100*time.Millisecond), 5*time.Second)
				p.log.Warn("claim failed; backing off", "queue", q, "err", err, "wait", dbWait, "transient", store.IsTransient(err))
				failed = true
			default:
				dbWait = 0
				next = (next + k + 1) % n
				p.run(hctx, l, started)
				p.release(q)
				ran = true
			}
		}
		switch {
		case failed:
			sleep(ctx, p.jitter(dbWait, 0.2))
		case !ran:
			t := time.NewTimer(p.jitter(p.cfg.PollInterval, 0.2))
			select {
			case <-ctx.Done():
			case <-p.wakeups:
			case <-t.C:
			}
			t.Stop()
		}
	}
}

// claim takes one job from q, batched with other slots' claims unless
// NoClaimBatch is set. The claim is not tied to the worker's context:
// cancelling mid-statement could commit a claim whose reply we never read.
func (p *Pool) claim(q string) (*store.Lease, error) {
	if !p.cfg.NoClaimBatch {
		return p.claimG.do(q)
	}
	fair := p.cfg.FairnessEvery > 0 && p.claims.Add(1)%uint64(p.cfg.FairnessEvery) == 0
	ls, err := p.claimJobs(q, store.ClaimOptions{Lease: p.cfg.Lease, WorkerID: p.cfg.ID, Fair: fair}, 1)
	if err != nil {
		return nil, err
	}
	if len(ls) == 0 {
		return nil, store.ErrNoJob
	}
	return ls[0], nil
}

// claimJobs runs one claim statement with lease tokens chosen here. If the
// statement fails, the claim may still have committed with nobody holding
// the reply, so the tokens are handed back at once with ReleaseClaims;
// otherwise those jobs would sit idle until their leases expired and would
// lose an attempt. If the database cannot be reached for that either, lease
// expiry remains the fallback.
func (p *Pool) claimJobs(q string, o store.ClaimOptions, n int) ([]*store.Lease, error) {
	o.Tokens = store.NewTokens(n)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	p.m.Statements.Inc("claim")
	ls, err := p.claimN(ctx, q, o, n)
	cancel()
	if err != nil {
		p.releaseClaims(o.Tokens, err)
	}
	return ls, err
}

func (p *Pool) releaseClaims(tokens []string, cause error) {
	for i, wait := 0, 50*time.Millisecond; i < 3; i, wait = i+1, wait*4 {
		if p.tryRelease(tokens, cause.Error()) {
			return
		}
		time.Sleep(wait)
	}
	// The database is unreachable. Keep the tokens and let the reap loop
	// retry until the leases would have expired anyway; after that the
	// reaper owns these jobs.
	p.pmu.Lock()
	p.pending = append(p.pending, pendingRelease{tokens: tokens, cause: cause.Error(), until: time.Now().Add(p.cfg.Lease)})
	p.pmu.Unlock()
	p.log.Warn("could not release a possibly committed claim yet; will retry until its leases expire", "err", cause)
}

type pendingRelease struct {
	tokens []string
	cause  string
	until  time.Time
}

func (p *Pool) tryRelease(tokens []string, cause string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	n, err := p.releaseFn(ctx, tokens, "claim reply lost: "+cause)
	cancel()
	if err != nil {
		return false
	}
	if n > 0 {
		p.m.ClaimsRecovered.Add(float64(n))
		p.log.Warn("claim committed but its reply was lost; released the jobs", "jobs", n, "err", cause)
	}
	return true
}

// retryReleases runs on the reap loop's timer.
func (p *Pool) retryReleases() {
	p.pmu.Lock()
	list := p.pending
	p.pending = nil
	p.pmu.Unlock()
	var keep []pendingRelease
	for _, r := range list {
		if time.Now().After(r.until) {
			continue // expired: the reaper recovers these jobs
		}
		if !p.tryRelease(r.tokens, r.cause) {
			keep = append(keep, r)
		}
	}
	if keep != nil {
		p.pmu.Lock()
		p.pending = append(p.pending, keep...)
		p.pmu.Unlock()
	}
}

// claimBatch claims for every queued request with one statement per queue.
// Fairness is kept by count: if the batch crosses k multiples of
// FairnessEvery, k of its jobs are taken oldest-first, as k separate fair
// claims would have been.
func (p *Pool) claimBatch(batch []*groupReq[string, *store.Lease]) {
	byQueue := map[string][]*groupReq[string, *store.Lease]{}
	var order []string
	for _, r := range batch {
		if byQueue[r.in] == nil {
			order = append(order, r.in)
		}
		byQueue[r.in] = append(byQueue[r.in], r)
	}
	for _, q := range order {
		reqs := byQueue[q]
		n := len(reqs)
		fair := 0
		if every := uint64(p.cfg.FairnessEvery); p.cfg.FairnessEvery > 0 {
			end := p.claims.Add(uint64(n))
			fair = int(end/every - (end-uint64(n))/every)
		}
		var got []*store.Lease
		var err error
		o := store.ClaimOptions{Lease: p.cfg.Lease, WorkerID: p.cfg.ID}
		if fair > 0 {
			o.Fair = true
			got, err = p.claimJobs(q, o, fair)
			o.Fair = false
		}
		if err == nil && len(got) < n {
			var more []*store.Lease
			more, err = p.claimJobs(q, o, n-len(got))
			got = append(got, more...)
		}
		for i, r := range reqs {
			switch {
			case i < len(got):
				r.out = got[i] // leases already claimed are handed out even if a later statement failed
			case err != nil:
				r.err = err
			default:
				r.err = store.ErrNoJob
			}
		}
	}
}

// completeBatch completes every queued lease in one statement.
func (p *Pool) completeBatch(batch []*groupReq[*store.Lease, struct{}]) {
	ls := make([]*store.Lease, len(batch))
	for i, r := range batch {
		ls[i] = r.in
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	p.m.Statements.Inc("complete")
	errs, err := p.s.CompleteMany(ctx, ls)
	for i, r := range batch {
		if err != nil {
			r.err = err
		} else {
			r.err = errs[i]
		}
	}
}

type attempt struct {
	lost      atomic.Bool
	cancelReq atomic.Bool
}

func (p *Pool) handler(q string) Handler {
	if h := p.handlers[q]; h != nil {
		return h
	}
	return p.handlers["*"]
}

func (p *Pool) call(ctx context.Context, l *store.Lease) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panic: %v\n%s", r, debug.Stack())
		}
	}()
	return p.handler(l.Queue)(ctx, &Job{Lease: l, s: p.s})
}

// run executes one claimed job. claimStarted is taken before the claim was
// sent, so the local lease deadline is never later than the database's.
func (p *Pool) run(hctx context.Context, l *store.Lease, claimStarted time.Time) {
	p.m.Claims.Inc(l.Queue)
	p.m.QueueWait.Observe(l.QueueWait.Seconds(), l.Queue)
	p.m.InFlight.Set(float64(p.inFlight.Add(1)), l.Queue)
	defer func() { p.m.InFlight.Set(float64(p.inFlight.Add(-1)), l.Queue) }()

	jctx, cancel := context.WithCancelCause(hctx)
	defer cancel(nil)
	var st attempt
	stop, hbDone := make(chan struct{}), make(chan struct{})
	go p.heartbeat(l, claimStarted, cancel, &st, stop, hbDone)
	start := time.Now()
	herr := p.call(jctx, l)
	elapsed := time.Since(start)
	close(stop)
	<-hbDone
	if p.cfg.AfterHandler != nil {
		p.cfg.AfterHandler(l) // heartbeats are stopped: a stall here lets the lease expire
	}
	shutdown := errors.Is(context.Cause(hctx), ErrShutdown)
	outcome, ferr := p.finish(l, herr, &st, shutdown)
	p.m.HandlerSeconds.Observe(elapsed.Seconds(), l.Queue)
	p.m.Finished.Inc(l.Queue, outcome)
	if errors.Is(ferr, store.ErrLeaseLost) {
		p.m.StaleAcks.Inc(l.Queue)
		p.log.Warn("result rejected: another worker owns this job now", "job", l.ID, "attempt", l.AttemptSeq)
	} else if ferr != nil {
		p.m.DBErrors.Inc("finish")
		p.log.Error("could not record result; lease will expire and the job will be retried", "job", l.ID, "err", ferr)
	}
	errText := ""
	if herr != nil {
		errText = herr.Error()
	}
	p.cfg.Tracer.Emit(obs.Span{Name: "relayq.attempt", TraceID: l.Queue + "/" + l.Key, JobID: l.ID, Attempt: l.AttemptSeq,
		Queue: l.Queue, Worker: p.cfg.ID, Start: start, DurationM: float64(elapsed.Microseconds()) / 1000,
		QueueWait: float64(l.QueueWait.Microseconds()) / 1000, Outcome: outcome, Error: errText})
}

// finish writes the attempt result, retrying transient database errors while
// the lease could still be valid.
func (p *Pool) finish(l *store.Lease, herr error, st *attempt, shutdown bool) (string, error) {
	var outcome string
	var op func(ctx context.Context) error
	switch {
	case herr == nil:
		outcome = "succeeded"
		op = func(ctx context.Context) error {
			if p.cfg.NoCompleteBatch {
				p.m.Statements.Inc("complete")
				return p.s.Complete(ctx, l)
			}
			_, err := p.doneG.do(l)
			return err
		}
	case shutdown && !IsPermanent(herr):
		outcome = "released"
		op = func(ctx context.Context) error { return p.s.Release(ctx, l, "worker shutdown") }
	default:
		perm := IsPermanent(herr)
		outcome = "retry"
		if perm {
			outcome = "permanent"
		} else if st.cancelReq.Load() {
			outcome = "cancelled"
		}
		delay := p.retryDelay(l.Attempts)
		op = func(ctx context.Context) error {
			_, err := p.s.Fail(ctx, l, store.FailParams{Err: truncate(herr.Error(), 2000), Permanent: perm, Delay: delay})
			return err
		}
	}
	deadline := time.Now().Add(p.cfg.Lease)
	var err error
	for try := 0; try < 4; try++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = op(ctx)
		cancel()
		if err == nil || !store.IsTransient(err) || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Duration(100<<try) * time.Millisecond)
	}
	if errors.Is(err, store.ErrLeaseLost) {
		outcome = "lease_lost"
	}
	return outcome, err
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// heartbeat renews the lease every Lease*HeartbeatFraction. A renewal that
// reports the token gone cancels the handler with ErrLeaseLost. If renewals
// fail with database errors until the locally tracked deadline passes, the
// worker assumes ownership is gone and cancels too: it cannot prove otherwise.
func (p *Pool) heartbeat(l *store.Lease, claimStarted time.Time, cancel context.CancelCauseFunc, st *attempt, stop, done chan struct{}) {
	defer close(done)
	interval := time.Duration(float64(p.cfg.Lease) * p.cfg.HeartbeatFraction)
	deadline := claimStarted.Add(p.cfg.Lease)
	// Never sleep past the local deadline: the handler must be cancelled
	// before the database could hand the job to someone else.
	wait := func(d time.Duration) time.Duration { return max(min(d, time.Until(deadline)), 0) }
	t := time.NewTimer(wait(interval))
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-p.abandon:
			return
		case <-t.C:
		}
		sent := time.Now()
		remaining := deadline.Sub(sent)
		if remaining <= 0 {
			st.lost.Store(true)
			p.m.LeaseLost.Inc(l.Queue)
			cancel(ErrLeaseLost)
			return
		}
		ctx, c := context.WithTimeout(context.Background(), min(interval, remaining))
		cancelReq, err := p.renew(ctx, l, p.cfg.Lease)
		c()
		switch {
		case err == nil:
			deadline = sent.Add(p.cfg.Lease)
			if cancelReq && !st.cancelReq.Swap(true) {
				cancel(ErrCancelRequested)
			}
			t.Reset(wait(interval))
		case errors.Is(err, store.ErrLeaseLost):
			st.lost.Store(true)
			p.m.LeaseLost.Inc(l.Queue)
			cancel(ErrLeaseLost)
			return
		default:
			p.m.HeartbeatFails.Inc(l.Queue)
			p.log.Warn("heartbeat failed", "job", l.ID, "err", err, "lease_left", time.Until(deadline).Round(time.Millisecond))
			t.Reset(wait(max(interval/4, 10*time.Millisecond)))
		}
	}
}

func (p *Pool) reapLoop(ctx context.Context) {
	wait := p.cfg.ReapInterval
	for sleep(ctx, p.jitter(wait, 0.2)) {
		p.retryReleases()
		rctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		r, err := p.s.Reap(rctx, store.ReapParams{Batch: p.cfg.ReapBatch, RetryBase: p.cfg.RetryBase, RetryCap: p.cfg.RetryCap})
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			p.m.DBErrors.Inc("reap")
			wait = min(wait*2, 10*time.Second)
			p.log.Warn("reap failed; backing off", "err", err, "wait", wait)
			continue
		}
		wait = p.cfg.ReapInterval
		if r.Expired > 0 {
			p.m.Reaped.Add(float64(r.Expired))
			p.log.Info("reaped expired leases", "count", r.Expired)
		}
	}
}

func (p *Pool) scheduleLoop(ctx context.Context) {
	wait := time.Second
	for sleep(ctx, p.jitter(wait, 0.1)) {
		sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		n, err := p.s.RunSchedules(sctx, 20)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			p.m.DBErrors.Inc("schedule")
			wait = min(wait*2, 10*time.Second)
			p.log.Warn("schedule tick failed", "err", err)
			continue
		}
		wait = time.Second
		if n > 0 {
			p.log.Info("enqueued scheduled occurrences", "count", n)
		}
	}
}

func (p *Pool) registryLoop(ctx context.Context) {
	info := store.WorkerInfo{ID: p.cfg.ID, PID: os.Getpid(), Queues: p.cfg.Queues, Concurrency: p.cfg.Concurrency}
	info.Hostname, _ = os.Hostname()
	for {
		hctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := p.s.HeartbeatWorker(hctx, info, int(p.inFlight.Load()), p.stopping.Load()); err != nil && ctx.Err() == nil {
			p.m.DBErrors.Inc("registry")
		}
		cancel()
		if !sleep(ctx, time.Second) {
			return
		}
	}
}

// idleLoop stops claims after two consecutive checks find nothing pending.
func (p *Pool) idleLoop(ctx context.Context, stop context.CancelFunc) {
	empty := 0
	for sleep(ctx, p.cfg.PollInterval) {
		qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		n, err := p.s.PendingWithin(qctx, p.cfg.Queues, p.cfg.IdleHorizon)
		cancel()
		if err != nil {
			empty = 0
			continue
		}
		if n == 0 && p.inFlight.Load() == 0 {
			empty++
		} else {
			empty = 0
		}
		if empty >= 2 {
			stop()
			return
		}
	}
}
