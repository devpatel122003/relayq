package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/devpatel122003/relayq/internal/demo"
	"github.com/devpatel122003/relayq/internal/store"
	"github.com/devpatel122003/relayq/internal/testdb"
	"github.com/devpatel122003/relayq/internal/worker"
)

var bg = context.Background()

// TestMain doubles as a crash helper: with RELAYQ_HELPER=crash the test binary
// runs one demo worker that exits with status 42 at the given crash point.
func TestMain(m *testing.M) {
	if os.Getenv("RELAYQ_HELPER") == "crash" {
		s, err := store.Open(bg, os.Getenv("RELAYQ_TEST_DATABASE_URL"), store.Options{Schema: os.Getenv("RELAYQ_HELPER_SCHEMA"), AppName: "relayq-helper"})
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(3)
		}
		p, err := worker.New(s, worker.Config{Queues: []string{"demo"}, Concurrency: 1, Lease: time.Second, PollInterval: 20 * time.Millisecond},
			map[string]worker.Handler{"demo": demo.Handler(demo.Options{Crash: os.Getenv("RELAYQ_HELPER_CRASH")})})
		if err != nil {
			os.Exit(3)
		}
		ctx, cancel := context.WithTimeout(bg, 20*time.Second)
		defer cancel()
		p.Run(ctx)
		os.Exit(4) // the crash point was never reached
	}
	os.Exit(m.Run())
}

func quiet() *slog.Logger {
	if os.Getenv("RELAYQ_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func cfg(queues ...string) worker.Config {
	return worker.Config{Queues: queues, Concurrency: 2, Lease: time.Second, PollInterval: 20 * time.Millisecond,
		ReapInterval: 50 * time.Millisecond, RetryBase: 20 * time.Millisecond, RetryCap: 100 * time.Millisecond,
		DrainTimeout: 5 * time.Second, Logger: quiet(), Seed: 1}
}

func demoHandlers() map[string]worker.Handler {
	return map[string]worker.Handler{"*": demo.Handler(demo.Options{})}
}

func pool(t *testing.T, s *store.Store, c worker.Config, h map[string]worker.Handler) *worker.Pool {
	t.Helper()
	p, err := worker.New(s, c, h)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// drain runs a pool until its queues are empty or the timeout passes.
func drain(t *testing.T, s *store.Store, c worker.Config, h map[string]worker.Handler, timeout time.Duration) *worker.Pool {
	t.Helper()
	c.ExitWhenIdle = true
	p := pool(t, s, c, h)
	ctx, cancel := context.WithTimeout(bg, timeout)
	defer cancel()
	if err := p.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if ctx.Err() != nil {
		t.Fatalf("pool did not drain within %v", timeout)
	}
	return p
}

func enqueue(t *testing.T, s *store.Store, q, key, payload string, opts ...func(*store.EnqueueParams)) int64 {
	t.Helper()
	p := store.EnqueueParams{Queue: q, Key: key, Payload: json.RawMessage(payload)}
	for _, o := range opts {
		o(&p)
	}
	r, err := s.Enqueue(bg, p)
	if err != nil {
		t.Fatal(err)
	}
	return r.ID
}

func timeline(t *testing.T, s *store.Store, id int64) (store.Timeline, map[string]int) {
	t.Helper()
	tl, err := s.Timeline(bg, id)
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[string]int{}
	for _, e := range tl.Events {
		kinds[e.Kind]++
	}
	return tl, kinds
}

func count(t *testing.T, s *store.Store, q string, args ...any) int {
	t.Helper()
	var n int
	if err := s.DB.QueryRow(q, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// A real process exits (status 42, no cleanup) before or after inserting the
// receipt. A second worker takes over after the lease expires. Either way:
// two attempts, one receipt, job succeeded.
func TestCrashedWorkerIsRecovered(t *testing.T) {
	for _, point := range []string{demo.BeforeReceipt, demo.AfterReceipt} {
		t.Run(point, func(t *testing.T) {
			s := testdb.New(t, 4)
			id := enqueue(t, s, "demo", "order-42", `{"amount_cents":700}`)
			cmd := exec.Command(os.Args[0], "-test.run=^$")
			cmd.Env = append(os.Environ(), "RELAYQ_HELPER=crash", "RELAYQ_HELPER_SCHEMA="+s.Schema, "RELAYQ_HELPER_CRASH="+point)
			out, err := cmd.CombinedOutput()
			var ee *exec.ExitError
			if !errors.As(err, &ee) || ee.ExitCode() != 42 {
				t.Fatalf("helper should exit 42, got %v\n%s", err, out)
			}
			j, _ := s.Get(bg, id)
			if j.Status != store.Running || j.AttemptSeq != 1 {
				t.Fatalf("after crash: %s attempt %d", j.Status, j.AttemptSeq)
			}
			wantReceipts := map[string]int{demo.BeforeReceipt: 0, demo.AfterReceipt: 1}[point]
			if n := count(t, s, `select count(*) from receipts`); n != wantReceipts {
				t.Fatalf("receipts after crash: %d", n)
			}
			drain(t, s, cfg("demo"), demoHandlers(), 15*time.Second)
			tl, kinds := timeline(t, s, id)
			if tl.Job.Status != store.Succeeded || tl.Job.AttemptSeq != 2 {
				t.Fatalf("final %s attempts %d", tl.Job.Status, tl.Job.AttemptSeq)
			}
			if n := count(t, s, `select count(*) from receipts`); n != 1 {
				t.Fatalf("receipts: %d", n)
			}
			wantAttempt := map[string]int{demo.BeforeReceipt: 2, demo.AfterReceipt: 1}[point]
			if tl.Receipt == nil || *tl.Receipt.Attempt != wantAttempt {
				t.Fatalf("receipt should come from attempt %d: %+v", wantAttempt, tl.Receipt)
			}
			if kinds["lease_expired"] != 1 || kinds["succeeded"] != 1 {
				t.Fatal(kinds)
			}
			if point == demo.AfterReceipt && kinds["receipt_existed"] != 1 {
				t.Fatal("second attempt should find the receipt", kinds)
			}
		})
	}
}

// A worker stalls after writing the receipt (heartbeats stopped, like a GC
// pause or SIGSTOP). Another worker takes over and finishes. When the first
// resumes, its acknowledgement is rejected by the lease token.
func TestStaleAcknowledgementIsRejected(t *testing.T) {
	s := testdb.New(t, 8)
	id := enqueue(t, s, "demo", "order-7", `7`)
	release := make(chan struct{})
	stalled := make(chan struct{})
	ca := cfg("demo")
	ca.Concurrency = 1
	ca.Lease = 300 * time.Millisecond
	ca.AfterHandler = func(l *store.Lease) {
		close(stalled)
		<-release
	}
	a := pool(t, s, ca, demoHandlers())
	ctxA, stopA := context.WithCancel(bg)
	doneA := make(chan struct{})
	go func() { a.Run(ctxA); close(doneA) }()
	<-stalled
	stopA() // no new claims from A; its in-flight job is still stalled

	drain(t, s, cfg("demo"), demoHandlers(), 10*time.Second)
	close(release)
	<-doneA

	tl, kinds := timeline(t, s, id)
	if tl.Job.Status != store.Succeeded || tl.Job.AttemptSeq != 2 || kinds["stale_ack_rejected"] != 1 {
		t.Fatalf("status %s attempts %d events %v", tl.Job.Status, tl.Job.AttemptSeq, kinds)
	}
	if a.Metrics().StaleAcks.Value("demo") != 1 {
		t.Fatal("stale ack metric")
	}
	if n := count(t, s, `select count(*) from receipts`); n != 1 {
		t.Fatalf("receipts: %d", n)
	}
}

// A handler that runs 4x longer than the lease keeps it by heartbeating.
func TestLongHandlerKeepsLease(t *testing.T) {
	s := testdb.New(t, 4)
	id := enqueue(t, s, "demo", "slow", `{"sleep_ms":2000}`)
	c := cfg("demo")
	c.Lease = 500 * time.Millisecond
	drain(t, s, c, demoHandlers(), 10*time.Second)
	tl, kinds := timeline(t, s, id)
	if tl.Job.Status != store.Succeeded || tl.Job.AttemptSeq != 1 || kinds["lease_expired"] != 0 {
		t.Fatalf("%s attempts=%d %v", tl.Job.Status, tl.Job.AttemptSeq, kinds)
	}
	if tl.Job.Progress == nil {
		t.Fatal("progress was never recorded")
	}
}

func TestPoisonAndPermanentFailures(t *testing.T) {
	s := testdb.New(t, 4)
	poison := enqueue(t, s, "demo", "poison", `"poison"`, func(p *store.EnqueueParams) { p.MaxAttempts = 3 })
	invalid := enqueue(t, s, "demo", "invalid", `"invalid"`)
	drain(t, s, cfg("demo"), demoHandlers(), 10*time.Second)
	tl, kinds := timeline(t, s, poison)
	if tl.Job.Status != store.Dead || tl.Job.Attempts != 3 || kinds["retry_scheduled"] != 2 || kinds["dead"] != 1 {
		t.Fatalf("poison: %s %d %v", tl.Job.Status, tl.Job.Attempts, kinds)
	}
	tl, _ = timeline(t, s, invalid)
	if tl.Job.Status != store.Dead || tl.Job.Attempts != 1 {
		t.Fatalf("invalid: %s %d", tl.Job.Status, tl.Job.Attempts)
	}
	if n := count(t, s, `select count(*) from receipts`); n != 0 {
		t.Fatal("failed jobs wrote receipts")
	}
}

func waitFor(t *testing.T, what string, d time.Duration, f func() bool) {
	t.Helper()
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		if f() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestCancelRunningJobIsCooperative(t *testing.T) {
	s := testdb.New(t, 4)
	id := enqueue(t, s, "demo", "long", `{"sleep_ms":30000}`)
	c := cfg("demo")
	c.Lease = 300 * time.Millisecond
	p := pool(t, s, c, demoHandlers())
	ctx, cancel := context.WithCancel(bg)
	done := make(chan struct{})
	go func() { p.Run(ctx); close(done) }()
	waitFor(t, "running", 5*time.Second, func() bool { j, _ := s.Get(bg, id); return j.Status == store.Running })
	asked := time.Now()
	if st, err := s.Cancel(bg, id); err != nil || st != store.Running {
		t.Fatal(st, err)
	}
	waitFor(t, "cancelled", 5*time.Second, func() bool { j, _ := s.Get(bg, id); return j.Status == store.Cancelled })
	if d := time.Since(asked); d > time.Second {
		t.Fatalf("cancel took %v; expected about one heartbeat (100ms)", d)
	}
	cancel()
	<-done
	if n := count(t, s, `select count(*) from receipts`); n != 0 {
		t.Fatal("cancelled job wrote a receipt")
	}
}

func TestShutdownDrainsThenReleases(t *testing.T) {
	t.Run("finishes in-flight work within the drain timeout", func(t *testing.T) {
		s := testdb.New(t, 4)
		id := enqueue(t, s, "demo", "a", `{"sleep_ms":600}`)
		p := pool(t, s, cfg("demo"), demoHandlers())
		ctx, cancel := context.WithCancel(bg)
		done := make(chan struct{})
		go func() { p.Run(ctx); close(done) }()
		waitFor(t, "running", 5*time.Second, func() bool { j, _ := s.Get(bg, id); return j.Status == store.Running })
		cancel()
		<-done
		if j, _ := s.Get(bg, id); j.Status != store.Succeeded {
			t.Fatal(j.Status)
		}
	})
	t.Run("releases work still running at the drain timeout", func(t *testing.T) {
		s := testdb.New(t, 4)
		id := enqueue(t, s, "demo", "b", `{"sleep_ms":30000}`)
		c := cfg("demo")
		c.DrainTimeout = 200 * time.Millisecond
		p := pool(t, s, c, demoHandlers())
		ctx, cancel := context.WithCancel(bg)
		done := make(chan struct{})
		go func() { p.Run(ctx); close(done) }()
		waitFor(t, "running", 5*time.Second, func() bool { j, _ := s.Get(bg, id); return j.Status == store.Running })
		cancel()
		<-done
		_, kinds := timeline(t, s, id)
		if j, _ := s.Get(bg, id); j.Status != store.Ready || kinds["released"] != 1 {
			t.Fatal(j.Status, kinds)
		}
		if n := count(t, s, `select count(*) from workers`); n != 0 {
			t.Fatal("worker row not removed on clean exit")
		}
	})
}

// Every connection of the worker pool is killed mid-run. The pool backs off,
// reconnects and finishes every job without crashing.
func TestSurvivesConnectionLoss(t *testing.T) {
	admin := testdb.New(t, 4)
	victim := testdb.Reopen(t, admin, 6, "relayq-test-victim-"+admin.Schema[len(admin.Schema)-6:])
	keys, payloads := make([]string, 600), make([]string, 600)
	for i := range keys {
		keys[i], payloads[i] = fmt.Sprint(i), `{"sleep_ms":20}`
	}
	ids, err := admin.EnqueueBatch(bg, "demo", keys, payloads)
	if err != nil {
		t.Fatal(err)
	}
	c := cfg("demo")
	c.Concurrency = 4
	p := pool(t, victim, c, demoHandlers())
	ctx, cancel := context.WithTimeout(bg, 60*time.Second)
	defer cancel()
	c.ExitWhenIdle = true
	p = pool(t, victim, c, demoHandlers())
	done := make(chan struct{})
	go func() { p.Run(ctx); close(done) }()
	killed := 0
	for i := 0; i < 3; i++ {
		time.Sleep(150 * time.Millisecond)
		var n int
		admin.DB.QueryRow(`select count(pg_terminate_backend(pid)) from pg_stat_activity where application_name=$1`, "relayq-test-victim-"+admin.Schema[len(admin.Schema)-6:]).Scan(&n)
		killed += n
	}
	<-done
	if ctx.Err() != nil {
		t.Fatal("pool did not finish after connection loss")
	}
	if killed == 0 {
		t.Fatal("test did not terminate any connections")
	}
	counts, _ := admin.StatusCounts(bg, ids)
	if counts[store.Succeeded] != len(ids) {
		t.Fatalf("after %d terminated connections: %v", killed, counts)
	}
	if n := count(t, admin, `select count(*) from receipts`); n != len(ids) {
		t.Fatalf("receipts %d", n)
	}
	m := p.Metrics()
	t.Logf("terminated %d connections; errors seen: claim=%v finish=%v heartbeat=%v retries=%d", killed,
		m.DBErrors.Value("claim"), m.DBErrors.Value("finish"), m.HeartbeatFails.Value("demo"),
		count(t, admin, `select count(*) from job_events where kind='retry_scheduled'`))
}

// One low-priority job sits behind a stream of higher-priority jobs. With
// fairness every 5th claim, it runs by claim 5; without, it runs last.
func TestPriorityFairness(t *testing.T) {
	for _, every := range []int{5, -1} {
		t.Run(fmt.Sprintf("every=%d", every), func(t *testing.T) {
			s := testdb.New(t, 4)
			low := enqueue(t, s, "q", "low", `1`)
			time.Sleep(5 * time.Millisecond)
			for i := 0; i < 30; i++ {
				enqueue(t, s, "q", fmt.Sprint("high-", i), `1`, func(p *store.EnqueueParams) { p.Priority = 10 })
			}
			var order []int64
			var mu sync.Mutex
			h := map[string]worker.Handler{"q": func(ctx context.Context, j *worker.Job) error {
				mu.Lock()
				order = append(order, j.ID)
				mu.Unlock()
				return nil
			}}
			c := cfg("q")
			c.Concurrency = 1
			c.FairnessEvery = every
			drain(t, s, c, h, 10*time.Second)
			pos := -1
			for i, id := range order {
				if id == low {
					pos = i + 1
				}
			}
			if every == 5 && pos > 5 {
				t.Fatalf("low-priority job ran at claim %d", pos)
			}
			if every == -1 && pos != 31 {
				t.Fatalf("without fairness expected last (31), got %d", pos)
			}
		})
	}
}

func TestPerQueueConcurrencyLimit(t *testing.T) {
	s := testdb.New(t, 8)
	for i := 0; i < 6; i++ {
		enqueue(t, s, "slow", fmt.Sprint(i), `1`)
	}
	var cur, peak atomic.Int32
	h := map[string]worker.Handler{"slow": func(ctx context.Context, j *worker.Job) error {
		n := cur.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
		cur.Add(-1)
		return nil
	}}
	c := cfg("slow")
	c.Concurrency = 4
	c.QueueLimits = map[string]int{"slow": 2}
	drain(t, s, c, h, 10*time.Second)
	if peak.Load() != 2 {
		t.Fatalf("peak concurrency %d, want 2", peak.Load())
	}
}

func TestRecurringScheduleRunsOncePerOccurrence(t *testing.T) {
	s := testdb.New(t, 8)
	if err := s.UpsertSchedule(bg, store.Schedule{Name: "tick", Queue: "demo", Payload: json.RawMessage(`{"report":true}`), Interval: time.Second}); err != nil {
		t.Fatal(err)
	}
	// Two worker processes both run the scheduler. Each checks about once a
	// second (with jitter) and occurrences sit on a one-second grid, so a
	// check can land just before an occurrence is due. 3.6s leaves every
	// pool at least one check after the second occurrence comes due.
	ctx, cancel := context.WithTimeout(bg, 3600*time.Millisecond)
	defer cancel()
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		c := cfg("demo")
		c.Schedules = true
		p := pool(t, s, c, demoHandlers())
		wg.Add(1)
		go func() { defer wg.Done(); p.Run(ctx) }()
	}
	wg.Wait()
	n := count(t, s, `select count(*) from jobs where schedule_name='tick'`)
	distinct := count(t, s, `select count(distinct key) from jobs where schedule_name='tick'`)
	if n < 2 || n > 5 || n != distinct {
		t.Fatalf("occurrences=%d distinct=%d", n, distinct)
	}
	if done := count(t, s, `select count(*) from jobs where schedule_name='tick' and status='succeeded'`); done < 2 {
		t.Fatalf("only %d occurrences ran", done)
	}
}

// Producers keep enqueuing while one worker stalls on every 10th job. The
// independent reaper recovers stalled jobs before producers stop, and every
// accepted ID ends succeeded with exactly one receipt.
func TestReapingUnderContinuousTraffic(t *testing.T) {
	s := testdb.New(t, 12)
	var mu sync.Mutex
	var accepted []int64
	producersDone := make(chan time.Time)
	go func() {
		for i := 0; i < 300; i++ {
			r, err := s.Enqueue(bg, store.EnqueueParams{Queue: "demo", Key: fmt.Sprint("k", i), Payload: json.RawMessage(`1`)})
			if err != nil {
				t.Error(err)
				break
			}
			mu.Lock()
			accepted = append(accepted, r.ID)
			mu.Unlock()
			time.Sleep(8 * time.Millisecond)
		}
		producersDone <- time.Now()
	}()
	release := make(chan struct{})
	var stalls atomic.Int32
	cs := cfg("demo")
	cs.Lease = 300 * time.Millisecond
	cs.AfterHandler = func(l *store.Lease) {
		if l.ID%10 == 0 && l.AttemptSeq == 1 {
			stalls.Add(1)
			<-release
		}
	}
	cs.Concurrency = 8
	stally := pool(t, s, cs, demoHandlers())
	ch := cfg("demo")
	healthy := pool(t, s, ch, demoHandlers())
	ctx, cancel := context.WithCancel(bg)
	var wg sync.WaitGroup
	for _, p := range []*worker.Pool{stally, healthy} {
		wg.Add(1)
		go func() { defer wg.Done(); p.Run(ctx) }()
	}
	end := <-producersDone
	waitFor(t, "all jobs finished", 20*time.Second, func() bool {
		n, _ := s.PendingCount(bg, []string{"demo"})
		return n == 0
	})
	close(release)
	cancel()
	wg.Wait()
	mu.Lock()
	ids := accepted
	mu.Unlock()
	counts, _ := s.StatusCounts(bg, ids)
	if len(ids) != 300 || counts[store.Succeeded] != 300 {
		t.Fatalf("accepted %d, final %v", len(ids), counts)
	}
	if n := count(t, s, `select count(*) from receipts`); n != 300 {
		t.Fatalf("receipts %d", n)
	}
	expired := count(t, s, `select count(*) from job_events where kind='lease_expired'`)
	during := count(t, s, `select count(*) from job_events where kind='lease_expired' and at < $1`, end)
	if expired == 0 || int(stalls.Load()) != expired || during == 0 {
		t.Fatalf("stalls=%d expired=%d expired-while-producing=%d", stalls.Load(), expired, during)
	}
	t.Logf("stalls=%d, reaped while producers active=%d", stalls.Load(), during)
}

func TestRetryDelayIsCappedWithJitter(t *testing.T) {
	base, cap := 100*time.Millisecond, time.Second
	for attempt, want := range map[int]time.Duration{1: 100 * time.Millisecond, 2: 200 * time.Millisecond, 4: 800 * time.Millisecond, 9: time.Second} {
		lo := worker.RetryDelay(attempt, base, cap, 0)
		hi := worker.RetryDelay(attempt, base, cap, 0.999999)
		if lo != want/2 || hi > want || hi < want*99/100 {
			t.Errorf("attempt %d: [%v,%v] want [%v,%v)", attempt, lo, hi, want/2, want)
		}
	}
	if !worker.IsPermanent(fmt.Errorf("wrapped: %w", worker.Permanent(errors.New("x")))) || worker.IsPermanent(errors.New("x")) {
		t.Fatal("IsPermanent")
	}
}

// Full profile only (scripts/restart-test.sh): PostgreSQL itself is restarted
// in immediate mode while jobs run. Workers must back off, reconnect and
// finish every job with one receipt.
func TestSurvivesDatabaseRestart(t *testing.T) {
	restart := os.Getenv("RELAYQ_RESTART_CMD")
	if restart == "" {
		t.Skip("set RELAYQ_RESTART_CMD (scripts/restart-test.sh does)")
	}
	s := testdb.New(t, 8)
	keys, payloads := make([]string, 1000), make([]string, 1000)
	for i := range keys {
		keys[i], payloads[i] = fmt.Sprint(i), `{"sleep_ms":5}`
	}
	ids, err := s.EnqueueBatch(bg, "demo", keys, payloads)
	if err != nil {
		t.Fatal(err)
	}
	c := cfg("demo")
	c.Concurrency = 4
	c.Lease = 2 * time.Second
	c.ExitWhenIdle = true
	p := pool(t, s, c, demoHandlers())
	ctx, cancel := context.WithTimeout(bg, 3*time.Minute)
	defer cancel()
	done := make(chan struct{})
	go func() { p.Run(ctx); close(done) }()
	time.Sleep(500 * time.Millisecond)
	out, err := exec.Command("sh", "-c", restart).CombinedOutput()
	if err != nil {
		t.Fatalf("restart failed: %v\n%s", err, out)
	}
	t.Log("PostgreSQL restarted")
	<-done
	if ctx.Err() != nil {
		t.Fatal("pool did not finish after the restart")
	}
	counts, err := s.StatusCounts(bg, ids)
	if err != nil {
		t.Fatal(err)
	}
	if counts[store.Succeeded] != len(ids) || count(t, s, `select count(*) from receipts`) != len(ids) {
		t.Fatalf("after restart: %v", counts)
	}
	m := p.Metrics()
	t.Logf("claim errors=%v finish errors=%v heartbeat errors=%v reap errors=%v lease expiries=%d retries=%d",
		m.DBErrors.Value("claim"), m.DBErrors.Value("finish"), m.HeartbeatFails.Value("demo"), m.DBErrors.Value("reap"),
		count(t, s, `select count(*) from job_events where kind='lease_expired'`),
		count(t, s, `select count(*) from job_events where kind='retry_scheduled'`))
}

// A handler that ignores cancellation: after the drain timeout plus one lease,
// Run gives up and the heartbeat must stop, so the lease expires and another
// worker can take the job.
func TestAbandonedHandlerStopsRenewing(t *testing.T) {
	s := testdb.New(t, 4)
	id := enqueue(t, s, "stuck", "k", `1`)
	block := make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(block) })
	h := map[string]worker.Handler{"stuck": func(ctx context.Context, j *worker.Job) error { <-block; return nil }}
	c := cfg("stuck")
	c.Lease = 300 * time.Millisecond
	c.DrainTimeout = 100 * time.Millisecond
	p := pool(t, s, c, h)
	ctx, cancel := context.WithCancel(bg)
	done := make(chan error)
	go func() { done <- p.Run(ctx) }()
	waitFor(t, "running", 5*time.Second, func() bool { j, _ := s.Get(bg, id); return j.Status == store.Running })
	cancel()
	if err := <-done; err == nil {
		t.Fatal("Run should report handlers that ignored cancellation")
	}
	waitFor(t, "lease to expire", 3*time.Second, func() bool {
		var expired bool
		s.DB.QueryRow(`select lease_expires_at < clock_timestamp() from jobs where id=$1`, id).Scan(&expired)
		return expired
	})
	// Let the abandoned handler return. Its late result must be rejected, and
	// the test must not end while that goroutine is still writing: a write
	// racing the schema drop in cleanup deadlocked on CI.
	release.Do(func() { close(block) })
	waitFor(t, "late result rejected", 5*time.Second, func() bool {
		var n int
		s.DB.QueryRow(`select count(*) from job_events where job_id=$1 and kind='stale_ack_rejected'`, id).Scan(&n)
		return n == 1
	})
}

// Batching is the default; the unbatched path (kept for comparison runs)
// must still deliver every job exactly once.
func TestUnbatchedPathStillWorks(t *testing.T) {
	s := testdb.New(t, 8)
	for i := 0; i < 60; i++ {
		enqueue(t, s, "demo", fmt.Sprint("u", i), `1`)
	}
	c := cfg("demo")
	c.Concurrency = 6
	c.NoClaimBatch, c.NoCompleteBatch = true, true
	drain(t, s, c, demoHandlers(), 20*time.Second)
	if n := count(t, s, `select count(*) from jobs where status='succeeded'`); n != 60 {
		t.Fatalf("succeeded %d", n)
	}
	if n := count(t, s, `select count(*) from receipts`); n != 60 {
		t.Fatalf("receipts %d", n)
	}
}

// Drain must not wait for a job scheduled far in the future, but must still
// wait for a retry that is due soon.
func TestDrainIgnoresJobsScheduledLater(t *testing.T) {
	s := testdb.New(t, 4)
	later := enqueue(t, s, "demo", "tomorrow", `{"i":1}`, func(p *store.EnqueueParams) { p.Delay = 24 * time.Hour })
	soon := enqueue(t, s, "demo", "soon", `{"i":2}`, func(p *store.EnqueueParams) { p.Delay = 1500 * time.Millisecond })
	c := cfg("demo")
	c.IdleHorizon = 10 * time.Second
	start := time.Now()
	drain(t, s, c, demoHandlers(), 20*time.Second)
	if took := time.Since(start); took < 1500*time.Millisecond {
		t.Fatalf("drain exited after %v, before the job due in 1.5s ran", took)
	}
	if j, _ := s.Get(bg, soon); j.Status != "succeeded" {
		t.Fatalf("job due soon: %s", j.Status)
	}
	if j, _ := s.Get(bg, later); j.Status != "scheduled" {
		t.Fatalf("job due tomorrow: %s", j.Status)
	}
}

// With LISTEN on, an idle worker picks up a new job right away instead of at
// its next poll. The poll interval here is 5 seconds; the job must start
// well before that. With NoListen the same job waits for the poll.
func TestEnqueueWakesIdleWorker(t *testing.T) {
	for _, listen := range []bool{true, false} {
		s := testdb.New(t, 4)
		c := cfg("demo")
		c.PollInterval = 5 * time.Second
		c.NoListen = !listen
		p := pool(t, s, c, demoHandlers())
		ctx, cancel := context.WithCancel(bg)
		done := make(chan struct{})
		go func() { p.Run(ctx); close(done) }()
		time.Sleep(500 * time.Millisecond) // every slot has polled once and is asleep
		id := enqueue(t, s, "demo", "wake", `{"i":1}`)
		deadline := time.Now().Add(3 * time.Second)
		var j store.Job
		for time.Now().Before(deadline) {
			j, _ = s.Get(bg, id)
			if j.Status == store.Succeeded {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		<-done
		if listen && j.Status != store.Succeeded {
			t.Fatalf("listening worker did not pick up the job within 3s: %s", j.Status)
		}
		if !listen && j.Status == store.Succeeded {
			t.Fatal("control: without LISTEN the job should have waited for the 5s poll")
		}
	}
}

// Jobs that become ready without an enqueue (a delayed job coming due, a
// redriven dead job) also wake a listening worker, instead of waiting for
// its 5 second poll.
func TestDueAndRedrivenJobsWakeIdleWorker(t *testing.T) {
	s := testdb.New(t, 4)
	c := cfg("demo")
	c.PollInterval = 5 * time.Second
	p := pool(t, s, c, demoHandlers())
	ctx, cancel := context.WithCancel(bg)
	done := make(chan struct{})
	go func() { p.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	time.Sleep(500 * time.Millisecond) // every slot has polled once and is asleep

	waitFor := func(what string, id int64, ok func(store.Job) bool) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if j, _ := s.Get(bg, id); ok(j) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		j, _ := s.Get(bg, id)
		t.Fatalf("%s: not picked up within 3s of becoming ready (%s, attempt %d)", what, j.Status, j.AttemptSeq)
	}
	delayed := enqueue(t, s, "demo", "later", `{"i":1}`, func(p *store.EnqueueParams) { p.Delay = 300 * time.Millisecond })
	waitFor("delayed job", delayed, func(j store.Job) bool { return j.Status == store.Succeeded })

	dead := enqueue(t, s, "demo", "poison", `"poison"`, func(p *store.EnqueueParams) { p.MaxAttempts = 1 })
	waitFor("poison job", dead, func(j store.Job) bool { return j.Status == store.Dead })
	time.Sleep(300 * time.Millisecond) // slots idle again
	if err := s.Redrive(bg, dead, "test", "retry"); err != nil {
		t.Fatal(err)
	}
	waitFor("redriven job", dead, func(j store.Job) bool { return j.AttemptSeq == 2 && j.Status == store.Dead })
}

// Several jobs enqueued inside one notification window: the first carries
// the NOTIFY, the rest are covered by the window's later notification, so
// all of them start long before the 5 second poll.
func TestBurstInsideNotifyWindowWakesWorkers(t *testing.T) {
	s := testdb.New(t, 6)
	c := cfg("demo")
	c.Concurrency = 4
	c.PollInterval = 5 * time.Second
	p := pool(t, s, c, demoHandlers())
	ctx, cancel := context.WithCancel(bg)
	done := make(chan struct{})
	go func() { p.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	time.Sleep(500 * time.Millisecond)
	var ids []int64
	for i := 0; i < 5; i++ {
		ids = append(ids, enqueue(t, s, "demo", fmt.Sprint("burst-", i), `{"sleep_ms":200}`))
	}
	deadline := time.Now().Add(3 * time.Second)
	for _, id := range ids {
		for {
			j, _ := s.Get(bg, id)
			if j.Status == store.Succeeded {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("job %d not done within 3s: %s", id, j.Status)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}
