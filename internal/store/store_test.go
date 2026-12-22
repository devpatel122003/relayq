package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/devpatel122003/relayq/internal/store"
	"github.com/devpatel122003/relayq/internal/testdb"
)

var ctx = context.Background()

func enqueue(t *testing.T, s *store.Store, p store.EnqueueParams) store.EnqueueResult {
	t.Helper()
	r, err := s.Enqueue(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func claim(t *testing.T, s *store.Store, q string, lease time.Duration) *store.Lease {
	t.Helper()
	l, err := s.Claim(ctx, q, store.ClaimOptions{Lease: lease, WorkerID: "t"})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func status(t *testing.T, s *store.Store, id int64) store.Job {
	t.Helper()
	j, err := s.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func TestValidAndResettableSchemaNames(t *testing.T) {
	for name, want := range map[string]bool{"relayq_test_ab12": true, "relayq_demo": true, "relayq_bench_x1": true,
		"relayq": false, "public": false, "relayq_testx": false, "relayq_demo_AB": false, "x; drop": false} {
		if got := store.Resettable(name); got != want {
			t.Errorf("Resettable(%q)=%v want %v", name, got, want)
		}
	}
	if store.ValidSchema("a-b") || store.ValidSchema("") || !store.ValidSchema("relayq") {
		t.Error("ValidSchema")
	}
}

func TestOccurrences(t *testing.T) {
	t0 := time.Unix(1000, 0)
	due, next, skipped := store.Occurrences(t0, t0.Add(9500*time.Millisecond), time.Second, store.MissedSkip, 100)
	if len(due) != 1 || !due[0].Equal(t0.Add(9*time.Second)) || !next.Equal(t0.Add(10*time.Second)) || skipped != 9 {
		t.Fatal(due, next, skipped)
	}
	due, next, _ = store.Occurrences(t0, t0.Add(9500*time.Millisecond), time.Second, store.MissedCatchUp, 4)
	if len(due) != 4 || !next.Equal(t0.Add(4*time.Second)) {
		t.Fatal(due, next)
	}
	due, next, _ = store.Occurrences(t0, t0.Add(-time.Second), time.Second, store.MissedSkip, 100)
	if due != nil || !next.Equal(t0) {
		t.Fatal(due, next)
	}
}

// The refusal check must run without destructive SQL: the unmarked database's
// sentinel row and schemas are compared before and after.
func TestRefusesUnmarkedDatabase(t *testing.T) {
	u := os.Getenv("RELAYQ_UNMARKED_DATABASE_URL")
	if u == "" {
		testdb.URL(t) // skip or fail consistently with other integration tests
		t.Skip("set RELAYQ_UNMARKED_DATABASE_URL (scripts/dev-db.sh prints it)")
	}
	s, err := store.Open(ctx, u, store.Options{Schema: "relayq_test_refusal"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	snapshot := func() (rows, schemas int) {
		if err := s.DB.QueryRow(`select count(*) from public.relayq_sentinel`).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		if err := s.DB.QueryRow(`select count(*) from pg_namespace`).Scan(&schemas); err != nil {
			t.Fatal(err)
		}
		return
	}
	r0, n0 := snapshot()
	if err := store.CheckDisposable(ctx, s.DB, true); !errors.Is(err, store.ErrNotDisposable) {
		t.Fatalf("unmarked database accepted: %v", err)
	}
	if err := s.ResetSchema(ctx, true); !errors.Is(err, store.ErrNotDisposable) {
		t.Fatalf("reset on unmarked database: %v", err)
	}
	if err := s.DropSchema(ctx, false); !errors.Is(err, store.ErrNotDisposable) {
		t.Fatalf("drop without opt-in: %v", err)
	}
	if r1, n1 := snapshot(); r1 != r0 || n1 != n0 || r1 == 0 {
		t.Fatalf("state changed: sentinel %d->%d schemas %d->%d", r0, r1, n0, n1)
	}
	// A marked database still refuses without opt-in and for non-test schemas.
	m, err := store.Open(ctx, testdb.URL(t), store.Options{Schema: "relayq"})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.DropSchema(ctx, true); !errors.Is(err, store.ErrNotDisposable) {
		t.Fatalf("production schema name accepted: %v", err)
	}
	if err := store.CheckDisposable(ctx, m.DB, false); !errors.Is(err, store.ErrNotDisposable) {
		t.Fatalf("no opt-in accepted: %v", err)
	}
}

// Upgrade from the original schema.sql (migration 0001) with live data.
func TestUpgradeFromBaseline(t *testing.T) {
	s := testdb.NewAt(t, 4, 1)
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := s.DB.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`insert into jobs(queue,key,payload) values('demo','a','1'),('demo','b','2'),('demo','c','3'),('demo','d','4')`)
	exec(`update jobs set status='completed', attempts=2 where key='a'`) // old trigger logs history
	exec(`update jobs set status='dead', attempts=3 where key='b'`)
	exec(`update jobs set available=now()+interval '1 hour' where key='c'`)
	exec(`insert into receipts values('demo','a')`)
	var hist int
	s.DB.QueryRow(`select count(*) from history`).Scan(&hist)
	if hist != 2 {
		t.Fatalf("baseline trigger wrote %d history rows", hist)
	}
	applied, err := s.Migrate(ctx, 0)
	if err != nil || len(applied) != store.LatestVersion()-1 {
		t.Fatal(applied, err)
	}
	var opts string
	s.DB.QueryRow(`select coalesce(array_to_string(reloptions, ','), '') from pg_class where oid = 'jobs'::regclass`).Scan(&opts)
	if opts != "autovacuum_vacuum_scale_factor=0.02" {
		t.Errorf("jobs reloptions: %q", opts)
	}
	if err := s.RequireCurrent(ctx); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"a": "succeeded", "b": "dead", "c": "scheduled", "d": "ready"}
	for k, st := range want {
		var got string
		var seq int
		s.DB.QueryRow(`select status, attempt_seq from jobs where key=$1`, k).Scan(&got, &seq)
		if got != st {
			t.Errorf("%s: %s want %s", k, got, st)
		}
		if k == "a" && seq != 2 {
			t.Errorf("attempt_seq not carried over: %d", seq)
		}
	}
	var events int
	s.DB.QueryRow(`select count(*) from job_events where detail->>'migrated_from'='history'`).Scan(&events)
	if events != 2 {
		t.Errorf("history rows migrated: %d", events)
	}
	// Migrating again is a no-op.
	if again, err := s.Migrate(ctx, 0); err != nil || len(again) != 0 {
		t.Fatal(again, err)
	}
	// The upgraded data works with the new protocol.
	l := claim(t, s, "demo", time.Second)
	if l.Key != "d" {
		t.Fatalf("claimed %s", l.Key)
	}
	if err := s.Complete(ctx, l); err != nil {
		t.Fatal(err)
	}
}

func TestEnqueueIdempotency(t *testing.T) {
	s := testdb.New(t, 16)
	p := store.EnqueueParams{Queue: "q", Key: "k", Payload: json.RawMessage(`{"a":1,"b":[1,2]}`)}
	var wg sync.WaitGroup
	ids := make(chan int64, 16)
	created := make(chan bool, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := s.Enqueue(ctx, p)
			if err != nil {
				t.Error(err)
				return
			}
			ids <- r.ID
			created <- r.Created
		}()
	}
	wg.Wait()
	close(ids)
	close(created)
	first := int64(0)
	for id := range ids {
		if first == 0 {
			first = id
		}
		if id != first {
			t.Fatalf("concurrent enqueue returned ids %d and %d", first, id)
		}
	}
	n := 0
	for c := range created {
		if c {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("%d calls reported created", n)
	}
	// Same JSON, different formatting: still a duplicate.
	r := enqueue(t, s, store.EnqueueParams{Queue: "q", Key: "k", Payload: json.RawMessage(`{"b":[1,2], "a":1}`)})
	if r.ID != first || r.Created {
		t.Fatal(r)
	}
	if _, err := s.Enqueue(ctx, store.EnqueueParams{Queue: "q", Key: "k", Payload: json.RawMessage(`{"a":2}`)}); !errors.Is(err, store.ErrConflict) {
		t.Fatal(err)
	}
	// Same key on another queue is a different job.
	if r := enqueue(t, s, store.EnqueueParams{Queue: "other", Key: "k", Payload: json.RawMessage(`1`)}); r.ID == first || !r.Created {
		t.Fatal(r)
	}
}

func TestDelayedJobsWaitUntilDue(t *testing.T) {
	s := testdb.New(t, 4)
	r := enqueue(t, s, store.EnqueueParams{Queue: "q", Key: "later", Payload: json.RawMessage(`1`), Delay: time.Hour})
	if r.Status != store.Scheduled {
		t.Fatal(r)
	}
	if _, err := s.Claim(ctx, "q", store.ClaimOptions{Lease: time.Second}); !errors.Is(err, store.ErrNoJob) {
		t.Fatal(err)
	}
	s.DB.Exec(`update jobs set run_at=now() where id=$1`, r.ID)
	if l := claim(t, s, "q", time.Second); l.ID != r.ID {
		t.Fatal(l.ID)
	}
}

func TestClaimOrderAndFairness(t *testing.T) {
	s := testdb.New(t, 4)
	low := enqueue(t, s, store.EnqueueParams{Queue: "q", Key: "low", Payload: json.RawMessage(`1`)})
	time.Sleep(5 * time.Millisecond)
	high := enqueue(t, s, store.EnqueueParams{Queue: "q", Key: "high", Payload: json.RawMessage(`1`), Priority: 5})
	enqueue(t, s, store.EnqueueParams{Queue: "other", Key: "x", Payload: json.RawMessage(`1`), Priority: 9})
	if l := claim(t, s, "q", time.Second); l.ID != high.ID {
		t.Fatal("priority order", l.Key)
	}
	s.DB.Exec(`update jobs set status='ready' where id=$1`, high.ID)
	l, err := s.Claim(ctx, "q", store.ClaimOptions{Lease: time.Second, Fair: true})
	if err != nil || l.ID != low.ID {
		t.Fatal("fair claim should take the oldest due job", err)
	}
}

func TestLeaseFencing(t *testing.T) {
	s := testdb.New(t, 4)
	r := enqueue(t, s, store.EnqueueParams{Queue: "q", Key: "k", Payload: json.RawMessage(`1`)})
	a := claim(t, s, "q", time.Second)
	if _, err := s.Claim(ctx, "q", store.ClaimOptions{Lease: time.Second}); !errors.Is(err, store.ErrNoJob) {
		t.Fatal("second claim while leased", err)
	}
	if c, err := s.Renew(ctx, a, time.Second); err != nil || c {
		t.Fatal(c, err)
	}
	if err := s.Progress(ctx, a, map[string]int{"done": 1}); err != nil {
		t.Fatal(err)
	}
	s.DB.Exec(`update jobs set lease_expires_at=now()-interval '1 ms' where id=$1`, r.ID)
	if _, err := s.Renew(ctx, a, time.Second); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatal("renew after expiry", err)
	}
	res, err := s.Reap(ctx, store.ReapParams{RetryBase: time.Millisecond, RetryCap: time.Millisecond})
	if err != nil || res.Expired != 1 {
		t.Fatal(res, err)
	}
	time.Sleep(5 * time.Millisecond)
	b := claim(t, s, "q", time.Second)
	if b.Token == a.Token || b.AttemptSeq != 2 {
		t.Fatal(b)
	}
	if err := s.Complete(ctx, a); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatal("stale ack accepted", err)
	}
	if _, err := s.Fail(ctx, a, store.FailParams{Err: "x"}); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatal("stale fail accepted", err)
	}
	if err := s.Complete(ctx, b); err != nil {
		t.Fatal(err)
	}
	tl, err := s.Timeline(ctx, r.ID)
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[string]int{}
	for _, e := range tl.Events {
		kinds[e.Kind]++
	}
	if kinds["lease_expired"] != 1 || kinds["stale_ack_rejected"] != 2 || kinds["succeeded"] != 1 {
		t.Fatal(kinds)
	}
	if len(tl.Attempts) != 2 || *tl.Attempts[0].Outcome != "expired" || *tl.Attempts[1].Outcome != "succeeded" {
		t.Fatal(tl.Attempts)
	}
}

func TestFailRetryAndCap(t *testing.T) {
	s := testdb.New(t, 4)
	r := enqueue(t, s, store.EnqueueParams{Queue: "q", Key: "k", Payload: json.RawMessage(`1`), MaxAttempts: 2})
	l := claim(t, s, "q", time.Second)
	st, err := s.Fail(ctx, l, store.FailParams{Err: "boom", Delay: time.Hour})
	if err != nil || st != store.Scheduled {
		t.Fatal(st, err)
	}
	s.DB.Exec(`update jobs set run_at=now() where id=$1`, r.ID)
	l = claim(t, s, "q", time.Second)
	if st, err := s.Fail(ctx, l, store.FailParams{Err: "boom"}); err != nil || st != store.Dead {
		t.Fatal(st, err)
	}
	if err := s.Redrive(ctx, r.ID, "test", "fixed"); err != nil {
		t.Fatal(err)
	}
	if j := status(t, s, r.ID); j.Status != store.Ready || j.Attempts != 0 || j.AttemptSeq != 2 || j.RedriveCount != 1 {
		t.Fatal(j)
	}
	if err := s.Redrive(ctx, r.ID, "test", "again"); !errors.Is(err, store.ErrNotDead) {
		t.Fatal(err)
	}
	l = claim(t, s, "q", time.Second)
	if l.AttemptSeq != 3 {
		t.Fatal(l.AttemptSeq)
	}
	if st, err := s.Fail(ctx, l, store.FailParams{Err: "bad input", Permanent: true}); err != nil || st != store.Dead {
		t.Fatal(st, err)
	}
}

func TestCancel(t *testing.T) {
	s := testdb.New(t, 4)
	a := enqueue(t, s, store.EnqueueParams{Queue: "q", Key: "a", Payload: json.RawMessage(`1`)})
	if st, err := s.Cancel(ctx, a.ID); err != nil || st != store.Cancelled {
		t.Fatal(st, err)
	}
	if st, err := s.Cancel(ctx, a.ID); !errors.Is(err, store.ErrFinished) || st != store.Cancelled {
		t.Fatal(st, err)
	}
	if _, err := s.Cancel(ctx, 999999); !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}
	// Running: the cancel is a request the worker sees on renew.
	b := enqueue(t, s, store.EnqueueParams{Queue: "q", Key: "b", Payload: json.RawMessage(`1`)})
	l := claim(t, s, "q", time.Second)
	if st, err := s.Cancel(ctx, b.ID); err != nil || st != store.Running {
		t.Fatal(st, err)
	}
	if c, err := s.Renew(ctx, l, time.Second); err != nil || !c {
		t.Fatal("renew should report cancel", c, err)
	}
	// Completion that wins the race is reported as succeeded.
	if err := s.Complete(ctx, l); err != nil {
		t.Fatal(err)
	}
	if j := status(t, s, b.ID); j.Status != store.Succeeded || !j.CancelRequested {
		t.Fatal(j)
	}
	// A failing handler after a cancel request ends cancelled, not retried.
	c := enqueue(t, s, store.EnqueueParams{Queue: "q", Key: "c", Payload: json.RawMessage(`1`)})
	l = claim(t, s, "q", time.Second)
	s.Cancel(ctx, c.ID)
	if st, err := s.Fail(ctx, l, store.FailParams{Err: "context canceled", Delay: time.Second}); err != nil || st != store.Cancelled {
		t.Fatal(st, err)
	}
}

func TestReapBoundedBatches(t *testing.T) {
	s := testdb.New(t, 4)
	keys := make([]string, 25)
	payloads := make([]string, 25)
	for i := range keys {
		keys[i] = string(rune('a' + i))
		payloads[i] = "1"
	}
	if _, err := s.EnqueueBatch(ctx, "q", keys, payloads); err != nil {
		t.Fatal(err)
	}
	s.DB.Exec(`update jobs set status='running', attempts=1, attempt_seq=1, lease_token=gen_random_uuid(), lease_expires_at=now()-interval '1 s'`)
	s.DB.Exec(`insert into job_attempts(job_id,attempt,eligible_at,started_at) select id,1,now(),now() from jobs`)
	r, err := s.Reap(ctx, store.ReapParams{Batch: 10, MaxRounds: 2})
	if err != nil || r.Expired != 20 {
		t.Fatal("first call should stop after 2 rounds of 10", r, err)
	}
	r, err = s.Reap(ctx, store.ReapParams{Batch: 10, MaxRounds: 2})
	if err != nil || r.Expired != 5 {
		t.Fatal(r, err)
	}
}

func TestSchedulesMissedRunsAndRacingSchedulers(t *testing.T) {
	s := testdb.New(t, 8)
	var now time.Time
	s.DB.QueryRow(`select date_trunc('second', now())`).Scan(&now)
	start := now.Add(-10 * time.Second)
	for _, sc := range []store.Schedule{
		{Name: "skip", Queue: "cron", Payload: json.RawMessage(`{"s":1}`), Interval: time.Second, NextRunAt: start, MissedPolicy: store.MissedSkip},
		{Name: "catch", Queue: "cron", Payload: json.RawMessage(`{"s":2}`), Interval: time.Second, NextRunAt: start, MissedPolicy: store.MissedCatchUp, MaxCatchUp: 5},
	} {
		if err := s.UpsertSchedule(ctx, sc); err != nil {
			t.Fatal(err)
		}
	}
	// Two schedulers race; locking plus occurrence keys keep one job per occurrence.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); s.RunSchedules(ctx, 10) }()
	}
	wg.Wait()
	count := func(name string) int {
		var n int
		s.DB.QueryRow(`select count(*) from jobs where schedule_name=$1`, name).Scan(&n)
		return n
	}
	if n := count("skip"); n != 1 {
		t.Fatalf("skip policy enqueued %d", n)
	}
	if n := count("catch"); n != 5 && n != 10 {
		// 5 per tick; racing schedulers that run after the first commit may take
		// the next 5 too. Either way no occurrence repeats.
		t.Fatalf("catch_up enqueued %d", n)
	}
	var dupes int
	s.DB.QueryRow(`select count(*) from (select key from jobs group by queue,key having count(*)>1) d`).Scan(&dupes)
	if dupes != 0 {
		t.Fatal("duplicate occurrence")
	}
	sc, _ := s.GetSchedule(ctx, "skip")
	if !sc.NextRunAt.After(now) {
		t.Fatalf("skip next_run_at %v not after now %v", sc.NextRunAt, now)
	}
}

// Review fixes (regressions).

func TestReleaseGivesTheAttemptBack(t *testing.T) {
	s := testdb.New(t, 4)
	r := enqueue(t, s, store.EnqueueParams{Queue: "q", Key: "k", Payload: json.RawMessage(`1`), MaxAttempts: 1})
	l := claim(t, s, "q", time.Second)
	if err := s.Release(ctx, l, "shutdown"); err != nil {
		t.Fatal(err)
	}
	if j := status(t, s, r.ID); j.Status != store.Ready || j.Attempts != 0 || j.AttemptSeq != 1 {
		t.Fatalf("after release: %s attempts=%d seq=%d", j.Status, j.Attempts, j.AttemptSeq)
	}
	// The one real attempt is still available: a retryable failure now hits the cap.
	l = claim(t, s, "q", time.Second)
	if st, err := s.Fail(ctx, l, store.FailParams{Err: "x"}); err != nil || st != store.Dead || l.AttemptSeq != 2 {
		t.Fatal(st, err, l.AttemptSeq)
	}
}

func TestRetriedWriteAfterLostReplyIsNotStale(t *testing.T) {
	s := testdb.New(t, 4)
	r := enqueue(t, s, store.EnqueueParams{Queue: "q", Key: "k", Payload: json.RawMessage(`1`)})
	l := claim(t, s, "q", time.Second)
	if err := s.Complete(ctx, l); err != nil {
		t.Fatal(err)
	}
	// Same write again, as a worker does when the first reply was lost.
	if err := s.Complete(ctx, l); err != nil {
		t.Fatalf("retry of a committed write reported %v", err)
	}
	tl, _ := s.Timeline(ctx, r.ID)
	for _, e := range tl.Events {
		if e.Kind == "stale_ack_rejected" {
			t.Fatal("false stale_ack_rejected event")
		}
	}
}

func TestCancelWinsOverPermanentFailure(t *testing.T) {
	s := testdb.New(t, 4)
	r := enqueue(t, s, store.EnqueueParams{Queue: "q", Key: "k", Payload: json.RawMessage(`1`)})
	l := claim(t, s, "q", time.Second)
	s.Cancel(ctx, r.ID)
	if st, err := s.Fail(ctx, l, store.FailParams{Err: "bad", Permanent: true}); err != nil || st != store.Cancelled {
		t.Fatal(st, err)
	}
}

// A batched completion is fenced row by row: the stale lease in the middle is
// rejected and left alone, the others succeed, and replaying the same batch
// (a lost reply) reports success for the rows this attempt already finished.
func TestCompleteManyFencesEachRow(t *testing.T) {
	s := testdb.New(t, 4)
	for _, k := range []string{"a", "b", "c"} {
		enqueue(t, s, store.EnqueueParams{Queue: "q", Key: k, Payload: json.RawMessage(`1`)})
	}
	ls, err := s.ClaimN(ctx, "q", store.ClaimOptions{Lease: time.Minute}, 3)
	if err != nil || len(ls) != 3 {
		t.Fatal(len(ls), err)
	}
	stale := *ls[1]
	stale.Token = "00000000-0000-0000-0000-000000000000" // a token from an older attempt
	batch := []*store.Lease{ls[0], &stale, ls[2]}
	errs, err := s.CompleteMany(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	if errs[0] != nil || !errors.Is(errs[1], store.ErrLeaseLost) || errs[2] != nil {
		t.Fatal(errs)
	}
	for i, want := range []string{store.Succeeded, store.Running, store.Succeeded} {
		if j, _ := s.Get(ctx, ls[i].ID); j.Status != want {
			t.Fatalf("job %d: %s, want %s", i, j.Status, want)
		}
	}
	if n := countRows(t, s, `select count(*) from job_events where kind='stale_ack_rejected' and job_id=$1`, ls[1].ID); n != 1 {
		t.Fatalf("stale events %d", n)
	}
	// Replay: the reply to the first call was "lost".
	errs, err = s.CompleteMany(ctx, []*store.Lease{ls[0], ls[2]})
	if err != nil || errs[0] != nil || errs[1] != nil {
		t.Fatal("replayed batch", errs, err)
	}
	if n := countRows(t, s, `select count(*) from job_events where kind='succeeded'`); n != 2 {
		t.Fatalf("succeeded events %d (replay must not write again)", n)
	}
}

// ClaimN takes jobs in the order separate claims would, each with its own
// token and attempt row, and returns nothing (not an error) when idle.
func TestClaimNMatchesSeparateClaims(t *testing.T) {
	s := testdb.New(t, 4)
	for i, pr := range []int{0, 5, 1, 5, 0} {
		enqueue(t, s, store.EnqueueParams{Queue: "q", Key: fmt.Sprint(i), Priority: pr, Payload: json.RawMessage(`1`)})
	}
	ls, err := s.ClaimN(ctx, "q", store.ClaimOptions{Lease: time.Minute}, 3)
	if err != nil || len(ls) != 3 {
		t.Fatal(len(ls), err)
	}
	var keys []string
	toks := map[string]bool{}
	for _, l := range ls {
		keys = append(keys, l.Key)
		toks[l.Token] = true
	}
	if fmt.Sprint(keys) != "[1 3 2]" || len(toks) != 3 {
		t.Fatalf("order %v, distinct tokens %d", keys, len(toks))
	}
	if n := countRows(t, s, `select count(*) from job_attempts`); n != 3 {
		t.Fatalf("attempt rows %d", n)
	}
	rest, err := s.ClaimN(ctx, "q", store.ClaimOptions{Lease: time.Minute, Fair: true}, 10)
	if err != nil || len(rest) != 2 || rest[0].Key != "0" {
		t.Fatal(len(rest), err)
	}
	none, err := s.ClaimN(ctx, "q", store.ClaimOptions{Lease: time.Minute}, 4)
	if err != nil || len(none) != 0 {
		t.Fatal(len(none), err)
	}
}

func countRows(t *testing.T, s *store.Store, q string, args ...any) int {
	t.Helper()
	var n int
	if err := s.DB.QueryRow(q, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// A reset must not take other people's objects with it: an object added to
// the schema, or a view elsewhere built on RelayQ's tables, stops the drop and
// leaves everything in place.
func TestDropSchemaRefusesForeignObjects(t *testing.T) {
	s := testdb.New(t, 2)
	jobsLeft := func() bool {
		var ok bool
		if err := s.DB.QueryRowContext(ctx, `select exists(select 1 from pg_tables where schemaname=$1 and tablename='jobs')`, s.Schema).Scan(&ok); err != nil {
			t.Fatal(err)
		}
		return ok
	}

	// 1. A view another user put inside the schema.
	if _, err := s.DB.ExecContext(ctx, `create view `+s.Schema+`.theirs as select 1 as x`); err != nil {
		t.Fatal(err)
	}
	if err := s.DropSchema(ctx, true); !errors.Is(err, store.ErrForeignObjects) {
		t.Fatalf("drop with a foreign view inside: %v", err)
	}
	if !jobsLeft() {
		t.Fatal("refused drop still removed tables")
	}
	if _, err := s.DB.ExecContext(ctx, `drop view `+s.Schema+`.theirs`); err != nil {
		t.Fatal(err)
	}

	// 2. A view in another schema that reads RelayQ's jobs table.
	other := store.RunSchema("test")
	if _, err := s.DB.ExecContext(ctx, `create schema `+other+`; create view `+other+`.report as select id from `+s.Schema+`.jobs`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.DB.ExecContext(context.Background(), `drop schema if exists `+other+` cascade`) })
	if err := s.DropSchema(ctx, true); !errors.Is(err, store.ErrForeignObjects) {
		t.Fatalf("drop with a dependent view elsewhere: %v", err)
	}
	if !jobsLeft() {
		t.Fatal("refused drop still removed tables")
	}
	if _, err := s.DB.ExecContext(ctx, `drop schema `+other+` cascade`); err != nil {
		t.Fatal(err)
	}

	// 3. With nothing foreign left, the drop succeeds (and is repeatable).
	if err := s.DropSchema(ctx, true); err != nil {
		t.Fatal(err)
	}
	if jobsLeft() {
		t.Fatal("tables still there after drop")
	}
	if err := s.DropSchema(ctx, true); err != nil {
		t.Fatalf("second drop: %v", err)
	}
}

// Tokens chosen by the caller go to jobs in claim order, and ReleaseClaims
// gives back exactly the jobs holding them, without counting the attempt or
// moving the job to the back of the queue.
func TestReleaseClaimsGivesJobsBack(t *testing.T) {
	s := testdb.New(t, 2)
	low := enqueue(t, s, store.EnqueueParams{Queue: "q", Key: "low", Payload: json.RawMessage(`1`)})
	high := enqueue(t, s, store.EnqueueParams{Queue: "q", Key: "high", Payload: json.RawMessage(`2`), Priority: 5})
	other := enqueue(t, s, store.EnqueueParams{Queue: "q", Key: "other", Payload: json.RawMessage(`3`)})
	before := status(t, s, low.ID).RunAt

	toks := store.NewTokens(2)
	ls, err := s.ClaimN(ctx, "q", store.ClaimOptions{Lease: time.Minute, WorkerID: "t", Tokens: toks}, 2)
	if err != nil || len(ls) != 2 {
		t.Fatalf("claim: %v %d", err, len(ls))
	}
	if ls[0].ID != high.ID || ls[0].Token != toks[0] || ls[1].ID != low.ID || ls[1].Token != toks[1] {
		t.Fatalf("tokens not in claim order: %d=%s %d=%s want %v", ls[0].ID, ls[0].Token, ls[1].ID, ls[1].Token, toks)
	}
	keep := claim(t, s, "q", time.Minute) // a lease this caller still holds
	if keep.ID != other.ID {
		t.Fatalf("third claim got %d", keep.ID)
	}

	n, err := s.ReleaseClaims(ctx, append(toks, store.NewTokens(1)...), "claim reply lost")
	if err != nil || n != 2 {
		t.Fatalf("released %d, %v", n, err)
	}
	for _, id := range []int64{high.ID, low.ID} {
		j := status(t, s, id)
		if j.Status != store.Ready || j.Attempts != 0 || j.AttemptSeq != 1 {
			t.Fatalf("job %d: %s attempts=%d seq=%d", id, j.Status, j.Attempts, j.AttemptSeq)
		}
	}
	if !status(t, s, low.ID).RunAt.Equal(before) {
		t.Fatal("release moved the job's run_at")
	}
	if j := status(t, s, other.ID); j.Status != store.Running {
		t.Fatalf("unrelated lease touched: %s", j.Status)
	}
	if n, _ := s.ReleaseClaims(ctx, toks, "again"); n != 0 {
		t.Fatalf("second release matched %d", n)
	}
}

// Inside one notify window only the first enqueue sends a NOTIFY; the rest
// are covered by one notification at the end of the window, sent after they
// committed, that wakes every slot.
func TestEnqueueInsideNotifyWindowSendsOneLaterNotification(t *testing.T) {
	base := testdb.New(t, 4)
	s, err := store.Open(ctx, testdb.URL(t), store.Options{Schema: base.Schema, MaxConns: 4, AppName: "relayq-test", NotifyEvery: 400 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	type note struct {
		queue string
		many  bool
		at    time.Time
	}
	got := make(chan note, 16)
	stop, err := base.Listen(func(q string, many bool) { got <- note{q, many, time.Now()} })
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	time.Sleep(100 * time.Millisecond) // let LISTEN take effect
	start := time.Now()
	for i := 0; i < 3; i++ {
		enqueue(t, s, store.EnqueueParams{Queue: "demo", Key: fmt.Sprint("w", i), Payload: json.RawMessage(`1`)})
	}
	var notes []note
	timeout := time.After(1500 * time.Millisecond)
	for collecting := true; collecting; {
		select {
		case n := <-got:
			notes = append(notes, n)
		case <-timeout:
			collecting = false
		}
	}
	if len(notes) != 2 {
		t.Fatalf("notifications: %+v, want 2 (one at once, one at window end)", notes)
	}
	if notes[0].queue != "demo" || notes[0].many || notes[0].at.Sub(start) > 300*time.Millisecond {
		t.Fatalf("first notification %+v: want an immediate single wake for demo", notes[0])
	}
	if notes[1].queue != "demo" || !notes[1].many || notes[1].at.Sub(start) < 300*time.Millisecond {
		t.Fatalf("second notification %+v: want a wake-all for demo at the end of the window", notes[1])
	}
}
