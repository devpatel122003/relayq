package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/lib/pq"
)

// Lease is what a worker holds while it runs a job. Token fences every write:
// renew, progress, complete, fail and release all require it to match and the
// lease to be unexpired by database time.
type Lease struct {
	Job
	Token string
	// Eligible is when the job became due; QueueWait = claim time - Eligible,
	// both by database clock.
	Eligible  time.Time
	QueueWait time.Duration
}

// ClaimOptions tunes Claim.
type ClaimOptions struct {
	Lease    time.Duration
	WorkerID string
	// Fair ignores priority and takes the oldest due job in the queue. Workers
	// use it on every Nth claim so low-priority work cannot starve forever.
	Fair bool
	// Tokens, if set, are the lease tokens to hand out, one per job, in claim
	// order (ClaimN needs at least n). Choosing them before the statement is
	// sent means a caller whose reply is lost still knows which leases it
	// may hold, and can give them back with ReleaseClaims. When nil, ClaimN
	// generates them.
	Tokens []string
}

// NewTokens returns n random lease tokens (UUID version 4 text).
func NewTokens(n int) []string {
	out := make([]string, n)
	for i := range out {
		var b [16]byte
		if _, err := rand.Read(b[:]); err != nil {
			panic(err)
		}
		b[6] = b[6]&0x0f | 0x40
		b[8] = b[8]&0x3f | 0x80
		h := hex.EncodeToString(b[:])
		out[i] = h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
	}
	return out
}

// Claim atomically takes the next due job in queue: it locks one row with
// SKIP LOCKED, marks it running with a fresh token and lease, and records the
// attempt, all in one short statement. The handler runs after this commits.
func (s *Store) Claim(ctx context.Context, queue string, o ClaimOptions) (*Lease, error) {
	ls, err := s.ClaimN(ctx, queue, o, 1)
	if err != nil {
		return nil, err
	}
	if len(ls) == 0 {
		return nil, ErrNoJob
	}
	return ls[0], nil
}

// ClaimN is Claim for up to n jobs in one statement and one commit, in the
// same order n separate claims would take them. Each job gets its own token.
// It returns an empty slice, not ErrNoJob, when nothing is due.
//
// n == 1 uses a statement with a literal LIMIT 1. With LIMIT $4, PostgreSQL's
// generic plan for the prepared statement assumes several rows, looks dearer
// than a plan for one row, and so the statement is re-planned on every call;
// that planning cost is what preparing the statements removed in the first
// place. Batches pay it once for many jobs.
func (s *Store) ClaimN(ctx context.Context, queue string, o ClaimOptions, n int) ([]*Lease, error) {
	order := `priority desc, run_at, id`
	if o.Fair {
		order = `run_at, id`
	}
	toks := o.Tokens
	if toks == nil {
		toks = NewTokens(n)
	}
	if len(toks) < n {
		return nil, errors.New("store: fewer tokens than jobs to claim")
	}
	// Each job takes the token at its position in claim order.
	pick := `
with c as (
  select id from jobs
  where queue = $1 and status in ('ready','scheduled') and run_at <= now()
  order by ` + order + ` limit 1 for update skip locked),
n as (select id, $4::uuid as tok from c),`
	args := []any{queue, o.Lease.Seconds(), o.WorkerID, toks[0]}
	if n > 1 {
		pick = `
with c as (
  select id, priority, run_at from jobs
  where queue = $1 and status in ('ready','scheduled') and run_at <= now()
  order by ` + order + ` limit $4 for update skip locked),
n as (
  select r.id, t.tok from (select id, row_number() over (order by ` + order + `) as rn from c) r
  join unnest($5::uuid[]) with ordinality as t(tok, rn) using (rn)),`
		args = []any{queue, o.Lease.Seconds(), o.WorkerID, n, pq.Array(toks[:n])}
	}
	rows, err := s.hotQuery(ctx, pick+`
u as (
  update jobs j set status='running', attempts=j.attempts+1, attempt_seq=j.attempt_seq+1,
    lease_token=n.tok, lease_expires_at=now()+make_interval(secs => $2),
    heartbeat_at=now(), started_at=now(), worker_id=$3, updated_at=now()
  from n where j.id = n.id
  returning j.*),
a as (
  insert into job_attempts(job_id, attempt, worker_id, lease_token, eligible_at, started_at)
  select id, attempt_seq, worker_id, lease_token, run_at, now() from u)
select `+jobColumns+`, lease_token, run_at, extract(epoch from now()-run_at) from u
order by `+order, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Lease
	for rows.Next() {
		var l Lease
		var payload, progress []byte
		var wait float64
		if err := rows.Scan(&l.ID, &l.Queue, &l.Key, &payload, &l.Status, &l.Priority, &l.Attempts, &l.AttemptSeq,
			&l.MaxAttempts, &l.RunAt, &l.CreatedAt, &l.StartedAt, &l.FinishedAt, &l.HeartbeatAt, &l.LeaseExpiresAt,
			&l.CancelRequested, &progress, &l.LastError, &l.WorkerID, &l.RedriveCount, &l.ScheduleName,
			&l.Token, &l.Eligible, &wait); err != nil {
			return nil, err
		}
		l.Payload = payload
		if progress != nil {
			l.Progress = progress
		}
		l.QueueWait = time.Duration(wait * float64(time.Second))
		out = append(out, &l)
	}
	return out, rows.Err()
}

const owned = `id=$1 and lease_token=$2 and status='running' and lease_expires_at > clock_timestamp()`

// Renew extends the lease by d from database now. It returns whether a cancel
// was requested, or ErrLeaseLost if the token no longer owns the job.
func (s *Store) Renew(ctx context.Context, l *Lease, d time.Duration) (cancelRequested bool, err error) {
	err = s.hotRow(ctx, `update jobs set lease_expires_at=now()+make_interval(secs => $3), heartbeat_at=now()
where `+owned+` returning cancel_requested`, l.ID, l.Token, d.Seconds()).Scan(&cancelRequested)
	if errors.Is(err, sql.ErrNoRows) {
		return false, ErrLeaseLost
	}
	return cancelRequested, err
}

// Progress stores a JSON progress value, fenced by the token.
func (s *Store) Progress(ctx context.Context, l *Lease, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	res, err := s.hotExec(ctx, `update jobs set progress=$3::jsonb, updated_at=now() where `+owned, l.ID, l.Token, string(b))
	return affected(res, err)
}

func affected(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrLeaseLost
	}
	return nil
}

// Complete marks the job succeeded. Zero matching rows means another worker
// owns it now; the rejection is recorded as a stale_ack_rejected event.
func (s *Store) Complete(ctx context.Context, l *Lease) error {
	var id int64
	err := s.hotRow(ctx, `
with u as (
  update jobs set status='succeeded', lease_token=null, lease_expires_at=null, finished_at=now(),
    last_error=null, updated_at=now()
  where `+owned+` returning id, attempt_seq, cancel_requested),
a as (update job_attempts t set finished_at=clock_timestamp(), outcome='succeeded' from u where t.job_id=u.id and t.attempt=u.attempt_seq),
e as (insert into job_events(job_id, attempt, kind, detail)
  select id, attempt_seq, 'succeeded', case when cancel_requested then '{"cancel_requested":true}'::jsonb end from u)
select id from u`, l.ID, l.Token).Scan(&id)
	return s.fenced(ctx, l, "complete", err)
}

// CompleteMany completes several leases in one statement and one commit.
// Every row is fenced exactly as in Complete: a lease whose token no longer
// owns its job is left untouched and gets ErrLeaseLost (or nil, if this
// attempt's own earlier write already committed). The result has one entry
// per lease, in order. A non-nil second value means the statement itself
// failed and nothing was written.
//
// A single lease goes through Complete's statement, for the same re-planning
// reason as in ClaimN.
func (s *Store) CompleteMany(ctx context.Context, ls []*Lease) ([]error, error) {
	if len(ls) == 1 {
		err := s.Complete(ctx, ls[0])
		if err != nil && !errors.Is(err, ErrLeaseLost) {
			return nil, err
		}
		return []error{err}, nil
	}
	ids := make([]int64, len(ls))
	toks := make([]string, len(ls))
	for i, l := range ls {
		ids[i], toks[i] = l.ID, l.Token
	}
	rows, err := s.hotQuery(ctx, `
with x as (select * from unnest($1::bigint[], $2::uuid[]) as x(id, tok)),
u as (
  update jobs j set status='succeeded', lease_token=null, lease_expires_at=null, finished_at=now(),
    last_error=null, updated_at=now()
  from x where j.id=x.id and j.lease_token=x.tok and j.status='running' and j.lease_expires_at > clock_timestamp()
  returning j.id, j.attempt_seq, j.cancel_requested),
a as (update job_attempts t set finished_at=clock_timestamp(), outcome='succeeded' from u where t.job_id=u.id and t.attempt=u.attempt_seq),
e as (insert into job_events(job_id, attempt, kind, detail)
  select id, attempt_seq, 'succeeded', case when cancel_requested then '{"cancel_requested":true}'::jsonb end from u)
select id from u`, pq.Array(ids), pq.Array(toks))
	if err != nil {
		return nil, err
	}
	done := map[int64]bool{}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		done[id] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]error, len(ls))
	for i, l := range ls {
		if !done[l.ID] {
			out[i] = s.fenced(ctx, l, "complete", sql.ErrNoRows)
		}
	}
	return out, nil
}

func (s *Store) fenced(ctx context.Context, l *Lease, op string, err error) error {
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	// A retried write can find no row because the first try committed and only
	// the reply was lost. Only this attempt's own fenced writes set an outcome
	// other than 'expired' (which the reaper sets), so that case is detectable.
	var outcome sql.NullString
	if s.DB.QueryRowContext(ctx, `select outcome from job_attempts where job_id=$1 and attempt=$2`, l.ID, l.AttemptSeq).Scan(&outcome) == nil &&
		outcome.Valid && outcome.String != "expired" {
		return nil
	}
	// Best effort audit of the rejected write; the job row is untouched.
	_ = s.AddEvent(ctx, l.ID, l.AttemptSeq, "stale_ack_rejected", map[string]string{"op": op, "token": l.Token})
	return ErrLeaseLost
}

// FailParams describes a failed attempt.
type FailParams struct {
	Err       string
	Permanent bool          // straight to dead
	Delay     time.Duration // retry delay when retryable
}

// Fail records a failed attempt. The job becomes dead if the error is
// permanent or the attempt cap is reached, cancelled if a cancel was requested,
// otherwise scheduled again after Delay. It returns the new status.
func (s *Store) Fail(ctx context.Context, l *Lease, p FailParams) (string, error) {
	var status string
	err := s.hotRow(ctx, `
with u as (
  update jobs set
    status = case when cancel_requested then 'cancelled' when $4 then 'dead'
                  when attempts >= max_attempts then 'dead' else 'scheduled' end,
    run_at = case when $4 or cancel_requested or attempts >= max_attempts then run_at
                  else now() + make_interval(secs => $5) end,
    finished_at = case when $4 or cancel_requested or attempts >= max_attempts then now() end,
    lease_token=null, lease_expires_at=null, last_error=$3, updated_at=now()
  where `+owned+` returning id, attempt_seq, status, run_at),
a as (update job_attempts t set finished_at=clock_timestamp(),
        outcome = case when u.status='cancelled' then 'cancelled' else 'failed' end, error=$3
      from u where t.job_id=u.id and t.attempt=u.attempt_seq),
e as (insert into job_events(job_id, attempt, kind, detail)
  select id, attempt_seq, case status when 'scheduled' then 'retry_scheduled' else status end,
    jsonb_build_object('error', $3::text, 'permanent', $4::boolean, 'run_at', run_at) from u)
select status from u`, l.ID, l.Token, p.Err, p.Permanent, p.Delay.Seconds()).Scan(&status)
	return status, s.fenced(ctx, l, "fail", err)
}

// Release hands a job back as ready without counting it as a failure: the
// attempt budget is given back (attempts - 1), while attempt_seq keeps the row.
// Workers use it when shutdown interrupts a handler.
func (s *Store) Release(ctx context.Context, l *Lease, reason string) error {
	var id int64
	err := s.hotRow(ctx, `
with u as (
  update jobs set status = case when cancel_requested then 'cancelled' else 'ready' end,
    finished_at = case when cancel_requested then now() end,
    attempts = greatest(attempts - 1, 0),
    run_at=now(), lease_token=null, lease_expires_at=null, last_error=$3, updated_at=now()
  where `+owned+` returning id, attempt_seq, status, queue),
a as (update job_attempts t set finished_at=clock_timestamp(),
        outcome = case when u.status='cancelled' then 'cancelled' else 'released' end, error=$3
      from u where t.job_id=u.id and t.attempt=u.attempt_seq),
e as (insert into job_events(job_id, attempt, kind, detail)
  select id, attempt_seq, case when status='cancelled' then 'cancelled' else 'released' end, jsonb_build_object('reason',$3::text) from u),
n as (select pg_notify($4, queue) from u where status='ready' and $5)
select id from u, (select count(*) from n) z`, l.ID, l.Token, reason, s.Schema, s.notify).Scan(&id)
	return s.fenced(ctx, l, "release", err)
}

// ReleaseClaims gives back any running jobs that hold one of tokens, without
// counting the attempt, and returns how many it released. A worker calls it
// when a claim statement failed in a way that leaves it unsure whether the
// claim committed (for example, the connection dropped before the reply
// arrived). Tokens that were never handed out match nothing, so calling it
// after a claim that did not commit is harmless. The job keeps its run_at, so
// it keeps its place in the queue.
func (s *Store) ReleaseClaims(ctx context.Context, tokens []string, reason string) (int, error) {
	var n int
	err := s.DB.QueryRowContext(ctx, `
with u as (
  update jobs set status = case when cancel_requested then 'cancelled' else 'ready' end,
    finished_at = case when cancel_requested then now() end,
    attempts = greatest(attempts - 1, 0),
    lease_token=null, lease_expires_at=null, last_error=$2, updated_at=now()
  where lease_token = any($1::uuid[]) and status='running' and lease_expires_at > clock_timestamp()
  returning id, attempt_seq, status, queue),
a as (update job_attempts t set finished_at=clock_timestamp(),
        outcome = case when u.status='cancelled' then 'cancelled' else 'released' end, error=$2
      from u where t.job_id=u.id and t.attempt=u.attempt_seq),
e as (insert into job_events(job_id, attempt, kind, detail)
  select id, attempt_seq, case when status='cancelled' then 'cancelled' else 'released' end, jsonb_build_object('reason',$2::text) from u),
w as (select pg_notify($3, queue || ' *') from (select distinct queue from u where status='ready') q where $4)
select count(*) from u, (select count(*) from w) z`, pq.Array(tokens), reason, s.Schema, s.notify).Scan(&n)
	return n, err
}

// ReapParams tunes Reap.
type ReapParams struct {
	Batch     int           // rows per statement, default 500
	MaxRounds int           // statements per call, default 10
	RetryBase time.Duration // backoff base for expired attempts
	RetryCap  time.Duration
}

// ReapResult counts what one Reap call changed.
type ReapResult struct {
	Expired  int // running jobs whose lease expired
	Promoted int // scheduled jobs that became due
}

// Reap moves expired leases to scheduled (with backoff), dead (cap reached)
// or cancelled (cancel requested), in bounded batches with SKIP LOCKED so it
// can run beside live workers and producers. It also promotes due scheduled
// jobs to ready so queue depth reads correctly. Claims do not depend on the
// promotion; they take due scheduled jobs directly.
func (s *Store) Reap(ctx context.Context, p ReapParams) (ReapResult, error) {
	if p.Batch <= 0 {
		p.Batch = 500
	}
	if p.MaxRounds <= 0 {
		p.MaxRounds = 10
	}
	if p.RetryBase <= 0 {
		p.RetryBase = time.Second
	}
	if p.RetryCap <= 0 {
		p.RetryCap = 5 * time.Minute
	}
	var r ReapResult
	for round := 0; round < p.MaxRounds; round++ {
		var n int
		err := s.hotRow(ctx, `
with x as (
  select id from jobs where status='running' and lease_expires_at <= clock_timestamp()
  order by lease_expires_at limit $1 for update skip locked),
u as (
  update jobs j set
    status = case when j.cancel_requested then 'cancelled' when j.attempts >= j.max_attempts then 'dead' else 'scheduled' end,
    run_at = case when j.cancel_requested or j.attempts >= j.max_attempts then j.run_at
      else now() + make_interval(secs => least($3::float8, $2::float8 * power(2, greatest(j.attempts-1,0))) * (0.5 + random()*0.5)) end,
    finished_at = case when j.cancel_requested or j.attempts >= j.max_attempts then now() end,
    lease_token=null, lease_expires_at=null, last_error='lease expired', updated_at=now()
  from x where j.id = x.id
  returning j.id, j.attempt_seq, j.status, j.run_at),
a as (update job_attempts t set finished_at=clock_timestamp(), outcome='expired', error='lease expired'
      from u where t.job_id=u.id and t.attempt=u.attempt_seq),
e as (insert into job_events(job_id, attempt, kind, detail)
  select id, attempt_seq, 'lease_expired', jsonb_build_object('next', status, 'run_at', run_at) from u)
select count(*) from u`, p.Batch, p.RetryBase.Seconds(), p.RetryCap.Seconds()).Scan(&n)
		if err != nil {
			return r, err
		}
		r.Expired += n
		if n < p.Batch {
			break
		}
	}
	for round := 0; round < p.MaxRounds; round++ {
		// Promoted jobs (retries, delayed jobs) also wake listening workers,
		// so with a long poll interval they still start within one reap
		// interval of becoming due.
		var n int
		err := s.hotRow(ctx, `
with u as (
  update jobs set status='ready', updated_at=now() where id in (
    select id from jobs where status='scheduled' and run_at <= now() order by run_at limit $1 for update skip locked)
  returning queue),
w as (select pg_notify($2, queue || ' *') from (select distinct queue from u) q where $3)
select count(*) from u, (select count(*) from w) z`, p.Batch, s.Schema, s.notify).Scan(&n)
		if err != nil {
			return r, err
		}
		r.Promoted += n
		if int(n) < p.Batch {
			break
		}
	}
	return r, nil
}
