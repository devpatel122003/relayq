package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/lib/pq"
)

// Job statuses. See docs/semantics.md for the transitions.
const (
	Ready     = "ready"
	Scheduled = "scheduled"
	Running   = "running"
	Succeeded = "succeeded"
	Dead      = "dead"
	Cancelled = "cancelled"
)

// Terminal reports whether status is final.
func Terminal(status string) bool {
	return status == Succeeded || status == Dead || status == Cancelled
}

// Job is one row of the jobs table.
type Job struct {
	ID              int64           `json:"id"`
	Queue           string          `json:"queue"`
	Key             string          `json:"key"`
	Payload         json.RawMessage `json:"payload"`
	Status          string          `json:"status"`
	Priority        int             `json:"priority"`
	Attempts        int             `json:"attempts"`
	AttemptSeq      int             `json:"attempt_seq"`
	MaxAttempts     int             `json:"max_attempts"`
	RunAt           time.Time       `json:"run_at"`
	CreatedAt       time.Time       `json:"created_at"`
	StartedAt       *time.Time      `json:"started_at,omitempty"`
	FinishedAt      *time.Time      `json:"finished_at,omitempty"`
	HeartbeatAt     *time.Time      `json:"heartbeat_at,omitempty"`
	LeaseExpiresAt  *time.Time      `json:"lease_expires_at,omitempty"`
	CancelRequested bool            `json:"cancel_requested"`
	Progress        json.RawMessage `json:"progress,omitempty"`
	LastError       *string         `json:"last_error,omitempty"`
	WorkerID        *string         `json:"worker_id,omitempty"`
	RedriveCount    int             `json:"redrive_count"`
	ScheduleName    *string         `json:"schedule_name,omitempty"`
}

const jobColumns = `id,queue,key,payload,status,priority,attempts,attempt_seq,max_attempts,run_at,created_at,
started_at,finished_at,heartbeat_at,lease_expires_at,cancel_requested,progress,last_error,worker_id,redrive_count,schedule_name`

func scanJob(row interface{ Scan(...any) error }) (Job, error) {
	var j Job
	var payload, progress []byte
	err := row.Scan(&j.ID, &j.Queue, &j.Key, &payload, &j.Status, &j.Priority, &j.Attempts, &j.AttemptSeq,
		&j.MaxAttempts, &j.RunAt, &j.CreatedAt, &j.StartedAt, &j.FinishedAt, &j.HeartbeatAt, &j.LeaseExpiresAt,
		&j.CancelRequested, &progress, &j.LastError, &j.WorkerID, &j.RedriveCount, &j.ScheduleName)
	j.Payload = payload
	if progress != nil {
		j.Progress = progress
	}
	return j, err
}

// EnqueueParams describes a new job. Queue, Key and Payload are required.
type EnqueueParams struct {
	Queue       string
	Key         string
	Payload     json.RawMessage
	Priority    int
	RunAt       *time.Time    // absolute due time; wins over Delay
	Delay       time.Duration // relative to database now()
	MaxAttempts int           // default 3
}

// EnqueueResult reports the job ID and whether this call created it.
type EnqueueResult struct {
	ID      int64  `json:"id"`
	Created bool   `json:"created"`
	Status  string `json:"status"`
}

// Enqueue inserts a job. Repeating the same queue/key with an equal JSON
// payload returns the original ID with Created=false; a different payload
// returns ErrConflict. Concurrent callers with one key get one row because
// ON CONFLICT waits for the first insert to commit.
func (s *Store) Enqueue(ctx context.Context, p EnqueueParams) (EnqueueResult, error) {
	if p.MaxAttempts == 0 {
		p.MaxAttempts = 3
	}
	var runAt any
	if p.RunAt != nil {
		runAt = *p.RunAt
	}
	var r EnqueueResult
	now := s.notify && s.nt.take(p.Queue)
	// The NOTIFY rides in the same statement, so it is sent only if the insert
	// commits. Unreferenced CTEs do not run, hence the join on its count.
	err := s.DB.QueryRowContext(ctx, `
with t as (select coalesce($6::timestamptz, now() + make_interval(secs => $7)) as run_at),
i as (
  insert into jobs(queue,key,payload,priority,max_attempts,run_at,status)
  select $1,$2,$3::jsonb,$4,$5,t.run_at, case when t.run_at > now() then 'scheduled' else 'ready' end from t
  on conflict (queue,key) do nothing
  returning id,status),
n as (select pg_notify($8, $1) from i where i.status='ready' and $9)
select id,status from i, (select count(*) from n) z`, p.Queue, p.Key, string(p.Payload), p.Priority, p.MaxAttempts, runAt, p.Delay.Seconds(), s.Schema, now).Scan(&r.ID, &r.Status)
	if err == nil {
		r.Created = true
		if s.notify && !now && r.Status == Ready {
			s.nt.later(p.Queue)
		}
		return r, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return r, err
	}
	var same bool
	err = s.DB.QueryRowContext(ctx, `select id,status,payload=$3::jsonb from jobs where queue=$1 and key=$2`,
		p.Queue, p.Key, string(p.Payload)).Scan(&r.ID, &r.Status, &same)
	if err != nil {
		return r, err
	}
	if !same {
		return r, ErrConflict
	}
	return r, nil
}

// EnqueueBatch inserts many jobs in one statement (used by the benchmark).
// Existing keys are skipped. It returns the IDs it created.
func (s *Store) EnqueueBatch(ctx context.Context, queue string, keys []string, payloads []string) ([]int64, error) {
	now := s.notify && s.nt.take(queue+" *")
	rows, err := s.DB.QueryContext(ctx, `
with i as (
  insert into jobs(queue,key,payload)
  select $1, k, p::jsonb from unnest($2::text[], $3::text[]) as t(k,p)
  on conflict (queue,key) do nothing returning id),
n as (select pg_notify($4, $1 || ' *') where $5 and exists(select 1 from i))
select id from i, (select count(*) from n) z`, queue, pq.Array(keys), pq.Array(payloads), s.Schema, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := make([]int64, 0, len(keys))
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return ids, err
	}
	if s.notify && !now && len(ids) > 0 {
		s.nt.later(queue + " *")
	}
	return ids, nil
}

// Get loads one job.
func (s *Store) Get(ctx context.Context, id int64) (Job, error) {
	j, err := scanJob(s.DB.QueryRowContext(ctx, `select `+jobColumns+` from jobs where id=$1`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return j, ErrNotFound
	}
	return j, err
}

// ListParams filters List. Empty fields match everything.
type ListParams struct {
	Status, Queue string
	AfterID       int64
	Limit         int
}

// List returns jobs ordered by ID, for dead-letter inspection and paging.
func (s *Store) List(ctx context.Context, p ListParams) ([]Job, error) {
	if p.Limit <= 0 || p.Limit > 500 {
		p.Limit = 50
	}
	rows, err := s.DB.QueryContext(ctx, `select `+jobColumns+` from jobs
where ($1='' or status=$1) and ($2='' or queue=$2) and id>$3 order by id limit $4`, p.Status, p.Queue, p.AfterID, p.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Job{}
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// Cancel cancels a ready or scheduled job immediately, or asks a running job
// to stop: the worker sees cancel_requested on its next heartbeat and cancels
// the handler context. If the handler still returns success, the job ends
// succeeded (finished work is reported as finished). Terminal jobs return
// ErrFinished with the job's current status.
func (s *Store) Cancel(ctx context.Context, id int64) (string, error) {
	var status string
	err := s.DB.QueryRowContext(ctx, `
with u as (
  update jobs set cancel_requested = true, updated_at = now(),
    status = case when status in ('ready','scheduled') then 'cancelled' else status end,
    finished_at = case when status in ('ready','scheduled') then now() else finished_at end
  where id = $1 and status in ('ready','scheduled','running')
  returning id, status, attempt_seq),
e as (insert into job_events(job_id, attempt, kind)
  select id, nullif(attempt_seq,0), case when status='cancelled' then 'cancelled' else 'cancel_requested' end from u)
select status from u`, id).Scan(&status)
	if err == nil {
		return status, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	if err := s.DB.QueryRowContext(ctx, `select status from jobs where id=$1`, id).Scan(&status); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", ErrNotFound
		}
		return "", err
	}
	return status, ErrFinished
}

// Redrive moves a dead job back to ready with a fresh attempt budget and
// writes an audit event with the actor and reason.
func (s *Store) Redrive(ctx context.Context, id int64, actor, reason string) error {
	detail, _ := json.Marshal(map[string]string{"actor": actor, "reason": reason})
	var got int64
	err := s.DB.QueryRowContext(ctx, `
with u as (
  update jobs set status='ready', attempts=0, run_at=now(), last_error=null, cancel_requested=false,
    finished_at=null, redrive_count=redrive_count+1, updated_at=now()
  where id=$1 and status='dead' returning id, attempt_seq, queue),
e as (insert into job_events(job_id, attempt, kind, detail) select id, attempt_seq, 'redriven', $2::jsonb from u),
n as (select pg_notify($3, queue) from u where $4)
select id from u, (select count(*) from n) z`, id, string(detail), s.Schema, s.notify).Scan(&got)
	if errors.Is(err, sql.ErrNoRows) {
		if _, gerr := s.Get(ctx, id); errors.Is(gerr, ErrNotFound) {
			return ErrNotFound
		}
		return ErrNotDead
	}
	return err
}

// AddEvent appends an audit event.
func (s *Store) AddEvent(ctx context.Context, jobID int64, attempt int, kind string, detail any) error {
	var d any
	if detail != nil {
		b, err := json.Marshal(detail)
		if err != nil {
			return err
		}
		d = string(b)
	}
	_, err := s.DB.ExecContext(ctx, `insert into job_events(job_id,attempt,kind,detail) values($1,nullif($2,0),$3,$4::jsonb)`, jobID, attempt, kind, d)
	return err
}
