package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/lib/pq"
)

func isNoRows(err error) bool { return errors.Is(err, sql.ErrNoRows) }

// Attempt is one row of job_attempts.
type Attempt struct {
	Attempt    int        `json:"attempt"`
	WorkerID   *string    `json:"worker_id,omitempty"`
	Token      *string    `json:"lease_token,omitempty"`
	EligibleAt time.Time  `json:"eligible_at"`
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	Outcome    *string    `json:"outcome,omitempty"`
	Error      *string    `json:"error,omitempty"`
}

// Event is one row of job_events.
type Event struct {
	ID      int64           `json:"id"`
	Attempt *int            `json:"attempt,omitempty"`
	At      time.Time       `json:"at"`
	Kind    string          `json:"kind"`
	Detail  json.RawMessage `json:"detail,omitempty"`
}

// Timeline is everything the operations page shows for one job.
type Timeline struct {
	Job      Job       `json:"job"`
	Attempts []Attempt `json:"attempts"`
	Events   []Event   `json:"events"`
	Receipt  *Receipt  `json:"receipt"`
}

// Timeline loads a job with its attempts, events and receipt.
func (s *Store) Timeline(ctx context.Context, id int64) (Timeline, error) {
	var t Timeline
	j, err := s.Get(ctx, id)
	if err != nil {
		return t, err
	}
	t.Job = j
	t.Attempts = []Attempt{}
	t.Events = []Event{}
	rows, err := s.DB.QueryContext(ctx, `select attempt,worker_id,lease_token,eligible_at,started_at,finished_at,outcome,error from job_attempts where job_id=$1 order by attempt`, id)
	if err != nil {
		return t, err
	}
	for rows.Next() {
		var a Attempt
		if err := rows.Scan(&a.Attempt, &a.WorkerID, &a.Token, &a.EligibleAt, &a.StartedAt, &a.FinishedAt, &a.Outcome, &a.Error); err != nil {
			rows.Close()
			return t, err
		}
		t.Attempts = append(t.Attempts, a)
	}
	rows.Close()
	rows, err = s.DB.QueryContext(ctx, `select id,attempt,at,kind,detail from job_events where job_id=$1 order by id`, id)
	if err != nil {
		return t, err
	}
	for rows.Next() {
		var e Event
		var d []byte
		if err := rows.Scan(&e.ID, &e.Attempt, &e.At, &e.Kind, &d); err != nil {
			rows.Close()
			return t, err
		}
		if d != nil {
			e.Detail = d
		}
		t.Events = append(t.Events, e)
	}
	rows.Close()
	if r, err := s.GetReceipt(ctx, j.Queue, j.Key); err == nil {
		t.Receipt = &r
	} else if !errors.Is(err, ErrNotFound) {
		return t, err
	}
	return t, nil
}

// QueueStats summarizes one queue.
type QueueStats struct {
	Queue          string         `json:"queue"`
	Counts         map[string]int `json:"counts"`
	OldestDueAge   float64        `json:"oldest_due_age_seconds"`
	Wait           WaitStats      `json:"wait"`
	RetryHistogram map[string]int `json:"retry_histogram"`
}

// WaitStats are queue-wait percentiles (claim time minus due time) over a
// recent window. P95 and P99 are omitted when the sample is too small for
// them to mean anything (fewer than 20 and 100 samples).
type WaitStats struct {
	WindowSeconds int      `json:"window_seconds"`
	Samples       int      `json:"samples"`
	P50           *float64 `json:"p50_seconds,omitempty"`
	P95           *float64 `json:"p95_seconds,omitempty"`
	P99           *float64 `json:"p99_seconds,omitempty"`
}

// WorkerStats is one row of the workers table.
type WorkerStats struct {
	ID           string   `json:"id"`
	Hostname     string   `json:"hostname"`
	PID          int      `json:"pid"`
	Queues       []string `json:"queues"`
	Concurrency  int      `json:"concurrency"`
	InFlight     int      `json:"in_flight"`
	Stopping     bool     `json:"stopping"`
	HeartbeatAge float64  `json:"heartbeat_age_seconds"`
}

// Overview is the operations page summary.
type Overview struct {
	At            time.Time     `json:"at"`
	SchemaVersion int           `json:"schema_version"`
	Queues        []QueueStats  `json:"queues"`
	Workers       []WorkerStats `json:"workers"`
	DeadLetters   []Job         `json:"dead_letters"`
	Receipts      int           `json:"receipts"`
}

// Statuses lists every job status in display order.
var Statuses = []string{Ready, Scheduled, Running, Succeeded, Dead, Cancelled}

// Overview computes per-queue counts, due age, wait percentiles and retry
// histograms. The count and histogram queries scan the jobs table, which is
// fine for local and benchmark sizes; see docs/operations.md.
func (s *Store) Overview(ctx context.Context, window time.Duration) (Overview, error) {
	o := Overview{Queues: []QueueStats{}, Workers: []WorkerStats{}, DeadLetters: []Job{}}
	byQueue := map[string]*QueueStats{}
	get := func(q string) *QueueStats {
		if qs, ok := byQueue[q]; ok {
			return qs
		}
		qs := &QueueStats{Queue: q, Counts: map[string]int{}, RetryHistogram: map[string]int{}}
		for _, st := range Statuses {
			qs.Counts[st] = 0
		}
		qs.Wait.WindowSeconds = int(window.Seconds())
		byQueue[q] = qs
		return qs
	}
	if err := s.DB.QueryRowContext(ctx, `select now()`).Scan(&o.At); err != nil {
		return o, err
	}
	v, err := s.Version(ctx)
	if err != nil {
		return o, err
	}
	o.SchemaVersion = v
	rows, err := s.DB.QueryContext(ctx, `select queue,status,count(*) from jobs group by 1,2`)
	if err != nil {
		return o, err
	}
	for rows.Next() {
		var q, st string
		var n int
		if err := rows.Scan(&q, &st, &n); err != nil {
			rows.Close()
			return o, err
		}
		get(q).Counts[st] = n
	}
	rows.Close()
	rows, err = s.DB.QueryContext(ctx, `select queue, extract(epoch from now()-min(run_at)) from jobs
where status in ('ready','scheduled') and run_at<=now() group by queue`)
	if err != nil {
		return o, err
	}
	for rows.Next() {
		var q string
		var age float64
		if err := rows.Scan(&q, &age); err != nil {
			rows.Close()
			return o, err
		}
		get(q).OldestDueAge = age
	}
	rows.Close()
	rows, err = s.DB.QueryContext(ctx, `select j.queue, count(*),
 percentile_cont(.5) within group (order by extract(epoch from a.started_at-a.eligible_at)),
 percentile_cont(.95) within group (order by extract(epoch from a.started_at-a.eligible_at)),
 percentile_cont(.99) within group (order by extract(epoch from a.started_at-a.eligible_at))
from job_attempts a join jobs j on j.id=a.job_id
where a.started_at > now() - make_interval(secs => $1) group by j.queue`, window.Seconds())
	if err != nil {
		return o, err
	}
	for rows.Next() {
		var q string
		var n int
		var p50, p95, p99 float64
		if err := rows.Scan(&q, &n, &p50, &p95, &p99); err != nil {
			rows.Close()
			return o, err
		}
		w := &get(q).Wait
		w.Samples = n
		w.P50 = &p50
		if n >= 20 {
			w.P95 = &p95
		}
		if n >= 100 {
			w.P99 = &p99
		}
	}
	rows.Close()
	// Retries per finished job: attempts used minus one, 5+ grouped.
	rows, err = s.DB.QueryContext(ctx, `select queue, case when attempt_seq-1 >= 5 then '5+' else (greatest(attempt_seq-1,0))::text end, count(*)
from jobs where status in ('succeeded','dead','cancelled') group by 1,2`)
	if err != nil {
		return o, err
	}
	for rows.Next() {
		var q, b string
		var n int
		if err := rows.Scan(&q, &b, &n); err != nil {
			rows.Close()
			return o, err
		}
		get(q).RetryHistogram[b] = n
	}
	rows.Close()
	rows, err = s.DB.QueryContext(ctx, `select id,hostname,pid,queues,concurrency,in_flight,stopping,extract(epoch from now()-heartbeat_at)
from workers order by heartbeat_at desc limit 50`)
	if err != nil {
		return o, err
	}
	for rows.Next() {
		var w WorkerStats
		if err := rows.Scan(&w.ID, &w.Hostname, &w.PID, pq.Array(&w.Queues), &w.Concurrency, &w.InFlight, &w.Stopping, &w.HeartbeatAge); err != nil {
			rows.Close()
			return o, err
		}
		o.Workers = append(o.Workers, w)
	}
	rows.Close()
	dead, err := s.List(ctx, ListParams{Status: Dead, Limit: 20})
	if err != nil {
		return o, err
	}
	o.DeadLetters = dead
	if err := s.DB.QueryRowContext(ctx, `select count(*) from receipts`).Scan(&o.Receipts); err != nil {
		return o, err
	}
	for _, qs := range byQueue {
		o.Queues = append(o.Queues, *qs)
	}
	sortQueues(o.Queues)
	return o, nil
}

func sortQueues(q []QueueStats) {
	for i := 1; i < len(q); i++ {
		for j := i; j > 0 && q[j].Queue < q[j-1].Queue; j-- {
			q[j], q[j-1] = q[j-1], q[j]
		}
	}
}

// WorkerInfo registers a worker process.
type WorkerInfo struct {
	ID, Hostname string
	PID          int
	Queues       []string
	Concurrency  int
}

// HeartbeatWorker upserts the worker row with its current in-flight count.
func (s *Store) HeartbeatWorker(ctx context.Context, w WorkerInfo, inFlight int, stopping bool) error {
	_, err := s.DB.ExecContext(ctx, `insert into workers(id,hostname,pid,queues,concurrency,in_flight,stopping)
values($1,$2,$3,$4,$5,$6,$7) on conflict (id) do update set in_flight=excluded.in_flight, stopping=excluded.stopping, heartbeat_at=now()`,
		w.ID, w.Hostname, w.PID, pq.Array(w.Queues), w.Concurrency, inFlight, stopping)
	return err
}

// RemoveWorker deletes the worker row on clean exit.
func (s *Store) RemoveWorker(ctx context.Context, id string) error {
	_, err := s.DB.ExecContext(ctx, `delete from workers where id=$1`, id)
	return err
}

// PendingCount counts jobs that are not terminal in the given queues
// (all queues when empty).
func (s *Store) PendingCount(ctx context.Context, queues []string) (int, error) {
	var n int
	err := s.DB.QueryRowContext(ctx, `select count(*) from jobs where status in ('ready','scheduled','running') and (cardinality($1::text[])=0 or queue=any($1))`, pq.Array(queues)).Scan(&n)
	return n, err
}

// PendingWithin counts jobs that are ready or running, plus scheduled jobs
// due within horizon. Jobs scheduled further out are left for a long-lived
// worker; drain uses this so a job planned for tomorrow does not keep it
// running.
func (s *Store) PendingWithin(ctx context.Context, queues []string, horizon time.Duration) (int, error) {
	var n int
	err := s.DB.QueryRowContext(ctx, `select count(*) from jobs
where (status in ('ready','running') or (status='scheduled' and run_at <= clock_timestamp() + $2 * interval '1 millisecond'))
  and (cardinality($1::text[])=0 or queue=any($1))`, pq.Array(queues), horizon.Milliseconds()).Scan(&n)
	return n, err
}

// StatusCounts returns status counts for the given job IDs (all when nil),
// used to reconcile accepted IDs against final state.
func (s *Store) StatusCounts(ctx context.Context, ids []int64) (map[string]int, error) {
	var rows *sql.Rows
	var err error
	if ids == nil {
		rows, err = s.DB.QueryContext(ctx, `select status,count(*) from jobs group by 1`)
	} else {
		rows, err = s.DB.QueryContext(ctx, `select status,count(*) from jobs where id = any($1::bigint[]) group by 1`, pq.Array(ids))
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var st string
		var n int
		if err := rows.Scan(&st, &n); err != nil {
			return nil, err
		}
		out[st] = n
	}
	return out, rows.Err()
}
