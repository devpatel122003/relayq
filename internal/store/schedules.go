package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// Missed-run policies for schedules.
const (
	// MissedSkip enqueues only the most recent missed occurrence.
	MissedSkip = "skip"
	// MissedCatchUp enqueues every missed occurrence, at most MaxCatchUp per tick.
	MissedCatchUp = "catch_up"
)

// Schedule enqueues a job every Interval. Each occurrence gets the key
// schedule:<name>:<unix seconds>, so two schedulers racing on one occurrence
// still create one job.
type Schedule struct {
	Name         string          `json:"name"`
	Queue        string          `json:"queue"`
	Payload      json.RawMessage `json:"payload"`
	Interval     time.Duration   `json:"interval"`
	NextRunAt    time.Time       `json:"next_run_at"`
	MissedPolicy string          `json:"missed_policy"`
	MaxCatchUp   int             `json:"max_catch_up"`
	Priority     int             `json:"priority"`
	MaxAttempts  int             `json:"max_attempts"`
	Enabled      bool            `json:"enabled"`
}

// OccurrenceKey is the idempotency key for one schedule occurrence.
func OccurrenceKey(name string, at time.Time) string {
	return fmt.Sprintf("schedule:%s:%d", name, at.Unix())
}

// UpsertSchedule creates or replaces a schedule. A zero NextRunAt means
// database now().
func (s *Store) UpsertSchedule(ctx context.Context, sc Schedule) error {
	if sc.Interval < time.Second {
		return fmt.Errorf("interval must be at least 1s")
	}
	if sc.MissedPolicy == "" {
		sc.MissedPolicy = MissedSkip
	}
	if sc.MaxCatchUp == 0 {
		sc.MaxCatchUp = 100
	}
	if sc.MaxAttempts == 0 {
		sc.MaxAttempts = 3
	}
	var next any
	if !sc.NextRunAt.IsZero() {
		next = sc.NextRunAt
	}
	_, err := s.DB.ExecContext(ctx, `
insert into schedules(name,queue,payload,interval_seconds,next_run_at,missed_policy,max_catch_up,priority,max_attempts,enabled)
values($1,$2,$3::jsonb,$4,coalesce($5::timestamptz, date_trunc('second', now())),$6,$7,$8,$9,true)
on conflict (name) do update set queue=excluded.queue, payload=excluded.payload, interval_seconds=excluded.interval_seconds,
  next_run_at=excluded.next_run_at, missed_policy=excluded.missed_policy, max_catch_up=excluded.max_catch_up,
  priority=excluded.priority, max_attempts=excluded.max_attempts, enabled=true, updated_at=now()`,
		sc.Name, sc.Queue, string(sc.Payload), int(sc.Interval/time.Second), next, sc.MissedPolicy, sc.MaxCatchUp, sc.Priority, sc.MaxAttempts)
	return err
}

// Occurrences returns the occurrence times to enqueue for a schedule whose
// next run is next, at database time now, and the following next run.
func Occurrences(next, now time.Time, every time.Duration, policy string, maxCatchUp int) (due []time.Time, newNext time.Time, skipped int) {
	if now.Before(next) {
		return nil, next, 0
	}
	k := int(now.Sub(next) / every) // occurrences after the first that are also due
	switch policy {
	case MissedCatchUp:
		n := k + 1
		if n > maxCatchUp {
			n = maxCatchUp
		}
		for i := 0; i < n; i++ {
			due = append(due, next.Add(time.Duration(i)*every))
		}
		return due, next.Add(time.Duration(n) * every), 0
	default:
		last := next.Add(time.Duration(k) * every)
		return []time.Time{last}, last.Add(every), k
	}
}

// RunSchedules enqueues due occurrences for up to limit schedules in one
// transaction. Schedules locked by another scheduler are skipped.
func (s *Store) RunSchedules(ctx context.Context, limit int) (int, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `select name,queue,payload,interval_seconds,next_run_at,missed_policy,max_catch_up,priority,max_attempts,now()
from schedules where enabled and next_run_at <= now() order by next_run_at limit $1 for update skip locked`, limit)
	if err != nil {
		return 0, err
	}
	type due struct {
		sc  Schedule
		now time.Time
	}
	var list []due
	for rows.Next() {
		var d due
		var secs int
		var payload []byte
		if err := rows.Scan(&d.sc.Name, &d.sc.Queue, &payload, &secs, &d.sc.NextRunAt, &d.sc.MissedPolicy, &d.sc.MaxCatchUp, &d.sc.Priority, &d.sc.MaxAttempts, &d.now); err != nil {
			rows.Close()
			return 0, err
		}
		d.sc.Payload = payload
		d.sc.Interval = time.Duration(secs) * time.Second
		list = append(list, d)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	created := 0
	for _, d := range list {
		times, next, skipped := Occurrences(d.sc.NextRunAt, d.now, d.sc.Interval, d.sc.MissedPolicy, d.sc.MaxCatchUp)
		for _, at := range times {
			var id int64
			err := tx.QueryRowContext(ctx, `insert into jobs(queue,key,payload,priority,max_attempts,run_at,status,schedule_name)
values($1,$2,$3::jsonb,$4,$5,$6,'ready',$7) on conflict (queue,key) do nothing returning id`,
				d.sc.Queue, OccurrenceKey(d.sc.Name, at), string(d.sc.Payload), d.sc.Priority, d.sc.MaxAttempts, at, d.sc.Name).Scan(&id)
			if err != nil {
				if isNoRows(err) {
					continue // another scheduler already enqueued this occurrence
				}
				return 0, err
			}
			created++
			if _, err := tx.ExecContext(ctx, `insert into job_events(job_id,kind,detail) values($1,'scheduled_occurrence',jsonb_build_object('schedule',$2::text,'occurrence',$3::timestamptz,'skipped',$4::int))`,
				id, d.sc.Name, at, skipped); err != nil {
				return 0, err
			}
		}
		if _, err := tx.ExecContext(ctx, `update schedules set next_run_at=$2, updated_at=now() where name=$1`, d.sc.Name, next); err != nil {
			return 0, err
		}
		if len(times) > 0 && s.notify {
			// Delivered at commit, together with the new jobs.
			if _, err := tx.ExecContext(ctx, `select pg_notify($1, $2)`, s.Schema, d.sc.Queue+" *"); err != nil {
				return 0, err
			}
		}
	}
	return created, tx.Commit()
}

// GetSchedule loads one schedule.
func (s *Store) GetSchedule(ctx context.Context, name string) (Schedule, error) {
	var sc Schedule
	var secs int
	var payload []byte
	err := s.DB.QueryRowContext(ctx, `select name,queue,payload,interval_seconds,next_run_at,missed_policy,max_catch_up,priority,max_attempts,enabled from schedules where name=$1`, name).
		Scan(&sc.Name, &sc.Queue, &payload, &secs, &sc.NextRunAt, &sc.MissedPolicy, &sc.MaxCatchUp, &sc.Priority, &sc.MaxAttempts, &sc.Enabled)
	sc.Payload = payload
	sc.Interval = time.Duration(secs) * time.Second
	if isNoRows(err) {
		return sc, ErrNotFound
	}
	return sc, err
}
