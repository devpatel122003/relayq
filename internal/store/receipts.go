package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// Receipt is the demo's side effect: one row per queue/key.
type Receipt struct {
	Queue     string    `json:"queue"`
	Key       string    `json:"key"`
	JobID     *int64    `json:"job_id,omitempty"`
	Attempt   *int      `json:"attempt,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// WriteReceipt inserts the demo receipt for the leased job. The primary key on
// (queue,key) makes a second attempt a no-op, which is what keeps the demo at
// exactly one receipt after a crash. It deliberately does not check the lease:
// an external system cannot check our token either, so the business key is
// the only thing standing between a retry and a duplicate.
func (s *Store) WriteReceipt(ctx context.Context, l *Lease) (written bool, err error) {
	var kind string
	err = s.DB.QueryRowContext(ctx, `
with i as (
  insert into receipts(queue,key,job_id,attempt) values($1,$2,$3,$4)
  on conflict (queue,key) do nothing returning 1),
k as (select case when exists(select 1 from i) then 'receipt_written' else 'receipt_existed' end as kind),
e as (insert into job_events(job_id, attempt, kind) select $3, $4, kind from k)
select kind from k`, l.Queue, l.Key, l.ID, l.AttemptSeq).Scan(&kind)
	return kind == "receipt_written", err
}

// GetReceipt returns the receipt for queue/key, or ErrNotFound.
func (s *Store) GetReceipt(ctx context.Context, queue, key string) (Receipt, error) {
	var r Receipt
	err := s.DB.QueryRowContext(ctx, `select queue,key,job_id,attempt,created_at from receipts where queue=$1 and key=$2`, queue, key).
		Scan(&r.Queue, &r.Key, &r.JobID, &r.Attempt, &r.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return r, ErrNotFound
	}
	return r, err
}
