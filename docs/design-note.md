# Design note: fence the job row, deduplicate the side effect

## The choice

A worker commits its claim (status `running`, a fresh random lease token, a
lease expiry set by database time) in one short statement, **then** runs the
handler with no transaction open. Every later write about that job (heartbeat,
progress, success, failure, release) must present the token and an unexpired
lease, or it changes nothing. Side effects are made safe separately, by a
business idempotency key (the demo's `receipts (queue, key)` primary key).

So RelayQ guarantees: one owner may change a job's state at a time, and a
retried attempt cannot produce a second receipt. It does **not** guarantee a
handler runs once.

## Why this was the most consequential decision

It decides what can go wrong after a crash, how long locks are held, how many
connections a worker needs, and what handlers must do. Almost every other
piece (the reaper, heartbeats, the stale-ack event, the receipt table, the
demo itself) exists because of it.

## Strongest rejected alternative: run the handler inside the claim transaction

Hold `SELECT ... FOR UPDATE` on the job row while the handler runs, and commit
the status change together with the handler's own database writes.

What it would buy: exactly-once for side effects that live in the same
PostgreSQL database, no leases, no reaper, no stale acknowledgements. A
crashed worker's transaction simply rolls back.

Why it lost:

- A connection and a row lock are held for the whole handler run. With a 30 s
  job and a pool of 12, twelve slow jobs stall the worker. Long transactions
  also hold back vacuum on a high-churn table.
- It only helps side effects in this database. Emails, payments and HTTP calls
  happen outside the transaction, so they still need an idempotency key, and
  now there are two mechanisms to explain.
- A hung handler keeps its lock until TCP keepalive or
  `idle_in_transaction_session_timeout` notices, which is a worse and less
  visible version of a lease expiry.

The receipt demo is built to show this trade: the crash after the receipt
insert is exactly the case the lease design admits, and the unique key is what
contains it.

## Evidence

- `TestCrashedWorkerIsRecovered` (real process exit before and after the
  receipt insert), `TestStaleAcknowledgementIsRejected`, `TestLeaseFencing`.
- A mutation check during development: removing the token and expiry from the
  fencing predicate makes `TestLeaseFencing` fail ("renew after expiry <nil>").
