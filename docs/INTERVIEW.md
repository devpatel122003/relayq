# Talking about RelayQ

Notes for explaining this project out loud. Every number links back to a file
in this repository; if a number is not here, it was not measured.

> **Before using any of this on a resume:** RelayQ is not on the current
> resume or CV project list. Adding it is your call. This branch was written
> with an AI coding agent, so before claiming it, read `internal/store/lease.go`
> and `internal/worker/worker.go` until you can rebuild the lease and fencing
> logic on a whiteboard, and rerun `demo.sh` and one benchmark yourself.

**What this is:** a prototype run on one machine. All load is synthetic
(generated jobs with handlers that do nothing or sleep); there is no
production deployment and no real users. Say that if asked.

## 30-second version

RelayQ is a background job queue in Go that uses PostgreSQL as its only
dependency. A worker claims a job with a time-limited lease and a fencing
token. If the worker dies, the lease runs out and another worker retries the
job. If the first worker comes back late, its writes are rejected because its
token is old. The demo kills a worker right after it has done the work but
before it reports it, and shows the second attempt finding the receipt already
there: two attempts, one receipt. On a 4-CPU machine it drained 100,000 jobs
at about 3,400 jobs/s, and I can show why it stops there.

## 2-minute architecture

- **Claim.** One SQL statement picks the next job with `FOR UPDATE SKIP LOCKED`
  (rows another worker is claiming are skipped, not waited on), sets
  `status = running`, a new random `lease_token`, and
  `lease_expires_at = now() + lease`. Every tenth claim ignores priority and
  takes the oldest job, so low-priority work cannot starve.
- **Fencing.** Every later write (renew, progress, complete, fail, release)
  has `WHERE id = $1 AND lease_token = $2 AND status = 'running' AND
  lease_expires_at > clock_timestamp()`. A late worker's write matches zero
  rows and is logged as `stale_ack_rejected`. All lease times use the
  database clock, never the worker's.
- **Heartbeat.** The worker renews at a third of the lease. It keeps its own
  deadline, started before the claim was sent, so it gives up before the
  database would. If it cannot confirm a renewal by then, it cancels the
  handler.
- **Reaper.** Every worker runs a timer that moves expired leases back to
  `scheduled` (with backoff) or to `dead` at `max_attempts`, in batches with
  `SKIP LOCKED`.
- **Receipts.** The handler writes a receipt keyed by `(queue, key)`. This is
  the part that makes a retry safe: the retry sees the receipt and skips the
  side effect. RelayQ cannot do this for an external API; that API needs its
  own idempotency key.
- **Audit.** Each attempt is a row in `job_attempts`; each state change is a
  row in `job_events`. The timeline in the demo is a query over those.

Details: [semantics.md](semantics.md), [design-note.md](design-note.md).

## Where it stops scaling, and why

From [BENCHMARKS.md](../BENCHMARKS.md#why-scaling-flattens), 100,000 jobs, handlers that do nothing:

- 1 worker: 901 jobs/s. Each job is three committed statements, about 1.1 ms
  total. The database is idle 64% of the time waiting for the worker's next
  statement, so the limit is round trips.
- 4 workers: 2,835 jobs/s. 10 workers: 3,155. 32 workers: 3,443. Only 9%
  more from 10 to 32.
- At 10+ workers, 28 to 32% of `pg_stat_activity` samples are
  `LWLock/WALWrite`: commits waiting for another backend to write the
  write-ahead log. Row lock waits were at most 3.5%. Machine CPU levels off
  at 76 to 78%.

Before that, single-worker throughput was much lower than the original
version. `pg_stat_statements` with `track_planning` showed the claim query
spending 0.17 ms planning and 0.15 ms executing, because lib/pq re-plans
unnamed statements on every call. Preparing the hot-path statements once per
connection took 1 worker from 437 to 1,133 jobs/s (2.60x) and 10 workers from
1,581 to 2,879 (1.82x), same machine, alternating order, 5 runs each.

## What changes at 10x load (about 34,000 jobs/s)

Not measured; this is reasoning from the bottleneck above.

1. Commits per job are the first cost. Today a job commits three times. Claim
   in batches and acknowledge several jobs per transaction to cut commits
   per job, at the cost of more rework when a worker dies holding a batch.
2. Move PostgreSQL to its own host. Workers and the database share 4 CPUs in
   these runs.
3. Partition `jobs` and `job_events` by time and drop old partitions instead
   of deleting rows, so vacuum keeps up.
4. If that still is not enough, or consumers need fan-out and replay, a log
   or broker (Kafka, SQS) becomes worth running, and PostgreSQL keeps only
   the receipts and audit trail.

## Likely questions

**Why not just use Redis or SQS?** If the work already writes to PostgreSQL,
enqueueing in the same database means the job and the data it depends on
commit together. No second system to run. The cost is the ceiling measured
above.

**What happens if the worker dies after charging a card but before writing
the receipt?** The job runs again and the card can be charged twice. RelayQ
cannot prevent that. The payment API's own idempotency key, derived from the
job key, has to. The demo's `before` crash point shows this case: two
attempts, the receipt written only by the second.

**How do you know a late worker can't overwrite a newer result?** The fencing
predicate, plus a test that deliberately completes with an old token
(`TestLeaseFencing`, `TestStaleAcknowledgementIsRejected`). I removed the
token and expiry checks from the predicate and the fencing test failed, so the
test does catch the bug it is meant for.

**How did you test crashes?** The demo worker calls `os.Exit(42)` at a chosen
point (before or after the receipt). Tests run the same crash in a child
process, kill pooled connections mid-run (600 jobs, all succeed), and restart
PostgreSQL in immediate mode while workers run.

**What is not handled?** A claim whose reply is lost after commit wastes one
attempt and one lease period. `drain` waits for jobs scheduled in the future.
Listed in [semantics.md](semantics.md#known-gaps).

## Resume bullets (draft, only if you add the project)

- Built RelayQ, a PostgreSQL-backed job queue in Go that survives worker
  crashes: each claim carries a lease and a fencing token, so a worker that
  wakes up late cannot overwrite a newer attempt, and a crash demo shows two
  attempts producing one receipt.
- Raised single-worker throughput 2.60x (437 to 1,133 jobs/s) after
  `pg_stat_statements` showed the claim query spent longer planning than
  running; prepared hot-path statements per connection, then traced the
  plateau near 3,400 jobs/s to commits waiting on the WAL write lock.

Check before using: both bullets are about three lines at resume width and
will need trimming; "survives worker crashes" means "retries after a crash",
not "never loses work in flight".
