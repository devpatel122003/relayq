# Two attempts, one receipt: a job queue on PostgreSQL, and where it stops

*Draft. Not published. Every output below was copied from a local run on
2026-12-22.*

A job queue promises "at least once". That phrase hides the interesting part:
the queue can make sure a job is retried after a crash, but it cannot make the
retry harmless. That part belongs to the job.

RelayQ is a small queue in Go that keeps everything in PostgreSQL. I wanted
one demo that shows both halves of that promise, and a benchmark that says
honestly how far one database goes.

## The crash

The demo enqueues one job and starts a worker set to exit with status 42 right
after the handler writes its receipt, before it tells the queue the job is
done. That is the worst moment to die: the work happened, and nobody knows.

```text
== enqueued job 1; worker 1 will exit right after writing the receipt
demo: crashing at after-receipt (job 1 attempt 1)
== worker 1 is gone; its lease (2s) must expire before anyone else can take the job
```

Then a second worker runs and the demo prints the job's history from the
database:

```text
job 1  demo/order-1797906223  status=succeeded  attempts=2  receipts=1
  +  0.000s             enqueued
  +  0.012s  attempt 1  claimed by vm-16607-49ad
  +  0.014s  attempt 1  receipt written
  +  2.166s  attempt 1  lease expired (next: scheduled)
  +  3.120s  attempt 2  claimed by vm-16617-14a9
  +  3.122s  attempt 2  receipt already existed (insert skipped)
  +  3.123s  attempt 2  succeeded
receipt: demo/order-1797906223 written by attempt 1
```

Two attempts, one receipt. The queue's part is the "lease expired" and
second "claimed" lines: the lease ran out about 2 seconds after the claim,
and another worker took the job. The job's part is "receipt already existed":
the receipt is keyed by the job's idempotency key, so the second attempt's
insert did nothing.

## The lease and the token

A claim is one statement. It picks the next job with `FOR UPDATE SKIP
LOCKED`, marks it running, and gives it a fresh random `lease_token` and an
expiry time from the database clock.

Every later write by that worker includes the token:

```sql
WHERE id = $1 AND lease_token = $2 AND status = 'running'
  AND lease_expires_at > clock_timestamp()
```

If worker 1 had not exited but only frozen (a long GC pause, a laptop lid),
and woke up after attempt 2 started, its "done" would match zero rows. RelayQ
records that as `stale_ack_rejected` instead of letting it overwrite the
newer attempt. A test does exactly this, and when I removed the token and
expiry checks from that predicate the test failed.

## What the queue cannot do

Run the same demo with the crash *before* the receipt and the history shows
the receipt written by attempt 2. That is fine for a row in the same
database. It is not fine for a card charge or an email: the first attempt may
have reached the outside world before dying. The fix lives in the external
call (pass an idempotency key the other side honors), not in the queue.

## How far one PostgreSQL goes

On a 4-CPU cloud VM with PostgreSQL on the same machine and handlers that do
nothing, draining 100,000 queued jobs gave these medians over 5 runs:

| Workers | Jobs/s |
| ---: | ---: |
| 1 | 901 |
| 4 | 2,835 |
| 10 | 3,155 |
| 32 | 3,443 |

With one worker, the database spends 64% of its sampled time waiting for the
worker's next statement: the cost is round trips, about 1.1 ms for the three
commits a job needs. From 10 workers on, 28 to 32% of samples are
`LWLock/WALWrite`, commits waiting their turn to write the log. Row locks are
not the problem; they stay under 4%.

One fix along the way: early on, one worker managed only about 437 jobs/s.
`pg_stat_statements` showed the claim query spent more time being planned
than run, because the driver re-plans unnamed statements on every call.
Preparing the hot-path statements once per connection took it to 1,133
(2.60x).

Full method, raw data and the runs I did not do (one million jobs, a separate
database host) are in [BENCHMARKS.md](../../BENCHMARKS.md).

## Try it

```bash
sh scripts/local-pg.sh start && eval "$(sh scripts/local-pg.sh env)"
DISPOSABLE=yes sh demo.sh
```

The script only touches a schema named `relayq_demo` in a database marked
disposable, and refuses anything else.
