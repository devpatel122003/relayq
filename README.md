# RelayQ

[![test](https://github.com/devpatel122003/relayq/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/devpatel122003/relayq/actions/workflows/test.yml?query=branch%3Amain)

**Background jobs on PostgreSQL that survive crashed workers, lost connections
and database restarts, with a demo that shows exactly where "at least once"
stops protecting you.**

RelayQ is a job queue written in Go that keeps all of its state in PostgreSQL:
no Redis, no message broker. Workers lease jobs, every write about a job is
checked against that lease, and a crashed worker's jobs come back on their
own. It ships with an HTTP API, a CLI, Python and TypeScript clients, an
operations page, Prometheus metrics and a reproducible benchmark.

![Terminal running the crash demo next to the operations page timeline for the same job](docs/media/showcase.png)

*Left: `demo.sh` output. Right: the operations page for the same job. Worker 1
writes the receipt and exits with status 42 before acknowledging; its lease
expires, worker 2 claims attempt 2, finds the receipt already there and
succeeds. Two attempts, one receipt. Real capture from a local database.*

## What happens if a worker finishes late?

A replacement worker can claim an expired job. When the original worker returns, its old token cannot complete the replacement’s lease. The [state transition rules](docs/semantics.md) explain the database check. External writes can still happen twice, so use a stable idempotency key for the operation across attempts. See [failure tests](docs/testing.md) and [operations](docs/operations.md).

## Why this exists

Most applications that need background jobs already run PostgreSQL. Using it
as the queue means one less system to run, and a job can be enqueued in the
same transaction as the data it is about. But a database queue is easy to get
subtly wrong, and the failures only show up when something crashes: jobs
stuck in "running" after a worker dies, a stalled worker marking a job done
on top of someone else's run, a retried job charging a customer twice, a
dropped connection freezing the queue.

RelayQ handles each of these on purpose, and is honest about the one no queue
can fix: a retried side effect is only harmless if the handler makes it so.
The crash demo shows that line, and the receipt table shows what the handler
has to do.

## Features

- **Delivery:** at-least-once execution, leases with heartbeats, a fencing
  token on every write, automatic recovery of crashed workers' jobs.
- **Scheduling:** priorities that cannot starve low-priority work, delayed
  and recurring jobs, per-queue concurrency limits.
- **Failures:** retries with backoff, dead letters and redrive, cancellation,
  graceful shutdown that gives interrupted jobs back.
- **Performance:** `FOR UPDATE SKIP LOCKED` claims, writes batched across
  worker slots, `LISTEN/NOTIFY` wake-ups, autovacuum tuned for the job table.
- **Operations:** a web page with per-job timelines, Prometheus metrics, an
  HTTP API, a CLI, and Go, Python and TypeScript clients.

## Results

Measured with `relayq bench`; every run is validated (each job succeeded
exactly once with one receipt) and its raw data is in
[`bench/runs/`](bench/runs/).

<!-- bench-headline:begin -->
| Measurement | Baseline | Result | Data |
| --- | ---: | ---: | --- |
| Batched claims and completions, 32 workers, 100,000 jobs, drain rate | 4,318 jobs/s | 7,354 jobs/s (1.70x) | [raw](bench/runs/20261222T032305Z-576e83597242-batch-ab-100k/runs.jsonl) |
| Autovacuum tuned for `jobs` (migration 0003, naptime 10 s), 1,000,000 jobs, 32 workers, drain rate | 2,945 jobs/s | 3,415 jobs/s (1.16x) | [raw](bench/runs/20261222T071118Z-9be7f18e7506-million-fix-after-1/runs.jsonl) |
| Prepared vs unprepared statements, 1 worker, drain rate | 437 jobs/s | 1,133 jobs/s (2.60x) | [raw](bench/runs/20261222T020021Z-22670a7ec980-prepare-ab/runs.jsonl) |
| Batching with 5 ms handlers, 64 workers, drain rate | 3,134 jobs/s | 4,235 jobs/s (1.35x) | [raw](bench/runs/20261222T033623Z-b1aee847d0fe-handler-5ms/runs.jsonl) |
| Median queue wait, jobs arriving one at a time, 4 workers | 42.6 ms (polling every 250 ms) | 1.0 ms (LISTEN/NOTIFY) | [raw](bench/runs/20261222T042850Z-007429de5088-trickle-50/runs.jsonl) |
| Median queue wait, jobs arriving one at a time, 16 workers | 11.2 ms (polling every 250 ms) | 1.0 ms (LISTEN/NOTIFY) | [raw](bench/runs/20261222T042850Z-007429de5088-trickle-50/runs.jsonl) |
| Single-row enqueue, 8 producers, wake-up notifications throttled | 3,665 jobs/s (no notifications) | 3,643 jobs/s (0.99x) | [raw](bench/runs/20261222T062454Z-15de7d28a248-enqueue-notify-more/runs.jsonl) |

One 4-CPU cloud VM, PostgreSQL on the same machine; not production. Compare within a row only: each row's two columns were measured alternately in one session, and the VM's speed drifted between sessions ([confounders](BENCHMARKS.md#confounders)).

![Drain rate with and without batching](docs/bench/batch-ab-10k.svg)
<!-- bench-headline:end -->

The short version: batching writes found and fixed the commit bottleneck
(1.70x at 32 workers), a one-million-job run exposed dead rows piling up
between vacuums (fixed, 1.16x), and wake-ups cut an idle queue's wait from
42.6 ms to 1.0 ms. [BENCHMARKS.md](BENCHMARKS.md) has the method, every
table and how each problem was found.

## Quick start

You need Go 1.27, PostgreSQL 16 and `psql`. PostgreSQL can come from Docker
Compose or from a local PostgreSQL 16 install (`initdb` and `pg_ctl`).

```bash
git clone https://github.com/devpatel122003/relayq.git
cd relayq
```

**1. Start a throwaway database.** Either way you get a scoped role, a
database marked disposable, and an unmarked one that the tests use to prove
destructive commands refuse it.

With Docker Compose:

```bash
docker compose up -d --wait
export RELAYQ_DATABASE_URL='postgres://relayq_dev:relayq_local_only@127.0.0.1:55432/relayq_dev?sslmode=disable'
export RELAYQ_TEST_DATABASE_URL="$RELAYQ_DATABASE_URL"
export RELAYQ_UNMARKED_DATABASE_URL='postgres://relayq_dev:relayq_local_only@127.0.0.1:55432/relayq_dev_unmarked?sslmode=disable'
```

Or with a local PostgreSQL 16 install:

```bash
sh scripts/local-pg.sh start && eval "$(sh scripts/local-pg.sh env)"
```

**2. Run the crash demo.** It drops and recreates only the `relayq_demo`
schema:

```bash
DISPOSABLE=yes sh demo.sh
```

It ends with:

```text
job 1  demo/order-...  status=succeeded  attempts=2  receipts=1
  ...  attempt 1  receipt written
  ...  attempt 1  lease expired (next: scheduled)
  ...  attempt 2  receipt already existed (insert skipped)
  ...  attempt 2  succeeded
receipt: demo/order-... written by attempt 1
```

**3. Run it live, with the operations page.**

```bash
export RELAYQ_SCHEMA=relayq_demo
./relay api                      # operations page on http://127.0.0.1:8080
```

```bash
./relay worker                   # in a second terminal
```

```bash
./relay submit --key order-42 --payload '{"amount_cents":700}' --wait 10s
```

Try payload `"poison"` (fails every time and ends dead after 3 attempts),
`"invalid"` (fails permanently on the first try) or `{"sleep_ms": 5000}` (runs
long enough to watch heartbeats or cancel it).

**4. Clean up.**

```bash
docker compose down -v           # or: sh scripts/local-pg.sh destroy
```

## Trace a job across a worker restart

| Stage | Implementation | Question to answer |
| --- | --- | --- |
| Submission | [Job storage](internal/store/jobs.go) | Which queue and key identify this submission? |
| Claim and renewal | [Lease operations](internal/store/lease.go) | Which worker still has authority to update the job? |
| Execution | [Worker loop](internal/worker/worker.go) | Did the handler finish before the lease expired? |
| Effect tracking | [Receipt storage](internal/store/receipts.go) | Is a receipt already recorded for the queue and key? |

Use the quick-start example in an isolated database. Repeat the submission with the same key and payload, then compare its job identity with a submission using a fresh key. Keep the queue constant throughout. Look at [the store tests](internal/store/store_test.go) for the behavior expected when a claim expires.

When diagnosing duplicate effects, record the application operation key separately from the lease token. A retry needs a new claim while the external operation still represents the same business action.

## Documentation

| Document | What it covers |
| --- | --- |
| [How it works](docs/architecture.md) | Components, a job's life, key decisions, guarantees and limits, using it from code, project layout |
| [Delivery semantics](docs/semantics.md) | States, leases, retries, cancellation, shutdown, lost replies |
| [Design note](docs/design-note.md) | The main design decision and the strongest alternative |
| [Benchmarks](BENCHMARKS.md) | Method, every result, how bottlenecks were found, confounders |
| [Testing](docs/testing.md) | Running the tests, what each failure test covers, CI, running the benchmark |
| [Operations](docs/operations.md) | Processes, metrics, PostgreSQL settings, dead letters, database safety |
| [Requirements](docs/requirements.md) | Each requirement with the test that checks it |
| [Evidence](docs/evidence/) | [Query plans](docs/evidence/query-plans.md) and the [baseline before v2](docs/evidence/baseline.md) |

## Limits

At-least-once, not exactly-once: make handlers idempotent. Tested on one
machine with PostgreSQL on the same host, up to one million jobs, not in
production. The HTTP API has no authentication and binds to 127.0.0.1. Full
list: [guarantees and limits](docs/architecture.md#guarantees-and-limits).

## Author

Built by Dev Patel ([@devpatel122003](https://github.com/devpatel122003)).
