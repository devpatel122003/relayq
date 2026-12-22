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

## Contents

[Why this exists](#why-this-exists) ·
[What it does](#what-it-does) ·
[Results](#results) ·
[How it works](#how-it-works) ·
[Guarantees and limits](#guarantees-and-limits) ·
[Quick start](#quick-start) ·
[Testing](#testing) ·
[Project layout](#project-layout) ·
[Further reading](#further-reading)

## Why this exists

Most applications that need background jobs already run PostgreSQL. Using it
as the queue means one less system to run, and a job can be enqueued in the
same transaction as the data it is about. The catch is that a database queue
is easy to get subtly wrong, and the failures only show up when something
crashes:

- **Lost jobs.** A worker takes a job and dies. If nothing notices, the job
  sits in "running" forever.
- **Zombie acknowledgements.** A worker stalls (a long GC pause, a network
  partition), its job is given to someone else, and then the first worker
  wakes up and marks the job done, or failed, on top of the second worker's
  run.
- **Duplicate side effects.** A worker does the work, then crashes before it
  can say so. The job runs again. Unless the work itself is idempotent, the
  customer is charged twice.
- **Stalls under failure.** A dropped connection, a restarted database or a
  deploy that interrupts handlers should cost a retry, not a stuck queue.

RelayQ is built to handle each of these on purpose, and to be honest about the
one it cannot fix: no queue can make a retried side effect harmless. The crash
demo shows that line exactly, and the receipt table shows what the handler has
to do about it.

## What it does

| Area | What you get |
| --- | --- |
| Delivery | At-least-once execution, leases with heartbeats, a fencing token on every write, automatic recovery of crashed workers' jobs |
| Scheduling | Priorities with a fairness rule so low-priority work cannot starve, delayed jobs, recurring schedules, per-queue concurrency limits |
| Failure handling | Retries with jittered exponential backoff, dead-letter state and redrive, cancellation, graceful shutdown that gives interrupted jobs back without spending an attempt |
| Idempotency | Idempotent enqueue by `(queue, key)`; a receipt pattern for side effects |
| Performance | One-statement claims with `FOR UPDATE SKIP LOCKED`, prepared hot-path statements, claims and completions batched across worker slots, `LISTEN/NOTIFY` wake-ups |
| Operations | Operations page with per-job timelines, Prometheus metrics, a JSON span log per attempt, a reconcile command that accounts for every job ID |
| Interfaces | HTTP API, `relayq` CLI, Go, Python and TypeScript clients |
| Safety | Destructive commands refuse to run unless the database is explicitly marked disposable, the role is not a superuser and the schema is a throwaway one |

## Results

All numbers come from `relayq bench` on one 4-CPU cloud VM with PostgreSQL
on the same machine. Each cell is the median of 5 runs in alternating order,
and every run is validated: each job succeeded exactly once and wrote exactly
one receipt. Raw data for every number is committed under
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

Local runs on Intel(R) Xeon(R) Processor @ 2.30GHz, 4 logical CPUs, 16473128 kB RAM; go1.27.5; PostgreSQL 16.16 (Ubuntu 16.16-0ubuntu0.24.04.1) on the same machine. Not a production deployment. Method and caveats: [BENCHMARKS.md](BENCHMARKS.md).

Compare numbers within a row, not across rows. Each row's two columns were measured in the same run, alternating; different rows come from different runs, and this cloud VM's speed drifted between them (see [Confounders](BENCHMARKS.md#confounders)).

![Drain rate with and without batching](docs/bench/batch-ab-10k.svg)
![Queue wait with and without LISTEN wake-ups](docs/bench/wakeups.svg)
<!-- bench-headline:end -->

What the numbers say:

- **Batching found and fixed the real bottleneck.** Without batching,
  throughput stopped growing at about 4,500 jobs/s, and database wait
  sampling showed commits queuing to write the transaction log. Claims and
  completions from different worker slots now share one statement, which took
  32 workers from 4,318 to 7,354 jobs/s on 100,000 jobs. It makes no
  difference at 1 to 10 workers, and the benchmarks say so.
  ([details](BENCHMARKS.md#fixing-it-batched-claims-and-completions))
- **Wake-ups make an idle queue fast without hammering the database.**
  With jobs arriving one at a time and workers polling every 250 ms, a new
  job waited a median of 42.6 ms with 4 workers. Workers now `LISTEN` for a
  notification sent with each insert, which brought that to 1.0 ms (p95 from
  146.8 ms to 2.2 ms). Polling every 20 ms instead only reached 5.4 ms and
  sent 5.08 claim statements per job, against 2.20 with `LISTEN`.
  ([details](BENCHMARKS.md#waking-idle-workers-listennotify))
- **With realistic job durations the queue gets out of the way.** With jobs
  that take 50 ms, 64 workers ran at 1,152 jobs/s, 90% of the 1,280 they could
  reach if the queue cost nothing. With 5 ms jobs the queue starts to matter
  around 64 workers, where batching raised throughput from 3,134 to 4,235
  jobs/s. ([details](BENCHMARKS.md#handlers-that-do-work-5-ms-and-50-ms-per-job))
- **Wake-ups no longer slow down enqueue.** PostgreSQL makes transactions
  that sent a `NOTIFY` take turns at commit, so one notification per insert
  cut parallel single-row enqueue from 3,526 to 2,014 jobs/s. Sending at most
  one per queue every 5 ms brought it to 3,643 against 3,665 without
  notifications (15 runs each), while an idle worker still picks up a new job
  in about 1 ms. ([details](BENCHMARKS.md#wake-up-notifications-under-heavy-enqueue-load))
- **A million-job run found a slowdown, and tuning autovacuum fixed it.**
  Throughput fell as dead row versions piled up between autovacuum passes
  (every claim and completion leaves one). Vacuuming `jobs` at 2% dead rows
  and checking every 10 s raised one-million-job throughput with 32 workers
  from 2,945 to 3,415 jobs/s, every job exactly once. PostgreSQL's group
  commit (`commit_delay`) made every configuration slower.
  ([details](BENCHMARKS.md#one-million-jobs))
- **Prepared statements matter at one worker.** Preparing the hot-path
  statements took a single worker from 437 to 1,133 jobs/s, because each
  claim no longer pays for planning.

These are measurements on one machine with generated load, not a production
deployment. [BENCHMARKS.md](BENCHMARKS.md) has the method, every table, the
confounders and what was not run.

## How it works

```mermaid
flowchart LR
    subgraph clients[Clients]
        cli[relayq CLI]
        py[Python client]
        ts[TypeScript client]
    end
    ops[Operations page]
    subgraph api[relayq api]
        http[HTTP routes]
        metrics["/metrics"]
    end
    subgraph worker[relayq worker process]
        listen[LISTEN connection]
        slots[worker slots<br/>claim, run, complete]
        hb[heartbeat per job]
        reaper[reaper loop]
        sched[scheduler loop]
    end
    subgraph pg[(PostgreSQL schema)]
        jobs[jobs]
        attempts[job_attempts]
        events[job_events]
        receipts[receipts]
        schedules[schedules]
        workers[workers]
    end
    clients -->|POST /jobs, GET, cancel| http
    ops -->|/api/overview, timeline, redrive| http
    http -->|"INSERT + NOTIFY"| jobs
    jobs -.->|notification| listen
    listen -->|wake an idle slot| slots
    slots -->|"claim: FOR UPDATE SKIP LOCKED, lease token"| jobs
    slots -->|"demo handler: INSERT ... ON CONFLICT DO NOTHING"| receipts
    slots -->|"complete / fail: token must match"| jobs
    hb -->|renew lease| jobs
    reaper -->|expired leases, batches of 500| jobs
    sched -->|"one job per occurrence key"| jobs
    jobs --- attempts
    jobs --- events
```

A job's life, in order:

1. **Enqueue.** `POST /jobs` inserts the job and sends a `NOTIFY` in the same
   statement, so the notification goes out only if the insert commits (at
   most one per queue every 5 ms; later inserts in that window share one). A
   repeated `(queue, key)` returns the existing job instead of a duplicate.
2. **Claim.** One short statement locks the next due row with
   `FOR UPDATE SKIP LOCKED`, marks it running with a lease token and an expiry
   set by database time, records the attempt and commits. The handler runs
   after that, with no transaction open. Idle workers find new jobs through
   `LISTEN` instead of waiting for their next poll.
3. **Run.** While the handler runs, a heartbeat renews the lease. If renewals
   keep failing, the handler is cancelled when the lease runs out, before the
   database could hand the job to anyone else.
4. **Finish.** Complete, fail, release and progress writes must present the
   token and an unexpired lease. A late "done" from a worker that lost its
   lease changes nothing and is recorded as `stale_ack_rejected`.
5. **Recover.** A reaper on its own timer moves expired leases back to the
   queue (with backoff) or to dead after the last attempt, in bounded batches
   that do not block live workers.

Three decisions carry most of the design:

- **Fence the job row, deduplicate the side effect.** The token makes sure
  only one worker can change a job's state at a time. It cannot reach an
  email provider or a payment API, so side effects carry their own
  idempotency key; the demo's `receipts (queue, key)` table is the example.
  The alternative, running the handler inside the claim transaction, was
  rejected because it holds a lock and a connection for the whole run and
  still does nothing for external side effects.
  ([design note](docs/design-note.md))
- **Workers choose their lease tokens.** If a claim commits but its reply is
  lost, the worker still knows which tokens it may hold and hands those jobs
  straight back, instead of leaving them stuck until the lease expires.
  ([semantics](docs/semantics.md#lost-claim-replies))
- **Batch across slots, not across time.** When several slots of one worker
  claim or complete at the same moment, their writes go out as one statement.
  There is no timer, so an idle system never waits for a batch to fill.

## Guarantees and limits

**Guaranteed**

- At-least-once execution: a job is retried until it succeeds or runs out of
  attempts, even if workers crash, connections drop or PostgreSQL restarts.
- One owner at a time: a job's state can only be changed by the worker
  holding its current, unexpired lease.
- An interrupted job is given back at shutdown without spending an attempt.
- Destructive commands only run against a database marked disposable.

**Not guaranteed, by design**

- Exactly-once execution. A handler can run more than once (a crash after the
  work, before the acknowledgement). Make handlers idempotent; the receipt
  table shows how.
- Hard cancellation. Cancelling a running job asks the handler to stop; if it
  finishes anyway, the job is reported as succeeded with
  `cancel_requested: true`.

**Known limits**

- Measured on one machine with PostgreSQL on the same host, up to one
  million jobs; not tested on a separate database server or in production.
- The enqueue notification limit is per process, so many producer processes
  each send their own notifications.
- The HTTP API has no authentication and binds to 127.0.0.1.
- The operations overview scans tables for counts and percentiles. That is
  fine at the sizes tested here (up to 100,000 jobs) but will not be at
  hundreds of millions of rows.
- If a claim reply is lost and the database then stays unreachable for a
  whole lease, those jobs are recovered by the reaper and lose one attempt.
- Migration 0002 renames columns, so stop old workers before migrating.
- Autovacuum must keep up with the dead rows every job leaves behind.
  Migration 0003 tunes the `jobs` table; the server's `autovacuum_naptime`
  should be lowered to 10s too ([details](docs/operations.md#postgresql-settings)).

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

### Using it from code

```go
c := client.New("http://127.0.0.1:8080")
job, err := c.Submit(ctx, client.SubmitRequest{
    Queue: "emails", Key: "welcome-42", Payload: json.RawMessage(`{"user":42}`),
})
```

A worker is a map from queue name to handler. The handler gets a context that
is cancelled if the lease is lost, the job is cancelled or the worker shuts
down:

```go
pool, err := worker.New(store, worker.Config{Queues: []string{"emails"}, Concurrency: 8},
    map[string]worker.Handler{"emails": sendWelcomeEmail})
pool.Run(ctx)
```

Python and TypeScript clients are in [`clients/`](clients/). Their examples
derive the idempotency key from the order ID, so a retried submit can never
create a second job.

## Testing

```bash
RELAYQ_DISPOSABLE=yes go test -race -count=1 ./... && go vet ./...
```

```bash
sh scripts/restart-test.sh       # restarts a local PostgreSQL in the middle of a run
```

```bash
(cd clients/python && python3 -I -m unittest discover -v -s . -p 'test_*.py')
```

```bash
(cd clients/typescript && npm ci && npm test)
```

The integration tests run against real PostgreSQL, each in its own throwaway
schema. They skip without `RELAYQ_TEST_DATABASE_URL`; `RELAYQ_REQUIRE_DB=1`
turns the skip into a failure, which CI uses so it cannot pass by skipping.
What they cover, among others:

| Failure | Test |
| --- | --- |
| Worker crashes after the side effect, before acknowledging | `demo.sh` (also run in CI) |
| Late acknowledgement from a worker that lost its lease | `TestStaleAcknowledgementIsRejected` |
| Claim commits but its reply is lost | `TestLostClaimReplyIsReleasedAtOnce` |
| Renewals fail until the lease deadline | `TestHeartbeatCancelsAtDeadlineWhenRenewalsFail` |
| Connections killed mid-run | `TestSurvivesConnectionLoss` |
| PostgreSQL restarted mid-run | `TestSurvivesDatabaseRestart` (via `scripts/restart-test.sh`) |
| Shutdown with jobs in flight | `TestReleaseGivesTheAttemptBack`, `TestNoClaimAfterShutdownStarts` |
| Low-priority job behind a stream of high-priority ones | `TestPriorityFairness` |
| Destructive command pointed at the wrong database | `TestRefusesUnmarkedDatabase`, `TestDropSchemaRefusesForeignObjects` |
| Upgrade from the original schema with live data | `TestUpgradeFromBaseline` |

Several of these were checked by breaking the code on purpose: with the fix
removed, the test fails.

GitHub Actions runs three jobs on every push: Go tests with the race detector
against a PostgreSQL service container, the README quick start against the
Docker Compose database, and the Python and TypeScript clients. A fourth job,
started by hand, runs the restart test and a benchmark.

### Running the benchmark

```bash
RELAYQ_DISPOSABLE=yes go run . bench --jobs 10000 --workers 1,4,10,32 --repeats 5
```

```bash
python3 scripts/bench_report.py bench/runs/<run-folder> ...
```

Each run writes `meta.json` (revision, hardware, versions, exact command),
`runs.jsonl` and `validation.json`. The report script refuses folders that
failed validation and regenerates every table and chart; no benchmark number
in this repository is typed by hand.

## Project layout

| Path | What is there |
| --- | --- |
| `internal/store` | Every SQL statement, migrations, the disposable-database guard |
| `internal/worker` | Worker lifecycle: claim, heartbeat, finish, reaper, scheduler, shutdown, batching, wake-ups |
| `internal/httpapi` | HTTP routes and the operations page |
| `internal/obs` | Prometheus metrics and traces |
| `internal/bench` | The benchmark harness |
| `internal/cli` | The `relayq` command |
| `client`, `clients/python`, `clients/typescript` | API clients |
| `bench/runs` | Raw benchmark data behind every published number |
| `docs` | Semantics, design note, operations, requirements, evidence |

## Further reading

- [Delivery semantics](docs/semantics.md): states, leases, retries,
  cancellation, shutdown, lost replies and limits, in detail
- [Design note](docs/design-note.md): the main design decision and the
  strongest alternative that lost
- [Benchmarks](BENCHMARKS.md): method, every result, how the bottleneck was
  found, confounders
- [Operations](docs/operations.md): processes, metrics, dead letters,
  schedules, database safety
- [Requirements](docs/requirements.md): each requirement with the test that
  checks it
- [Query plans](docs/evidence/query-plans.md) and
  [baseline before v2](docs/evidence/baseline.md)

## Author

Built by Dev Patel ([@devpatel122003](https://github.com/devpatel122003)).
