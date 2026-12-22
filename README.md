# RelayQ

Background jobs on PostgreSQL that survive a crashed worker, plus a demo that
shows exactly where "at least once" stops protecting you.

![Terminal running the crash demo next to the operations page timeline for the same job](docs/media/showcase.png)

*Left: `demo.sh` output. Right: the operations page for the same job. Worker 1
writes the receipt and exits with status 42 before acknowledging; its lease
expires, worker 2 claims attempt 2, finds the receipt already there and
succeeds. Two attempts, one receipt. Real capture, 2026-12-22, local database.*

## The result worth quoting

<!-- bench-headline:begin -->
| Measurement | Baseline | Result | Data |
| --- | ---: | ---: | --- |
| Batched claims and completions, 100,000 jobs, 10 workers | 4,118 jobs/s | 4,269 jobs/s (1.04x) | [raw](bench/runs/20261222T032305Z-576e83597242-batch-ab-100k/runs.jsonl) |
| Batched claims and completions, 100,000 jobs, 32 workers | 4,318 jobs/s | 7,354 jobs/s (1.70x) | [raw](bench/runs/20261222T032305Z-576e83597242-batch-ab-100k/runs.jsonl) |
| 100,000 jobs, phased drain, median jobs/s by worker count | 1 worker: 901 | 4: 2,835, 10: 3,155, 16: 3,335, 32: 3,443 | [raw](bench/runs/20261222T020220Z-22670a7ec980-char-100k/runs.jsonl) |
| Prepared vs unprepared, 1 worker | 437 jobs/s | 1,133 jobs/s (2.60x) | [raw](bench/runs/20261222T020021Z-22670a7ec980-prepare-ab/runs.jsonl) |
| Prepared vs unprepared, 10 workers | 1,581 jobs/s | 2,879 jobs/s (1.82x) | [raw](bench/runs/20261222T020021Z-22670a7ec980-prepare-ab/runs.jsonl) |

Local runs on Intel(R) Xeon(R) Processor @ 2.30GHz, 4 logical CPUs, 16473128 kB RAM; go1.27.5; PostgreSQL 16.16 (Ubuntu 16.16-0ubuntu0.24.04.1) on the same machine. Not a production deployment. Method and caveats: [BENCHMARKS.md](BENCHMARKS.md).

Compare numbers within a row, not across rows. Each row's two columns were measured in the same run, alternating; different rows come from different runs, and this cloud VM's speed drifted between them (see [Confounders](BENCHMARKS.md#confounders)).

![Drain rate vs worker count, 100,000 jobs](docs/bench/throughput-100k.svg)
![Queue wait p50 and p95 vs worker count, 1,000 jobs](docs/bench/queue-wait-1k.svg)
<!-- bench-headline:end -->

Without batching, throughput stopped growing at about 10 to 16 workers on
this 4-CPU machine, and the samples pointed at commits waiting on the
write-ahead log ([why](BENCHMARKS.md#why-scaling-flattens)). Batching claims
and completions across workers took 32 workers from 4,318 to 7,354 jobs/s
([how, and where it does not help](BENCHMARKS.md#fixing-it-batched-claims-and-completions)).

With handlers that wait 50 ms per job, 64 workers ran at 1,152 jobs/s, 90% of
the 1,280 they could reach if the queue cost nothing, and batching made no
difference. With 5 ms per job the queue becomes the limit around 64 workers,
where batching raised throughput from 3,134 to 4,235 jobs/s
([handler-work runs](BENCHMARKS.md#handlers-that-do-work-5-ms-and-50-ms-per-job)).

## Quick start

Prerequisites: Go 1.27, PostgreSQL 16 (either Docker Compose, or the
`initdb`/`pg_ctl` binaries from a PostgreSQL 16 package), and `psql`.

```bash
git clone https://github.com/devpatel122003/relayq.git
cd relayq
```

Start a throwaway database with a scoped role, a database marked disposable,
and an unmarked one that tests use to prove destructive commands refuse it.
Pick one:

```bash
sh scripts/local-pg.sh start && eval "$(sh scripts/local-pg.sh env)"
```

```bash
docker compose up -d --wait
export RELAYQ_DATABASE_URL='postgres://relayq_dev:relayq_local_only@127.0.0.1:55432/relayq_dev?sslmode=disable'
export RELAYQ_TEST_DATABASE_URL="$RELAYQ_DATABASE_URL"
export RELAYQ_UNMARKED_DATABASE_URL='postgres://relayq_dev:relayq_local_only@127.0.0.1:55432/relayq_dev_unmarked?sslmode=disable'
```

(The `local-pg.sh` path was tested for this release. The Compose file passes
`docker compose config` but was not started, because the build machine had no
Docker daemon.)

Run the crash demo. It drops and recreates only the `relayq_demo` schema:

```bash
DISPOSABLE=yes sh demo.sh
```

Expected ending:

```text
job 1  demo/order-...  status=succeeded  attempts=2  receipts=1
  ...  attempt 1  receipt written
  ...  attempt 1  lease expired (next: scheduled)
  ...  attempt 2  receipt already existed (insert skipped)
  ...  attempt 2  succeeded
receipt: demo/order-... written by attempt 1
```

Live version with the operations page:

```bash
export RELAYQ_SCHEMA=relayq_demo
./relay api                      # http://127.0.0.1:8080
./relay worker                   # second terminal
./relay submit --key order-42 --payload '{"amount_cents":700}' --wait 10s
```

Payload `"poison"` fails every time (ends dead at 3 attempts), `"invalid"` fails
permanently, `{"sleep_ms": 5000}` runs long enough to try cancel and heartbeats.

## Tests and benchmark

```bash
RELAYQ_DISPOSABLE=yes go test -race -count=1 ./... && go vet ./...
(cd clients/python && python3 -I -m unittest discover -v -s . -p 'test_*.py')
(cd clients/typescript && npm ci && npm test)
RELAYQ_DISPOSABLE=yes go run . bench --jobs 1000 --workers 1,4,10 --repeats 5
python3 scripts/bench_report.py bench/runs/<run-folder> ...
sh scripts/restart-test.sh       # restarts a local PostgreSQL mid-run
```

Integration tests skip without `RELAYQ_TEST_DATABASE_URL`; set
`RELAYQ_REQUIRE_DB=1` to make that a failure (CI does). Each test and each
benchmark run works in its own `relayq_test_*` / `relayq_bench_*` schema and
drops it afterwards.

Cleanup: `sh scripts/local-pg.sh destroy` or `docker compose down -v`.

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
    http --> jobs
    slots -->|"claim: FOR UPDATE SKIP LOCKED, new lease token"| jobs
    slots -->|"demo handler: INSERT ... ON CONFLICT DO NOTHING"| receipts
    slots -->|"complete / fail: token must match"| jobs
    hb -->|renew lease| jobs
    reaper -->|expired leases, batches of 500| jobs
    sched -->|"one job per occurrence key"| jobs
    jobs --- attempts
    jobs --- events
```

- **Claim** is one statement: lock the next due row with `SKIP LOCKED`, mark it
  running with a fresh random token and a lease set by database time, record
  the attempt, commit. The handler runs after that.
- **Every later write** (renew, progress, complete, fail, release) must
  present the token and an unexpired lease. A late "done" from a worker that
  lost its lease changes nothing and is logged as `stale_ack_rejected`.
- **The reaper** runs on its own timer, so expired leases are recovered while
  producers keep adding work.
- **Receipts** are deduplicated by a business key. Fencing cannot reach
  systems outside the database, so those need their own idempotency key.
  [Why](docs/semantics.md#receipts-and-why-external-systems-need-their-own-idempotency).

Code map: `internal/store` (all SQL, migrations, safety guard),
`internal/worker` (lifecycle), `internal/httpapi` (routes and operations
page), `internal/obs` (metrics, traces), `internal/cli`, `internal/bench`,
`client` (Go), `clients/python`, `clients/typescript`.

## Guarantees and limits

- At-least-once execution. Handlers must be idempotent; the demo's receipt
  table shows how.
- One owner can change a job's state at a time (lease token plus database time).
- Cancelling a running job is cooperative. If the handler finishes anyway, the
  job is reported as succeeded with `cancel_requested: true`.
- Queue wait and throughput numbers come from one 4-CPU machine with
  PostgreSQL on the same host. They are not production measurements.
- The HTTP API has no authentication and binds to 127.0.0.1.
- The overview's counts and percentiles scan tables; fine locally, not at
  hundreds of millions of rows.
- Migration 0002 renames columns: stop old workers before migrating.
- The `/jobs/{id}` status `completed` from v1 is now `succeeded`; `/metrics`
  JSON keeps a `completed` key for old scripts.

## More

[Delivery semantics](docs/semantics.md) ·
[Design note](docs/design-note.md) ·
[Operations](docs/operations.md) ·
[Benchmarks](BENCHMARKS.md) ·
[Requirements](docs/requirements.md) ·
[Demo script](docs/demo.md) ·
[Verification record](RELEASE.md) ·
[Status and next steps](docs/STATUS.md) ·
[Baseline before v2](docs/evidence/baseline.md)

Built by Dev Patel ([@devpatel122003](https://github.com/devpatel122003)).
