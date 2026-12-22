# Operating RelayQ locally

## Processes

| Command | What it does | Connections |
| --- | --- | --- |
| `relayq migrate` | applies `internal/store/migrations/*.sql` in order, each in a transaction under an advisory lock | 2 |
| `relayq api` | HTTP API, operations page at `/`, `/metrics`, `/healthz` on 127.0.0.1:8080 | 8 |
| `relayq worker` | claims and runs jobs; also runs the reaper, the scheduler and the worker heartbeat | concurrency + 4, plus 1 for `LISTEN` |
| `relayq drain` | a worker that exits once its queues have no ready or running jobs and none due within `--idle-horizon` (default: the retry cap) | concurrency + 4, plus 1 for `LISTEN` |

`api` and `worker` refuse to start unless the schema is at the version the
binary expects, so a half-migrated schema is never used. Stop old workers
before migrating to 0002: it renames columns. 0003 only changes a storage
setting on `jobs`, so workers already running keep working; start the new
binary after migrating.

## Operations page

Open http://127.0.0.1:8080/ while `relayq api` runs.

- **Find a job**: type an ID to see the attempt timeline (claims, receipt
  written or already present, lease expiries, stale acknowledgements rejected,
  retries, final state) and the receipt for its queue/key. `#job=12` in the URL
  opens it directly.
- **Queues**: counts per status, age of the oldest due job, queue wait
  p50/p95/p99 over the last 15 minutes with the sample count. p95 is hidden
  below 20 samples and p99 below 100.
- **Retries per finished job**: histogram of attempts minus one (0 to 5+).
- **Workers**: heartbeat age, in-flight count, draining state. A worker whose
  heartbeat is older than 5 s is labelled "no heartbeat".
- **Dead letters**: the oldest 20 dead jobs. Redrive needs the job ID typed
  again and a reason; both go into the job's audit trail.

The page refreshes every 3 s (pause with the Auto-refresh button), works with
a keyboard alone, follows the system light/dark setting, labels every status
with text, and turns tables into stacked cards below 700 px.

Accessibility check (axe-core 4.14.1 in headless Chromium, WCAG 2.1 A and AA
plus best-practice rules, with a job timeline open): no violations in light,
dark, forced-colors (Windows high contrast) or 375 px wide views. Checking
the accessibility tree turned up two fixes: timeline times ran into the
attempt tag ("+0.001sattempt 1"), and the job status had no label. Forced
colors used to hide the retry bars and filled timeline dots, which are now
drawn in system colors. The redrive dialog moves focus to its first field and
returns it to the Redrive button on Escape. Not tested with a real screen
reader (NVDA, VoiceOver) or on Windows itself; the forced-colors result is
Chromium's emulation.

Cost: the overview runs grouped counts over `jobs` and a percentile over
recent `job_attempts`. Fine for local and benchmark sizes; cached for 1 s in
the API. On a large table these would need summary tables.

## Metrics

`/metrics` on the API returns Prometheus text when the client asks for it
(`Accept: text/plain` as Prometheus sends, or `?format=prometheus`). Plain
`curl` still gets the JSON shape from before v2.

API process (database-derived): `relayq_jobs{queue,status}`,
`relayq_oldest_due_age_seconds{queue}`, `relayq_workers`,
`relayq_worker_heartbeat_age_max_seconds`, `relayq_receipts`,
`relayq_http_requests_total{route,code}` (route is the pattern such as
`GET /jobs/{id}`, never the concrete path).

Worker process (`relayq worker --metrics-addr 127.0.0.1:9101`):
`relayq_claims_total{queue}`, `relayq_attempts_finished_total{queue,outcome}`,
`relayq_lease_lost_total{queue}`, `relayq_stale_ack_rejected_total{queue}`,
`relayq_heartbeat_errors_total{queue}`, `relayq_db_errors_total{op}`,
`relayq_reaped_total`, `relayq_write_statements_total{op}` (claim and complete
statements sent; divide by `relayq_attempts_finished_total` to see how well
batching works), `relayq_claims_recovered_total` (jobs released right after
a claim whose reply was lost), `relayq_in_flight{queue}`,
`relayq_queue_wait_seconds{queue}` (histogram), `relayq_handler_seconds{queue}` (histogram).

Job IDs never appear in labels, so the number of series is bounded by queues
times statuses or outcomes. A test checks this.

## Traces

`RELAYQ_TRACE=stderr relayq worker` prints one JSON line per finished attempt:
job ID, attempt, queue/key as trace ID, start, duration, queue wait, outcome,
error. It is a plain span log, not OpenTelemetry.

## Dead letters and redrive

```bash
relayq dead
relayq redrive 42 --reason "fixed the bad address"
```

Redrive asks you to type the job ID again unless `--yes` is given, and refuses
to run without a terminal unless `--yes` is given. It resets the attempt
budget, keeps `attempt_seq` counting, and writes a `redriven` event with actor
and reason.

## Schedules

```bash
relayq schedule --name nightly-report --queue demo --every 24h --missed skip
```

Any worker started with `--schedules` (the default for `worker`) runs the
scheduler loop. See [semantics.md](semantics.md#recurring-jobs).

## PostgreSQL settings

Every claim and completion updates the job's row, and because `status` is
indexed none of those updates are HOT (the cheap kind that skips the
indexes). Each one leaves a dead row version and dead index entries until
autovacuum cleans them up, and claims get slower as they pile up: in a
one-million-job drain throughput fell from about 3,660 to 2,990 jobs/s as
dead rows grew past 300,000 (BENCHMARKS.md, "One million jobs").

- Migration 0003 sets `autovacuum_vacuum_scale_factor = 0.02` on `jobs`, so
  autovacuum starts at 2% dead rows instead of 20%.
- `autovacuum_naptime` is server-wide and defaults to 1 minute, which caps
  autovacuum at one pass per minute however low the trigger is. Set it to
  `10s` on the server. `compose.yaml` and `scripts/local-pg.sh` already do;
  on a managed database, change it in the provider's parameter settings.

Together they kept peak dead rows at 81,562 instead of 392,375 and raised
one-million-job drain throughput from 2,945 to 3,415 jobs/s (1.16x, median
of 2 runs each, alternating with the previous revision).
Not measured: their effect on a busy server running other workloads.

## Database safety

| Rule | Where it is enforced |
| --- | --- |
| `DATABASE_URL` is ignored; only `RELAYQ_DATABASE_URL` (and `RELAYQ_TEST_DATABASE_URL` for tests) is read | `internal/store/store.go`, `internal/testdb` |
| Opening a store runs no DDL; `migrate` is explicit | `store.Open` |
| Dropping anything needs all of: `RELAYQ_DISPOSABLE=yes`, database comment `relayq:disposable`, a non-superuser role, and a schema named `relayq_demo*`, `relayq_bench_*` or `relayq_test_*` | `internal/store/safety.go` |
| A reset drops only RelayQ's own tables, then the schema with `RESTRICT`; anything else in or depending on the schema makes it refuse and roll back | `Store.DropSchema`, `TestDropSchemaRefusesForeignObjects` |
| Tests and benchmark runs each create their own schema and drop it afterwards | `internal/testdb`, `internal/bench` |

`TestRefusesUnmarkedDatabase` checks refusal against an unmarked database and
compares a sentinel row and the schema count before and after.
`scripts/dev-db.sh` creates the scoped role, the marked database and the
unmarked one.
