# RelayQ v0.2.0 (draft release notes, not published)

## What changed

- **Heartbeats.** Workers renew leases every lease/3 (configurable). A handler
  that runs longer than its lease keeps it; one that loses it is cancelled.
- **Fencing everywhere.** Renew, progress, complete, fail and release all need
  the current lease token and an unexpired lease. Rejected late writes are
  recorded as `stale_ack_rejected`.
- **Independent reaper.** Expired leases are recovered in bounded batches on a
  timer, not only when a worker is idle.
- **Lifecycle.** New states `scheduled`, `succeeded` (was `completed`) and
  `cancelled`; cooperative cancellation; delayed jobs; recurring schedules with
  `skip` or `catch_up` for missed runs; graceful shutdown that drains, then
  releases.
- **Retries.** Capped exponential backoff with jitter, permanent errors,
  dead-letter listing and audited redrive (CLI and operations page, both ask
  for confirmation).
- **Fairness.** Priority ordering, with every Nth claim taking the oldest due
  job so low-priority work cannot starve; per-queue concurrency limits.
- **Operations page** at `/`: queue depth, worker heartbeat age, retry
  histogram, queue wait percentiles, job search with the attempt timeline and
  receipt.
- **Metrics.** Prometheus text on `/metrics` (JSON kept for plain clients) and
  per-worker metrics; optional JSON trace lines.
- **Clients.** Go, Python and TypeScript, with typed errors, bounded waits and
  retries that reuse the idempotency key.
- **Safety.** `DATABASE_URL` is ignored. Destructive commands need an explicit
  opt-in, a database commented `relayq:disposable`, a non-superuser role and a
  `relayq_demo*`/`relayq_bench_*`/`relayq_test_*` schema.
- **Migrations.** Versioned, with an upgrade test from the original schema.
- **Performance.** Hot-path statements are prepared; see BENCHMARKS.md for the
  measured effect.

## Upgrading

Stop workers, run `relayq migrate`, start the new binaries. Migration 0002
renames columns and maps `completed` to `succeeded`. The connection variable is
now `RELAYQ_DATABASE_URL`.

## Known limits

At-least-once execution; the API has no authentication; benchmarks are from
one local machine.
