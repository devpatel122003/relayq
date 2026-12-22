# Design requirements

What RelayQ must do, written as checkable statements. Each links to where it is
implemented and tested.

## Purpose

Run background jobs on PostgreSQL so that a crashed worker never silently loses
a job, and show honestly where at-least-once delivery stops protecting you.

## Functional requirements

| # | Requirement | Implemented in | Checked by |
| --- | --- | --- | --- |
| F1 | `POST /jobs` returns an ID; `GET /jobs/{id}` returns the state | `internal/httpapi` | `TestContractPreservedFromV1` |
| F2 | Bodies over 64 KiB get 413; missing queue, key or payload gets 400 | `httpapi/api.go` | same |
| F3 | Same queue/key with an equal payload returns the original ID; a different payload gets 409; concurrent duplicates create one row | `store/jobs.go` | `TestEnqueueIdempotency` |
| F4 | Delayed jobs are not claimable before `run_at` | `store/lease.go` | `TestDelayedJobsWaitUntilDue` |
| F5 | Claims use one short `FOR UPDATE SKIP LOCKED` statement ordered by queue, priority, due time and ID, committed before the handler runs | `store/lease.go` | `TestClaimOrderAndFairness` |
| F6 | Renew, progress, complete, fail and release require the current token and an unexpired lease (database time) | `store/lease.go` | `TestLeaseFencing` |
| F7 | Leases are renewed by a heartbeat; losing the lease cancels the handler | `worker/worker.go` | `TestLongHandlerKeepsLease`, `TestStaleAcknowledgementIsRejected` |
| F8 | Expired leases are reaped in bounded batches independently of idleness | `store/lease.go`, `worker.reapLoop` | `TestReapBoundedBatches`, `TestReapingUnderContinuousTraffic` |
| F9 | Retryable failures back off exponentially with jitter and a cap; permanent failures go straight to dead; attempts are capped | `worker`, `store.Fail` | `TestPoisonAndPermanentFailures`, `TestFailRetryAndCap` |
| F10 | Dead jobs can be listed and redriven with an audited actor and reason, after confirmation | `store.Redrive`, CLI, ops page | `TestCancelRedriveAndTimeline` |
| F11 | Running jobs can be cancelled cooperatively; completion that wins the race is reported as succeeded | `store.Cancel`, heartbeat | `TestCancel`, `TestCancelRunningJobIsCooperative` |
| F12 | Recurring schedules create one job per occurrence, with a defined missed-run policy | `store/schedules.go` | `TestSchedulesMissedRunsAndRacingSchedulers`, `TestRecurringScheduleRunsOncePerOccurrence` |
| F13 | Shutdown stops claiming, drains in-flight work, then releases what is left | `worker.Run` | `TestShutdownDrainsThenReleases` |
| F14 | In-flight work is bounded per process and per queue | `worker` | `TestPerQueueConcurrencyLimit` |
| F15 | The demo shows two attempts and one receipt after a worker dies after its receipt insert | `demo.sh`, `internal/demo` | `TestCrashedWorkerIsRecovered` |

## Operational requirements

| # | Requirement | Where |
| --- | --- | --- |
| O1 | Per-queue depth, oldest due age, retries, lease expiries, completions, queue wait | `/api/overview`, `/metrics`, ops page |
| O2 | Metric labels never include job IDs | `TestPrometheusMetricsHaveNoJobIDs` |
| O3 | Database errors cause backoff, not crashes | `TestSurvivesConnectionLoss`, `TestSurvivesDatabaseRestart` |
| O4 | Schema changes are versioned migrations with an upgrade test from the original schema | `store/migrations`, `TestUpgradeFromBaseline` |
| O5 | Destructive commands only run against a marked, disposable database with explicit opt-in and a scoped role | `store/safety.go`, `TestRefusesUnmarkedDatabase` |
| O6 | Every accepted job ID can be reconciled against its final or active state | `relayq reconcile --ids`, benchmark validation |
| O7 | A claim whose reply is lost does not strand its jobs until lease expiry | `ReleaseClaims`, `TestLostClaimReplyIsReleasedAtOnce` |
| O8 | An idle worker starts a new job without waiting for its next poll | `LISTEN/NOTIFY`, `TestEnqueueWakesIdleWorker` |
| O9 | A reset never drops objects RelayQ did not create | `Store.DropSchema`, `TestDropSchemaRefusesForeignObjects` |

## Non-goals for this version

Broker clustering, multi-region, Grafana dashboards, exactly-once execution,
authentication on the HTTP API (it binds to 127.0.0.1), and a hosted demo.

## Constraints

Go, PostgreSQL 16, Docker Compose or a local `initdb` cluster. Synthetic data
only. No secrets in the repository.
