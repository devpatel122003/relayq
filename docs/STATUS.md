# Status of the RelayQ v2 work

Progress note for whoever picks this up next. Branch
`claude/great-ritchie-aeu9f8`, started from `main` at `eddac57`. Pushed, with
draft pull request devpatel122003/relayq#1 open; not merged.

Legend: **pass** = done and checked by a command in this repository;
**partial** = done with a stated gap; **blocked** = needs something this
machine did not have; **not run** = deliberately skipped.

## Stage matrix

| Stage | Item | Status | Evidence |
| --- | --- | --- | --- |
| 0 | Baseline run, failures recorded separately | pass | `docs/evidence/baseline.md` |
| 0 | Characterization tests for working behavior | pass | `TestContractPreservedFromV1` in `internal/httpapi/api_test.go` |
| 0 | Design note (main choice, rejected alternative) | pass | `docs/design-note.md` |
| 1 | Split into storage, worker, HTTP, observability, commands | pass | `internal/{store,worker,httpapi,obs,cli}` |
| 1 | Versioned migrations and upgrade test | pass | `internal/store/migrations/`, `TestUpgradeFromBaseline` |
| 1 | Disposable marker, scoped role, explicit opt-in, refusal test | pass | `internal/store/safety.go`, `TestRefusesUnmarkedDatabase`, CLI exit 3 |
| 1 | Documented state transitions | pass | `docs/semantics.md` |
| 1 | DB-time, SKIP LOCKED claims, indexes checked with EXPLAIN | pass | `docs/evidence/query-plans.md` |
| 1 | Fairness | pass | `TestClaimOrderAndFairness`, `TestPriorityFairness` |
| 1 | Idempotent enqueue, conflict on changed payload | pass | `TestEnqueueIdempotency` |
| 2 | Heartbeat, fencing on every write, cancel on lost lease | pass | `TestLongHandlerKeepsLease`, `TestLeaseFencing`, `TestStaleAcknowledgementIsRejected` |
| 2 | Independent bounded reaper under load | pass | `TestReapBoundedBatches`, `TestReapingUnderContinuousTraffic` |
| 2 | Retries with cap and jitter, permanent errors, dead letters, audited redrive | pass | `TestFailRetryAndCap`, `TestPoisonAndPermanentFailures`, `TestCancelRedriveAndTimeline` |
| 2 | Shutdown drain, backoff on DB errors, in-flight and per-queue limits | pass | `TestShutdownDrainsThenReleases`, `TestSurvivesConnectionLoss`, `TestPerQueueConcurrencyLimit` |
| 2 | Delayed and recurring jobs, missed-run policy | pass | `TestDelayedJobsWaitUntilDue`, `TestSchedulesMissedRunsAndRacingSchedulers`, `TestRecurringScheduleRunsOncePerOccurrence` |
| 2 | Cooperative cancel; cancel vs completion resolved | pass | `TestCancelRunningJobIsCooperative`, `TestCancelWinsOverPermanentFailure` |
| 2 | Receipt table; why external systems need their own idempotency | pass | `internal/store/receipts.go`, `docs/semantics.md` |
| 3 | CLI, Python and TypeScript clients with typed errors and retry examples | pass | `internal/cli`, `clients/python`, `clients/typescript` (4 + 4 tests) |
| 3 | Operations page with timeline, receipt, confirmed redrive | pass | `internal/httpapi/ui`, `docs/media/ops-*.png` |
| 3 | Per-queue Prometheus metrics, optional traces, no job IDs in labels | pass | `TestPrometheusMetricsHaveNoJobIDs`, `RELAYQ_TRACE=stderr` |
| 4 | Crash before and after receipt, takeover, stale ack, one receipt | pass | `TestCrashedWorkerIsRecovered`, `demo.sh` |
| 4 | Long handlers, duplicates, DB restart, poison, shutdown, fairness, schedules, reaping | pass | tests above; restart via `scripts/restart-test.sh` |
| 4 | Worker sweep 1–32 at fixed pool, pool sweep, 1k and 100k | pass | `bench/runs/` (4 folders, 115 timed runs) |
| 4 | One million jobs | not run | time budget; not extrapolated |
| 4 | Bottleneck found from measurements before changing anything | pass | `BENCHMARKS.md#finding-the-bottleneck-before-changing-anything` |
| 4 | Commit bottleneck fixed and measured (follow-up) | pass | batched claims and completions; 32 workers 4,318 to 7,354 jobs/s at 100,000 jobs, no gain at 1 to 10 workers; `bench/runs/*-batch-ab-*` (2 folders, 95 timed runs), `BENCHMARKS.md#fixing-it-batched-claims-and-completions` |
| 4 | Benchmarks with handler work, 5 ms and 50 ms (follow-up) | pass | 50 ms: 88 to 93% of the no-overhead ceiling up to 64 workers, batching no effect; 5 ms: batching 3,134 to 4,235 jobs/s at 64 workers, no gain at 32; `bench/runs/*-handler-*` (3 folders, all valid), `BENCHMARKS.md#handlers-that-do-work-5-ms-and-50-ms-per-job` |
| 5 | Terminal and timeline side by side; throughput and latency charts; why scaling flattens; broker evidence | pass | `README.md`, `docs/media/showcase.png`, `BENCHMARKS.md#why-scaling-flattens` |
| 6 | Fast and full CI profiles, least privilege, pinned actions, timeouts | partial | fast profile (`go`, `clients`) passes on GitHub Actions for pull request #1 at `ed1cc1c`; full profile (manual dispatch) **not run**; see `RELEASE.md#hosted-ci` |
| 6 | Run folders with provenance, raw JSONL, validation, generated tables and plots | pass | `bench/runs/*/{meta.json,runs.jsonl,validation.json}`, `scripts/bench_report.py` |
| 6 | Status badge | not run | the workflow has not run on `main` yet, so there is no verified badge target |
| 6 | Coverage percentage | not run | not measured, so not reported |
| 7.1 | README: demo first, real capture, one result with data link, quick start, Mermaid, limits | pass | `README.md` |
| 7.1 | PROJECT.md turned into requirements | pass | `docs/requirements.md` |
| 7.2 | 390 px and 1440 px, keyboard, focus, states, reduced motion | pass | `RELEASE.md#operations-page`; screen reader not tested |
| 7.3 | Real capture, social preview, metadata, release notes, article draft | pass | `docs/media/`, `docs/launch/` (nothing applied on GitHub) |
| 7.4 | Interview notes | removed | written, then deleted at the owner's request; not part of this pull request |
| 7.5 | Fresh checkout: format, vet, tests, demo, bench smoke | pass | see "Fresh checkout" below |
| 7.5 | Compose start-up | blocked | no Docker daemon on this machine |

## Fresh checkout

`git clone` of the branch at `1651970` into an empty scratch directory, with
every `RELAYQ_*` variable unset first, then the README quick start
(`sh scripts/local-pg.sh start && eval "$(sh scripts/local-pg.sh env)"`):

| Step | Result |
| --- | --- |
| `go mod download`, `gofmt -l .`, `go vet ./...` | clean |
| `RELAYQ_DISPOSABLE=yes RELAYQ_REQUIRE_DB=1 go test -race -count=1 ./...` | all 4 test packages `ok` |
| `DISPOSABLE=yes sh demo.sh` | exit 0; `status=succeeded attempts=2 receipts=1`, receipt written by attempt 1 |
| `go run . bench --jobs 200 --workers 1,4 --repeats 1 --warmup 0 --modes phased` | 2 runs, `valid=true`, `dirty: false` |
| Python client tests | 4 passed |
| TypeScript client, `npm ci && npm test` | 4 passed |
| `sh scripts/restart-test.sh` | **failed at first**, then fixed and passed (below) |

Defect found here: `local-pg.sh start` exited with an error when the cluster
was already running, which is exactly the state the README quick start
leaves. So `restart-test.sh` failed for anyone who followed the README first,
and its exit trap would have stopped a cluster the user had started. Fixed:
`start` keeps a running cluster, a new `status` command reports it, and
`restart-test.sh` stops the cluster only if it started it. Rerun both ways
(cluster already running, and stopped beforehand): `TestSurvivesDatabaseRestart`
passed each time, and the cluster was left as found.

## Next actions

1. Review pull request #1 and decide whether to merge it.
2. After a merge, once the workflow passes on `main`, a badge pointing at it
   would have a verified target. Optionally run the full profile from the
   Actions tab (workflow_dispatch, profile `full`).
3. On a machine with Docker: `docker compose up -d --wait`, then the README
   quick start with the Compose URLs.
4. Optional: the one-million-job run with `--jobs 1000000 --workers 10
   --repeats 3`, only if disk allows. Disk use per run was not measured;
   check free space first.
5. Decide on the three known gaps in `docs/semantics.md#known-gaps`.
6. Optional: explain the remaining 1 to 1.5 ms of fixed cost per job with
   one worker (`BENCHMARKS.md#handlers-that-do-work-5-ms-and-50-ms-per-job`).
