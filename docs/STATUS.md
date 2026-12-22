# Status of the RelayQ v2 work

Progress note for whoever picks this up next. Branch
`claude/great-ritchie-aeu9f8`, started from `main` at `eddac57`. Local commits
only; nothing has been pushed.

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
| 5 | Terminal and timeline side by side; throughput and latency charts; why scaling flattens; broker evidence | pass | `README.md`, `docs/media/showcase.png`, `BENCHMARKS.md#why-scaling-flattens` |
| 6 | Fast and full CI profiles, least privilege, pinned actions, timeouts | partial | `.github/workflows/test.yml` written and read through; **never run on GitHub** |
| 6 | Run folders with provenance, raw JSONL, validation, generated tables and plots | pass | `bench/runs/*/{meta.json,runs.jsonl,validation.json}`, `scripts/bench_report.py` |
| 6 | Status badge | not run | no verified hosted run, so no badge |
| 6 | Coverage percentage | not run | not measured, so not reported |
| 7.1 | README: demo first, real capture, one result with data link, quick start, Mermaid, limits | pass | `README.md` |
| 7.1 | PROJECT.md turned into requirements | pass | `docs/requirements.md` |
| 7.2 | 390 px and 1440 px, keyboard, focus, states, reduced motion | pass | `RELEASE.md#operations-page`; screen reader not tested |
| 7.3 | Real capture, social preview, metadata, release notes, article draft | pass | `docs/media/`, `docs/launch/` (nothing applied on GitHub) |
| 7.4 | Interview notes | pass | `docs/INTERVIEW.md` |
| 7.5 | Fresh checkout: format, vet, tests, demo, bench smoke | see below | |
| 7.5 | Compose start-up | blocked | no Docker daemon on this machine |

## Fresh checkout

(Filled in after the commit; see the section appended below.)

## Next actions

1. Push the branch and open a pull request (only once you decide to; this
   session did not push).
2. Let the `go` and `clients` jobs run on GitHub. If they pass, consider a
   badge pointing at that workflow.
3. On a machine with Docker: `docker compose up -d --wait`, then the README
   quick start with the Compose URLs.
4. Optional: the one-million-job run with `--jobs 1000000 --workers 10
   --repeats 3`, only if disk allows. Disk use per run was not measured;
   check free space first.
5. Decide on the three known gaps in `docs/semantics.md#known-gaps`.
