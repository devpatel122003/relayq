# Testing RelayQ

## Running the tests

Start the throwaway database from the [README quick start](../README.md#quick-start) first.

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

## What the tests cover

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

## Continuous integration

GitHub Actions runs three jobs on every push: Go tests with the race detector
against a PostgreSQL service container, the README quick start against the
Docker Compose database, and the Python and TypeScript clients. A fourth job,
started by hand, runs the restart test and a benchmark.

## Running the benchmark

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
