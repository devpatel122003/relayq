# Local verification record

What was run for this branch, where, and what it showed. Nothing here was run
on hosted CI, and nothing was pushed or published.

## Environment

- Linux VM, 4 logical CPUs (Intel Xeon @ 2.30GHz), 16 GB RAM.
- Go 1.27.5, Node 22.24.0, Python 3.13, PostgreSQL 16.16 started locally with
  `initdb`/`pg_ctl` (no Docker daemon was available).
- Databases: a scoped non-superuser role `relayq_dev`, a database commented
  `relayq:disposable`, and an unmarked `relayq_dev_unmarked` with a sentinel
  row, created by `scripts/dev-db.sh`. Every test and benchmark run used its
  own schema and dropped it afterwards.

## Checks

| Check | Command | Result |
| --- | --- | --- |
| Format | `gofmt -l .` | no files listed |
| Vet | `go vet ./...` | clean |
| Unit and integration tests | `RELAYQ_DISPOSABLE=yes RELAYQ_REQUIRE_DB=1 go test -race -count=1 ./...` | 36 passed, 1 skipped (restart test, which needs a restart command), 0 failed |
| Database restart | `sh scripts/restart-test.sh` (own cluster on port 55498, immediate-mode restart mid-run) | `TestSurvivesDatabaseRestart` passed |
| Python client | `cd clients/python && python3 -m unittest` | 4 passed |
| TypeScript client | `cd clients/typescript && npm ci && npm test` (tsc strict build, then `node --test`) | 4 passed |
| Refusal on unmarked database | `TestRefusesUnmarkedDatabase`; CLI `relay demo-reset` against the unmarked URL | refused, exit 3, sentinel row and schema count unchanged |
| Crash demo | `DISPOSABLE=yes sh demo.sh` | succeeded, attempts=2, receipts=1; transcript in `docs/media/demo-terminal.txt` |
| Query plans | `sh scripts/explain.sh` | claim, fair claim, reap and dead-letter queries each use their index; `docs/evidence/query-plans.md` |
| Mutation check | removed token and expiry from the fencing predicate by hand | `TestLeaseFencing` failed as expected; change reverted |
| Benchmarks | four recorded runs from a fresh clone of `22670a7` | all runs reconciled every accepted ID; see `BENCHMARKS.md` |
| Operations page | `node scripts/capture.mjs` plus a keyboard pass in Chromium | see below |
| Workflow file | read through; actions pinned to commit SHAs | **not run on GitHub**; valid file is not the same as a passing run |
| Compose | `docker compose config` | parses; **never started** (no Docker daemon) |
| Fresh checkout | clone, README quick start, all of the above | pass after one fix to `scripts/local-pg.sh`; details in `docs/STATUS.md#fresh-checkout` |

## Operations page

Checked in headless Chromium at 1440 px and 390 px (`docs/media/ops-desktop.png`,
`docs/media/ops-phone.png`):

- Tab order: skip link, auto-refresh toggle, refresh, job ID field, show
  timeline, redrive, dead-letter job buttons. Every stop has a visible outline.
- Redrive dialog: focus moves to the confirm field; Escape closes it.
- Error state: with `/api/overview` forced to 503, the banner shows the
  server's message and a Retry button; Retry clears it once the API answers.
- Found and fixed during this check: the error banner was visible on every
  load with no text, because `.banner { display: flex }` overrode the
  `hidden` attribute. Fixed with a global `[hidden]` rule; covered by
  `TestOperationsPageIsServed` and an assertion in `scripts/capture.mjs`.

Not checked: screen reader output, Windows high-contrast mode.

## Review findings

An independent review of the diff found ten issues. Seven were fixed with
regression tests where a deterministic test was possible; three are
documented in [docs/semantics.md](docs/semantics.md#known-gaps).

## Not done

- Hosted CI run; status badge (no verified target, so none was added).
- One-million-job benchmark; separate database host.
- Compose start-up.
- Coverage percentage (not measured, so not reported).
