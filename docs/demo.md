# Demo: crash a worker and follow the receipt

A 60 to 90 second walkthrough. Everything shown is produced by the commands
below on a local, disposable database; nothing is mocked.

## Setup (before recording)

```bash
sh scripts/local-pg.sh start          # or: docker compose up -d --wait
eval "$(sh scripts/local-pg.sh env)"  # compose users: see README for the URL
export RELAYQ_SCHEMA=relayq_demo
DISPOSABLE=yes sh demo.sh             # builds ./relay and resets relayq_demo
./relay api &                         # operations page on http://127.0.0.1:8080
```

Arrange a terminal on the left and the browser on the right at
`http://127.0.0.1:8080/#job=1`.

## Script

| Time | Screen | Say |
| --- | --- | --- |
| 0:00 to 0:10 | Terminal | "RelayQ is a job queue on PostgreSQL. I'm going to kill a worker at the worst moment: right after it has done the work, before it reports success." |
| 0:10 to 0:25 | Terminal: `DISPOSABLE=yes sh demo.sh` | "Worker 1 claims the job, writes the receipt, and exits with status 42. No acknowledgement, no cleanup." |
| 0:25 to 0:40 | Terminal: the `lease expired` line | "Nobody else can touch the job until its 2-second lease runs out. Then the reaper takes it back and worker 2 claims it as attempt 2." |
| 0:40 to 0:55 | Browser: refresh the timeline | "Attempt 2 tries to insert the receipt, finds one with the same business key, and skips it. Two attempts, one receipt." |
| 0:55 to 1:10 | Browser: the stale-ack case (optional: `go test -run StaleAck -v ./internal/worker/`) | "If worker 1 had only paused and came back, its 'done' message would carry an old lease token. That write changes zero rows and is logged." |
| 1:10 to 1:30 | `docs/bench/throughput-100k.svg` | "Throughput levels off around 10 workers on this 4-CPU machine. The samples show WAL write waits and a busy CPU, not lock contention on the claim, so more workers don't help." |

## Recording steps

Terminal recording (if `asciinema` is installed):

```bash
asciinema rec docs/media/demo.cast -c "DISPOSABLE=yes sh demo.sh"
```

Browser screenshots at the sizes used in the README:

```bash
node scripts/capture.mjs   # needs Playwright + Chromium; writes docs/media/*.png
```

`scripts/capture.mjs` loads the live operations page for the job the demo
created and the real terminal transcript from `docs/media/demo-terminal.txt`.
Captures in `docs/media/` were made this way on 2026-12-22; no image was edited.

## What could go wrong while recording

- `refusing destructive operation`: the database is not marked disposable or
  `DISPOSABLE=yes` is missing. Use `scripts/dev-db.sh` or `scripts/local-pg.sh`.
- `schema ... is at version 0`: run `./relay migrate` (or rerun `demo.sh`,
  which resets the demo schema).
- The second attempt starts 0.5 to 1 s after the lease expires: that is the
  retry backoff (`min(cap, base·2^(n−1))·U[0.5,1)`), not a stall.
