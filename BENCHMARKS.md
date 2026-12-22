# RelayQ measurements

All numbers below come from `relayq bench` runs on one local machine. They
describe this implementation on this hardware, not a production deployment.

## Summary

- **Batching found and fixed the real bottleneck.** Without batching,
  throughput stopped growing at about 4,500 jobs/s, and database wait
  sampling showed commits queuing to write the transaction log. Claims and
  completions from different worker slots now share one statement, which took
  32 workers from 4,318 to 7,354 jobs/s on 100,000 jobs. It makes no
  difference at 1 to 10 workers, and the benchmarks say so.
  ([details](#fixing-it-batched-claims-and-completions))
- **Wake-ups make an idle queue fast without hammering the database.**
  With jobs arriving one at a time and workers polling every 250 ms, a new
  job waited a median of 42.6 ms with 4 workers. Workers now `LISTEN` for a
  notification sent with each insert, which brought that to 1.0 ms (p95 from
  146.8 ms to 2.2 ms). Polling every 20 ms instead only reached 5.4 ms and
  sent 5.08 claim statements per job, against 2.20 with `LISTEN`.
  ([details](#waking-idle-workers-listennotify))
- **With realistic job durations the queue gets out of the way.** With jobs
  that take 50 ms, 64 workers ran at 1,152 jobs/s, 90% of the 1,280 they could
  reach if the queue cost nothing. With 5 ms jobs the queue starts to matter
  around 64 workers, where batching raised throughput from 3,134 to 4,235
  jobs/s. ([details](#handlers-that-do-work-5-ms-and-50-ms-per-job))
- **Wake-ups no longer slow down enqueue.** PostgreSQL makes transactions
  that sent a `NOTIFY` take turns at commit, so one notification per insert
  cut parallel single-row enqueue from 3,526 to 2,014 jobs/s. Sending at most
  one per queue every 5 ms brought it to 3,643 against 3,665 without
  notifications (15 runs each), while an idle worker still picks up a new job
  in about 1 ms. ([details](#wake-up-notifications-under-heavy-enqueue-load))
- **A million-job run found a slowdown, and tuning autovacuum fixed it.**
  Throughput fell as dead row versions piled up between autovacuum passes
  (every claim and completion leaves one). Vacuuming `jobs` at 2% dead rows
  and checking every 10 s raised one-million-job throughput with 32 workers
  from 2,945 to 3,415 jobs/s, every job exactly once. PostgreSQL's group
  commit (`commit_delay`) made every configuration slower.
  ([details](#one-million-jobs))
- **Prepared statements matter at one worker.** Preparing the hot-path
  statements took a single worker from 437 to 1,133 jobs/s, because each
  claim no longer pays for planning.

## Method

- **What a job does.** The demo handler: one `INSERT ... ON CONFLICT DO NOTHING`
  into `receipts` plus its audit event. Per job the database sees a claim
  statement, the receipt statement and a completion statement (each its own
  transaction), so this measures queue overhead, not handler work.
- **Isolation.** Each run creates a fresh `relayq_bench_<random>` schema,
  migrates it, runs, and drops it. Workers run inside the bench process;
  PostgreSQL 16 runs on the same machine.
- **Phased mode.** Enqueue every job (batched `INSERT`, 500 rows per statement,
  timed as the *enqueue rate*), then start workers and time until every job
  has succeeded (*drain rate*). Setup and enqueue are excluded from the drain
  time.
- **Concurrent mode.** Start workers, then enqueue in batches of 100 as fast as
  possible. *End-to-end rate* is jobs divided by the time from the first
  enqueue to the last success.
- **Trickle mode.** Start workers, wait 1 second so every slot has gone idle,
  then enqueue one job at a time at a fixed rate (`--rate`). This measures how
  quickly an idle worker notices new work (queue wait) and how many claim
  statements, including empty polls, that costs.
- **Repeats and order.** Every configuration runs the stated number of times.
  Odd repeats run the configurations in reverse order so slow drift of the
  machine does not favour one end of the sweep. A warmup run is discarded.
- **Validation.** After each run, every job ID the enqueue returned must be
  `succeeded`, receipts must equal jobs, and total attempts must equal jobs
  plus retries. A run that fails this is marked invalid, and the report script
  refuses to use a folder containing one.
- **Recorded per run** (`runs.jsonl`): rates, wall times, connection-pool wait
  count and duration (deltas of Go's `sql.DBStats` during the timed phase),
  lease expiries, retries, stale acknowledgements, queue wait p50/p95/p99 from
  `job_attempts` (p95 only with at least 20 samples, p99 with at least 100),
  CPU seconds of the bench process, whole-machine busy CPU from `/proc/stat`,
  and `pg_stat_activity` samples of the run's backends every 50 ms grouped by
  state and wait event. `meta.json` holds revision, dirty flag, schema
  version, seed, hardware, Go and PostgreSQL versions, `go.sum` hash, the exact
  command and units.
- **Reporting.** `python3 scripts/bench_report.py <folders>` rebuilds the
  tables and charts below from the raw files. Nothing in the generated block is
  typed by hand.

Reproduce (about 30 minutes on a 4-CPU machine):

```bash
eval "$(sh scripts/local-pg.sh env)"   # after: sh scripts/local-pg.sh start
export RELAYQ_DISPOSABLE=yes
go build -o relayq-bench .
./relayq-bench bench --jobs 1000   --workers 1,4,10,16,32 --pool 12 --modes phased,concurrent --repeats 5 --warmup 500 --label smoke-1k
./relayq-bench bench --jobs 3000   --workers 1,10 --pool 12 --prepared true,false --repeats 5 --warmup 500 --label prepare-ab
./relayq-bench bench --jobs 10000  --workers 16 --pool 4,8,16,32 --repeats 5 --warmup 500 --label pool-sweep-10k
./relayq-bench bench --jobs 100000 --workers 1,4,10,16,32 --pool 12 --repeats 5 --warmup 1000 --timeout 30m --label char-100k
./relayq-bench bench --jobs 10000  --workers 1,4,10,16,32 --batch none,complete,all --repeats 5 --warmup 500 --label batch-ab-10k
./relayq-bench bench --jobs 5000   --workers 1,4,10,16,32,64 --batch none,all --handler-ms 5 --repeats 5 --warmup 500 --label handler-5ms
./relayq-bench bench --modes trickle --jobs 1000 --rate 50 --workers 4,16 --notify true,false --poll 250ms,20ms --repeats 5 --warmup 0 --label trickle-50
python3 scripts/bench_report.py bench-results/*
```

## Results

<!-- generated:begin -->
_Generated by `scripts/bench_report.py` from the raw files linked in each section. Do not edit by hand._

Hardware: Intel(R) Xeon(R) Processor @ 2.30GHz, 4 logical CPUs, 16473128 kB RAM; go1.27.5; PostgreSQL 16.16 (Ubuntu 16.16-0ubuntu0.24.04.1) on the same machine.

### 1,000 jobs: 1 to 32 workers, pool of 12 connections

Revision `22670a7ec980` (dirty tree, see [note](#note-on-dirty-tree)), schema v2, seed 1, 5 repeats in alternating order after a 500-job warmup. Raw data: [`bench/runs/20261222T015952Z-22670a7ec980-smoke-1k`](bench/runs/20261222T015952Z-22670a7ec980-smoke-1k/runs.jsonl).

| Workers | Drain rate, jobs/s (phased) | End-to-end rate, jobs/s (concurrent) | Enqueue rate, jobs/s (concurrent) | Queue wait p50 / p95 ms (concurrent) | Pool waits (concurrent) | Machine CPU busy % (concurrent) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 889 (833–1,103) | 951 (829–957) | 55,081 (47,909–57,834) | 510.6 (472.7–594.0) / 982.3 (976.2–1,129.9) | 0 (0–0) | 30 (27–30) |
| 4 | 2,279 (2,032–2,590) | 2,311 (2,030–2,409) | 36,398 (29,337–41,608) | 209.3 (203.9–251.5) / 380.7 (367.7–435.4) | 0 (0–0) | 68 (66–68) |
| 10 | 2,822 (2,592–3,002) | 2,800 (2,595–2,943) | 21,579 (19,059–26,700) | 170.8 (161.2–196.9) / 301.3 (277.8–324.1) | 0 (0–0) | 78 (76–80) |
| 16 | 2,949 (2,658–3,067) | 2,801 (2,542–2,868) | 16,070 (12,263–20,831) | 172.9 (163.0–182.5) / 283.0 (272.2–295.5) | 3,014 (2,992–3,026) | 79 (75–80) |
| 32 | 2,754 (2,547–2,953) | 2,843 (2,455–2,969) | 11,584 (9,399–12,655) | 143.6 (127.2–177.2) / 240.8 (228.1–298.4) | 3,074 (3,071–3,082) | 77 (76–79) |

Cells show median (min–max) over the repeats. Every run reconciled all accepted IDs to `succeeded` with one receipt each, zero lease expiries and zero retries.

![Throughput vs workers, 1,000 jobs](docs/bench/throughput-1k.svg)

![Queue wait vs workers, 1,000 jobs, concurrent mode](docs/bench/queue-wait-1k.svg)

### 100,000 jobs: characterization, phased mode, pool of 12

Revision `22670a7ec980` (dirty tree, see [note](#note-on-dirty-tree)), schema v2, seed 1, 5 repeats in alternating order after a 1000-job warmup. Raw data: [`bench/runs/20261222T020220Z-22670a7ec980-char-100k`](bench/runs/20261222T020220Z-22670a7ec980-char-100k/runs.jsonl).

| Workers | Enqueue rate, jobs/s | Drain rate, jobs/s | Drain time, s | Backlog wait p50 / p99 s | Pool waits | Machine CPU busy % | Lease expiries | Retries |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 97,720 (90,621–102,493) | 901 (847–1,147) | 111.0 (87.1–118.0) | 48.8 (42.9–59.5) / 110.0 (86.3–116.7) | 0 (0–0) | 28 (27–29) | 0 | 0 |
| 4 | 97,514 (94,843–102,862) | 2,835 (2,204–2,987) | 35.3 (33.5–45.4) | 17.2 (16.3–23.5) / 34.9 (33.1–44.9) | 0 (0–0) | 68 (67–70) | 0 | 0 |
| 10 | 95,773 (94,543–98,460) | 3,155 (2,696–3,526) | 31.7 (28.4–37.1) | 14.4 (12.8–15.9) / 31.2 (28.1–36.6) | 0 (0–0) | 76 (76–79) | 0 | 0 |
| 16 | 96,633 (93,663–99,000) | 3,335 (3,133–3,431) | 30.0 (29.1–31.9) | 14.6 (14.2–14.9) / 29.6 (28.9–31.5) | 298,299 (298,240–298,851) | 78 (77–79) | 0 | 0 |
| 32 | 97,584 (93,015–102,173) | 3,443 (3,167–4,162) | 29.0 (24.0–31.6) | 13.9 (12.3–14.4) / 28.7 (23.8–31.2) | 300,147 (300,112–300,157) | 77 (77–77) | 0 | 0 |

In phased mode every job is enqueued before workers start, so "backlog wait" is mostly position in a 100,000-job queue, not scheduling delay.

![Drain rate vs workers, 100,000 jobs](docs/bench/throughput-100k.svg)

### 10,000 jobs: 16 workers, pool size varied

Revision `22670a7ec980` (dirty tree, see [note](#note-on-dirty-tree)), schema v2, seed 1, 5 repeats in alternating order after a 500-job warmup. Raw data: [`bench/runs/20261222T020126Z-22670a7ec980-pool-sweep-10k`](bench/runs/20261222T020126Z-22670a7ec980-pool-sweep-10k/runs.jsonl).

| Pool size | Drain rate, jobs/s | Pool waits | Pool wait total, ms | Machine CPU busy % |
| ---: | ---: | ---: | ---: | ---: |
| 4 | 3,330 (3,131–3,374) | 30,045 (30,039–30,047) | 36,050 (35,601–38,331) | 66 (65–66) |
| 8 | 3,997 (3,482–4,274) | 30,028 (30,025–30,038) | 20,274 (18,955–23,270) | 73 (71–74) |
| 16 | 4,407 (4,119–4,872) | 150 (108–215) | 31 (21–42) | 77 (76–78) |
| 32 | 4,323 (4,218–4,794) | 0 (0–0) | 0 (0–0) | 77 (76–78) |

![Drain rate vs pool size](docs/bench/pool-sweep.svg)

### Prepared vs unprepared hot-path statements, 3,000 jobs

Revision `22670a7ec980` (dirty tree, see [note](#note-on-dirty-tree)), schema v2, seed 1, 5 repeats in alternating order after a 500-job warmup. Raw data: [`bench/runs/20261222T020021Z-22670a7ec980-prepare-ab`](bench/runs/20261222T020021Z-22670a7ec980-prepare-ab/runs.jsonl).

| Workers | Unprepared drain, jobs/s | Prepared drain, jobs/s | Ratio of medians |
| ---: | ---: | ---: | ---: |
| 1 | 437 (393–550) | 1,133 (825–1,212) | 2.60x |
| 10 | 1,581 (1,449–2,022) | 2,879 (2,624–4,109) | 1.82x |

![Prepared vs unprepared statements](docs/bench/prepare-ab.svg)

### Batched claims and completions, 10,000 jobs, pool of 12

Revision `576e83597242`, schema v2, seed 1, 5 repeats in alternating order after a 500-job warmup. Raw data: [`bench/runs/20261222T031834Z-576e83597242-batch-ab-10k`](bench/runs/20261222T031834Z-576e83597242-batch-ab-10k/runs.jsonl).

| Workers | no batching, jobs/s | completions batched, jobs/s | claims and completions batched, jobs/s | All vs none | Claim + complete statements per job (none → all) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,255 (1,070–1,434) | 1,264 (1,031–1,427) | 1,268 (1,042–1,441) | 1.01x | 2.00 → 2.00 |
| 4 | 3,262 (2,631–3,786) | 3,128 (2,577–3,633) | 3,065 (2,712–3,609) | 0.94x | 2.00 → 1.97 |
| 10 | 4,252 (3,744–5,003) | 3,938 (3,597–4,644) | 4,179 (3,936–4,744) | 0.98x | 2.00 → 1.26 |
| 16 | 4,548 (4,303–5,139) | 4,721 (4,443–5,248) | 4,954 (4,798–5,576) | 1.09x | 2.00 → 0.92 |
| 32 | 4,537 (4,432–5,179) | 5,204 (5,105–6,047) | 6,458 (6,287–7,242) | 1.42x | 2.00 → 0.54 |

The demo handler also writes one receipt per job in its own transaction, so total commits per job are the last column plus one. Claim statements include empty polls near the end of a run. Batches in flight at once: 2.

![Drain rate with and without batching](docs/bench/batch-ab-10k.svg)

### Batched claims and completions, 100,000 jobs, pool of 12

Revision `576e83597242`, schema v2, seed 1, 5 repeats in alternating order after a 1000-job warmup. Raw data: [`bench/runs/20261222T032305Z-576e83597242-batch-ab-100k`](bench/runs/20261222T032305Z-576e83597242-batch-ab-100k/runs.jsonl).

| Workers | no batching, jobs/s | claims and completions batched, jobs/s | All vs none | Claim + complete statements per job (none → all) |
| ---: | ---: | ---: | ---: | ---: |
| 10 | 4,118 (3,506–4,391) | 4,269 (3,726–4,344) | 1.04x | 2.00 → 1.24 |
| 32 | 4,318 (3,634–4,496) | 7,354 (5,792–7,617) | 1.70x | 2.00 → 0.55 |

The demo handler also writes one receipt per job in its own transaction, so total commits per job are the last column plus one. Claim statements include empty polls near the end of a run. Batches in flight at once: 2.

### Handlers that take 5 ms per job, pool of 12

Workers 1, 4, 10, 16, 32, 64, 5,000 jobs per run. Revision `b1aee847d0fe`, schema v2, seed 1, 5 repeats in alternating order after a 500-job warmup. Raw data: [`bench/runs/20261222T033623Z-b1aee847d0fe-handler-5ms`](bench/runs/20261222T033623Z-b1aee847d0fe-handler-5ms/runs.jsonl).

Ceiling = workers × 1000 / 5: the rate if every worker spent all its time inside the handler and none on the queue.

| Workers | Ceiling, jobs/s | No batching, jobs/s | Batched, jobs/s | Share of ceiling (none / batched) | Pool waits per job (none / batched) | Statements per job (none → batched) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 200 | 122 (119–126) | 122 (120–124) | 61% / 61% | 0.00 / 0.00 | 2.00 → 2.00 |
| 4 | 800 | 506 (499–527) | 508 (497–512) | 63% / 64% | 0.00 / 0.00 | 2.00 → 1.86 |
| 10 | 2,000 | 1,197 (1,154–1,213) | 1,244 (1,206–1,264) | 60% / 62% | 0.00 / 0.00 | 2.00 → 1.64 |
| 16 | 3,200 | 1,850 (1,814–1,941) | 1,854 (1,825–2,014) | 58% / 58% | 0.28 / 0.01 | 2.00 → 1.50 |
| 32 | 6,400 | 3,017 (2,763–3,190) | 2,892 (2,663–3,006) | 47% / 45% | 2.40 / 0.41 | 2.01 → 0.81 |
| 64 | 12,800 | 3,134 (2,922–3,207) | 4,235 (3,948–4,501) | 24% / 33% | 3.02 / 0.78 | 2.01 → 0.40 |

![Drain rate with 5 ms handlers](docs/bench/handler-5ms.svg)

### Handlers that take 50 ms per job, pool of 12

Workers 1, 4, 500 jobs per run. Revision `b1aee847d0fe`, schema v2, seed 1, 5 repeats in alternating order after a 100-job warmup. Raw data: [`bench/runs/20261222T034638Z-b1aee847d0fe-handler-50ms-low`](bench/runs/20261222T034638Z-b1aee847d0fe-handler-50ms-low/runs.jsonl).

Workers 10, 16, 32, 64, 4,000 jobs per run. Revision `b1aee847d0fe`, schema v2, seed 1, 5 repeats in alternating order after a 500-job warmup. Raw data: [`bench/runs/20261222T035218Z-b1aee847d0fe-handler-50ms-high`](bench/runs/20261222T035218Z-b1aee847d0fe-handler-50ms-high/runs.jsonl).

Ceiling = workers × 1000 / 50: the rate if every worker spent all its time inside the handler and none on the queue.

| Workers | Ceiling, jobs/s | No batching, jobs/s | Batched, jobs/s | Share of ceiling (none / batched) | Pool waits per job (none / batched) | Statements per job (none → batched) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 20 | 19 (18–19) | 18 (18–19) | 93% / 92% | 0.00 / 0.00 | 2.00 → 2.00 |
| 4 | 80 | 74 (74–75) | 74 (74–74) | 93% / 93% | 0.00 / 0.00 | 2.01 → 1.87 |
| 10 | 200 | 183 (182–183) | 184 (184–185) | 91% / 92% | 0.00 / 0.00 | 2.00 → 1.56 |
| 16 | 320 | 292 (289–293) | 294 (291–296) | 91% / 92% | 0.25 / 0.01 | 2.01 → 1.61 |
| 32 | 640 | 582 (574–587) | 585 (572–590) | 91% / 91% | 0.37 / 0.06 | 2.01 → 1.52 |
| 64 | 1,280 | 1,152 (1,130–1,158) | 1,126 (1,102–1,144) | 90% / 88% | 0.62 / 0.22 | 2.03 → 1.26 |

![Drain rate with 50 ms handlers](docs/bench/handler-50ms.svg)

### Waking idle workers: one job at a time, 50 jobs/s, pool of 12

1,000 jobs per run, enqueued one by one at a steady 50 jobs/s (trickle mode), so workers are idle most of the time. Revision `007429de5088`, schema v2, seed 1, 5 repeats in alternating order after a 0-job warmup. Raw data: [`bench/runs/20261222T042850Z-007429de5088-trickle-50`](bench/runs/20261222T042850Z-007429de5088-trickle-50/runs.jsonl).

Queue wait = claim time minus enqueue time, by database clock. Claim statements per job include the empty polls an idle worker sends.

| Workers | Poll interval | LISTEN wake-ups | Queue wait p50, ms | Queue wait p95, ms | Claim statements per job |
| ---: | ---: | --- | ---: | ---: | ---: |
| 4 | 20 ms | off | 5.4 (5.2–6.0) | 14.4 (14.2–15.0) | 5.08 |
| 4 | 20 ms | on | 0.9 (0.9–1.0) | 2.0 (1.7–3.0) | 5.29 |
| 4 | 250 ms | off | 42.6 (41.2–44.1) | 146.8 (127.0–154.6) | 1.35 |
| 4 | 250 ms | on | 1.0 (0.9–1.0) | 2.2 (1.9–2.6) | 2.20 |
| 16 | 20 ms | off | 2.0 (1.9–2.0) | 5.2 (5.0–5.3) | 17.44 |
| 16 | 20 ms | on | 0.9 (0.9–0.9) | 1.8 (1.5–2.4) | 17.66 |
| 16 | 250 ms | off | 11.2 (10.8–11.5) | 42.4 (41.2–44.9) | 2.40 |
| 16 | 250 ms | on | 1.0 (0.9–1.0) | 2.2 (1.9–2.4) | 2.57 |

![Queue wait with and without LISTEN wake-ups](docs/bench/wakeups.svg)

### Cost of wake-up notifications on single-row enqueue

Concurrent mode: 8 producers each insert one job per statement while 4 workers drain (10,000 jobs per run, pool 12). Notifications on and off alternate within each folder. Enqueue rate = jobs accepted per second of enqueue time; end-to-end = jobs finished per second from the first enqueue. Raw data: [ae0dff90689c](bench/runs/20261222T051328Z-ae0dff90689c-enqueue-notify-ab/runs.jsonl), [a212aee2fb12](bench/runs/20261222T060235Z-a212aee2fb12-enqueue-notify-throttled/runs.jsonl), [15de7d28a248](bench/runs/20261222T062454Z-15de7d28a248-enqueue-notify-more/runs.jsonl).

| Revision | Notifications | Runs | Enqueue, jobs/s | End-to-end, jobs/s |
| --- | --- | ---: | ---: | ---: |
| `ae0dff90689c` | off | 5 | 3,526 (3,337–3,781) | 1,464 (1,352–1,503) |
| `ae0dff90689c` | one per enqueue | 5 | 2,014 (1,883–2,265) | 1,258 (1,043–1,485) |
| `a212aee2fb12` | off | 5 | 3,865 (3,722–4,188) | 1,566 (1,329–1,642) |
| `a212aee2fb12` | throttled (one per queue per 5 ms) | 5 | 3,780 (3,547–3,840) | 1,371 (1,275–1,551) |
| `15de7d28a248` | off | 15 | 3,665 (3,207–4,096) | 1,398 (1,180–1,646) |
| `15de7d28a248` | throttled (one per queue per 5 ms) | 15 | 3,643 (3,010–4,147) | 1,491 (1,069–1,687) |

### `commit_delay` 0 against 1000 µs, 10,000 jobs

`commit_delay` makes a committing transaction wait up to that many microseconds so that other commits can share one transaction-log flush (it only applies when at least `commit_siblings`, default 5, other transactions are open). Phased drain of 10,000 jobs, pool 12; the setting was changed on the database between folders, run in turn (0, 1000, 0, 1000), 4 folders. Raw data: [1](bench/runs/20261222T051444Z-ae0dff90689c-pgtune-commit-delay-0-1/runs.jsonl), [2](bench/runs/20261222T051534Z-ae0dff90689c-pgtune-commit-delay-1000-1/runs.jsonl), [3](bench/runs/20261222T051646Z-ae0dff90689c-pgtune-commit-delay-0-2/runs.jsonl), [4](bench/runs/20261222T051730Z-ae0dff90689c-pgtune-commit-delay-1000-2/runs.jsonl).

| Workers | Batching | Runs per setting | `commit_delay` 0, jobs/s | `commit_delay` 1000, jobs/s | Change |
| ---: | --- | ---: | ---: | ---: | ---: |
| 10 | none | 6 | 2,682 (2,419–2,806) | 1,380 (1,349–1,487) | 0.51x |
| 10 | batched | 6 | 2,535 (2,145–2,587) | 1,877 (1,757–2,006) | 0.74x |
| 32 | none | 6 | 2,840 (2,460–3,004) | 1,697 (1,651–1,753) | 0.60x |
| 32 | batched | 6 | 3,755 (3,180–4,025) | 2,675 (2,416–2,892) | 0.71x |

### One million jobs, pool of 12

Phased mode: 1,000,000 jobs enqueued in batches, then drained. Pool 12, batching on. Revision `ae0dff90689c`, schema v2, seed 1, 3 repeats in alternating order after a 1000-job warmup. Raw data: [`bench/runs/20261222T051839Z-ae0dff90689c-million`](bench/runs/20261222T051839Z-ae0dff90689c-million/runs.jsonl).

Every run was validated: each job succeeded exactly once with one receipt, with no lease expiries or retries. The last column is the batched 10,000-job drain rate from the `commit_delay` 0 folders above, measured minutes earlier in the same session with the same settings, so the two can be compared.

| Workers | Runs | Enqueue, jobs/s | Drain, jobs/s | Drain time, s | 10,000 jobs, same session, jobs/s |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 3 | 57,266 (54,083–57,354) | 2,011 (2,010–2,026) | 497 | 2,535 (2,145–2,587) (0.79x) |
| 32 | 3 | 57,174 (55,527–60,669) | 3,178 (3,125–3,209) | 315 | 3,755 (3,180–4,025) (0.85x) |

### Autovacuum settings, 1,000,000 jobs, 32 workers

Phased drain, pool 12, batching on. `stats.txt` in each folder samples the `jobs` table's statistics every 5 s (updates, dead rows, autovacuum count). Default = PostgreSQL defaults (`autovacuum_naptime` 1 min, `autovacuum_vacuum_scale_factor` 0.2). Tuned = naptime 10 s and scale factor 0.02, set server-wide; the four runs alternated.

| Run | Settings | Revision | Drain, jobs/s | Peak dead rows | Data |
| --- | --- | --- | ---: | ---: | --- |
| av-tuned-1 | naptime 10 s, scale factor 0.02 (server) | `15de7d28a248` | 3,481 | 71,450 | [raw](bench/runs/20261222T063532Z-15de7d28a248-million-av-tuned-1/runs.jsonl) |
| av-default-2 | defaults | `15de7d28a248` | 3,014 | 391,478 | [raw](bench/runs/20261222T064043Z-15de7d28a248-million-av-default-2/runs.jsonl) |
| av-tuned-2 | naptime 10 s, scale factor 0.02 (server) | `15de7d28a248` | 3,504 | 76,492 | [raw](bench/runs/20261222T064639Z-15de7d28a248-million-av-tuned-2/runs.jsonl) |
| av-default-3 | defaults | `15de7d28a248` | 2,908 | 405,200 | [raw](bench/runs/20261222T065149Z-15de7d28a248-million-av-default-3/runs.jsonl) |
| migration-0003 | naptime 10 s (server), scale factor 0.02 on `jobs` (migration 0003) | `9be7f18e7506` | 3,262 | 67,196 | [raw](bench/runs/20261222T065950Z-9be7f18e7506-million-migration-0003/runs.jsonl) |
| migration-0003 | naptime 10 s (server), scale factor 0.02 on `jobs` (migration 0003) | `9be7f18e7506` | 3,207 | 67,196 | [raw](bench/runs/20261222T065950Z-9be7f18e7506-million-migration-0003/runs.jsonl) |

**The shipped change, before and after**, run in turn (after, before, after, before). Before = the previous revision `15de7d28a248` on server defaults; after = `9be7f18e7506` (migration 0003) with `autovacuum_naptime` 10 s on the server.

| Version | Runs | Drain, jobs/s | Peak dead rows | Data |
| --- | ---: | ---: | ---: | --- |
| before | 2 | 2,945 (2,930–2,960) | 392,375 | [1](bench/runs/20261222T071633Z-15de7d28a248-million-fix-before-1/runs.jsonl), [2](bench/runs/20261222T072803Z-15de7d28a248-million-fix-before-2/runs.jsonl) |
| after | 2 | 3,415 (3,391–3,439) | 81,562 | [1](bench/runs/20261222T071118Z-9be7f18e7506-million-fix-after-1/runs.jsonl), [2](bench/runs/20261222T072240Z-9be7f18e7506-million-fix-after-2/runs.jsonl) |

Change in median drain rate: 1.16x.

Drain rate against dead rows during the default-settings run [`20261222T062848Z-15de7d28a248-million-sampled`](bench/runs/20261222T062848Z-15de7d28a248-million-sampled/stats.txt), 5-second samples (two updates per job):

| Dead rows | Samples | Median jobs/s |
| --- | ---: | ---: |
| 0k to 100k | 10 | 3,663 |
| 100k to 200k | 14 | 3,381 |
| 200k to 300k | 15 | 3,162 |
| 300k and more | 20 | 2,990 |

### Regression check: claim changes against the previous revision

Phased drain of 10,000 jobs, pool of 12. `b1aee847d0fe` (before) and `007429de5088` (after the lost-reply and LISTEN changes) were run in turn, one revision after the other, 10 folders in all. Raw data: [1](bench/runs/20261222T044254Z-b1aee847d0fe-regress-bo-1/runs.jsonl), [2](bench/runs/20261222T044348Z-007429de5088-regress-bn-1/runs.jsonl), [3](bench/runs/20261222T044443Z-b1aee847d0fe-regress-bo-2/runs.jsonl), [4](bench/runs/20261222T044536Z-007429de5088-regress-bn-2/runs.jsonl), [5](bench/runs/20261222T044715Z-b1aee847d0fe-regress1-bo-1/runs.jsonl), [6](bench/runs/20261222T044832Z-007429de5088-regress1-bn-1/runs.jsonl), [7](bench/runs/20261222T044946Z-b1aee847d0fe-regress1-bo-2/runs.jsonl), [8](bench/runs/20261222T045106Z-007429de5088-regress1-bn-2/runs.jsonl), [9](bench/runs/20261222T045219Z-b1aee847d0fe-regress1-bo-3/runs.jsonl), [10](bench/runs/20261222T045328Z-007429de5088-regress1-bn-3/runs.jsonl).

| Workers | Runs per revision | `b1aee847d0fe`, jobs/s | `007429de5088`, jobs/s | Change |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 21 | 680 (598–790) | 695 (523–739) | 1.02x |
| 32 | 6 | 3,960 (3,894–4,106) | 3,892 (3,767–3,985) | 0.98x |
<!-- generated:end -->

## Finding the bottleneck before changing anything

The first version of this branch drained about 500 jobs/s with one worker,
while the original single-file version managed about 1,466 jobs/s on the same
machine ([baseline](docs/evidence/baseline.md)). The new version does more
per job (attempt rows, audit events), but the gap was larger than the extra
writes explained. Measurements, in order:

1. `pg_stat_activity` samples showed backends mostly `idle` waiting on the
   client (`Client/ClientRead`), so the server was not the busy side.
2. `pg_stat_statements`: server execution was 0.08 to 0.16 ms per statement,
   about 1.1 s of a 7.8 s, 3,000-job drain.
3. `pg_test_fsync`: 43 µs per flush. Turning `synchronous_commit` off as a
   diagnostic raised throughput by only about 15%, so commit flushing was not
   it.
4. Timing each statement from the client: claim 0.81 ms, receipt 0.53 ms,
   complete 0.69 ms, against 0.085 ms for `select 1`.
5. `pg_stat_statements.track_planning`: the claim statement spent 0.17 ms
   **planning** for 0.15 ms executing. lib/pq sends parameterized statements
   unnamed, so every call is re-planned and pays an extra Parse/Describe
   round trip.

The fix was to prepare the hot-path statements once per pooled connection
(`internal/store/store.go`, `Store.stmt`). No schema change was needed. The
benchmark keeps a `--prepared false` switch so the effect stays measurable;
see the A/B table above. The diagnostic runs (steps 1 to 5) were ad hoc and
are described here rather than kept as artifacts. `pg_stat_statements` was
turned off again before the recorded runs.

## Why scaling flattens

<!-- analysis:begin -->
These points come from the 100,000-job table plus the `pg_stat_activity`
samples and process CPU in the same `runs.jsonl` (fields `activity_samples`,
`client_cpu_s`, `machine_busy_pct`). Each sample is one bench backend's state
and wait event, taken every 50 ms; percentages are shares of all samples for
that worker count.

**One worker is bound by round trips.** At 901 jobs/s a job takes about
1.1 ms, which is three committed statements (claim, receipt, complete) at
roughly the per-statement times measured above. 64% of samples are the
backend idle in `Client/ClientRead`, i.e. waiting for the worker's next
statement, and the machine is 28% busy. More workers fill that idle time:
4 workers reach 2,835 jobs/s (3.1x).

**From 10 workers on, commits queue behind the WAL write lock.** Going from
10 to 32 workers adds only 9% (3,155 to 3,443 jobs/s). Over the same range
`LWLock/WALWrite` grows from 16% of samples at 4 workers to 28% at 10 and 32%
at 32: backends are waiting for another backend to finish writing the
write-ahead log before their own commit can complete. Every job commits about
three times, so 3,443 jobs/s is roughly 10,000 commits per second through one
log.

**CPU is not fully used, and the client is not the limit.** Machine CPU
levels off at 76 to 78% of 4 logical CPUs. The bench process, which runs all
workers, uses about 0.6 of a core at 10 or more workers (`client_cpu_s` /
`drain_s`); PostgreSQL uses most of the rest. The idle share left over lines
up with the WAL waits above.

**The connection pool matters, but only up to the worker count.** At 16 and
32 workers with a pool of 12, workers waited for a connection about 3 times
per job (298,299 and 300,147 waits for 100,000 jobs). The pool sweep at 16
workers shows the effect directly: 4 connections give 3,330 jobs/s, 16 give
4,407, and 32 add nothing (4,323, inside the run-to-run range). Size the pool
to at least the number of concurrent handlers.

**What this means for a message broker.** On this machine, with handlers that
do no work, PostgreSQL carried about 3,400 jobs/s through a durable queue with
per-job audit rows, zero lease expiries and zero retries. The ceiling comes
from commits per job, not from row locking: heavyweight lock waits
(`Lock/transactionid` and similar) were at most 3.5% of samples in any
100,000-job configuration, against 28 to 32% for `LWLock/WALWrite`. The cheaper levers come before adding a
broker: fewer commits per job (claim and complete in fewer transactions), a
database on its own host, and WAL settings. A separate broker would be worth
its operational cost when sustained load needs more commits per second than
one PostgreSQL primary can give after those changes, or when consumers need
fan-out and replay rather than one-time work. The first of those levers was
then tried; see the next section. The others were not measured.
<!-- analysis:end -->

## Fixing it: batched claims and completions

**Checking the diagnosis first.** Before changing code, the same build ran
10,000 jobs at 10 and 32 workers with `synchronous_commit` alternating on and
off for the disposable database (3 runs each). Median drain rate rose from
4,002 to 5,854 jobs/s at 10 workers and from 4,441 to 5,860 at 32. Waiting for
commits to reach disk was a large part of the cost, so fewer commits per job
should help. This was an ad hoc diagnostic, not kept as an artifact, and the
setting was reset afterwards. `synchronous_commit = off` is not the fix: it can
lose recently acknowledged jobs in a crash.

**The change** (`internal/worker/group.go`, `Store.ClaimN`,
`Store.CompleteMany`). When a slot needs to claim or complete while other
slots' statements of that kind are already in flight (2 at once by default),
it queues its request; when one of those statements finishes, the first queued
slot sends everything queued so far as one statement. That is group commit,
the same idea PostgreSQL uses for WAL flushes. There is no timer, so when the
system is idle a write goes out alone with no added delay. Every row is still
fenced by its own lease token and expiry; a stale lease in a batch is rejected
and the rest commit (`TestCompleteManyFencesEachRow`, which fails if the token
check is removed). The handler's receipt stays its own transaction, because
that separation is exactly what the crash demo exercises.

**One trap on the way.** The first version made the one-worker case about 20%
slower. A batch statement takes its size as a parameter (`LIMIT $4`, or an
array), so PostgreSQL's one-size-fits-all plan for the prepared statement
assumes several rows, looks more expensive than a plan made for one row, and
the statement gets re-planned on every call: the same planning cost that
preparing the statements had removed. Single-job calls now use the original
fixed-size statements, and the one-worker case matches the unbatched path
(1,268 against 1,255 jobs/s).

**Result** (tables above, same revision and same run for each comparison):

- 32 workers, 100,000 jobs: 4,318 to 7,354 jobs/s (1.70x), while machine CPU
  fell from 81% to 71%. Claim and complete statements per job fell from 2.00
  to 0.55.
- 16 workers: +9% (10,000 jobs). 1, 4 and 10 workers: no difference beyond
  run-to-run noise.
- `LWLock/WALWrite` fell from 32% to 19% of samples at 32 workers and from 26%
  to 12% at 10 workers. At 10 workers the time saved shows up as backends idle
  waiting for the next statement (62% of samples, up from 36%): slots now wait
  their turn in a batch, which cancels the gain at that concurrency.
- Without batching, throughput stays near 4,500 jobs/s from 16 workers up;
  with batching it is still climbing at 32. The remaining commit per job is
  the demo's receipt, which a real handler would replace with its own writes.

Batching is on by default. `NoClaimBatch`, `NoCompleteBatch` and
`BatchWriters` in `worker.Config` (and `--batch`, `--batch-writers` in the
benchmark) switch it off or tune it, so the comparison stays reproducible.
How many batches to allow in flight was chosen from an exploratory sweep (1,
2, 4 and 8 at 10 and 32 workers, 3 runs each, not kept): 2 was best at 10
workers and equal to 1 at 32.

## Handlers that do work: 5 ms and 50 ms per job

Every number above uses a handler that does almost nothing, which is the
worst case for the database. These runs give each job a payload that makes
the demo handler wait 5 or 50 ms (a timer, not CPU work) before writing its
receipt, then compare the unbatched and batched paths from 1 to 64 workers.
They come from a fresh clone of `b1aee84`, 5 repeats in alternating order,
and all three run folders passed validation (every job succeeded exactly
once, one receipt each). The "ceiling" column is workers × 1000 / handler
time: the rate if workers spent no time at all on the queue.

**50 ms per job: the queue is not the limit.** Throughput stays at 88 to 93%
of the ceiling all the way to 64 workers (1,152 jobs/s unbatched, 1,126
batched, against a ceiling of 1,280). Batching makes no difference here,
because the database is mostly idle: each worker talks to it a few times per
50 ms. Adding workers is the right lever, and it keeps working.

**5 ms per job: the queue starts to matter from 32 workers.** Up to 16 workers
throughput stays near 60% of the ceiling. At 32 it falls to 47% (3,017 jobs/s),
and at 64 workers the unbatched path barely moves (3,134 jobs/s, 24% of the
ceiling) while slots queue for the 12 pool connections about 3 times per job.
Batching lifts 64 workers to 4,235 jobs/s (1.35x) and cuts pool waits to 0.78
per job, because one statement now serves many slots. At 32 workers it makes
no difference beyond run-to-run noise (2,892 against 3,017, ranges
overlapping).

**What this changes about the earlier conclusion.** The zero-work ceiling of
roughly 4,500 jobs/s unbatched is a limit on how fast the queue can hand out
and close jobs, not on how much work workers can do. With 50 ms jobs, 64
workers reach about a quarter of that rate and are nowhere near it. Batching
only pays off once the combined job rate approaches the zero-work ceiling,
which with 5 ms jobs happens around 64 workers.

**Where the extra time per job goes.** With one worker, a 5 ms job took
8.18 ms in the run above, more than the 5 ms handler plus the roughly 0.9 ms
a zero-work job costs. The first estimate of that gap compared runs from
different sessions, so it was measured again within one session, in two
steps (ad hoc programs, not kept as artifacts):

1. **The bare job cycle.** A loop calling the store directly (claim, receipt
   insert, complete; 1,500 jobs, twice) with and without a 5 ms sleep where
   the handler would run. Medians per step:

   | Step | No pause, ms | 5 ms pause, ms | Difference, ms |
   | --- | ---: | ---: | ---: |
   | claim | 0.51 to 0.53 | 0.63 to 0.64 | +0.12 |
   | sleep | 0 | 5.36 to 5.37 | +0.37 over 5 ms |
   | receipt insert | 0.35 to 0.37 | 0.83 to 0.86 | +0.49 |
   | complete | 0.44 to 0.46 | 0.61 to 0.64 | +0.18 |
   | total | 1.34 to 1.39 | 7.55 to 7.66 | +1.25 over 5 ms |

   Two causes, both measured: the sleep overshoots by about 0.37 ms, and
   every database round trip is slower right after a pause, the first one
   most. A separate check on one connection showed the same effect without
   RelayQ: `select 1` took 47 µs back to back and 303 µs after a 5 ms pause;
   a small committed insert 120 µs and about 800 µs.
2. **The real worker, same session.** `relayq bench` with 1 worker, 2,000
   jobs, 3 runs each: 1.79 ms per job with no handler work and 8.39 ms with
   5 ms handlers, an extra 1.6 ms. Of that, the bare cycle above accounts for
   1.25 ms. The remaining 0.35 ms is within the run-to-run spread of these
   runs (an earlier pair in the same session gave 2.13 and 8.99 ms). Limiting
   the Go runtime to one thread (`GOMAXPROCS=1`) changed nothing (8.46 ms),
   so waking extra OS threads is not the cause.

So the cost is the machine, not the queue: a timer that overshoots, and
round trips that are slower after any idle period. Why the round trips slow
down was not measured; CPU power-saving states on the VM are a plausible
cause. It shrinks
relative to the job as handlers get longer (90% of the ceiling at 50 ms).
Nothing in RelayQ removes it; keeping a CPU busy just to stay warm would
cost more than it saves.

## Waking idle workers: LISTEN/NOTIFY

**The problem.** A worker with nothing to do polls: every `PollInterval`
(default 250 ms) each idle slot sends a claim that usually finds nothing. A
new job therefore waits, on average, around half a poll interval divided
among the idle slots, and polling faster to cut that wait means many more
empty claims hitting the database.

**The change** (`Store.Listen`, `Pool.wake`). `Enqueue` now sends a
PostgreSQL `NOTIFY` in the same statement as the insert, so it is delivered
only after the job is committed and visible. Each worker process keeps one
extra connection that `LISTEN`s and wakes one idle slot per new job (every
slot for a batch). Polling stays on for jobs that become due later and for
notifications missed during a reconnect.

**One trap on the way.** The first version woke every idle slot for each
job. In a smoke run with 4 workers that sent 4.5 claim statements per job,
against 1.4 with plain polling, because all but one slot found nothing. Waking
one slot per job (and all of them only for a batch) brought it to about 2 per
job: the claim that takes the job, and the empty claim the slot sends when it
loops back after finishing.

**Result** (trickle mode, 1,000 jobs at 50 jobs/s, table above):

- 4 workers polling every 250 ms: queue wait p50 fell from 42.6 ms to 1.0 ms
  and p95 from 146.8 ms to 2.2 ms. Claim statements per job rose from 1.35 to
  2.20.
- 16 workers: p50 from 11.2 ms to 1.0 ms, p95 from 42.4 ms to 2.2 ms;
  statements per job from 2.40 to 2.57.
- Polling every 20 ms instead is the obvious alternative. It got p50 to
  5.4 ms with 4 workers and 2.0 ms with 16, but cost 5.08 and 17.44 claim
  statements per job. `LISTEN` with the default 250 ms poll is faster than
  that and sends a fraction of the statements.
- At this rate the machine was mostly idle either way (7 to 15% busy), so
  these runs say nothing about throughput.

**No throughput cost.** The same commit also changed the claim statement
(worker-chosen tokens). The regression table above compares it with the
previous revision, run one after the other: 1.02x at 1 worker (21 runs each)
and 0.98x at 32 workers (6 runs each), both within run-to-run variation. The
first 6-run comparison at 1 worker showed 0.93x; 15 more runs each put it at
parity, which is why the 1-worker row has more runs. The VM was about half
as fast during these runs as during the batching runs (680 against 1,268
jobs/s at 1 worker), so compare only within the table.

## Wake-up notifications under heavy enqueue load

**The problem.** PostgreSQL makes transactions that sent a `NOTIFY` take
turns at commit (they queue on one lock while their notifications are added
to the shared queue). With 8 producers inserting one job per statement, one
notification per insert cut the enqueue rate from 3,526 to 2,014 jobs/s
(0.57x, table above).

**The change** (`internal/store/notify.go`). Each process now sends at most
one enqueue notification per queue every 5 ms. The first enqueue in a window
carries the `NOTIFY` in its own statement, as before. Later enqueues in the
same window skip it; once one of them has committed, a single notification is
scheduled for the end of the window and wakes every idle slot. A woken slot
keeps claiming until the queue is empty, so a burst only needs the first
wake-up. A lone enqueue still notifies at once.

**Result.** With the throttle, notifications on and off enqueue at 3,780 and
3,865 jobs/s (0.98x, within run-to-run variation). End-to-end throughput
first looked lower with notifications on (1,371 against 1,566 jobs/s, 5 runs
each), but the ranges overlapped widely, so the comparison was repeated with
15 runs each on the current revision. Then notifications on came out ahead,
1,491 against 1,398 jobs/s, again with overlapping ranges (1,069 to 1,687
against 1,180 to 1,646), and enqueue was 3,643 against 3,665 (0.99x). The
first gap was noise: there is no end-to-end cost this benchmark can detect.
A trickle check at 50 jobs/s with 4 workers kept the median queue wait at
1.1 ms (p95 2.0 ms, 3 runs,
[raw](bench/runs/20261222T060345Z-a212aee2fb12-trickle-throttle-check/runs.jsonl)),
as expected: at 50 jobs/s every enqueue falls in a new window.

## PostgreSQL group commit (`commit_delay`)

Since commits were the bottleneck, PostgreSQL's own group commit was the
obvious setting to try: `commit_delay = 1000` makes each commit wait up to
1 ms so that others can share its log flush. It made every configuration
slower, by 0.51x to 0.74x (table above). On this machine a log flush takes
about 43 µs (`pg_test_fsync`, above), so a 1 ms wait costs more than the flushes it saves, and RelayQ's own
batching already groups the writes that matter. The setting was reset after
the runs. Other settings (`max_wal_size`, `wal_buffers`) were not tried.

## One million jobs

Ten times the largest earlier run, to see whether a bigger table changes
anything. All runs validated, with no lease expiries or retries. The first
runs drained at 0.79x (10 workers) and 0.85x (32 workers) of the 10,000-job
rate measured minutes earlier in the same session, so the next step was
finding out why.

**Finding the cause.** The wait profile looked the same as at 10,000 jobs
(mostly commits waiting on the transaction log), so the slowdown was not a
new bottleneck. Sampling the `jobs` table's statistics every 5 seconds during
a drain showed a sawtooth: right after each autovacuum the rate was about
3,660 jobs/s, close to the 10,000-job rate, and it fell as dead rows piled up,
to about 2,990 jobs/s past 300,000 dead rows (table above). Two facts explain
it:

- None of the updates are HOT (`n_tup_hot_upd` stayed at 0). `status` is in
  several indexes, so every claim and completion writes new index entries
  and leaves a dead row version behind: about 7,000 dead rows a second at
  this rate.
- With PostgreSQL's defaults, autovacuum cleans a table once 20% of its rows
  are dead, and wakes up at most once a minute (`autovacuum_naptime`). A
  10,000-job run never builds up more than about 20,000 dead rows, so it
  never sees the slowdown.

**The fix** (migration 0003 and the local PostgreSQL setups). `jobs` is now
vacuumed at 2% dead rows, and `compose.yaml` and `scripts/local-pg.sh` set
`autovacuum_naptime` to 10 s; the per-table trigger alone would still wait
for the once-a-minute check. A first test with both settings applied
server-wide kept dead rows under 77,000 and gave 3,481 and 3,504 jobs/s
against 3,014 and 2,908 with defaults. The shipped change, run in turn with
the previous revision, kept peak dead rows at 81,562 against 392,375 and
raised the drain rate from 2,945 to 3,415 jobs/s (1.16x, 2 runs each; the
slower "after" run beat the faster "before" run). Waits on other
transactions' row locks fell from 4.3% to about 2.5% of samples.

**Caveats.** Two runs per side is few; the result is consistent across the
server-wide test and the shipped change, but the exact factor is not
precise. A confirmation run of the shipped change outside the alternating
pair drained at 3,262 and 3,207 jobs/s, a reminder that this VM drifts
between runs. More frequent vacuuming costs some I/O on a server that does
other work; that was not measured. Enqueue in batches ran at about 57,000
jobs/s throughout.

### Note on "dirty tree"

`meta.json` for all four recorded runs says `dirty: true`. The runs were made
from a fresh `git clone` of commit `22670a7` into a scratch directory, and the
only change in that clone was the untracked `relayq-bench` binary built for
the run (`git status --porcelain` showed `?? relayq-bench` and nothing else).
`internal/bench` now ignores untracked files when computing the flag and lists
modified files in `dirty_files`, so later runs will not repeat this.

## Confounders

- Workers and PostgreSQL share the same 4 logical CPUs, so above a few workers
  they compete for CPU. A separate database host would shift the curve.
- The machine is a cloud VM; identical runs varied by up to about 20% (see
  the min to max ranges). That is why every cell reports median and range over
  5 runs and configurations alternate order.
- The VM's speed also drifted between sessions. The batching runs were made
  about an hour after the characterization runs, and the unbatched path
  measured 4,318 jobs/s at 32 workers there against 3,443 in the
  characterization table. The unbatched statements differ between the two
  revisions only by an `ORDER BY` over the single returned row, which cannot
  explain a 25% difference, so most of it is the machine. Compare
  configurations only within one table.
- 1,000-job runs last well under a second at high worker counts, so pool
  start-up and the final tail weigh more than in the 10,000 and 100,000-job
  runs. Compare rates within one table, not across tables.
- Most tables use a handler that does almost no work. The handler-work
  runs use a timer, which keeps the CPU free; a handler that burns CPU on the
  same 4 cores would compete with PostgreSQL and scale worse.

## Not run

- Separate database host. Everything ran on one VM, so network round trips
  between workers and PostgreSQL are near zero here; on a real network each
  statement costs more, and batching likely helps more. Not measured.
- Other PostgreSQL settings (`max_wal_size`, `wal_buffers`,
  `synchronous_commit` beyond the one diagnostic run).
- Producers spread over several processes. The notification throttle is per
  process, so many producer processes each send their own notifications.
- More than one million jobs, or a long run with steady traffic over hours.

## Earlier numbers

[`docs/evidence/v1-results.jsonl`](docs/evidence/v1-results.jsonl) holds the original version's 1,000-job rates (about 265, 554
and 803 jobs/s at 1, 4 and 10 workers). That run had no Git revision, one pass
per configuration, and other tests running at the same time, so it is kept for
history only and not compared with the runs above.
