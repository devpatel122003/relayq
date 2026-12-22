# Baseline before the v2 changes

Revision: `eddac57417efcb7b3f87f8ed305b258aa2504c35` (main), clean working tree.
Captured 2026-12-22 on a 4-vCPU Intel Xeon @ 2.30GHz container, Go 1.27.5,
PostgreSQL 16.16 started locally with `initdb` on port 55499 (no Docker).
Commands ran in a temporary copy so tracked files stayed untouched.

| Command | Result |
| --- | --- |
| `go mod download` | ok |
| `DISPOSABLE=yes sh demo.sh` | exit 0, final line `1 completed 2`, 1 receipt, 1 expiry |
| `DISPOSABLE=yes go test -race -count=1 ./... && go vet ./...` | ok (2 tests) |
| `DISPOSABLE=yes go run . bench` | completed, output below |
| `go test` without `DISPOSABLE=yes` | panics "requires disposable database" (refusal works) |
| `gofmt -l .` | no files |

Bench output on this machine (one pass each, no warmup, enqueue excluded):

```
{"age":0,"completed":1000,"dead":0,"expired":0,"p95_seconds":0.6491644999999999,"pool_wait_ns":0,"rate":1466.322113424608,"ready":0,"receipts":1000,"retries":0,"running":0,"total":1000,"workers":1}
{"age":0,"completed":1000,"dead":0,"expired":0,"p95_seconds":0.29943195,"pool_wait_ns":0,"rate":3149.9266889212345,"ready":0,"receipts":1000,"retries":0,"running":0,"total":1000,"workers":4}
{"age":0,"completed":1000,"dead":0,"expired":0,"p95_seconds":0.23478939999999998,"pool_wait_ns":0,"rate":3863.6386835757735,"ready":0,"receipts":1000,"retries":0,"running":0,"total":1000,"workers":10}
```

These rates are about 4.5x to 5.5x the numbers in `v1-results.jsonl` (265, 554, 803
jobs/s). The earlier run was on a different machine with other tests running,
so the two sets are not comparable. Neither is used as a headline result.

## Baseline findings

- `open()` runs the schema DDL (including `DROP TRIGGER` and `CREATE OR REPLACE
  FUNCTION`) against whatever `DATABASE_URL` points at, before any disposable
  check. Only `TRUNCATE` is guarded, and the guard is an environment variable.
- Reaping only happens when a worker finds no claimable job, so a busy queue
  never recovers expired leases until it goes idle.
- There is no heartbeat loop; a handler longer than 2 s always loses its lease.
- Any database error panics the process (`must`).
- `metrics()` runs three full-table queries on every idle poll of every worker.
- The bench drains with `once`, which calls `metrics()` twice per idle poll.

Characterization test added on the old code: `TestCharacterizeContract`
(400 on missing fields, 404 on an unknown ID, equal JSON payloads with different
key order return the original ID, new jobs report `ready`). It passed.
