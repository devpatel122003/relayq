# RelayQ

RelayQ keeps track of background work so a server crash does not silently lose a job. A worker reserves a job for a short time. If it stops responding, another worker can take over.

## Try a simple example

A worker saves a receipt and crashes before reporting success. The next worker tries again. A unique receipt key prevents the second attempt from creating a duplicate.

**What to look for**

On a fresh database, look for one completed job, two attempts and one receipt. The demo deliberately stops the first worker.

## Get the code

If you already have the implementation branch, skip this step. Otherwise, install Git and run

```bash
git clone --branch implementation https://github.com/devpatel122003/relayq.git
cd relayq
```

## Run the demo

Use Go 1.27, PostgreSQL 16 and Docker Compose for local database setup. From this folder in Bash, run the following commands in order. Review the database reset warning below before testing.
 
```bash
docker compose up -d --wait
until docker compose exec -T postgres pg_isready -U postgres >/dev/null; do sleep 1; done
export DATABASE_URL="postgres://postgres:localdemo@127.0.0.1:55432/postgres?sslmode=disable"
go mod download
DISPOSABLE=yes sh demo.sh
```

Use an isolated database. Both tests and benchmarks TRUNCATE jobs, history and receipts. The demo drains pending jobs, so start with a fresh database. Seed creates a new key each time. Look for a completed job with two attempts and one new receipt. Run `go run . api` and `go run . worker` in two terminals for the live example. POST {"queue":"demo","key":"order-42","payload":7} to http://127.0.0.1:8080/jobs and read /jobs/1 or /metrics. Use the JSON string "poison" for retries or "invalid" for permanent failure. Run `go run . redrive 1` to reset a dead job and `go run . reconcile` to list IDs.

A worker may die after the receipt insert. The unique queue/key pair absorbs a second attempt. External handlers need equivalent downstream deduplication. The two-second lease suits the short demo. The heartbeat primitive is tested but long-running work needs a renewal loop. Reaping occurs on idle polls. Queue metrics are global. Database failures can stop the demo process. Automatic schema setup assumes a trusted local database.

## Verification

After stopping the demo, run these commands in the same environment.

```bash
DISPOSABLE=yes go test -race -count=1 ./... && go vet ./...
DISPOSABLE=yes go run . bench
```

Stop the server with Ctrl+C if running. Use a disposable working copy for generated state. Run `docker compose down` to stop the local database.

## How it works

```text
HTTP → PostgreSQL jobs → leased workers → unique receipts + history
```

Start with [main.go](main.go) to see how workers reserve jobs and recover after a crash.

## Measured results

All three worker counts completed 1,000 jobs each with 1,000 receipts and zero retries. The separate crash demo needed two attempts for one receipt.

[Benchmark details](BENCHMARKS.md) · [Raw results](results.jsonl) · [Project requirements](PROJECT.md)
