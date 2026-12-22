# How RelayQ works

The design in one page: components, a job's life, the decisions behind them, and what is and is not guaranteed. [Delivery semantics](semantics.md) has the full detail; the [design note](design-note.md) argues the main decision.

## Features

| Area | What you get |
| --- | --- |
| Delivery | At-least-once execution, leases with heartbeats, a fencing token on every write, automatic recovery of crashed workers' jobs |
| Scheduling | Priorities with a fairness rule so low-priority work cannot starve, delayed jobs, recurring schedules, per-queue concurrency limits |
| Failure handling | Retries with jittered exponential backoff, dead-letter state and redrive, cancellation, graceful shutdown that gives interrupted jobs back without spending an attempt |
| Idempotency | Idempotent enqueue by `(queue, key)`; a receipt pattern for side effects |
| Performance | One-statement claims with `FOR UPDATE SKIP LOCKED`, prepared hot-path statements, claims and completions batched across worker slots, `LISTEN/NOTIFY` wake-ups, autovacuum tuned for the job table |
| Operations | Operations page with per-job timelines, Prometheus metrics, a JSON span log per attempt, a reconcile command that accounts for every job ID |
| Interfaces | HTTP API, `relayq` CLI, Go, Python and TypeScript clients |
| Safety | Destructive commands refuse to run unless the database is explicitly marked disposable, the role is not a superuser and the schema is a throwaway one |

## Components

```mermaid
flowchart LR
    subgraph clients[Clients]
        cli[relayq CLI]
        py[Python client]
        ts[TypeScript client]
    end
    ops[Operations page]
    subgraph api[relayq api]
        http[HTTP routes]
        metrics["/metrics"]
    end
    subgraph worker[relayq worker process]
        listen[LISTEN connection]
        slots[worker slots<br/>claim, run, complete]
        hb[heartbeat per job]
        reaper[reaper loop]
        sched[scheduler loop]
    end
    subgraph pg[(PostgreSQL schema)]
        jobs[jobs]
        attempts[job_attempts]
        events[job_events]
        receipts[receipts]
        schedules[schedules]
        workers[workers]
    end
    clients -->|POST /jobs, GET, cancel| http
    ops -->|/api/overview, timeline, redrive| http
    http -->|"INSERT + NOTIFY"| jobs
    jobs -.->|notification| listen
    listen -->|wake an idle slot| slots
    slots -->|"claim: FOR UPDATE SKIP LOCKED, lease token"| jobs
    slots -->|"demo handler: INSERT ... ON CONFLICT DO NOTHING"| receipts
    slots -->|"complete / fail: token must match"| jobs
    hb -->|renew lease| jobs
    reaper -->|expired leases, batches of 500| jobs
    sched -->|"one job per occurrence key"| jobs
    jobs --- attempts
    jobs --- events
```

A job's life, in order:

1. **Enqueue.** `POST /jobs` inserts the job and sends a `NOTIFY` in the same
   statement, so the notification goes out only if the insert commits (at
   most one per queue every 5 ms; later inserts in that window share one). A
   repeated `(queue, key)` returns the existing job instead of a duplicate.
2. **Claim.** One short statement locks the next due row with
   `FOR UPDATE SKIP LOCKED`, marks it running with a lease token and an expiry
   set by database time, records the attempt and commits. The handler runs
   after that, with no transaction open. Idle workers find new jobs through
   `LISTEN` instead of waiting for their next poll.
3. **Run.** While the handler runs, a heartbeat renews the lease. If renewals
   keep failing, the handler is cancelled when the lease runs out, before the
   database could hand the job to anyone else.
4. **Finish.** Complete, fail, release and progress writes must present the
   token and an unexpired lease. A late "done" from a worker that lost its
   lease changes nothing and is recorded as `stale_ack_rejected`.
5. **Recover.** A reaper on its own timer moves expired leases back to the
   queue (with backoff) or to dead after the last attempt, in bounded batches
   that do not block live workers.

Three decisions carry most of the design:

- **Fence the job row, deduplicate the side effect.** The token makes sure
  only one worker can change a job's state at a time. It cannot reach an
  email provider or a payment API, so side effects carry their own
  idempotency key; the demo's `receipts (queue, key)` table is the example.
  The alternative, running the handler inside the claim transaction, was
  rejected because it holds a lock and a connection for the whole run and
  still does nothing for external side effects.
  ([design note](design-note.md))
- **Workers choose their lease tokens.** If a claim commits but its reply is
  lost, the worker still knows which tokens it may hold and hands those jobs
  straight back, instead of leaving them stuck until the lease expires.
  ([semantics](semantics.md#lost-claim-replies))
- **Batch across slots, not across time.** When several slots of one worker
  claim or complete at the same moment, their writes go out as one statement.
  There is no timer, so an idle system never waits for a batch to fill.

## Guarantees and limits

**Guaranteed**

- At-least-once execution: a job is retried until it succeeds or runs out of
  attempts, even if workers crash, connections drop or PostgreSQL restarts.
- One owner at a time: a job's state can only be changed by the worker
  holding its current, unexpired lease.
- An interrupted job is given back at shutdown without spending an attempt.
- Destructive commands only run against a database marked disposable.

**Not guaranteed, by design**

- Exactly-once execution. A handler can run more than once (a crash after the
  work, before the acknowledgement). Make handlers idempotent; the receipt
  table shows how.
- Hard cancellation. Cancelling a running job asks the handler to stop; if it
  finishes anyway, the job is reported as succeeded with
  `cancel_requested: true`.

**Known limits**

- Measured on one machine with PostgreSQL on the same host, up to one
  million jobs; not tested on a separate database server or in production.
- The enqueue notification limit is per process, so many producer processes
  each send their own notifications.
- The HTTP API has no authentication and binds to 127.0.0.1.
- The operations overview scans tables for counts and percentiles. That is
  fine at the sizes tested here (up to 100,000 jobs) but will not be at
  hundreds of millions of rows.
- If a claim reply is lost and the database then stays unreachable for a
  whole lease, those jobs are recovered by the reaper and lose one attempt.
- Migration 0002 renames columns, so stop old workers before migrating.
- Autovacuum must keep up with the dead rows every job leaves behind.
  Migration 0003 tunes the `jobs` table; the server's `autovacuum_naptime`
  should be lowered to 10s too ([details](operations.md#postgresql-settings)).

## Using it from code

```go
c := client.New("http://127.0.0.1:8080")
job, err := c.Submit(ctx, client.SubmitRequest{
    Queue: "emails", Key: "welcome-42", Payload: json.RawMessage(`{"user":42}`),
})
```

A worker is a map from queue name to handler. The handler gets a context that
is cancelled if the lease is lost, the job is cancelled or the worker shuts
down:

```go
pool, err := worker.New(store, worker.Config{Queues: []string{"emails"}, Concurrency: 8},
    map[string]worker.Handler{"emails": sendWelcomeEmail})
pool.Run(ctx)
```

Python and TypeScript clients are in [`clients/`](../clients/). Their examples
derive the idempotency key from the order ID, so a retried submit can never
create a second job.

## Project layout

| Path | What is there |
| --- | --- |
| `internal/store` | Every SQL statement, migrations, the disposable-database guard |
| `internal/worker` | Worker lifecycle: claim, heartbeat, finish, reaper, scheduler, shutdown, batching, wake-ups |
| `internal/httpapi` | HTTP routes and the operations page |
| `internal/obs` | Prometheus metrics and traces |
| `internal/bench` | The benchmark harness |
| `internal/cli` | The `relayq` command |
| `client`, `clients/python`, `clients/typescript` | API clients |
| `bench/runs` | Raw benchmark data behind every published number |
| `docs` | Semantics, design note, operations, requirements, evidence |
