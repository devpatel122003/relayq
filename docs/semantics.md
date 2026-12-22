# Delivery semantics

RelayQ delivers each job **at least once**. A job can run more than once (a
worker can die after doing the work but before recording it), so handlers must
be idempotent. What RelayQ guarantees is narrower and checkable:

1. Only the holder of the current lease token can change a running job.
   Renewals, progress, completion, failure and release all run
   `WHERE id = $1 AND lease_token = $2 AND status = 'running' AND lease_expires_at > clock_timestamp()`.
   A write from an older attempt changes zero rows and is recorded as a
   `stale_ack_rejected` event (`internal/store/lease.go`). One exception keeps
   retries honest: if the same attempt's earlier write already committed (the
   reply was lost and the worker retried), the retry returns success instead
   of a false "lease lost" (`TestRetriedWriteAfterLostReplyIsNotStale`).
2. Every accepted job ends in exactly one terminal state, or stays visible as
   ready, scheduled or running. `relayq reconcile --ids file` checks this.
3. All times that decide ownership come from the database clock (`now()`,
   `clock_timestamp()`), never from a worker's clock.

## States

```mermaid
stateDiagram-v2
    [*] --> ready: enqueue (due now)
    [*] --> scheduled: enqueue with delay or run_at
    scheduled --> ready: due (reaper promotes; claim also takes due scheduled jobs)
    ready --> running: claim (new token, lease, attempt row)
    scheduled --> running: claim once due
    running --> running: heartbeat renews lease
    running --> succeeded: complete (token matches)
    running --> scheduled: retryable failure, or lease expired, attempts < max
    running --> dead: permanent failure, or attempts reach max
    running --> cancelled: failure or expiry after a cancel request
    running --> ready: released on worker shutdown
    ready --> cancelled: cancel
    scheduled --> cancelled: cancel
    dead --> ready: redrive (audited, attempt budget reset)
    succeeded --> [*]
    cancelled --> [*]
```

| From | To | Trigger | Code |
| --- | --- | --- | --- |
| (new) | ready / scheduled | `POST /jobs`, `Store.Enqueue` | `jobs.go` |
| ready, due scheduled | running | `Store.Claim` | `lease.go` |
| running | succeeded | `Store.Complete` | `lease.go` |
| running | scheduled / dead / cancelled | `Store.Fail` | `lease.go` |
| running | scheduled / dead / cancelled | lease expiry, `Store.Reap` | `lease.go` |
| running | ready / cancelled | `Store.Release` on shutdown | `lease.go` |
| ready, scheduled | cancelled | `Store.Cancel` | `jobs.go` |
| dead | ready | `Store.Redrive` | `jobs.go` |

`attempts` counts attempts since the last redrive and is what `max_attempts`
caps. `attempt_seq` never resets; it numbers rows in `job_attempts`.

## Claiming

One statement, one short transaction, committed before the handler runs:

```sql
with c as (select id from jobs
           where queue = $1 and status in ('ready','scheduled') and run_at <= now()
           order by priority desc, run_at, id
           limit 1 for update skip locked)
update jobs ... set status='running', lease_token=$token, lease_expires_at=now()+lease ...
```

The worker picks the lease token (a random UUID) before it sends the claim.
That matters when the reply is lost: see [Lost claim replies](#lost-claim-replies).

`SKIP LOCKED` lets concurrent workers pass over rows another claim is locking
instead of queueing behind it. The ordering is queue, then priority, then due
time, then ID, so ties are stable. The partial index
`jobs_claim (queue, priority desc, run_at, id) WHERE status in ('ready','scheduled')`
matches it; plans are in [evidence/query-plans.md](evidence/query-plans.md).

**Fairness.** Strict priority can starve low-priority work forever. Every Nth
claim of a worker (default 10, `--fairness-every`) orders by `run_at, id` only,
using `jobs_claim_fair`. The oldest due job therefore runs within N claims of
becoming the oldest, whatever its priority. `TestPriorityFairness` shows a
low-priority job behind 30 high-priority ones running at claim 5 with N=5,
and last without fairness. Workers also rotate across their queues, and
`--queue-limits` caps in-flight work per queue.

**Batching.** When several slots of one worker process claim at the same time,
their claims go out as one statement (`limit n` instead of `limit 1`), taking
the same jobs in the same order that n separate claims would, each with its
own token and attempt row. If a batch of n crosses k multiples of the fairness
interval, k of its jobs are taken oldest-first. Completions are batched the
same way, and each row in a batched completion is fenced by its own token and
expiry: a stale lease in the batch is rejected and recorded, the others
commit. Failures, releases and renewals are not batched. See
[BENCHMARKS.md](../BENCHMARKS.md#fixing-it-batched-claims-and-completions).

**Waking up.** `Enqueue` sends a PostgreSQL `NOTIFY` in the same statement as
the insert, so it is delivered only if the insert commits. Each worker
process keeps one extra connection that `LISTEN`s and wakes one idle slot per
new job (every slot for a batch, or after the listening connection
reconnects, when notifications may have been missed). The same notification
is sent when a dead job is redriven, a schedule fires, a job is released at
shutdown or after a lost claim reply, and when the reaper promotes delayed or
retried jobs that have come due (so those start within one reap interval,
at most 1 second, even with a long poll). Slots still poll every
`PollInterval` as a safety net. With `NoListen`, slots find work only by
polling. `TestDueAndRedrivenJobsWakeIdleWorker` covers the delayed and
redriven cases with a 5 second poll.
`TestEnqueueWakesIdleWorker` uses a 5 second poll and expects the job to
start within 3 seconds; its control run without `LISTEN` must not.

PostgreSQL makes transactions that sent a `NOTIFY` take turns at commit, so
one notification per single-row enqueue slowed parallel producers down
(measured in BENCHMARKS.md). Each process therefore sends at most one
enqueue notification per queue every 5 ms (`Options.NotifyEvery`). An enqueue
inside that window skips its own notification; once it has committed, one
notification is scheduled for the end of the window and wakes every idle
slot. A lone enqueue still notifies at once. If that follow-up notification
fails to send, the job is still found by the next poll.
`TestEnqueueInsideNotifyWindowSendsOneLaterNotification` checks that three
quick enqueues produce exactly one immediate notification and one wake-all at
the end of the window; `TestBurstInsideNotifyWindowWakesWorkers` checks that a
burst finishes long before the poll interval.

## Lost claim replies

A claim can commit and then lose its reply (the connection drops at that
moment). The worker then holds a lease it does not know about. Because the
worker chose the tokens before sending the claim, it can fix this: when a
claim statement fails for any reason, the worker calls `ReleaseClaims` with
those tokens. Jobs holding them go straight back to ready, the attempt is not
counted, and the job keeps its place in the queue. If the claim never
committed, the tokens match nothing and the call changes nothing. Recovered
jobs are counted in `relayq_claims_recovered_total`.

If the database cannot be reached for that call either (3 quick tries), the
worker keeps the tokens and retries on every reap tick until the leases
would have expired. Only if the database stays unreachable for the whole
lease do the jobs fall back to the reaper, like any crashed worker's jobs,
and lose that attempt. `TestLostClaimReplyIsReleasedAtOnce` makes the first
claim commit and then report a connection error; with a 30 second lease the
pool must still finish within a few seconds, batched and unbatched.
`TestLostClaimReplyReleasedOnceDatabaseAnswers` also makes the first six
release calls fail. Both fail with their fix removed.

## Leases and heartbeats

A worker renews its lease every `lease × heartbeat-fraction` (default 30 s × 1/3).
It tracks a local deadline that starts **before** the claim request was sent,
so its idea of the deadline is never later than the database's. Then:

- renewal returns zero rows: ownership is gone; the handler's context is
  cancelled with `ErrLeaseLost`;
- renewal fails with a database error: retry sooner, but never sleep past the
  local deadline; if the deadline passes without a confirmed renewal, cancel
  the handler. The worker cannot prove it still owns the job, so it stops
  working on it.
- the worker gave up on the job (shutdown timeout): the heartbeat stops too,
  so an abandoned handler cannot keep a lease alive
  (`TestAbandonedHandlerStopsRenewing`).

The reaper runs on its own timer in every worker process (not only when idle)
and handles expired leases in batches of 500, with at most 10 batches per tick,
using `SKIP LOCKED`, so it keeps up beside live producers
(`TestReapingUnderContinuousTraffic`).

## Retries

Retryable failures and expired leases back off with
`min(cap, base × 2^(attempt−1)) × U[0.5, 1)`, default base 1 s and cap 5 min.
Handlers mark non-retryable errors with `worker.Permanent(err)`; those go
straight to dead. A handler panic counts as a retryable failure. A poison job
that always fails stops at `max_attempts` (default 3). If cancel was requested,
a permanent failure still ends `cancelled`, not `dead`
(`TestCancelWinsOverPermanentFailure`).

## Cancellation

Cancelling a ready or scheduled job is immediate. Cancelling a running job sets
`cancel_requested`. The worker sees it on the next heartbeat and cancels the
handler's context. Handlers are expected to return promptly.

**Cancel versus completion.** If the handler returns success anyway, the job
ends `succeeded` with `cancel_requested = true`. If it returns an error or its
lease expires, the job ends `cancelled` and is not retried. The rule is that
work that finished is reported as finished: by the time a handler returns
success its side effects have happened, and calling the job cancelled would
hide them. Cancelling a terminal job returns 409 `already_finished` with the
current state.

## Idempotent enqueue

`(queue, key)` is unique. Enqueueing the same queue and key with a payload that
is equal as JSON (key order and whitespace do not matter, because `jsonb`
normalizes them) returns the original ID with `created: false`. A different
payload returns 409 `conflict`. Sixteen concurrent identical requests produce
one row and one `created: true` (`TestEnqueueIdempotency`). Other fields
(priority, delay) are not compared; the first request wins.

## Receipts, and why external systems need their own idempotency

The demo handler inserts into `receipts (queue, key) PRIMARY KEY ... ON CONFLICT DO NOTHING`.
If a worker dies after that insert but before acknowledging, the next attempt
finds the receipt and skips it. Result: two attempts, one receipt.

The receipt insert deliberately does **not** check the lease token. A real
side effect (charging a card, sending an email, calling a partner API) happens
in a system that knows nothing about RelayQ's tokens, so fencing cannot reach
it. The only thing that stops a retry from charging twice is that system
accepting an idempotency key (for example the job's queue/key) and refusing
a duplicate. A stale worker that wakes up after a GC pause can still call the
external API; the token only stops it from overwriting the job's state.

If the side effect is a row in the same PostgreSQL database, you can do
better: write it in the same transaction as the acknowledgement and you get
exactly-once for that row. RelayQ's demo does not, on purpose, because the
point is to show the general case.

## Recurring jobs

A schedule enqueues a job every `interval` (whole seconds). Each occurrence's
key is `schedule:<name>:<unix seconds>`, so two worker processes running the
scheduler cannot create the same occurrence twice; they also lock schedule rows
with `SKIP LOCKED`. When the scheduler was down and several occurrences were
missed:

- `skip` (default): enqueue only the most recent missed occurrence, record how
  many were skipped on the job's event, and move on;
- `catch_up`: enqueue every missed occurrence in order, at most `max_catch_up`
  (default 100) per tick.

An occurrence's `run_at` is its scheduled time, so its queue wait shows how
late it ran.

## Shutdown

On SIGINT or SIGTERM a worker stops claiming. In-flight handlers keep their
heartbeats and get `--drain-timeout` (default 30 s) to finish. After that their
contexts are cancelled with `ErrShutdown`, and jobs that return an error are
**released** back to ready immediately instead of waiting for lease expiry.
Release gives the attempt back (`attempts` is decremented), so a job that keeps
getting caught by deploys does not run out of retries
(`TestReleaseGivesTheAttemptBack`). A worker that has started shutting down
does not claim new jobs, even from the next queue in its rotation
(`TestNoClaimAfterShutdownStarts`).

`relayq drain` exits once its queues have no ready or running jobs and none
scheduled within `--idle-horizon` (default: the retry cap, 5 minutes), so it
still waits for retries of the jobs it ran but not for a job planned for
tomorrow (`TestDrainIgnoresJobsScheduledLater`).

## Database failures

Claim, reap and schedule loops back off exponentially (100 ms up to 5 s,
jittered) on database errors instead of crashing. Recording a result is
retried up to 4 times on transient errors while the lease could still be
valid. If recording fails anyway, the lease expires and the job runs again,
which is the at-least-once case the handler must already tolerate.
`TestSurvivesConnectionLoss` kills the pool's connections mid-run;
`TestSurvivesDatabaseRestart` restarts PostgreSQL in immediate mode.

If renewals keep failing, the heartbeat never sleeps past the locally tracked
lease deadline: the handler is cancelled when the lease runs out, not at the
next retry after it, so it stops before the database could hand the job to
another worker (`TestHeartbeatCancelsAtDeadlineWhenRenewalsFail`).

## Limits

- **At least once, not exactly once.** A handler can run more than once (a
  crash after the work but before the acknowledgement). Fencing protects the
  job row; side effects need their own idempotency key, like the demo's
  receipt.
- **Lost claim reply while the database stays down for a whole lease.**
  Covered above: the reaper takes the jobs back, like a crashed worker's,
  and that attempt counts.
- **Resets refuse rather than clean up.** `demo-reset` and the test helpers
  drop only the tables and function RelayQ's migrations create, then the
  schema with `RESTRICT`, in one transaction. If anything else lives in the
  schema or depends on it (a view in another schema, for example), PostgreSQL
  refuses and nothing is dropped (`TestDropSchemaRefusesForeignObjects`). You
  remove those objects yourself.
