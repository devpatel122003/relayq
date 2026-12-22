# RelayQ | Durable background jobs in Go

**New repository** — devpatel122003/relayq
**Release goal** — Recover abandoned work after a crash and demonstrate the limits of at-least-once delivery.

Build from scratch. Use local fixtures and free tools by default. Never commit secrets, personal data, employer code, model weights or restricted datasets.

## Demonstration

Enqueue synthetic receipt jobs. Terminate one worker after it writes a receipt but before acknowledgement. A second worker reclaims the expired job. Display two attempts and one receipt using a unique business key.

## Required milestones

1. **Storage and API.** Use Go, PostgreSQL and Docker Compose. Add migrations for jobs, attempt history and demo receipts. Store ID, queue, payload, idempotency key, status, available time, attempt count, max attempts, lease token, expiry and last error. Add a unique queue/key constraint and indexes for due work and expired leases. POST /jobs returns an ID, GET /jobs/{id} returns status. Reject oversized payloads and return 409 on key reuse with different input.
2. **Worker protocol.** Claim due jobs using an ordered SELECT FOR UPDATE SKIP LOCKED and update status, increment attempts and issue a fresh lease token in one short transaction. Commit before executing. Use database time. Require the current unexpired token for heartbeat, acknowledgement and failure updates. Bound workers and add graceful shutdown.
3. **Recovery.** Move expired leases back to ready or dead according to the attempt cap. Back off retryable failures exponentially with jitter and a ceiling. Send permanent failures directly to dead. Add an explicit CLI redrive with audit history. Explain why external side effects still need downstream idempotency.
4. **Operations.** Expose queue depth, oldest ready age, retries, lease expirations and completion counts. Add a seeded producer, a crash switch for the local demo and a reconciliation command. Keep the demo handler limited to synthetic receipts.

## Acceptance checks

- [ ] Concurrent requests sharing a key create one job. Future jobs remain unavailable until due.
- [ ] Two workers cannot hold valid leases for one job. A stale acknowledgement after reassignment changes zero rows.
- [ ] Kill a worker before and after the receipt write. Verify eventual completion and one durable receipt. Poison jobs stop at the cap.
- [ ] Restart the API with pending jobs. Reconcile all accepted IDs against ready, running, completed and dead states. Run Go race checks and integration tests against real PostgreSQL.

**Benchmark.** Compare 1, 4 and 10 workers over 1,000 local jobs, then optionally 100,000. Record jobs/sec, p95 queue wait, database pool wait and duplicate attempts. Bound connection counts. Investigate the slowest query plan before introducing another datastore. Defer broker clustering and Grafana.

## Release checklist

- [ ] Provide one documented command each for setup, tests, demo and a small benchmark. Prefer native project commands. Include prerequisites, example inputs, expected outputs and cleanup.
- [ ] Run formatting, static checks, unit tests and integration tests. Add CI for the deterministic suite. Stub external services at their boundaries and clearly identify simulated results. Verify the demo from a clean checkout when possible.
- [ ] Put a short demo and an architecture diagram near the top of README. Include the main tradeoff, known limitations and a failure case. Use actual output for screenshots.
- [ ] Supply a reproducible benchmark script and BENCHMARKS.md with dataset, seed, code revision, hardware, versions, warmup, repetitions and measured results. Keep raw machine-readable output. Label unrun experiments pending. Do not invent metrics.
- [ ] Finish with changed files, commands and outcomes, missing dependencies, remaining risks and a 60-second interview walkthrough. Draft two resume bullets grounded in verified work only.

If a dependency is unavailable, finish independent work and provide exact reproduction commands. Keep the required implementation distinct from any fallback. Leave stretch work for a later change.
