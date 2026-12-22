# RelayQ measurements

All three worker counts completed 1,000 jobs each with 1,000 receipts and zero retries. The separate crash demo needed two attempts for one receipt.

Run `DISPOSABLE=yes go run . bench` after setup. PostgreSQL 16.2, Go 1.27.5. Deterministic integer keys 1–1000 per run, 1/4/10 workers, 12 database connections maximum. No warmup. Rate excludes enqueue. Pool wait is cumulative. The optional 100k load is pending.

One measured pass per configuration on shared Linux x86-64, AMD EPYC 9V74 with a two-CPU quota. Python 3.12.14 where used. Other tests ran concurrently, so latency is illustrative. No Git revision was created. Source bundle SHA-256 (ordered inputs excluding results and generated documentation) is `9006288429400f6c323927bfb077a4f361595ec1fcfed138de39df97a0fd2bdd`.

[Full machine-readable output](results.jsonl) contains 3 records. The first three records follow.

```json
[
  {
    "age": 0,
    "completed": 1000,
    "dead": 0,
    "expired": 0,
    "p95_seconds": 3.6872547,
    "pool_wait_ns": 0,
    "rate": 264.6882537493489,
    "ready": 0,
    "receipts": 1000,
    "retries": 0,
    "running": 0,
    "total": 1000,
    "workers": 1
  },
  {
    "age": 0,
    "completed": 1000,
    "dead": 0,
    "expired": 0,
    "p95_seconds": 1.7531914999999998,
    "pool_wait_ns": 0,
    "rate": 554.0439494454265,
    "ready": 0,
    "receipts": 1000,
    "retries": 0,
    "running": 0,
    "total": 1000,
    "workers": 4
  },
  {
    "age": 0,
    "completed": 1000,
    "dead": 0,
    "expired": 0,
    "p95_seconds": 1.0937424,
    "pool_wait_ns": 0,
    "rate": 803.1641661098089,
    "ready": 0,
    "receipts": 1000,
    "retries": 0,
    "running": 0,
    "total": 1000,
    "workers": 10
  }
]
```
