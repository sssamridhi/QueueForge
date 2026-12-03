# Architecture decision records

Each record is one decision: the problem, what was chosen, what it costs. The
reasoning in full, with the races and crash cases, lives in the design documents
(`docs/01` to `docs/06`); every record links to its source.

| # | Decision | Since |
|---|---|---|
| [0001](0001-postgres-is-the-source-of-truth.md) | PostgreSQL is the source of truth; Redis carries only delivery signals | M1 |
| [0002](0002-redis-streams-for-delivery.md) | Redis Streams with one consumer group for delivery | M2 |
| [0003](0003-cas-claim-fenced-by-attempt.md) | Exactly-once claim by compare-and-set, fenced by attempt number | M2 |
| [0004](0004-publish-then-commit-ack-after-commit.md) | Publish before marking `QUEUED`; acknowledge after the outcome commits | M2 |
| [0005](0005-time-is-compared-in-the-database.md) | Every deadline is compared in SQL with `now()` | M1 |
| [0006](0006-retries-and-dead-letters-in-postgres.md) | Retries and dead letters live in Postgres, driven by a scheduler | M3 |
| [0007](0007-leases-own-running-jobs.md) | Leases, not heartbeats, decide who owns a running job | M4 |
| [0008](0008-sync-io-with-threads.md) | Synchronous SQLAlchemy and redis-py, with threads | M0 |
| [0009](0009-idempotency-keys-on-the-jobs-table.md) | Idempotency keys on the jobs table, remembered while the job is retained | M1, M5 |
| [0010](0010-liveness-files-for-portless-processes.md) | Liveness files as health checks for workers and schedulers | M5 |
