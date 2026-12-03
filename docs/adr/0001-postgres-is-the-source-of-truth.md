# ADR 0001: PostgreSQL is the source of truth; Redis carries only delivery signals

Status: accepted (M1)

## Context

A job system needs durable state (status, attempts, results, errors, owner) and a
fast way to tell an idle worker that work is ready. Keeping state in both places
makes every failure a reconciliation problem: which copy is right after a crash?

## Decision

Every fact about a job lives in PostgreSQL. A Redis message carries only
`job_id`, `attempt` and `enqueued_at`: "attempt N of job X is ready". The payload
is never in the message. The dead-letter queue is a status plus a table, not a
second stream. Worker heartbeats are rows, not Redis keys with TTLs.

## Consequences

- Redis losing data costs latency, never jobs: the scheduler re-publishes `PENDING`
  and stale `QUEUED` jobs from Postgres (crash matrix rows 1, 9, 10).
- A worker must read Postgres to claim a job anyway, so the payload costs nothing
  extra there, and messages stay small.
- Postgres carries every status write; it is the component to size first.

Source: [docs/01](../01-architecture.md) section 1.1 principle 1, section 1.5.
