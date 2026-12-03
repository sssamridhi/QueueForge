# ADR 0005: Every deadline is compared in SQL with now()

Status: accepted (M1)

## Context

Leases, retry backoff, heartbeats, grace periods and retention are all deadlines.
API, workers and schedulers run on different hosts whose clocks drift.

## Decision

Deadlines are set and compared in SQL with Postgres `now()`
(`lease_expires_at = now() + :lease`, `WHERE scheduled_at <= now()`). No process
compares its own clock with a stored timestamp. Application clocks only measure
durations within one process.

## Consequences

- Host clock skew cannot expire a lease early or fire a retry late (R9).
- Tests move time by backdating rows in SQL, not by faking a clock.
- The one local comparison, the health check's file age, reads and writes the
  same container's clock (ADR 0010).

Source: [docs/01](../01-architecture.md) section 1.1 principle 7.
