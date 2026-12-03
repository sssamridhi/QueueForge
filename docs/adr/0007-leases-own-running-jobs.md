# ADR 0007: Leases, not heartbeats, decide who owns a running job

Status: accepted (M4)

## Context

A worker can die mid-job, or stall (VM pause, GIL-bound handler) and come back.
Some jobs take 200 ms, some ten minutes. Recovery has to be quick without
declaring slow jobs lost.

## Decision

A claim sets `lease_expires_at`. While the handler runs, a lease keeper thread
extends it every third of `LEASE_SECONDS`, fenced like every other write. The
scheduler's lease sweep records an expired attempt as `lost` and applies the retry
policy. Worker heartbeats and the dead-worker sweep only describe workers; they
never move jobs. The lease keeper is stopped and joined before the outcome is
written. A refused extension sets `ctx.lease_lost` so the handler can stop.

## Consequences

- Long and short jobs coexist with one setting (R7, R8, R13, R15).
- A worker whose lease lapsed may still finish its handler: concurrent execution
  is possible, which is the at-least-once boundary (crash matrix row 6).
- A handler that holds the GIL for longer than a lease can starve the keeper.
  The fix, a process per job with hard timeouts, is later milestone L7.

Source: [docs/03](../03-queue-semantics.md) section 3.5, [docs/06](../06-implementation-notes.md) M4.
