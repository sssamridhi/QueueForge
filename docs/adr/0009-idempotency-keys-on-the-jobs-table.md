# ADR 0009: Idempotency keys on the jobs table, remembered while the job is retained

Status: accepted (M1); retention added in M5

## Context

Clients retry `POST /jobs` after timeouts and 503s. A retry must not create a
second job, and two concurrent requests with the same key must produce one job.

## Decision

`jobs.idempotency_key` with a partial unique index, and `INSERT ... ON CONFLICT
DO NOTHING RETURNING`. A conflict re-reads the winner: the same request
fingerprint (SHA-256 of the canonical body) returns it with `200`, a different
one is `422 idempotency_key_reused`. There is no separate key table and no key
TTL: a key is remembered for as long as its job exists. `queueforge purge`
(at least one hour of retention) is what frees it.

## Consequences

- Concurrent duplicates are serialised by the index (R5), with no extra round trip
  for the common case.
- After a purge the same key creates a new job (R17). If keys ever need their own
  expiry or per-client scope, they move to an `idempotency_keys` table.

Source: [docs/04](../04-failure-and-retry-semantics.md) section 4.8, [docs/02](../02-database-model.md) section 2.2.
