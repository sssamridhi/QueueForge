# ADR 0004: Publish before marking QUEUED; acknowledge after the outcome commits

Status: accepted (M2)

## Context

Publishing to Redis and writing Postgres cannot be one transaction. A crash
between the two must leave a state the system detects and repairs cheaply.

## Decision

- The API commits the `PENDING` row, then `XADD`s, then marks the row `QUEUED`.
  A crash after the publish leaves a message for a `PENDING` job, which the claim
  accepts. The reverse order would leave a `QUEUED` job with no message, found
  only by a 10-minute timeout.
- A worker `XACK`s only after its outcome transaction commits, or right after a
  claim was rejected. A crash before the ack leaves a message that is reclaimed
  and then rejected by the claim.

## Consequences

- Every crash point leaves either a harmless duplicate message or a row a sweep
  finds (crash matrix rows 1 to 5, 7, 8).
- The claim must accept `PENDING` and `RETRYING` as well as `QUEUED` (R14).

Source: [docs/01](../01-architecture.md) section 1.1 principles 4 and 6, [docs/04](../04-failure-and-retry-semantics.md) section 4.6.
