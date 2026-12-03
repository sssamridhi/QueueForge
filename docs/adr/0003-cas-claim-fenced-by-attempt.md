# ADR 0003: Exactly-once claim by compare-and-set, fenced by attempt number

Status: accepted (M2)

## Context

Messages can arrive twice (reclaim, re-publish), late (an old attempt's message
after a retry was scheduled) or early (before the publisher's status commit). Two
workers must never own the same attempt.

## Decision

A worker claims with one conditional `UPDATE`:
`status IN (PENDING, QUEUED, RETRYING) AND attempts = n - 1`, setting `RUNNING`,
`attempts = n`, the owner and a lease. The attempt number is a fencing token.
Every later write by that worker (lease extension, outcome) is fenced on
`status = 'RUNNING' AND locked_by = me AND attempts = n`. `UNIQUE (job_id,
attempt_number)` on attempt rows is the backstop. Every status `UPDATE` anywhere
names the status it expects.

## Consequences

- At most one worker owns an attempt (R2, R3, R14). A stale owner's writes match
  nothing (R7, R8, R13) and its result is discarded.
- Execution is still at-least-once: a worker that loses its lease may finish
  running the handler after another worker started. Handlers must be idempotent
  on `job_id`.

Source: [docs/03](../03-queue-semantics.md) section 3.4, [docs/04](../04-failure-and-retry-semantics.md) section 4.7.
