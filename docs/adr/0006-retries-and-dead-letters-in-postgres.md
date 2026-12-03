# ADR 0006: Retries and dead letters live in Postgres, driven by a scheduler

Status: accepted (M3)

## Context

A failed attempt must be retried after a backoff, and a job that keeps failing
must stop somewhere an operator can find it. Redis offers delayed delivery
(sorted sets moved by a script) and a second stream could hold dead letters.

## Decision

- A retryable failure sets `RETRYING` with `scheduled_at = now() + backoff`
  (exponential, equal jitter, capped). A separate scheduler process sweeps due
  jobs with `FOR UPDATE SKIP LOCKED`, publishes them, and marks them `QUEUED`.
- `NonRetryableError` means `FAILED` at once: the submitter's problem, like a 4xx.
- Exhausted retries mean `DEAD_LETTERED` plus a `dead_letters` row: the platform's
  problem, like a 5xx. A lost attempt (expired lease) counts toward
  `max_attempts`.

## Consequences

- One store to inspect and one place where time is reasoned about. Any number of
  scheduler replicas is safe (R4).
- The sweep query is the scaling limit; a Redis sorted set is the path if it ever
  gets hot.

Source: [docs/04](../04-failure-and-retry-semantics.md) sections 4.3 to 4.5, [docs/01](../01-architecture.md) section 1.5.
