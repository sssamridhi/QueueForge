# 6. Implementation notes

A running log, one section per milestone, written **before** each milestone's
distributed behaviour is implemented (as `CLAUDE.md` requires) and amended with
anything learned while building it. Race and crash numbers refer to
[04-failure-and-retry-semantics.md](04-failure-and-retry-semantics.md).

---

## M0: skeleton

**Finding: `/health` must bound total probe time, not just socket time.**
Measured in Compose: with Redis stopped, `/health` took 7.2 s; with both
dependencies stopped, 10.6 s. When a container is stopped its hostname stops
resolving, and the blocking `getaddrinfo` call ignores socket timeouts. Docker's
own health check times out at 5 s, so the API would have been marked unhealthy
exactly when it should report `degraded` and keep serving. Fix: probes run
concurrently under one deadline (`HEALTH_PROBE_TIMEOUT_SECONDS`, default 2 s).
Measured after the fix: 2.08 s (degraded) and 2.06 s (down).

**Finding: redis-py 6 retries silently.** Its default client retries connection
errors three times with exponential backoff, which hides outages and stretches
every failing call. Disabled; the worker and scheduler get explicit, logged
reconnect loops in M2 and M3.

---

## M1: domain, persistence, REST API

### Race analysis (before implementation)

M1 has no queue and no workers, so the only concurrency is between API requests
(several API replicas, or several threads in one). One race matters.

**R5: concurrent submissions with the same `Idempotency-Key`.**

| Interleaving | Without protection | With this design |
|---|---|---|
| A and B both look up key K, both miss, both insert | Two jobs for one logical request | Impossible: there is no look-up-then-insert. Each request runs one `INSERT ... ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING RETURNING *`. |
| A inserts K and has not committed; B inserts K | B creates a duplicate | Postgres makes B's insert wait on A's uncommitted index entry. If A commits, B's insert does nothing and returns no row; B then reads A's committed row (read committed takes a fresh snapshot per statement) and answers `200` (same fingerprint) or `422` (different fingerprint). If A rolls back, B's insert proceeds and B creates the job. |
| A's row with key K is deleted between B's conflicting insert and B's read | B finds nothing to return | Only possible once purge exists. Handled anyway: the insert-then-read is retried up to three times. |

Design changes made while writing this analysis:

1. `ON CONFLICT DO NOTHING` replaces "insert, catch the unique violation,
   re-read" from the original design. The race outcome is identical, but no
   transaction is aborted, nothing is logged as an error, and the code path is
   one statement plus one read.
2. The request fingerprint covers the request **as submitted**: an omitted
   `max_attempts` fingerprints as `null`, not as the server default. Replaying
   the identical request after an operator changes `DEFAULT_MAX_ATTEMPTS` still
   counts as a replay rather than a key reuse.
3. A new layer, `queueforge.services`, sits between the entrypoints and the
   adapters. Submitting a job needs persistence now and the queue from M2; the
   scheduler (M3) needs the same "publish, then mark QUEUED" step. The import
   contract forbids `api` and `scheduler` from sharing code directly, so that
   logic lives in `services`, which may use `persistence` and `queue`.

**Not a race, but a correctness trap: keyset pagination ties.** Many jobs created
in one transaction share `created_at` (Postgres `now()` is the transaction start
time). The cursor is therefore `(created_at, id)`, compared as a row value, never
`created_at` alone, otherwise a page boundary inside a tie would skip or repeat
rows. A test inserts jobs with identical `created_at` to cover it.

**Not a race, but a correctness trap: JSON `null` vs SQL `NULL`.** SQLAlchemy's
JSON types store Python `None` as the JSON value `null` by default. For
`result` and `last_error` that would make "no result yet" indistinguishable
from "handler returned None" in SQL. Those columns use `none_as_null=True`.

### Tests that pin these down

- 20 threads submit the same key behind a barrier: exactly one row, one
  `created=True`, nineteen replays, all returning the same job id.
- Same key with a different payload: `422 idempotency_key_reused`.
- Pagination over rows with identical `created_at` visits every row once.
- Migration round trip on an empty schema; ORM metadata compared with the
  migrated schema reports no differences.
