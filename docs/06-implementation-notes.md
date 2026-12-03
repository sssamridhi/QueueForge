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
JSON types store Python `None` as the JSON value `null` by default, so the
nullable JSONB columns would hold two different kinds of "nothing". Those
columns use `none_as_null=True` (rationale corrected in the M2 notes).

### Tests that pin these down

- 20 threads submit the same key behind a barrier: exactly one row, one
  `created=True`, nineteen replays, all returning the same job id.
- Same key with a different payload: `422 idempotency_key_reused`.
- Pagination over rows with identical `created_at` visits every row once.
- Migration round trip on an empty schema; ORM metadata compared with the
  migrated schema reports no differences.

---

## M2: Redis Streams queue and worker (happy path)

### Race analysis (before implementation)

M2 introduces the first distributed behaviour: the API publishes to Redis, and
any number of workers read, claim in Postgres, run, record the outcome and
acknowledge. No scheduler exists yet, so nothing re-publishes or reclaims.

**R1: the API's `PENDING -> QUEUED` lands after a worker already took the job.**
The API commits the insert, publishes, then marks `QUEUED`. A fast worker can
read the message, claim (`RUNNING`) and even finish (`SUCCEEDED`) in between.
An unconditional `UPDATE ... SET status = 'QUEUED'` would resurrect a finished
job. Mitigation: `WHERE id = :id AND status = 'PENDING'`; zero rows is normal
and the API then re-reads the job to return its real status. Test: mark a
`RUNNING` and a `SUCCEEDED` job as queued; both stay as they were.

**R2: the same `(job_id, attempt)` is delivered twice.** In M2 this only happens
when something publishes twice (a test, an operator, or the M3 pending sweep
racing the API). Both copies may even be read by two workers at the same
moment. Mitigation: the claim is one compare-and-set `UPDATE ... WHERE status IN
('PENDING','QUEUED') AND attempts = :attempt - 1`. If two workers run it at once,
Postgres row locking serialises them and the second re-evaluates the `WHERE`
against the committed row (read committed's re-check), finds `RUNNING`, and
updates nothing. Backstop: `UNIQUE (job_id, attempt_number)` on `job_attempts`,
inserted in the same transaction as the claim. Tests: publish one message twice
and drain with one worker; and with two workers in parallel threads against a
slow handler. The handler must run exactly once either way.

**R3: a stale message for an earlier attempt.** No retries exist in M2, but the
fence must already hold: a message saying `attempt=1` for a job whose
`attempts` is already 1 is rejected even if the status looks claimable. Test:
a `QUEUED` job with `attempts = 1` and an `attempt=1` message is acked and
skipped, and the handler does not run.

**R6: several processes create the consumer group at once.** Every worker
calls `XGROUP CREATE ... MKSTREAM` at startup; all but one get `BUSYGROUP`,
which is caught. Test: ten threads create the same groups concurrently.

**Design flaw found: one consumer group name for all streams.** docs/03 named
the group `qf:cg:{queue}`, one name per queue. `XREADGROUP` accepts a single
`GROUP` name for every stream it reads, so a worker subscribed to two queues
could not read them in one call. The group is now `qf:workers` on every stream;
streams stay per queue. docs/03 section 3.1 is updated.

**New failure mode: the consumer group vanishes while workers run.** A Redis
restart without persistence, or a `FLUSHDB`, deletes streams and groups;
`XREADGROUP` then fails with `NOGROUP`. The adapter recreates the groups and
retries the read once. Test: flush Redis between two reads; the worker carries
on and processes a job published afterwards.

**New failure mode: claim fails because Postgres is unreachable.** The worker
has already read the message, so it sits in this consumer's pending list, and
`XREADGROUP ... >` will never hand it out again. Moving on would strand it
until M4's reclaim sweep. The worker therefore retries the claim for the same
message with capped backoff, and only a stop request abandons it (unacked, so
M4 can reclaim it). The outcome write is retried for up to one lease interval
(crash matrix row 11). A failed `XACK` is retried briefly and then left: a
redelivered copy is rejected by the claim fence.

**Blocking read versus socket timeout.** `XREADGROUP BLOCK n` holds the socket
silent for up to `n` ms; if the client's socket timeout is shorter, every idle
poll ends in a spurious timeout error. `WORKER_BLOCK_MS` (default 2000, also
the bound on how long shutdown waits for an idle worker) must be below
`REDIS_SOCKET_TIMEOUT_SECONDS`; settings validation enforces it.

### Known gaps until later milestones

| Crash matrix row | What happens in M2 | Closed by |
|---|---|---|
| 1: API dies after insert, before publish (or Redis is down at submit) | Job stays `PENDING`. The API still answers `202`. | M3 pending sweep |
| 3: worker dies after read, before claim | Message stranded in its pending list | M4 `XAUTOCLAIM` sweep |
| 4: worker dies mid-handler | Job stays `RUNNING` | M4 lease sweep |
| 5: worker dies after commit, before ack | Message stranded; harmless | M4 reclaim, then rejected by the fence |

Every failure is recorded as `FAILED` in M2, whatever its type. Retry semantics
arrive in M3.

**Correction to the M1 notes on `none_as_null`.** The point is not to tell "no
result yet" from "handler returned None" (the status does that). With the
default, the table would hold two kinds of nothing: SQL `NULL` from rows never
written and JSON `null` from an explicit `None`, and `WHERE result IS NULL`
would silently miss the second.

### Findings during implementation

**Worker registration must be idempotent.** `Worker.start` retries registration
while Postgres is unreachable. If a commit succeeds but its acknowledgement is
lost (connection drops after `COMMIT` reaches the server), the retry inserts a
row that already exists and the worker crashes on `workers_pkey`. Found by a
test that registered the same worker twice. `register_worker` is now an upsert
that also revives a row marked `dead` (test:
`test_registration_is_idempotent_and_revives_the_row`).

**A poison message's ack can fail too.** The adapter acks malformed messages so
they never sit in the pending list; if Redis drops at that moment, the error is
swallowed. The entry stays pending, which is harmless because `>` never hands
it out again; M4's reclaim sweep sees and acks it.

**Captured logs carry no context variables.** `structlog.testing.capture_logs`
replaces the processor chain, so `job_id` and friends bound with
`bind_contextvars` do not appear in captured events. Tests assert on event
names and explicit fields only.

### Verification

| Race or row | Test |
|---|---|
| R1 | `test_a_job_finished_before_the_api_marks_it_queued_is_not_regressed`: a queue whose `publish` runs the worker before returning, so the claim and the outcome land before `mark_queued`. The job stays `SUCCEEDED` and the API returns it as such. |
| R2, sequential | `test_a_redelivered_message_after_success_is_rejected` |
| R2, overlapping | `test_a_duplicate_of_a_running_attempt_is_rejected` |
| R2, concurrent | `test_concurrent_workers_run_each_job_exactly_once`: 40 jobs, each published twice, 4 workers in threads. 40 attempt rows, 40 handler runs. |
| R3 | `test_a_message_from_an_earlier_attempt_cannot_claim_a_later_one` |
| R6 | `test_concurrent_group_creation_is_harmless` (8 threads, 2 queues) |
| R13 fence | `test_an_outcome_from_a_worker_that_lost_its_lease_is_discarded` |
| Row 2 | `test_a_pending_job_with_a_message_is_claimed` |
| `NOGROUP` | adapter: `test_groups_are_recreated_after_redis_loses_them`; worker: `test_the_worker_recovers_when_redis_loses_its_groups` |
| Outages | worker unit tests with fakes: claim retry, stop abandons unacked, outcome retry and abandonment after one lease interval (fake clock), ack retry, read backoff |

End to end, `scripts/burst.py` against `docker compose up` with two worker
replicas: 1000 jobs over HTTP, 100 idempotent replays. Twice, every job
`SUCCEEDED` on attempt 1 with exactly one attempt row, and the work split
502/498 and 506/494 across the replicas. CI runs the same script with 300 jobs.

Throughput from that run is not a measurement: an unrelated container was
using about 530% CPU on the 4-CPU Docker VM, and the API sat at 0.3% CPU
waiting for its turn. Load numbers are M5's
job (k6), on an otherwise idle machine.
