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

## M3: Failures, retries, dead-letter queue, scheduler

### Race analysis (before implementation)

M3 adds three writers. The worker's failure path now decides between `FAILED`,
`RETRYING` and `DEAD_LETTERED`. A new scheduler process runs three sweeps per
tick, and several replicas of it may run at once. `GET /dead-letters` is
read-only and introduces no races.

Every sweep has the same shape, one transaction per batch:

```
BEGIN
SELECT id, queue, attempts FROM jobs
 WHERE <due predicate> ORDER BY <age column> LIMIT :batch
   FOR UPDATE SKIP LOCKED
XADD attempt = attempts + 1 for each row     -- stop at the first Redis failure
UPDATE jobs SET status = 'QUEUED'
 WHERE id = ANY(:published) AND status = :swept_status
COMMIT
```

| Sweep | Due predicate (all in SQL, against `now()`) |
|---|---|
| pending | `status = 'PENDING' AND updated_at < now() - :pending_grace` |
| retry | `status = 'RETRYING' AND scheduled_at <= now()` |
| queued-timeout | `status = 'QUEUED' AND updated_at < now() - :queued_timeout` |

**R14 (new): a worker reads a retry message before the sweep commits `QUEUED`.**
The retry sweep publishes attempt n+1 while the row is still `RETRYING` and
commits `QUEUED` only after the whole batch is published. A worker can read the
first message within a millisecond, while 99 more publishes are still to come.
The claim `UPDATE ... WHERE status IN ('PENDING','QUEUED') AND attempts = n`
evaluates its predicate against the row version in its snapshot, which is
`RETRYING`, so the row does not match. The claim does not even wait for the
sweep's row lock, because Postgres only waits on, and re-checks, rows whose
snapshot version already matched. The worker logs a stale delivery and acks.
The sweep then commits `QUEUED` and no message is left: the job sits until the
queued-timeout sweep, 10 minutes by default. Nothing is lost, but a retry is
delayed by up to the full timeout, and in a busy batch this is the likely case,
not the rare one.

The fix mirrors `PENDING`, which is already claimable for the same reason
(crash matrix row 2): a publisher always publishes before committing `QUEUED`,
so the claim must accept the status the row had before that commit.
`RETRYING` becomes claimable, still fenced by `attempts = :msg_attempt - 1`.
It cannot start a retry early: a message for attempt n+1 is only ever
published by the retry sweep, after it found `scheduled_at <= now()`. With the
fix, the claim matches the snapshot version, waits on the sweep's row lock,
and re-checks the committed row (`QUEUED`, attempts still n): the claim
succeeds. Test: a sweep whose publish hands the message to a worker thread and
returns only once that worker's claim is waiting on the lock
(`pg_stat_activity.wait_event_type = 'Lock'`). Before the fix the worker
finishes immediately with a stale delivery; after it, the job runs.

The state machine gains `RETRYING -> RUNNING`. docs/02, 03 and 04 are updated.
`DEAD_LETTERED` replay (a later milestone) publishes before committing
`QUEUED` too and will need the same treatment.

**R4: two scheduler replicas sweep at once.** `SKIP LOCKED` hands each replica a
disjoint batch. If replica A commits rows that replica B's scan had already
seen, B's lock attempt re-checks the predicate against the committed version,
`QUEUED`, which no longer matches. Each due job is therefore published exactly
once per sweep. A duplicate could only come from a crash between `XADD` and
`COMMIT`, and the claim fence rejects it. Test: two schedulers in threads
against 500 due jobs; the stream holds exactly 500 messages and every job is
`QUEUED`.

**R10: queued-timeout false positives.** A queue backlogged for longer than
`queued_timeout` gets every waiting job re-published once. The first copy read
claims the job, and the other is rejected as a duplicate or stale delivery.
The sweep's `QUEUED -> QUEUED` update fires the `updated_at` trigger, so a job
is re-published at most once per timeout, not once per tick. Tests: a job
queued recently is left alone; with the timeout at a few seconds, jobs
stranded by a `FLUSHDB` are all re-published and finished.

**Crash matrix row 1: the API died after the insert (or Redis was down).** The
pending sweep publishes jobs older than `pending_grace`. A slow API still
publishing at that moment produces a second message, which the fence rejects.
The API's own `mark_queued` then waits on the sweep's row lock, finds `QUEUED`,
updates nothing, and re-reads the job (the R1 path). Test: a `PENDING` job
with no message is left alone inside the grace period and published after it.

**Crash matrix row 2, revisited.** A `PENDING` job whose message is already out
gets a second message from the pending sweep. Test: the handler runs once.

**Crash matrix row 7: the scheduler dies mid-tick.** Each batch is its own
transaction, so a crash rolls back only the current batch. Its rows return to
their swept status, still due. Messages already published for them are
claimable, because `PENDING`, `RETRYING` and `QUEUED` all are. The next tick
on any replica re-publishes what is still due, and the fence rejects the
leftovers. A Redis failure mid-batch is not a crash: the sweep commits
`QUEUED` for the rows it did publish and stops for this tick. Tests for both:
a queue that raises `QueueUnavailableError` after k publishes (k rows
`QUEUED`, the rest still due), and one that raises `RuntimeError` (all rows
still due; a second sweep finishes the job; every handler runs once).

**Crash matrix row 8: the scheduler dies after `XADD`, before `QUEUED`.** Before
R14's fix the worker rejected the message and the next tick re-published it.
Now the worker claims straight from `RETRYING`, so no delivery is wasted.
Test: a `RETRYING` job whose attempt n+1 was published without the status
change runs, and a later retry sweep finds nothing due.

**The failure decision is one fenced transaction.** The worker closes the
attempt row, moves the job to `FAILED`, `RETRYING` (`scheduled_at = now() +
delay`) or `DEAD_LETTERED`, and inserts the `dead_letters` row together, all
fenced on `status = 'RUNNING' AND locked_by = me AND attempts = n`. If the
fence matches nothing (the lease was lost, M4), nothing is written: no stray
DLQ row and no backoff applied to someone else's attempt. The jitter is drawn
by the worker, but `scheduled_at` is computed by Postgres (R9). Invariant 7
(a `DEAD_LETTERED` job has exactly one active `dead_letters` row) is tested.

**Sweeps hold row locks across Redis calls.** A worker claiming a row in a
batch being swept waits until the batch commits. That wait is bounded by
batch size times publish latency, plus one socket timeout if Redis hangs,
because the first failed publish ends the batch. Releasing the locks before
publishing would give up R4's exactly-once publish. Batches are 100 rows.

**Failure classification.** `NonRetryableError` (which covers
`UnknownJobTypeError` and oversized or non-JSON results) means `FAILED`. Any
other `Exception` is retryable. `KeyboardInterrupt` and `SystemExit` are not
caught: they propagate to shutdown, and M4's lease sweep turns the attempt
into a lost one.

### Findings during implementation

**R14 is real, and the test proves it.** With the claim reverted to
`PENDING|QUEUED`, `test_a_worker_that_reads_a_retry_before_the_sweep_commits_still_runs_it`
fails exactly as predicted: the worker logs `job.stale_delivery`, acks, and the
job is left `QUEUED` with no message. The crash-row-8 test fails too, leaving
the job in `RETRYING`. With the fix, both pass.

**A database error during a request was a 500.** Found by a concurrent POST
benchmark inside the API container: one request's new pool connection hit the
5-second `connect_timeout`. docs/04 row 11 promises a 503. `OperationalError`,
`InterfaceError` and the pool's checkout timeout now map to `503` with
`Retry-After: 1` and code `database_unavailable`. The driver's message is
logged as `api.database_unavailable` and never returned: it can name hosts, and
SQLAlchemy appends the statement and its parameters. The 503 is safe to retry:
`POST /jobs` either did not insert, or did, and then the same
`Idempotency-Key` replays it.

**Why a connect could take 5 seconds.** From inside the API container a
Postgres connect takes about 100 ms, of which 85 ms is `getaddrinfo("postgres")`
through Docker's embedded DNS, and 32 concurrent connects finish in under
0.7 s. A 5-second stall matches glibc's resolver retry after a dropped UDP
query, which parallel lookups on Linux/Docker are known to suffer. Every
connection opened beyond `DB_POOL_SIZE` (default 5; SQLAlchemy discards
overflow connections on return) pays DNS again. Left for M5 to measure:
whether a larger warm pool for the API removes the stall in practice.

**API throughput is CPU-bound, not lock-bound (input for M5).** On this Docker
Desktop VM the API serves a POST in about 30 ms serially, but only 14 to 21
POST/s at 16 to 32 concurrent clients. During that run the API process sat at
one full core (GIL), Postgres at about 50%, and `pg_stat_activity` showed only
client waits. A 20-connection pool changed nothing. Each POST is two
transactions and an `XADD`, so roughly 50 ms of CPU per request is far more
than the work warrants. M5 profiles it before tuning anything.

**`insert_jobs` test helper.** Sweep tests need rows in states that only a
crash or a later code path produces (`RETRYING` with a past `scheduled_at`,
`PENDING` older than the grace period). The helper inserts them directly. The
`updated_at` trigger fires only on `UPDATE`, so backdating at insert time is
honest.

### Verification

| Race or row | Test |
|---|---|
| R4 | `test_two_schedulers_publish_each_due_job_exactly_once`: 500 due jobs, two replicas in batches of 20. 500 stream entries, 500 distinct ids, all `QUEUED`, and both replicas did work. |
| R14 | `test_a_worker_that_reads_a_retry_before_the_sweep_commits_still_runs_it` (see above) |
| R10 | `test_only_jobs_queued_longer_than_the_timeout_are_republished_once`: only stale jobs, and a second sweep finds nothing. |
| Row 1 | `test_a_pending_job_without_a_message_is_published_after_the_grace_period` |
| Row 2 | `test_a_pending_job_whose_message_is_already_out_runs_once` |
| Row 7 | `test_a_scheduler_crash_mid_batch_rolls_back_and_the_next_tick_finishes`; Redis variant `test_a_redis_outage_mid_batch_keeps_the_published_part` |
| Row 8 | `test_a_retry_published_without_its_status_change_is_claimed` |
| Row 10 | `test_jobs_stranded_by_a_redis_flush_are_recovered` (timeout 1 s) |
| Rows 14, 15 | `test_a_non_retryable_error_is_never_retried_or_dead_lettered`; `test_a_job_that_keeps_failing_is_dead_lettered_after_max_attempts` (5 attempt rows, one `dead_letters` row, invariant 7) |
| Backoff | `test_a_flaky_job_is_retried_with_backoff_until_it_succeeds`: the gaps between attempts, from the database's own timestamps, respect the jitter floor. |
| Lost lease | `test_an_outcome_from_a_worker_that_lost_its_lease_is_discarded` now tries all three failure decisions; none writes, and no `dead_letters` row appears. |
| Done-when | `test_two_schedulers_and_two_workers_carry_flaky_jobs_to_success` in-process. On Compose with two schedulers and two workers, `scripts/retry_demo.py` shows `flaky` succeeding on attempt 3 after gaps of 2.27 s and 2.55 s (policy: 1 to 2 s, then 2 to 4 s, plus up to one 1 s tick), and a retryable `fail` job with `max_attempts=2` dead-lettered and listed by `GET /dead-letters`. CI runs the same script. |

The 1000-job burst still runs every job exactly once with the schedulers
running (507/493 across the two workers).

## M4: Worker liveness, lost-job recovery, graceful shutdown

### Race analysis (before implementation)

M4 adds three background writers that run alongside job execution. In the
worker, a heartbeat thread runs for the process's lifetime and a lease keeper
runs per job. In the scheduler there are four new sweeps: lease expiry,
`XAUTOCLAIM` reclaim, dead workers, and consumer pruning. The worker also gains
a drain sequence. The lease is the only authority on who owns a running job.
Heartbeats only describe workers; they never move jobs.

**The lease keeper.** Started when a claim succeeds, stopped and joined before
the outcome is written. Every `lease_seconds / 3` it runs:

```sql
UPDATE jobs SET lease_expires_at = now() + :lease
 WHERE id = :id AND status = 'RUNNING' AND locked_by = :me AND attempts = :n
```

Zero rows means the lease is gone: it sets `ctx.lease_lost` and stops. A
database error is not a loss. It tries again next interval, and the outcome
write's own fence decides in the end.

**R7: an extension fires after the outcome commit.** The keeper is stopped and
joined before `complete`/`fail` runs, so no extension can follow the outcome.
Even without that, the extension is fenced on `status = 'RUNNING'` and would
match nothing. Joining also prevents a misleading `job.lease_lost` after a
success. Tests: unit, the keeper performs no extension after `stop()`
returns; integration, extending a finished job returns False.

**R8: an extension fires after the lease sweep expired the lease and another
worker claimed n+1.** The fence includes `locked_by` and `attempts`, both now
different, so zero rows: `ctx.lease_lost` is set and the late outcome is
discarded (`job.lease_lost`). Crash matrix row 6 is this race at the scale of
a whole job: two workers run the job concurrently, and only the second records
an outcome. That is the at-least-once boundary, documented, not prevented.
Test: worker A claims; the lease is expired; the lease sweep moves the job to
`RETRYING`; worker B claims attempt 2; A's extension and A's outcome both
return False; B's result stands.

**R15 (new): an extension lands after `lease_expires_at` has passed but before
any sweep ran.** The extension does not require `lease_expires_at > now()`, so
it revives the lease. That is deliberate. Nobody else holds the job, the
worker is demonstrably alive, and refusing would force a pointless retry. If
the sweep locked the row first, the extension waits on the lock, re-checks,
finds `RETRYING` and matches nothing. Either order leaves one owner. Test: an
expired-but-unswept lease is extended successfully, and a later sweep finds
nothing.

**R13: the lease sweep and the worker's outcome write race at the expiry
instant.** The lease sweep locks expired rows (`FOR UPDATE SKIP LOCKED`) and
moves them with a guard of `status = 'RUNNING' AND attempts = :n AND
lease_expires_at < now()`. The worker's outcome write is fenced on `status =
'RUNNING' AND locked_by AND attempts`. Whichever commits first wins, and the
other re-checks and matches nothing. If the worker wins, the job is done and
the sweep skips it. If the sweep wins, the worker discards its result. Test,
deterministic: the sweep holds its batch open while a worker thread's
`complete` waits on the row lock (`pg_stat_activity`); after the sweep
commits, `complete` returns False and exactly one attempt outcome (`lost`)
exists. Plus the reverse order.

**The lease sweep applies the retry policy to a lost attempt.** A `LOST` attempt
counts against `max_attempts` (docs/04 section 4.3). The attempt row gets
`outcome = 'lost'` and error `{"type": "LeaseExpired", ...}`, and the job
moves to `RETRYING` or `DEAD_LETTERED` (never `FAILED`) in the same fenced
transaction. The sweep does not publish: the retry sweep does that once the
backoff ends, which keeps one publishing path for retries.

**Crash matrix row 3: worker dies after `XREADGROUP`, before the claim.** The
message sits in a dead consumer's pending list, and `>` never delivers it
again. The reclaim sweep runs `XAUTOCLAIM` with `min_idle = lease_seconds`,
takes ownership, `XADD`s a fresh copy with the same fields, then `XACK`s the
old id, publishing before acking as everywhere else. A crash between the two
leaves both, and the fence rejects one. Test: read a message as a consumer
that then vanishes, reclaim it, and it runs exactly once.

**Crash matrix row 5: worker dies after the outcome commit, before `XACK`.**
Same reclaim path. The copy is rejected by the fence as a stale delivery and
acked. Test: complete without acking, reclaim, and the handler does not run
again.

**Reclaim of a message whose job is still running.** A long job's message
stays pending, unacked, for the whole run, so it becomes "idle" after
`lease_seconds` even though its worker is fine. The reclaim sweep re-publishes
it, and the copy is rejected as `job.duplicate_delivery`. One extra message
per long job per `lease_seconds` is the cost; nothing runs twice. The
original worker's later `XACK` of the old id is a no-op. Two schedulers
cannot double-reclaim one entry, because `XAUTOCLAIM` resets the idle time
atomically. A scheduler that dies between `XAUTOCLAIM` and `XACK` leaves the
entry in its own consumer's pending list, where it becomes idle again and is
reclaimed by the next sweep.

**Entries trimmed by `MAXLEN` while pending.** `XAUTOCLAIM` returns their ids as
deleted and drops them from the pending list. Their jobs are recovered by the
queued-timeout sweep (M3). They are logged and counted.

**Crash matrix row 4 and row 13: the worker dies mid-handler (crash or
`SIGKILL`).** The lease expires, and the lease sweep records the lost attempt
and applies the retry policy. The retry sweep publishes attempt n+1. The
handler may have produced partial side effects; that is the documented
at-least-once boundary. Test: a real worker subprocess running a long `sleep`
job is killed with `proc.kill()` (works on Windows and POSIX). With a 5 s
lease, the job ends `SUCCEEDED` on another worker with exactly one `lost`
attempt row.

**Crash matrix row 11 during a job.** Extensions fail while Postgres is down, so
the lease may expire. The worker retries its outcome write for one lease
interval; if the lease sweep got there first, the write is fenced off. This
is row 4 again, so no new mechanism.

**Dead-worker sweep (R12).** `UPDATE workers SET status = 'dead', stopped_at =
now(), current_job_id = NULL WHERE status IN ('alive','draining') AND
last_heartbeat_at < now() - :dead_after`. Workers only, never jobs: a worker
falsely declared dead keeps its job until its lease says otherwise. A worker
that finds its own row `dead` on its next heartbeat revives it (`alive`,
`stopped_at = NULL`) and logs `worker.revived`. The heartbeat thread is
stopped before the drain marks the row `dead`, so drains are never revived.
Tests: a stale heartbeat is marked dead; a fresh one is not; a revived worker
goes back to `alive`.

**Consumer pruning (R12).** Per docs/03: `XINFO CONSUMERS`, then `XGROUP
DELCONSUMER` for consumers with `pending = 0` and `idle > 24 h`, and, added
here, whose name is not an `alive` or `draining` worker. `DELCONSUMER`
discards the consumer's pending entries, so the pending check and the delete
must not straddle a new delivery. The liveness condition rules that out: a
consumer only receives entries while its worker is reading, and a reading
worker heartbeats. `DELCONSUMER` returns the number of entries it discarded;
anything above zero is logged at error level. Tests: prunes an idle, empty,
dead consumer; keeps one with pending entries; keeps a live worker's.

**R11 and the drain sequence (crash matrix row 12).** The stop flag is checked
before each read, never after, so a message already read is always processed.
Drain:

1. finish the in-flight handler, record the outcome and ack;
2. stop the heartbeat thread;
3. mark the worker `draining`;
4. `XGROUP DELCONSUMER` only if the consumer's pending count is 0 (otherwise
   leave it for reclaim and log why);
5. mark the worker `dead` with `stopped_at`;
6. exit 0.

A second signal exits immediately with status 1, and the lease path recovers
the job. Compose's `stop_grace_period` (75 s) exceeds the default lease, so a
job that fits in one lease finishes inside the grace period. Tests: in
process, stop during a 1 s handler, then `SUCCEEDED`, row `dead`, consumer
gone; and a message returned by a read that was in flight when stop was set
is still processed (R11). As a subprocess, `SIGTERM` during a 3 s job exits 0
(POSIX only: Windows cannot deliver SIGTERM to a Python process).

**Chaos (the done-when).** `scripts/chaos.py` runs a 2000-job burst while
`docker kill`ing a random worker container every 2 s and starting it again.
Success means every job `SUCCEEDED` and exactly one `succeeded` attempt row
per job. Lost attempts are allowed and counted.

### Findings during implementation

**`start()` could run twice and leak a heartbeat thread.** The integration
fixture starts workers, and `run()` calls `start()` again. Each call started a
heartbeat thread, and only the last was stopped. A leaked thread outlives its
test, finds its row gone after the next test's `TRUNCATE`, and re-registers it
(`on_missing`), polluting that test's `workers` table. `start()` now reuses a
running heartbeat (unit test `test_starting_twice_keeps_one_heartbeat`), and the
fixture shuts its workers down on teardown.

**`block_ms = 0` meant opposite things in the fake and the adapter.** The
in-memory queue treated it as "do not wait"; redis-py sends `BLOCK 0`, which
Redis reads as "wait forever". Settings forbid values below 100 ms, so
production was never exposed, but a test calling `read(..., 0)` on the real
adapter would hang. The adapter now omits `BLOCK` for `block_ms <= 0`, the
protocol documents it, and `test_a_zero_block_read_returns_at_once` pins it.

**No coupling between heartbeat and lease settings.** A validator requiring
`WORKER_HEARTBEAT_SECONDS <= LEASE_SECONDS / 3` was written and then removed.
Extensions run on their own `lease / 3` timer per job; the heartbeat only feeds
the dead-worker sweep, whose threshold must cover two missed heartbeats
(`WORKER_DEAD_AFTER_SECONDS >= 2 * WORKER_HEARTBEAT_SECONDS`, validated). The
removed rule would also have rejected the short chaos lease for no reason.

**Order inside a tick.** Lease expiry runs first, so a job lost this tick moves to
`RETRYING` and the retry sweep in the same tick publishes it once its backoff
ends. A database outage at that first step skips the tick (every later step but
reclaim needs the database, and reclaim can wait a second). Reclaim, the
dead-worker sweep and pruning run after the sweeps, each failing on its own.
Pruning runs on the first tick and then every 60 ticks: it scans every consumer
of every stream and has a 24 h threshold, so once a second is pointless.

**A long job costs one duplicate message per lease.** As analysed: its message
stays pending and unacked while it runs, so the reclaim sweep republishes it
after `lease_seconds`. Measured in `test_reclaiming_a_long_running_job_is_a_harmless_duplicate`:
the copy is rejected as `job.duplicate_delivery` and acked, the handler runs
once, and the original worker's later `XACK` of the reclaimed id is a no-op.
Acking the original at claim time would avoid this but reopen crash row 5, so
the duplicate stays.

**Windows cannot test `SIGTERM` in a child Python process.** `send_signal(SIGTERM)`
on Windows is `TerminateProcess`, so the two drain tests run only on POSIX (CI)
and skip locally with a reason. `kill()` behaves the same everywhere, so the
crash-recovery test runs on both. CI also stops the Compose workers with
`docker compose stop` after the chaos run and requires every one to exit 0.

**The first chaos script measured its own slowness.** It looked up containers
with `docker compose ps`, then killed, slept and restarted in series. On Docker
Desktop each of those calls takes 1.4 to 1.8 s, so "every 2 s" became one kill
per 12.8 s (run 1 below). The script now looks the containers up once, restarts
each victim from its own timer thread, and keeps a fixed cadence (one kill per
2.2 s in run 2). Run 2 exposed a second artifact: a restarted container counted
as up while still booting, and under CPU load (the test suite was running at
the same time) boot took longer than the gap between kills, so containers were
often killed again before registering. A process killed mid-boot holds nothing,
so those kills test nothing and only starve the run: 350 kills produced 49 lost
attempts. Victims must now have been up for `--min-uptime` (5 s).

**Killing the API and schedulers too, and a two-minute freeze that was Docker.**
`--services worker,scheduler,api` extends the chaos to the other processes
(crash rows 1, 2, 7, 8). The first such run failed: one submission gave up
after two minutes of retries. Every process had gone quiet at once: no
attempts finished, two freshly registered workers never sent a heartbeat, the
API logged nothing, and Postgres saw no disconnects, although the script kept
firing kills. Then everything came back within seconds, and every job that
existed finished exactly once. A dead client's open transaction holding row
locks was ruled out directly: a probe container took a transaction-scoped
advisory lock and was `docker kill`ed, and Postgres logged the reset and
released the lock within 2 s. The script's restarts had queued up behind a
stalled Docker Desktop (each `docker kill`, `start` and `exec` goes through it)
while its kills kept landing, until every container was down. That tests
"everything dies" rather than the done-when's "any single process", so victims
are now limited to `--max-down` (1) containers down at a time, and a tick is
skipped while a restart is pending. Submissions retry with the same
`Idempotency-Key` for up to 120 s.

**A SIGTERM during startup was ignored (found by CI).** The first CI run passed
the chaos step, then one of four workers ignored `docker compose stop` for the
full 75 s grace period and was SIGKILLed (exit 137). Chaos had just restarted
it. In a container the worker is PID 1, and the kernel drops a signal to PID 1
that has no handler for it. The handler was installed only after creating the
engine and Redis client, so a SIGTERM during imports or setup simply vanished.
That was reproduced locally by stopping freshly started workers (137 after the
timeout). Two fixes: Compose runs `api`, `worker` and `scheduler` with
`init: true`, so tini is PID 1 and forwards signals; and both entrypoints
install their handlers before any slow setup. A worker stopped mid-import now
exits 143 at once (it holds nothing yet), and one stopped after that exits 0;
three trials stopped in about 2.5 s each. CI's drain step now waits for each
worker's `worker.started` before stopping it, so that it tests the drain it
names. Any other deployment needs the same: an init process, or a runtime
that does not run the worker as PID 1.

**The lease keeper is cheap.** Starting, stopping and joining it costs 0.3 ms per
job (2000 iterations against the fake store), against a median of 30 ms from
claim to outcome for an `echo` job on the Compose stack. M4 adds no measurable
throughput cost; the stack still finishes a 600-job burst at about 15 jobs/s
end to end, limited by submission at 21 jobs/s (the API CPU cost recorded for
M5 in M3).

### Verification

| Race or row | Test |
|---|---|
| R7 | Unit `test_no_extension_runs_after_the_keeper_is_stopped`; integration `test_extending_a_finished_job_is_refused`. |
| R8, row 6 | Unit `test_a_refused_extension_sets_lease_lost_and_ends_the_keeper` and `test_the_handler_sees_lease_lost_and_its_result_is_discarded` (the handler observes `ctx.lease_lost`; the outcome is fenced off; the message is still acked). Integration `test_a_late_worker_can_neither_extend_nor_record_after_a_takeover`: A's extension and outcome both return False after B claims attempt 2; B's result stands; attempt rows `lost`, `succeeded`. |
| R15 | `test_an_expired_but_unswept_lease_is_revived_by_its_owner`: the extension succeeds, the sweep then finds nothing, and the owner completes. |
| R13 | `test_when_the_sweep_locks_first_the_late_outcome_is_discarded`: the worker's `complete` is observed waiting on the sweep's row lock in `pg_stat_activity`, returns False after the sweep commits, and exactly one attempt row (`lost`) exists. Reverse order: `test_when_the_worker_commits_first_the_sweep_finds_nothing`, with `SKIP LOCKED` passing over the row the worker holds. |
| Lease sweep | `test_the_lease_sweep_records_a_lost_attempt_and_schedules_a_retry` (`LeaseExpired` error on the job and the attempt, locks cleared, `current_job_id` cleared); `test_a_lost_last_attempt_is_dead_lettered` (a `dead_letters` row, never `FAILED`); `test_a_live_lease_is_left_alone`. Unit: retry policy, raced leases skipped, batching. |
| Row 3 | `test_a_message_read_by_a_vanished_consumer_runs_exactly_once`. |
| Row 5 | `test_a_completed_but_unacked_message_does_not_run_again`: the copy is a stale delivery; the handler does not run. |
| Long jobs | `test_reclaiming_a_long_running_job_is_a_harmless_duplicate`. |
| Trimmed entries | `test_reclaim_reports_entries_trimmed_while_pending` (adapter level), plus paging and consumer tests for the new adapter methods. |
| R12 | `test_silent_workers_are_marked_dead_and_a_live_one_revives_itself`; `test_the_dead_worker_sweep_never_touches_jobs`; `test_only_empty_idle_consumers_of_gone_workers_are_pruned` (keeps a live worker's and one with pending entries). Unit: revive, missing row re-registers, heartbeat outage. |
| R11 | Unit `test_a_message_read_as_stop_arrives_is_still_processed`. |
| Row 12 | In process `test_stop_during_a_job_finishes_it_then_drains` (`SUCCEEDED`, row `dead`, consumer gone). Unit: drain order, a consumer with pending entries kept, each step surviving outages, an unexpected error still marking the row dead. Subprocess, POSIX only: `test_sigterm_finishes_the_job_drains_and_exits_zero` (3 s job) and `test_a_second_sigterm_exits_at_once_with_status_one`. CI: `docker compose stop worker` after the chaos run, every worker exit code 0. |
| Rows 4, 13 | `test_a_killed_worker_s_job_is_recovered_by_another`: a real `queueforge-worker` process with a 5 s lease is killed mid-`sleep`; the job ends `SUCCEEDED` on attempt 2 in another worker with attempt rows `lost`, `succeeded` (about 13 s). |
| Tick order | Unit: lease expiry before the sweeps and dead workers after; an outage at lease expiry skips the tick; a Redis outage defers only reclaim and pruning; pruning on the first tick and every N. |
| Done-when | `scripts/chaos.py` on Compose, `LEASE_SECONDS=10`, 2000 `sleep(0.05)` jobs, `max_attempts=10`. Run 1 (2 workers, first script): 51 kills in 655 s, 2000/2000 `SUCCEEDED`, each with exactly one `succeeded` attempt, 7 lost attempts recovered. Run 2 (4 workers, fixed cadence): 350 kills, one per 2.2 s, 2000/2000 exactly once, 49 lost attempts recovered. Run 3 (`--services worker,scheduler,api`: 4 workers, 2 schedulers and the API, at most one down at a time): 43 kills (27 worker, 8 scheduler, 8 API), one per 5.0 s, limited by Docker Desktop restarting a container in about 5 s; 2000/2000 exactly once in 214 s, 9 lost attempts recovered. An earlier identical run: 38 kills, 2000/2000 exactly once, 14 lost attempts. Redis is not killed: with AOF `everysec` a kill can drop up to a second of stream entries, whose jobs come back only through the 10-minute queued-timeout sweep. That path is covered by M3's `test_jobs_stranded_by_a_redis_flush_are_recovered` (row 10) and the row 9 outage tests. CI runs run 3's configuration with 500 jobs, then stops the workers and requires exit code 0 from each. After all the runs, each of the ~200 consumers left behind by killed workers and schedulers had 0 pending entries: everything a killed process held was reclaimed. The prune sweep removes them once idle for 24 h. Locally, `docker compose stop worker` during a 3 s job finished it (`SUCCEEDED`, attempt 1), and both workers logged `worker.draining` then `worker.stopped`, removed their consumers and exited 0. |

---

## M5: Hardening, load testing, documentation, release

### Race analysis (before implementation)

Most of M5 is packaging, load testing and documentation. Two pieces touch
shared state: `queueforge purge`, which deletes rows other processes may still
be looking at, and the liveness file behind the worker and scheduler health
checks. Purge is the first code that makes a job row disappear, so it gets
the full treatment. The new races are R16 to R20 in docs/04 section 4.7 and
crash-matrix row 16.

**What purge deletes.** In batches, each batch its own transaction:

```sql
DELETE FROM jobs
 WHERE id IN (SELECT id FROM jobs
               WHERE status = ANY(:terminal) AND finished_at < now() - :age
               ORDER BY finished_at
               LIMIT :batch
               FOR UPDATE SKIP LOCKED)
   AND status = ANY(:terminal)
RETURNING status
```

`:terminal` is `SUCCEEDED` and `FAILED`, plus `DEAD_LETTERED` only with
`--include-dead-letters`. A dead-lettered job is the operator's to-do list and is
never purged by default. `job_attempts` and `dead_letters` rows go with their
job (`ON DELETE CASCADE`). Dead `workers` rows are purged by the same command,
`WHERE status = 'dead' AND last_heartbeat_at < now() - :age`. The age is
compared in SQL with `now()`, like every other deadline (R9). A new partial
index on `finished_at` (migration 0002) keeps each batch from scanning the
whole table.

`--older-than` is required and must be at least one hour. Every timer in the
system is far shorter (lease 60 s, pending grace 10 s, queued timeout 10 min,
backoff cap 5 min). So a job older than the floor has normally had its last
message acked long ago and its last client retry given up.

**R16: a message arrives for a purged job.** A message can outlive its job
even with the floor in place:

- a copy re-published by the queued-timeout sweep while the original sat in a
  backlog (R10);
- a reclaimed pending entry;
- a stream backlog older than the retention period.

The claim's CAS `UPDATE` matches no row. `claim` already reports that as
`current_status = None`, and the worker already acks it, but it logs
`job.missing` at error level with a comment calling it impossible. With purge it
is possible and harmless: demote it to a warning and say why. Nothing else is
written: the claim inserts the attempt row only after its `UPDATE` matched, so
no foreign-key violation is possible. Test: purge a finished job, deliver its
old message to a worker; the message is acked, `job.missing` is logged, and no
row is re-created.

**R17: a client retries with an `Idempotency-Key` whose job was purged.** The
key is free again, so the retry creates a second job, which then runs. Not
preventable without keeping keys forever (a tombstone table was considered and
rejected: it is a second retention problem). Documented instead: an
idempotency key is remembered for as long as its job is retained, which is at
least an hour. Test: after a purge the same key and body return `202` with a
new job id.

**R18: purge deletes the winner between an idempotent insert's conflict and its
re-read.** M1 anticipated this (docs/06 M1, first table): `insert_job` retries
the insert-then-read up to three times, and the retried insert succeeds because
the key is free. Purge makes it reachable for the first time, so it gets a
deterministic test: the first re-read is intercepted, the job is purged and
committed from another connection, and the submit returns `created=True` with a
new id. The wider window is also tested: the purge's `DELETE` is uncommitted
while the insert runs. The insert waits on the conflicting transaction
(speculative insertion), then succeeds once the delete commits.

**R19: purge races a write to the same row.** Today no write takes a job out of
a terminal status. Every writer that can still touch a terminal row is fenced on
a non-terminal status, so it matches nothing whether or not the row exists:

- the claim (`PENDING`/`QUEUED`/`RETRYING`);
- the outcome write, the lease extension and the lease sweep (`RUNNING`);
- the pending, retry and queued sweeps (their own statuses).

Writes that insert child rows (attempts, dead letters) happen only after such an
`UPDATE` matched, in the same transaction. The one future writer is DLQ replay
(docs/04 section 4.5), which will move `DEAD_LETTERED` back to `QUEUED`. For it,
and for any lock holder, the batch select uses `FOR UPDATE SKIP LOCKED`, so a
row someone else holds is left for the next run. The outer `DELETE`
re-evaluates `status = ANY(:terminal)` after taking the lock. Under `READ
COMMITTED` a row whose status changed in between is not deleted. Test: hold a
terminal row in another transaction and move it to `QUEUED`. Purge skips it
while the lock is held and leaves it alone after the commit.

**R20: two purges run at once** (two cron hosts, or an operator next to a cron
job). `SKIP LOCKED` hands disjoint batches to each; neither waits for the other.
The deleted counts add up to the number of eligible rows. Test: two threads
purge the same 300 old jobs in batches of 25; they report 300 together and
nothing eligible is left.

**Purging a dead worker row that is not really dead.** A worker the dead-worker
sweep gave up on, perhaps after a long VM pause, may still be running. Its next
heartbeat finds no row, gets `"missing"` and re-registers (M4). The floor means
it had been silent for at least an hour first. Jobs refer to workers only
through `locked_by` text, not a foreign key, so deleting a worker row never
cascades or blocks on jobs. Test: purge an old dead row, then heartbeat as that
worker; it re-registers.

**Crash matrix row 16: purge dies mid-run.** Every batch commits on its own, so
a killed purge leaves some old rows behind, and the next run continues. No row
is ever half-deleted: the cascade is part of the same statement. Batches also
keep lock time and WAL bursts bounded. A single `DELETE` of millions of rows
would hold row locks on all of them for the whole statement.

### Non-distributed design decisions

**CLI layering.** `queueforge worker|scheduler|migrate|purge` needs one module
that imports the worker and scheduler entry points. `queueforge.cli` becomes a
new top layer in the import-linter layers contract. It imports `worker`,
`scheduler`, `persistence.migrate` and `services`, and nothing imports it. A
forbidden contract stops it importing `api`, because the API is served by
uvicorn from its import string. The CLAUDE.md layering line changes in the same
commit. The old `queueforge-worker` style scripts stay as aliases.

**Health checks for processes without a port.** Workers and schedulers serve no
HTTP, so they prove liveness by touching a file (`LIVENESS_FILE`, unset by
default, set in the image). The worker's heartbeat thread touches it after every
beat, whether or not the database answered. The scheduler touches it after every
tick, whatever the tick found. `python -m queueforge.healthcheck FILE MAX_AGE`
fails when the file is older than `MAX_AGE`. It imports nothing else, so it costs
a bare interpreter start rather than the whole application.

The check answers "is the process's loop still turning", not "can it reach its
dependencies". When Postgres goes away, every worker would otherwise turn
unhealthy at once, and an orchestrator that restarts unhealthy containers would
churn them all while the database is the problem. Dependency reachability is
already visible: the API's `/health` reports it, and the dead-worker sweep tracks
heartbeats.

The age check compares the file's mtime with the same container's clock, so the
R9 rule (never compare an application clock with a stored timestamp) does not
apply: one kernel clock writes and reads it.

### Findings during implementation

**The purge batch was not a batch.** The statement in the race analysis above,
`DELETE ... WHERE id IN (SELECT ... LIMIT n FOR UPDATE SKIP LOCKED)`, deleted
every eligible row in one go. `test_concurrent_purges_take_disjoint_batches`
caught it: one of two purges took all 300 rows in its first "batch of 25".
`EXPLAIN ANALYZE` showed why. The planner turned `IN` into a nested-loop semi-join
and ran the subquery once per outer row (`loops=300`), so `LIMIT` bounded each
re-run, not the batch. One transaction held all 300 row locks, which is exactly
what batching is there to prevent. Purge now locks its batch in a CTE that
Postgres evaluates once:

```sql
WITH batch AS MATERIALIZED (SELECT id FROM jobs WHERE ... ORDER BY finished_at
                             LIMIT :batch FOR UPDATE SKIP LOCKED)
DELETE FROM jobs WHERE id IN (SELECT id FROM batch) AND status = ANY(:terminal)
RETURNING status
```

On 40,000 eligible rows the plan scans `jobs_finished_idx`, locks 25 rows and
deletes 25 by primary key. `test_one_batch_deletes_at_most_its_limit` pins the
behaviour, and the dead-worker purge uses the same CTE. The scheduler's sweeps were
never exposed: their `FOR UPDATE SKIP LOCKED LIMIT` is a top-level `SELECT`, and
they act on the ids it returns.

**Thirteen log calls spelled their event name as a literal.** This broke the
CLAUDE.md rule; the strings were in the worker, the scheduler and the Redis
adapter (`queue.malformed_message`, `worker.hard_exit` and others). They are
constants in `queueforge/events.py` now. `test_no_log_call_spells_its_event_name_as_a_literal`
walks every module's syntax tree and fails on a log call whose first argument is
a string literal, so the rule stays enforced.

**Every status poll and submit cost more CPU than it should have.** The first k6
run, at 20 jobs/s polling every 100 ms, failed. Every job succeeded, but:

- the p95 submit took 17 s;
- 231 iterations were dropped;
- the one API process was CPU-bound (ADR 0008).

From the container's cgroup counters, a `POST /jobs` cost about 28 ms of CPU and a
`GET /jobs/{id}` about 14 ms, and each job cost one POST plus several GETs. A
profile of the request path found three causes:

- The repository built each statement per call. `.values(**row)` coerced every
  value, the statement's cache key was derived again, and `RETURNING JobRow` went
  through the ORM's DML machinery.
- SQLAlchemy 2.0 cannot cache its PostgreSQL `insert()` construct: it has no
  cache key. The idempotent `INSERT ... ON CONFLICT` was therefore compiled on
  every keyed submit, about 1.2 ms each time.
- FastAPI ran each trivial `def` dependency, a read of `app.state`, as a
  thread-pool handoff.

The fixes:

- **Pre-built statements.** The submit and poll statements (insert, keyed insert,
  mark queued, job by id or key, attempts of a job) are now built once as Core
  statements with bound parameters. The keyed insert is SQL text with typed binds
  and typed result columns. The SQL sent is the same, and `mark_queued` still
  names its expected statuses in its `WHERE` clause, so no race changes.
- **Async accessors.** The accessor dependencies are `async def`. `get_session`
  stays `def`, because closing a session can do I/O.
- **Lighter k6 polling.** The test polls every 500 ms. It measures `job_latency`
  from the job's `created_at` and `finished_at`, both written by the database, so
  a slower poll loses no precision.
- **Two API processes.** Compose runs two uvicorn processes (`WEB_CONCURRENCY`,
  ADR 0008).

An A/B in one process, alternating the two repository versions for 6 rounds of
200 calls on the same machine, measured the change:

| Call | HEAD | Working tree | Saved |
|---|---|---|---|
| Submit (insert, publish, mark queued) | 14.6 ms CPU | 10.1 ms | 31% |
| Poll (job and its attempts) | 5.7 ms | 4.7 ms | 17% |

**uvicorn's supervisor killed busy API processes.** With more than one
process, uvicorn pings each child and kills one that does not answer within 5 s
(its default). On a saturated host it killed two children:

- one still importing the app, 5.6 s after it was spawned;
- one under load, whose in-flight requests failed (`RemoteDisconnected` in the
  client).

The image now passes `--timeout-worker-healthcheck 30`. A killed API process
loses no work: a submit either committed its `PENDING` row, which the scheduler
publishes, or did not, and a client retry with the same `Idempotency-Key` is
safe. But the client sees a reset, so the kill should be reserved for a process
that is really stuck.

**This machine could not produce trustworthy load numbers.** Through M5 the
development VM (4 CPUs, 3.7 GB) was shared with unrelated CPU-heavy containers,
using between 1.6 and 3.7 of its CPUs, and Docker Desktop once stopped answering
until memory was freed. A k6 run with the neighbour at 3.7 CPUs failed with a
*fastest* submit of 183 ms. CPU time per request (the A/B above) is far less
sensitive to that than latency is. Latency and throughput come from CI instead,
which runs the README's command unchanged, `docker compose run --rm k6`, on a
clean runner on every push.

### Verification

| Race, row or claim | Test |
|---|---|
| R16 | `test_a_late_message_for_a_purged_job_is_acked_and_recreates_nothing`: the worker logs `job.missing` and acks the message (nothing pending), and no job or attempt row reappears. Unit: the worker loop logs it as a warning. |
| R17 | `test_an_idempotency_key_is_free_again_once_its_job_is_purged`: the same key and body return `202` with a new id. |
| R18 | Narrow window: `test_a_purge_between_the_key_conflict_and_the_re_read_creates_a_new_job` (the first re-read is intercepted while another connection purges and commits). Wide window: `test_a_submit_waits_for_an_uncommitted_purge_then_creates_a_new_job` (the insert is seen waiting on a lock until the delete commits). |
| R19 | `test_purge_skips_a_row_someone_holds_and_rechecks_its_status` (a held row moved to `QUEUED` is skipped, then left alone after commit); `test_a_row_held_only_by_a_lock_is_purged_by_the_next_run`. |
| R20 | `test_concurrent_purges_take_disjoint_batches` (two threads, 300 rows, batches of 25: the counts add to 300 and nothing eligible is left); `test_one_batch_deletes_at_most_its_limit` (the regression above). |
| Row 16 | `test_a_purge_stopped_between_batches_leaves_only_whole_jobs`: stopped after two batches of 10, the 5 jobs left still have their 5 attempt rows, and the next run deletes them. |
| Purge scope | `test_old_succeeded_and_failed_jobs_go_with_their_history`, `test_dead_lettered_jobs_are_purged_only_when_asked`, `test_a_dry_run_counts_and_deletes_nothing`, `test_purge_works_through_every_batch_oldest_first`, `test_purge_refuses_statuses_that_are_not_terminal`. Unit: the one-hour floor is enforced by the service, not only by the CLI. |
| Dead worker rows | `test_old_dead_workers_are_purged_and_a_still_running_one_registers_again`. |
| CLI | `test_queueforge_purge_end_to_end` runs `queueforge purge --dry-run`, then the purge, through `cli.main` against the test database and checks the printed summaries. Unit: usage, `--version`, unknown commands, argument errors before any database access, ages. CI: `queueforge purge --older-than 1h --dry-run` runs in the image. |
| Health checks | Unit: the heartbeat thread touches the file after every beat, including during an outage; the worker touches it at start; the scheduler after every tick, including when the database is down; `python -m queueforge.healthcheck` exits 0, 1 or 2. Compose: every worker and scheduler reports healthy through it. |
| Event names | `test_no_log_call_spells_its_event_name_as_a_literal`, `test_event_names_are_unique_and_namespaced`. |
| Settings documented | `test_every_setting_is_documented`: every `Settings` field appears in `.env.example` and in docs/configuration.md. |
| Image | Multi-stage, 319 MB, runs as uid 10001 with code it cannot write; `queueforge migrate current` reports `0002 (head)` on the Compose database. |
| Load | CI step "k6 load test, exactly as the README runs it", first run on commit `c4bb4d8` (a standard GitHub-hosted `ubuntu-latest` runner, the whole stack in Compose): 20 jobs/s for 60 s, 1201 of 1201 `SUCCEEDED`, 0 dropped, 0 failed requests. `submit_duration` median 6.0 ms, p95 157 ms, p99 371 ms. `job_latency` median 7.7 ms, p95 194 ms, p99 406 ms. `end_to_end` p95 648 ms, mostly the 500 ms poll interval. 2401 requests (one poll per job on average), never more than 18 virtual users busy. Thresholds: 500 ms and 2 s. |
