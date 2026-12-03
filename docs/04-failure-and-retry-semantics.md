# 4. Failure and retry semantics

## 4.1 Error taxonomy

| Outcome of an attempt | How it is produced | Effect |
|---|---|---|
| Success | Handler returns (value becomes `result`, must be JSON-serialisable and at most 64 KiB). | `SUCCEEDED` |
| Non-retryable failure | Handler raises `NonRetryableError`; or `job_type` has no registered handler (`UnknownJobTypeError`); or the handler's declared payload schema rejects the payload. | `FAILED` (terminal, not dead-lettered) |
| Retryable failure | Handler raises `RetryableError`, **or any other `Exception`**. | Retry policy (section 4.3) |
| Lost attempt | Lease expired without an outcome (worker crashed, was `SIGKILL`ed, lost its DB connection for too long, or starved its lease thread). Detected by the scheduler. | Retry policy with error `{"type": "LeaseExpired"}` and `job_attempts.outcome='lost'` |
| Interrupted | `KeyboardInterrupt` / `SystemExit` inside the handler (forced shutdown). | Not treated as a job failure. Propagates to the shutdown path; the attempt becomes lost and the lease path recovers it. |

The conservative default is **unknown exception means retryable**. Infrastructure
hiccups (timeouts, connection resets, 503s from downstream) are the common case,
and a job that fails deterministically will simply exhaust its attempts and land
in the DLQ where a human sees it. A handler author opts *out* of retries by
raising `NonRetryableError` when they know the input itself is bad.

## 4.2 Handler contract

```python
from queueforge.worker import job_handler, JobContext
from queueforge.domain.errors import NonRetryableError, RetryableError

@job_handler("send_email")
def send_email(payload: dict, ctx: JobContext) -> dict | None:
    # ctx.job_id, ctx.attempt, ctx.max_attempts, ctx.lease_lost (threading.Event),
    # ctx.log (structlog logger already bound with job_id/attempt/worker_id)
    if "to" not in payload:
        raise NonRetryableError("missing recipient")   # -> FAILED, no retry
    ...
    return {"provider_id": "abc"}                       # -> stored in jobs.result
```

Obligations on handler authors, documented in the README and enforced by nothing
but review:

1. **Idempotent on `job_id`.** The same attempt can run twice if a lease is lost.
   Use `ctx.job_id` as the idempotency key for downstream calls where possible.
2. **Bounded.** Long handlers should check `ctx.lease_lost.is_set()` at safe points
   and stop, because their result will be discarded anyway.
3. **Serialisable result or `None`.**

## 4.3 Retry policy

- `max_attempts` default 5, overridable per job at submit time within `[1, 50]`.
  `attempts` counts *started* attempts, including lost ones, so a job that keeps
  losing its lease cannot loop forever.
- Backoff: exponential with **equal jitter**.

  ```
  raw(n)   = min(cap, base * 2 ** (n - 1))        # n = attempts so far (1 after the first failure)
  delay(n) = uniform(raw(n) / 2, raw(n))
  ```

  Defaults `base = 2 s`, `cap = 300 s`:

  | failed attempts | raw | scheduled delay |
  |---|---|---|
  | 1 | 2 s | 1 to 2 s |
  | 2 | 4 s | 2 to 4 s |
  | 3 | 8 s | 4 to 8 s |
  | 4 | 16 s | 8 to 16 s |
  | 5 | 32 s | 16 to 32 s |
  | 8 | 256 s | 128 to 256 s |
  | 9 or more | 300 s (cap) | 150 to 300 s |

  Equal jitter rather than full jitter because the floor (`raw/2`) prevents an
  immediate hammer-retry, while the spread still breaks up thundering herds when
  a downstream dependency comes back and hundreds of jobs are due at once.

- The delay is realised as `status='RETRYING', scheduled_at = now() + delay`. The
  scheduler tick is 1 s, so effective delay is `delay + [0, 1 s)`.
- With 5 attempts and the defaults, a persistently failing job is dead-lettered
  roughly 15 to 30 s after submission. Handlers that talk to slow-recovering
  systems should raise `max_attempts` at submit time.

## 4.4 Decision after an attempt ends

Executed by the worker (or by the scheduler for lost attempts) in **one
transaction**, fenced on `status='RUNNING' AND locked_by=:w AND attempts=:n`
(scheduler: `status='RUNNING' AND lease_expires_at < now()`):

```
close job_attempts row (outcome, error, finished_at)

if succeeded:                        status = SUCCEEDED, result, finished_at
elif non_retryable:                  status = FAILED, last_error, finished_at
elif attempts >= max_attempts:       status = DEAD_LETTERED, last_error, finished_at
                                     INSERT dead_letters (reason='max_attempts_exceeded')
else:                                status = RETRYING, last_error,
                                     scheduled_at = now() + backoff(attempts)

clear locked_by / locked_at / lease_expires_at
COMMIT
XACK   (worker path only)
```

This lives in `domain.retry.decide_after_failure()` as a pure function returning a
`RetryDecision`, so every branch is unit-tested without a database.

## 4.5 Dead-letter queue

- **Definition:** `jobs.status='DEAD_LETTERED'` plus a `dead_letters` row with
  `replayed_at IS NULL`. Jobs land here only via exhausted *retryable* failures.
  `FAILED` jobs do not; retrying them is by definition pointless.
- **Inspection:** `GET /dead-letters` (M3) lists active DLQ entries with reason,
  attempt count, and final error. `GET /jobs/{id}` shows the full attempt history.
- **Replay (later milestone):** `POST /jobs/{id}/replay` sets
  `dead_letters.replayed_at`, adds a fresh budget
  (`max_attempts = attempts + original_max_attempts`), publishes attempt
  `attempts + 1`, and moves the job to `QUEUED`. Attempt numbers keep increasing so
  `job_attempts` history stays intact and unique.
- **Retention:** none automatic. `queueforge purge --include-dead-letters` deletes
  dead-lettered jobs, with their `dead_letters` rows, older than its cutoff (M5,
  docs/02 section 2.5). Without the flag they are kept.

## 4.6 Crash matrix

Every crash point in the pipeline, what it leaves behind, who repairs it, and
whether the handler may run more than once.

| # | Crash / fault | State left behind | Recovered by | Duplicate execution? |
|---|---|---|---|---|
| 1 | API dies after `INSERT` commit, before `XADD` | `PENDING`, no message | Scheduler pending-sweep after `pending_grace` (10 s): `XADD`, mark `QUEUED` | No |
| 2 | API dies after `XADD`, before `UPDATE -> QUEUED` | `PENDING` + message | Worker claim accepts `PENDING`. Pending-sweep may also `XADD` a duplicate; CAS rejects it. | No |
| 3 | Worker dies after `XREADGROUP`, before claim | `QUEUED`; message in dead consumer's PEL | Scheduler `XAUTOCLAIM` (idle >= lease), re-publish, another worker claims | No |
| 4 | Worker dies after claim, during handler | `RUNNING`, lease ticking | Lease expires; scheduler records `outcome='lost'`; retry policy moves to `RETRYING` or `DEAD_LETTERED` | **Yes.** Partial side effects of the dead attempt may exist. |
| 5 | Worker dies after outcome commit, before `XACK` | Terminal or `RETRYING`; message idle in PEL | `XAUTOCLAIM`, re-publish, CAS rejects, `XACK` | No |
| 6 | Worker alive but lease expired (slow job, starved lease thread) | Second worker claims attempt `n+1` while first still runs `n` | First worker's outcome write is fenced (0 rows); it logs `job.lease_lost` and discards its result | **Yes.** Concurrent execution. This is the at-least-once boundary. |
| 7 | Scheduler dies mid-tick | Some due jobs enqueued, some not | Each job is its own transaction; next tick (any replica) continues | No |
| 8 | Scheduler dies after `XADD`, before marking `QUEUED` | `RETRYING`/`PENDING` row + message | Worker claims from `RETRYING`/`PENDING` (attempt fence holds); next tick finds nothing due | No |
| 9 | Redis unreachable | API: `202`, jobs `PENDING`. Workers: reconnect loop. Scheduler: Postgres-only sweeps continue | Pending-sweep drains the backlog when Redis returns | No |
| 10 | Redis restarted with data loss | `QUEUED` rows with no message; PEL gone | Queued-timeout sweep (10 min) re-publishes | No |
| 11 | Postgres unreachable | API `503`. Worker: cannot claim, so it does **not** ack, sleeps with backoff, retries; message stays in PEL. Worker holding a finished job retries the outcome write for up to one lease interval | Postgres returns | Possible for a job whose outcome write ultimately failed (becomes case 4) |
| 12 | `SIGTERM` during a job | Worker drains: finishes, commits, acks; stops heartbeating; marks itself `draining`; deletes its consumer if nothing is pending for it; marks itself `dead`; exits 0. A second signal exits at once with status 1 (then as 4) | Nothing needed | No |
| 13 | `SIGKILL` during a job (grace period exceeded) | Same as 4 | Lease | Yes |
| 14 | Handler raises `NonRetryableError` | `FAILED` | Client fixes input and resubmits | No |
| 15 | Handler fails `max_attempts` times | `DEAD_LETTERED` | Operator inspects, replays | Not applicable |
| 16 | `queueforge purge` dies mid-run | Some batches deleted (each with its attempts and dead letters), the rest untouched | Run it again | No |

## 4.7 Race conditions and their mitigations

Each of these is called out again in the milestone where it is implemented, with
a test that reproduces it.

| # | Race | Consequence if unhandled | Mitigation |
|---|---|---|---|
| R1 | API's `UPDATE -> QUEUED` lands *after* a worker has already claimed, finished and written `SUCCEEDED` | Lost update: `SUCCEEDED` overwritten with `QUEUED`, job runs again | Every status write is conditional: `WHERE status = 'PENDING'`. Zero rows is fine. |
| R2 | Same message delivered to two workers (reclaim or re-publish while the original consumer is fine) | Two workers run the same attempt | CAS claim: only one `UPDATE` matches `status IN (PENDING,QUEUED,RETRYING) AND attempts = a-1`. Backstop: `UNIQUE (job_id, attempt_number)`. |
| R3 | Stale message from attempt `n` arrives after attempt `n+1` was enqueued | Old attempt restarts a job that has moved on | Fencing token: `attempts = a-1` fails because `attempts` is already `n`. |
| R4 | Two scheduler replicas pick up the same due job | Double `XADD`, or both mark it | `SELECT ... FOR UPDATE SKIP LOCKED` in batches of 100; the second replica skips locked rows. Even if a duplicate `XADD` slipped through, CAS rejects the second delivery. |
| R5 | Two `POST /jobs` with the same `Idempotency-Key` arrive concurrently | Two jobs created | Partial unique index with `INSERT ... ON CONFLICT DO NOTHING RETURNING`: the second insert waits on the first, returns no row, and re-reads the winner. Same fingerprint `200`, different `422`. |
| R6 | Two processes call `XGROUP CREATE` at once | Second raises `BUSYGROUP` | Catch and ignore. |
| R7 | Lease-extension thread fires after the outcome commit | Lease "extended" on a finished job | Extension is fenced on `status='RUNNING' AND locked_by=me AND attempts=n`: 0 rows. The lease keeper is also stopped and joined before the outcome is written, so in practice it never fires late (M4). |
| R8 | Lease-extension fires after the scheduler expired the lease and another worker claimed `n+1` | Original worker "revives" its lease on someone else's attempt | Same fence: `attempts` is now `n+1` and `locked_by` differs, so 0 rows; the worker sets `ctx.lease_lost`. |
| R9 | Host clock skew between API, workers, scheduler | Leases expire early/late, retries fire early/late | All deadlines are set and compared with Postgres `now()`. Application clocks are never compared to stored timestamps. |
| R10 | Queue legitimately backlogged longer than `queued_timeout` | Scheduler re-publishes jobs that are simply waiting | Only cost is duplicate messages rejected by CAS. Tunable; queue-age metric later. |
| R11 | Stop signal arrives while `XREADGROUP` is blocked and then returns a message | Message abandoned in PEL until reclaimed | Loop checks the stop flag before reading, never after. A message that was read is always claimed-and-run or rejected-and-acked before exit. |
| R12 | Worker restarts with the same hostname and PID | Confuses its own old `workers` row and Redis consumer PEL with the new instance | Worker id includes 8 random hex chars; old row is marked dead by the heartbeat sweep, old consumer is pruned. |
| R13 | Scheduler lease sweep and worker outcome write race on the same job at the exact expiry instant | Both try to close the attempt | Both are fenced on `status='RUNNING'`; exactly one `UPDATE` matches. Whichever wins is correct: if the worker wins, the job is done; if the scheduler wins, the worker discards its result. |
| R14 | A worker reads a message the scheduler published but whose `QUEUED` commit has not landed (the retry sweep publishes a whole batch before committing) | The claim's predicate fails against the worker's snapshot (`RETRYING`) without waiting for the row lock; the message is acked as stale and the job sits `QUEUED` with no message until the queued-timeout sweep | The claim accepts `RETRYING` (as it accepts `PENDING`), still fenced by attempt number; it then waits on the sweep's lock and claims the committed `QUEUED` row. Found during M3 analysis (docs/06). |
| R15 | A lease extension lands after `lease_expires_at` has passed but before any lease sweep ran | The extension revives a lease that had technically expired | Deliberate: the extension does not require `lease_expires_at > now()`. Nobody else holds the job and its worker is demonstrably alive, so a retry would be pointless. If the sweep locked the row first, the extension waits, re-checks, finds `RETRYING` and matches nothing. Either order leaves one owner. Found during M4 analysis (docs/06). |
| R16 | A message arrives for a job that `queueforge purge` deleted (a backlog older than retention, a re-published copy, a reclaimed pending entry) | Worker errors on a missing row | The claim matches no row and reports `current_status = None`; the worker logs `job.missing` (warning) and acks. The claim inserts its attempt row only after its `UPDATE` matched, so nothing is re-created. Retention is at least one hour, far beyond every timer. Found during M5 analysis (docs/06). |
| R17 | A client retries with an `Idempotency-Key` whose job was purged | A second job is created and runs | Accepted and documented: a key is remembered for as long as its job is retained (at least one hour, section 4.8). |
| R18 | Purge deletes the key's winner between an idempotent insert's conflict and its re-read | The submit finds nothing to return | `insert_job` retries the insert-then-read up to three times; the retried insert succeeds because the key is free. If the delete is still uncommitted, the insert waits for it, then succeeds. |
| R19 | Purge races a write to the same row (today none leaves a terminal status; DLQ replay will) | A replayed job deleted, or a child row inserted for a deleted job | Every other writer is fenced on a non-terminal status and inserts child rows only after its `UPDATE` matched. Purge selects batches `FOR UPDATE SKIP LOCKED` and its `DELETE` re-checks `status = ANY(terminal)` under the lock. |
| R20 | Two purges run at once | Double work, or one waits on the other | `SKIP LOCKED` hands them disjoint batches; the counts add up. |

## 4.8 Idempotent submission

- Header: `Idempotency-Key: <string of at most 255 chars>`. Optional. Scope is
  global in v1 (there is no authentication yet); it becomes per-client when auth
  arrives.
- Fingerprint: `sha256(canonical_json({job_type, queue, payload, max_attempts}))`.
- Same key, same fingerprint: `200 OK`, existing job body, header
  `Idempotent-Replayed: true`.
- Same key, different fingerprint: `422 Unprocessable Entity`, error code
  `idempotency_key_reused`.
- No key: a new job every time.
- Retention: a key is remembered for as long as its job exists. `queueforge purge`
  deletes terminal jobs older than its `--older-than` (at least one hour), after
  which the key creates a new job (R17).
- New job: `202 Accepted`.

## 4.9 Observability contract

Structured JSON logs (structlog) with `event`, `job_id`, `job_type`, `attempt`,
`worker_id`, `queue` bound wherever known. Event names are an enum so tests can
assert on them:

```
job.submitted      job.enqueued        job.claimed         job.succeeded
job.failed         job.retry_scheduled job.dead_lettered   job.lease_lost
job.lease_expired  job.duplicate_delivery  job.stale_delivery
worker.started     worker.heartbeat    worker.draining     worker.stopped
scheduler.tick     scheduler.reclaimed redis.reconnect     db.retry
```

`GET /health` returns `{"status": "ok" | "degraded" | "down", "postgres": ..., "redis": ...}`
with HTTP 200 for `ok`/`degraded` and 503 for `down`, so a load balancer keeps
routing to an API that can still accept jobs while Redis is out.

The two probes run concurrently under one deadline, `HEALTH_PROBE_TIMEOUT_SECONDS`
(default 2 s). A probe still running at the deadline counts as failed. Socket
timeouts alone do not bound the probe: when a dependency's hostname stops
resolving (a stopped container, a DNS outage) the blocking name lookup ignores
them, and sequential probes measured 7 s (degraded) and 10.5 s (down) in Compose.
That would trip the Compose health check, whose own timeout is 5 s.
