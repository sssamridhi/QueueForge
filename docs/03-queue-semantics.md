# 3. Queue semantics

Redis 7 Streams with consumer groups. Redis is a **delivery mechanism**, not a
store of record. Everything in this document is designed so that any Redis-side
anomaly (duplicate, loss, reorder) is absorbed by the Postgres claim protocol.

## 3.1 Keys and naming

| Key / name | Purpose |
|---|---|
| `qf:stream:{queue}` | Stream of delivery messages for one named queue (`default` unless the client chooses otherwise). |
| `qf:workers` | The consumer group, with the same name on every stream. `XREADGROUP` takes one group name for all the streams it reads, so a per-queue group name would make multi-queue workers impossible (found in M2, see docs/06). Created with `XGROUP CREATE qf:stream:{queue} qf:workers 0 MKSTREAM`; `BUSYGROUP` is caught and ignored, so every process can create it idempotently on startup. |
| consumer name | `workers.id` for workers, `scheduler-{hostname}-{pid}-{hex}` for scheduler replicas. |

The stream is created lazily by the first `XADD` or `XGROUP ... MKSTREAM`. Queue
names are validated by the API (`^[a-z0-9_-]{1,100}$`) so they are safe in keys.

## 3.2 Message format

```
XADD qf:stream:default MAXLEN ~ 1000000 *
     job_id      3f2c...            # uuid
     attempt     2                  # the attempt number this delivery authorises
     enqueued_at 2026-09-27T10:15:00.123Z
```

- **No payload.** The worker reads the job row anyway to perform the claim.
- `attempt` is a **fencing token**: the claim succeeds only if the row's
  `attempts` equals `attempt - 1`. A stale message from an earlier attempt can
  never start work on a job that has since moved on.
- `MAXLEN ~ 1000000` is a safety valve against unbounded growth if consumers stop
  for a long time. Trimming can drop un-acked entries; the scheduler's
  queued-timeout sweep re-publishes any job whose message vanished (see 3.7).

## 3.3 Operations

| Step | Command | Notes |
|---|---|---|
| Publish | `XADD qf:stream:{q} MAXLEN ~ 1000000 * job_id ... attempt ... enqueued_at ...` | Called by API (attempt 1) and scheduler (retries, re-publishes, reclaims). |
| Consume | `XREADGROUP GROUP qf:workers {consumer} COUNT 1 BLOCK 2000 STREAMS qf:stream:{q} >` | `>` = only never-delivered entries. `BLOCK 2000` (`WORKER_BLOCK_MS`) bounds how long shutdown waits for an idle worker and must stay below the Redis socket timeout. Multiple queues: list several `STREAMS` keys in one call. |
| Acknowledge | `XACK qf:stream:{q} qf:workers {id}` | Only after the outcome transaction commits, or immediately after a rejected (duplicate/stale) claim. |
| Reclaim | `XAUTOCLAIM qf:stream:{q} qf:workers {scheduler} {min_idle_ms} {cursor} COUNT 100` | Scheduler only. For each reclaimed entry: `XADD` a fresh copy with the same fields, then `XACK` the old id. Loop until the returned cursor is `0-0`. |
| Consumer hygiene | `XGROUP DELCONSUMER` on graceful shutdown when the consumer has nothing pending; scheduler prunes consumers with `idle > 24h AND pending = 0` via `XINFO CONSUMERS`, skipping any whose name is an `alive` or `draining` worker. | Keeps the group's consumer list from growing forever across restarts. `DELCONSUMER` discards pending entries, hence the pending and liveness checks (docs/06 M4). |

Why reclaim by **re-publish + ack** rather than letting the scheduler process the
message or hand it directly to a worker: the scheduler stays free of job
execution logic, ordinary workers pick the message up through the normal `>`
path, and the CAS claim decides whether there is anything to do. One code path for
delivery, regardless of how the message got there.

## 3.4 The claim protocol

This is the heart of the system. Every delivery, first-time or duplicate, goes
through the same statement:

```sql
UPDATE jobs
   SET status = 'RUNNING', attempts = attempts + 1,
       locked_by = :worker_id, locked_at = now(),
       lease_expires_at = now() + :lease_interval,
       started_at = COALESCE(started_at, now())
 WHERE id = :job_id
   AND status IN ('PENDING', 'QUEUED', 'RETRYING')
   AND attempts = :message_attempt - 1
RETURNING *;
```

| Row state when the message arrives | Rows updated | Worker action | How this state arises |
|---|---|---|---|
| `QUEUED` (or `PENDING` or `RETRYING`), `attempts = a-1` | 1 | Run the job. | Normal first delivery, or redelivery of a message whose first consumer died before claiming. `PENDING` and `RETRYING` mean the publisher's `QUEUED` commit has not landed yet, or never will (it crashed). |
| `QUEUED`, `attempts != a-1` | 0 | `XACK`, log `job.stale_delivery`. | Message from an older attempt arrived after the job was retried and re-enqueued for a newer attempt. |
| `RUNNING` | 0 | `XACK`, log `job.duplicate_delivery`. | Same attempt delivered twice (scheduler re-published while a worker was already on it). |
| `RETRYING`, `attempts != a-1` | 0 | `XACK`, log `job.stale_delivery`. | Old message for a job now waiting out its backoff. |
| `SUCCEEDED` / `FAILED` / `DEAD_LETTERED` | 0 | `XACK`, log `job.stale_delivery`. | Worker committed the outcome but died before `XACK`; the message was later reclaimed. |
| Row missing | 0 | `XACK`, log at ERROR. | Should be impossible because the API commits before `XADD`. Logged loudly so a bug here is visible. |

Why the claim accepts the pre-`QUEUED` statuses: every publisher (the API, each
scheduler sweep) publishes first and commits `QUEUED` afterwards, so a fast
worker can see the message while the row still shows the old status. If the
claim only matched `QUEUED`, Postgres would evaluate the predicate against the
worker's snapshot, find no match, and never wait for the publisher's row lock;
the message would be rejected and acked, and the job left `QUEUED` with no
message until the queued-timeout sweep (R14 in docs/04). Accepting the old
status is safe because the attempt fence still applies, and a message for
attempt `a` only exists once its publisher decided the job was due.

The `UNIQUE (job_id, attempt_number)` constraint on `job_attempts` is the backstop:
if the CAS were ever bypassed, the second worker's attempt insert fails before any
handler code runs.

## 3.5 Leases

A claim grants a **lease** of `lease_seconds` (default 60). While the handler runs,
a side thread extends it every `lease_seconds / 3`:

```sql
UPDATE jobs SET lease_expires_at = now() + :lease_interval
 WHERE id = :job_id AND status = 'RUNNING' AND locked_by = :worker_id AND attempts = :attempt;
```

Zero rows updated tells the worker it has **lost the lease** (the scheduler
expired it and the job may already be running elsewhere). The worker sets
`ctx.lease_lost` so a cooperative handler can stop early; either way its final
outcome write is fenced and will be discarded.

The scheduler's lease sweep runs each tick:

```sql
UPDATE jobs SET ... /* lost-attempt retry decision */
 WHERE status = 'RUNNING' AND lease_expires_at < now()
```

Why leases rather than a single global visibility timeout: a lease is per job and
is renewed by evidence of life, so a 10-minute report job and a 200 ms webhook can
coexist without either a huge timeout that delays recovery or a small one that
produces false losses.

Known limitation: a handler that never releases the GIL (a tight C-level loop with
no I/O) can starve the lease thread. The lease then expires while the job is still
genuinely running, producing a concurrent duplicate execution. Mitigation today is
the handler idempotency contract and a generous default lease; the structural fix
(process-per-job with hard timeouts) is on the later list.

## 3.6 Delivery guarantees, stated plainly

| Property | Guarantee |
|---|---|
| Delivery | At-least-once at the message level. A message may be delivered to more than one consumer over its lifetime. |
| Claim | At-most-once per attempt. Exactly one worker moves a given `(job_id, attempt)` to `RUNNING`. |
| Execution | At-least-once. A lost lease can cause an attempt's side effects to happen while a later attempt also runs. **Handlers must be idempotent on `job_id`.** |
| Ordering | Best-effort FIFO within one stream for *first* deliveries only. Retries and re-publishes enter at the tail. No ordering across queues or attempts. Do not depend on order. |
| Delay | Not provided by Redis. Backoff and scheduling live in `jobs.scheduled_at`, enforced by the scheduler with about 1 s granularity. |
| Durability | Jobs are durable once the API's `INSERT` commits. Redis runs with AOF (`appendonly yes`) in Compose, but its loss only costs latency. |

## 3.7 Redis failure behaviour

| Condition | API | Worker | Scheduler |
|---|---|---|---|
| Redis unreachable | `XADD` fails; job stays `PENDING`; still `202`. `/health` reports `degraded`. | `XREADGROUP` raises; reconnect with capped exponential backoff (0.5 s to 30 s). In-flight job continues; its outcome write goes to Postgres regardless. `XACK` is retried; if it never succeeds the message is reclaimed later and rejected by the CAS. | Sweeps that need `XADD` fail for that tick and are retried next tick. Lease sweep (Postgres-only) keeps working. |
| Redis restarted empty | Nothing to do. | Consumer group recreated on next read (`MKSTREAM`, `BUSYGROUP` ignored). | Queued-timeout sweep re-publishes `QUEUED` jobs whose `updated_at` is older than `queued_timeout` (default 10 min). Pending-sweep handles `PENDING`. `RUNNING` jobs are unaffected (lease path). |
| Stream trimmed by `MAXLEN` while entries were un-acked | Nothing to do. | Never sees them. | `XAUTOCLAIM` reports deleted ids and drops them from the PEL; the queued-timeout sweep re-publishes the affected jobs. |

The `queued_timeout` sweep can produce false positives when a queue is legitimately
backlogged for longer than the timeout. The cost is a duplicate message per
affected job, rejected by the CAS. The timeout is configurable per deployment and
should exceed the expected worst-case queue wait; a metric for queue age lands
with the metrics milestone.

## 3.8 Worker concurrency and multiple queues

- Milestones 2 to 4: one in-flight job per worker process, `COUNT 1`. Scale out
  with more processes (Compose `deploy.replicas`).
- A worker subscribes to one or more queues: `--queues default,emails`. One
  `XREADGROUP` call lists all of them; Redis returns available entries from any.
  There is no priority between queues yet; the priorities milestone introduces
  ordered polling.
- Later: `COUNT n` with a bounded thread pool. The claim protocol is unchanged
  because every claim is already independent.

## 3.9 Startup and shutdown protocol

**Startup (worker):** register in `workers`, ensure consumer groups exist, start
the heartbeat thread, enter the read loop. Each claimed job gets a lease keeper
thread that extends its lease every `lease_seconds / 3`; it is stopped and
joined before the outcome is written (R7).

**Graceful shutdown (worker):** on `SIGTERM`/`SIGINT` set a stop flag. The loop
checks the flag *before* each `XREADGROUP`; a message already read is always
processed (or rejected and acked) before exit, never abandoned (R11). Sequence:

1. finish the in-flight handler, commit the outcome, `XACK`;
2. stop the heartbeat thread;
3. `workers.status = 'draining'`;
4. `XGROUP DELCONSUMER`, only if `XINFO CONSUMERS` shows nothing pending for this
   consumer. Pending is normally 0 by now; it is not if a claim was abandoned
   during a database outage, and then the entry is left for the reclaim sweep;
5. `workers.status = 'dead'` with `stopped_at = now()`;
6. exit 0.

Every step is best effort: one that fails is logged and skipped, and the
scheduler's sweeps clean up after it. A second signal exits immediately with
status 1; the lease path recovers the job. Compose sets the worker's
`stop_grace_period` to 75 s, above the default 60 s lease, so a job that fits in
one lease finishes inside the grace period.

Signal handlers are installed before any other setup, and containers run with an
init process (`init: true`): as PID 1 without a handler, a SIGTERM during
startup would be dropped by the kernel and the stop would wait for SIGKILL.

**Scheduler:** stateless; a stop flag ends the tick loop after the current tick.
