# Operations runbook

How to tell whether QueueForge is healthy, what each job status means, how to
work the dead-letter queue, and what to do when a dependency fails. Commands
assume the Compose stack; the SQL works against any deployment.

```bash
# A psql shell on the Compose database
docker compose exec postgres psql -U queueforge -d queueforge
```

## Is it healthy?

| Process | Check | Healthy means |
|---|---|---|
| API | `curl -s localhost:8000/health` | `{"status": "ok"}`. `degraded` (HTTP 200): Redis is down, jobs are still accepted. `down` (HTTP 503): Postgres is down, nothing can be accepted. |
| Worker | Compose health check (`docker compose ps`) | Its heartbeat thread touched `/tmp/queueforge.alive` in the last 30 s. |
| Scheduler | Compose health check | It finished a tick in the last 30 s. |

The worker and scheduler checks say the process's loop is turning, not that its
dependencies are up (ADR 0010). A Postgres outage leaves them healthy and visible
in the API's `/health` and in the logs.

Every process logs one JSON object per line with an `event` field. The events
worth alerting on:

| Event | Level | Means |
|---|---|---|
| `job.dead_lettered` | warning | A job ran out of attempts. See [Dead-letter queue](#the-dead-letter-queue). |
| `job.lease_expired` | warning | A running job's worker went silent; the attempt was recorded as `lost` and retried. Occasional: a crashed or redeployed worker. Frequent: workers are stalling, or `LEASE_SECONDS` is too short. |
| `job.lease_lost` | warning | A worker finished a job it no longer owned; its result was discarded. |
| `worker.marked_dead` | warning | A worker stopped heartbeating for `WORKER_DEAD_AFTER_SECONDS`. |
| `db.retry`, `api.database_unavailable` | warning | Postgres unreachable or failing; the process is retrying. |
| `redis.reconnect`, `job.enqueue_deferred` | warning | Redis unreachable; jobs wait in `PENDING` until it is back. |
| `queue.malformed_message` | error | A message in a stream could not be parsed; it was acknowledged and dropped. Something other than QueueForge wrote to the stream. |
| `job.missing` | warning | A message arrived for a job that no longer exists: normally a late copy of a message for a job `queueforge purge` deleted. |

## What each status means

| Status | Meaning | If a job stays here |
|---|---|---|
| `PENDING` | Saved; not yet published to Redis. | Normal for milliseconds. Longer than `PENDING_GRACE_SECONDS` (10 s) means Redis is unreachable or no scheduler is running: the scheduler publishes these. |
| `QUEUED` | Published; waiting for a worker. | A backlog: workers are busy, stopped, or none consume this queue (check `WORKER_QUEUES`). After `QUEUED_TIMEOUT_SECONDS` (10 min) the scheduler publishes it again in case Redis lost the message. |
| `RUNNING` | A worker holds a lease on it. | Normal for the handler's duration. If its worker died, the scheduler recovers it within about one `LEASE_SECONDS` (60 s). |
| `RETRYING` | The last attempt failed (or was lost); waiting for its backoff (`scheduled_at`). | Normal until `scheduled_at`, then the scheduler re-queues it within a tick. Past that: no scheduler is running. |
| `SUCCEEDED` | Done. `result` holds the handler's return value. | Final. |
| `FAILED` | The handler raised `NonRetryableError`, or no handler exists for the job type. Retrying would fail the same way. Not in the dead-letter queue. | Final. Fix the request and submit a new job. |
| `DEAD_LETTERED` | Retryable failures used up `max_attempts`. | Final until handled by an operator. |

`GET /jobs/{id}` shows a job with every attempt: worker, outcome (`succeeded`,
`failed`, `lost`), error and timing.

Status counts, and anything that looks stuck:

```sql
SELECT status, count(*), min(updated_at) AS oldest_change FROM jobs GROUP BY status;

-- Running jobs whose lease has expired: the scheduler should clear these within a tick.
SELECT id, job_type, locked_by, lease_expires_at FROM jobs
 WHERE status = 'RUNNING' AND lease_expires_at < now();

-- Workers and their last heartbeat
SELECT id, status, current_job_id, now() - last_heartbeat_at AS silent_for
  FROM workers WHERE status <> 'dead' ORDER BY last_heartbeat_at;
```

## The dead-letter queue

```bash
curl -s "localhost:8000/dead-letters?limit=20"
curl -s "localhost:8000/dead-letters?job_type=send_email&queue=default"
```

Each entry names the job, its type and queue, how many attempts it had, and
`final_error`: the exception type, message and traceback of the last attempt.
`reason` is `max_attempts_exceeded`. Follow `next_cursor` for more. For the whole
story, read `GET /jobs/{job_id}`: every attempt's error is there, and a mix of
`failed` and `lost` outcomes tells a handler bug from crashing workers.

What to do:

1. Find the cause in `final_error`. Group by type to see whether it is one bug or
   many:
   ```sql
   SELECT job_type, final_error->>'type' AS error, count(*)
     FROM dead_letters WHERE replayed_at IS NULL GROUP BY 1, 2 ORDER BY 3 DESC;
   ```
2. Fix it: deploy a handler fix, or restore the dependency that was failing.
3. Resubmit the jobs that still matter with `POST /jobs`, using the same payload
   and a new `Idempotency-Key` (the old key still names the dead job). Replaying a
   dead-lettered job in place, `POST /jobs/{id}/replay`, is designed (docs/04
   section 4.5) but not built yet.
4. Clear old entries with `queueforge purge --older-than 30d --include-dead-letters`.

## When Redis is down

- **API:** keeps accepting jobs (`202`), saves them as `PENDING`, logs
  `job.enqueue_deferred`. `/health` says `degraded`.
- **Workers:** cannot read; they log `redis.reconnect` and retry with backoff (up
  to 30 s apart). A job already running finishes and its outcome is saved;
  acknowledging its message waits for Redis.
- **Scheduler:** Postgres-only work continues (expiring leases, marking dead
  workers). Publishing waits.

When Redis returns, nothing needs doing: the scheduler publishes every `PENDING`
job, and workers reconnect. If Redis came back **empty** (restarted without its
data volume), jobs that were `QUEUED` have lost their messages. The scheduler
re-publishes them once they have been untouched for `QUEUED_TIMEOUT_SECONDS`
(10 min). Nothing is lost, only delayed. Redis runs with AOF persistence in
Compose, so a plain restart keeps the streams.

## When Postgres is down

- **API:** `POST /jobs` and reads return `503` with `Retry-After: 1` and code
  `database_unavailable`. Clients should retry with the same `Idempotency-Key`,
  which can never create a duplicate. `/health` says `down`.
- **Workers:** cannot claim, so they do not acknowledge; messages stay in Redis.
  A worker holding a finished job retries saving its outcome for up to one
  `LEASE_SECONDS`, then gives up on it (the job is then recovered as lost).
- **Scheduler:** skips its ticks, logging `db.retry`.

When Postgres returns, everything resumes. Jobs that were running may have
outlived their leases during the outage; they are recorded as `lost` attempts and
retried. Each counts toward `max_attempts`.

## A worker crashed, hung or was killed

Nothing needs doing. Its job's lease expires (at most `LEASE_SECONDS`), the
scheduler records a `lost` attempt and schedules a retry on another worker, and
messages it had read but not finished are reclaimed after one lease. Its row is
marked `dead` after `WORKER_DEAD_AFTER_SECONDS`. To recover faster in general,
lower `LEASE_SECONDS` (workers renew every third of it, so each running job costs
one small write per renewal).

## Deploying, scaling, stopping

- **Stopping a worker** (`docker compose stop worker`, or any `SIGTERM`): it
  finishes the job in hand, saves and acknowledges it, deregisters and exits 0.
  The grace period (`stop_grace_period`, 75 s) must exceed your longest job; a
  job cut off by `SIGKILL` is recovered as lost. A second signal exits at once.
- **More workers:** `docker compose up -d --scale worker=8`. Workers share each
  queue's stream; adding one needs no coordination.
- **More schedulers:** safe at any number; two run by default. One is enough for
  throughput; the second is for availability.
- **More API capacity:** one API process uses at most one CPU core (ADR 0008).
  Compose runs two uvicorn processes in the `api` container; set
  `WEB_CONCURRENCY` to change that (about one per core you can give it), or run
  replicas behind a load balancer. Each process has its own `DB_POOL_SIZE`
  connections.
- **Migrations:** `queueforge migrate` (Compose runs it before the API starts).
  `queueforge migrate current` shows the applied revision.

## Retention

Nothing is deleted automatically. Run `queueforge purge` from cron, for example
daily:

```bash
docker compose run --rm migrate queueforge purge --older-than 30d --dry-run
docker compose run --rm migrate queueforge purge --older-than 30d
```

It deletes `SUCCEEDED` and `FAILED` jobs that finished more than the given age ago,
with their attempt history, and `dead` worker rows silent that long. Add
`--include-dead-letters` to delete dead-lettered jobs too. It works in batches of
500, each its own transaction, so it can be stopped at any time and is safe to run
alongside everything else, including another purge. The minimum age is one hour.
An `Idempotency-Key` is remembered for as long as its job exists: after a purge,
reusing it creates a new job.

## Load testing

```bash
docker compose run --rm k6
docker compose run --rm -e RATE=50 -e DURATION=2m k6
```

The test submits `RATE` jobs per second for `DURATION` and follows each one until it
finishes. At the end k6 prints its summary. Read these lines:

- `job_succeeded`: must be 100%. Anything less, and `jobs_not_succeeded` counts
  the jobs that failed or did not finish within `JOB_TIMEOUT`.
- `dropped_iterations`: submissions k6 could not even start, because too many were
  still waiting. Absent or 0 means the stack kept up with `RATE`.
- `submit_duration`: `POST /jobs` latency, as the client saw it.
- `job_latency`: from the job being saved to it finishing, from the job's own
  `created_at` and `finished_at`. Both come from the database clock, so polling
  does not blur it. `end_to_end` is the client's view of the same thing: the
  `POST` sent to `SUCCEEDED` read, so it adds the HTTP round trips and up to one
  `POLL_INTERVAL` (500 ms). It has no threshold.
- If `submit_duration` is high and `job_latency` is low, the API is the limit
  (`WEB_CONCURRENCY`, or CPU). If `job_latency` is high too, look at the workers:
  `docker compose up -d --scale worker=4`.
- The thresholds block at the top marks each check pass or fail; k6 exits
  non-zero if any failed.
