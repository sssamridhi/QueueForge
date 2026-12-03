# 1. Architecture

QueueForge is a distributed background-job platform. Clients submit jobs over a
REST API, worker processes execute them asynchronously, and the platform tracks
every job's lifecycle: status, retries with backoff, dead-lettering, idempotent
submission, worker liveness, and structured operational logs.

## 1.1 Design principles

1. **PostgreSQL is the source of truth.** Every fact about a job (status, attempt
   count, result, error, current owner) lives in Postgres. Redis carries only
   *delivery signals* ("job X, attempt N is ready to run"). If Redis loses data
   the system degrades to higher latency, never to lost or duplicated jobs.
2. **At-least-once delivery, exactly-once claim.** The queue may deliver a message
   more than once. A compare-and-set (CAS) `UPDATE` in Postgres guarantees at most
   one worker owns a given attempt. Handler *side effects* remain at-least-once, so
   handlers must be idempotent with respect to `job_id`.
3. **Every background loop is idempotent and safe to run N times.** The scheduler
   uses `SELECT ... FOR UPDATE SKIP LOCKED`, so two replicas never double-enqueue.
4. **Never acknowledge before committing.** A worker `XACK`s a Redis message only
   after the job outcome is committed to Postgres.
5. **Every status write is conditional.** Each `UPDATE jobs SET status = ...`
   carries the expected current status (and, where relevant, owner and attempt) in
   its `WHERE` clause. This is what makes lost updates impossible.
6. **Publish, then commit status.** When enqueuing, `XADD` first and then mark the
   row `QUEUED`. A crash in between leaves a cheap duplicate message (deduplicated
   by the CAS claim). The opposite order would leave a `QUEUED` row with no
   message, which is slow to detect.
7. **Time is compared in the database.** All deadline comparisons
   (`scheduled_at`, `lease_expires_at`, heartbeats) use Postgres `now()`. No
   component ever compares its own wall clock to a stored timestamp, so host clock
   skew cannot cause premature or missed expiry.
8. **Strict layering.** `domain` has no I/O and no framework imports. `api`,
   `worker`, `scheduler`, `services`, `queue`, and `persistence` depend on
   `domain`. Only the `queueforge` command (`cli`) imports `worker` and
   `scheduler`; nothing imports `api` or `cli`.

## 1.2 Component diagram

```
              POST /jobs, GET /jobs/{id}, GET /jobs, GET /health
   Client ---------------------------------------------------------> API (FastAPI, stateless, N replicas)
                                                                      |
                                          1. INSERT job (PENDING)     |   2. XADD job_id, attempt=1
                                          3. UPDATE PENDING->QUEUED   |
                                                                      v
        +------------------------------+              +------------------------------+
        |  PostgreSQL (source of truth)|              |  Redis Streams (delivery)    |
        |  jobs, job_attempts,         |              |  qf:stream:{queue}           |
        |  workers, dead_letters       |              |  consumer group qf:workers  |
        +--------------+---------------+              +--------------+---------------+
                       |  CAS claim / outcome / heartbeat            |  XREADGROUP / XACK
                       v                                             v
        +--------------------------------------------------------------------------+
        |  Worker pool (N processes)                                               |
        |  read -> CAS claim (QUEUED->RUNNING) -> run handler -> commit -> XACK    |
        |  side threads: worker heartbeat, per-job lease extension                 |
        +--------------------------------------------------------------------------+
                       ^                                             ^
                       |  sweeps (SKIP LOCKED)                       |  XADD / XAUTOCLAIM / XACK
        +--------------+---------------------------------------------+---------------+
        |  Scheduler (stateless sweeper, safe with N replicas)                       |
        |  * PENDING older than grace       -> XADD, mark QUEUED                     |
        |  * RETRYING with scheduled_at due -> XADD, mark QUEUED                     |
        |  * RUNNING with lease expired     -> record lost attempt -> retry policy   |
        |  * QUEUED far too long            -> XADD again (Redis data loss guard)    |
        |  * idle PEL entries               -> XAUTOCLAIM, re-XADD, XACK old         |
        |  * stale worker heartbeats        -> mark worker dead (rows only)          |
        |  * empty consumers of gone workers idle > 24 h -> XGROUP DELCONSUMER       |
        +----------------------------------------------------------------------------+

   Failure path:  RUNNING --error--> RETRYING --backoff--> QUEUED --> RUNNING --...--> DEAD_LETTERED
```

## 1.3 Components

### API service (`queueforge.api`)
Stateless FastAPI application.
- Validates requests (Pydantic), applies idempotency keys.
- Persists the job as `PENDING`, publishes a delivery message, marks it `QUEUED`.
- Serves `GET /jobs/{id}`, `GET /jobs` (filtered, keyset-paginated), `GET /health`
  (checks Postgres and Redis reachability, reports degraded vs down).
- If Redis is unreachable at submit time the API still returns `202`; the job stays
  `PENDING` and the scheduler enqueues it when Redis returns. Postgres, not Redis,
  is the durability boundary.

### PostgreSQL (`queueforge.persistence`)
SQLAlchemy 2.0 (sync, psycopg 3), Alembic migrations, repository functions behind a
unit-of-work session. Schema in [02-database-model.md](02-database-model.md).

### Redis Streams (`queueforge.queue`)
One stream per queue name, one consumer group per stream. Messages carry only
`job_id`, `attempt`, and `enqueued_at`, never the payload. The Pending Entries List
(PEL) tracks in-flight deliveries so that a crashed consumer's messages can be
reclaimed. Semantics in [03-queue-semantics.md](03-queue-semantics.md).

The queue is accessed through a small `Queue` protocol (`publish`, `read`, `ack`,
`reclaim`) so tests can use an in-memory fake and a future Kafka/RabbitMQ adapter
slots in without touching worker or API code.

### Worker (`queueforge.worker`)
Long-running process. Main loop:

1. `XREADGROUP GROUP qf:workers <worker id> COUNT 1 BLOCK 2000 STREAMS qf:stream:{queue} >`
2. CAS claim in Postgres (`PENDING|QUEUED -> RUNNING`, fenced by attempt number).
   Zero rows updated means duplicate or stale delivery: `XACK` and continue.
3. Insert `job_attempts` row, start the lease-extension thread.
4. Look up the handler by `job_type` in the registry and run it.
5. In one transaction, fenced by `status='RUNNING' AND locked_by=me AND attempts=n`:
   write `SUCCEEDED`, `RETRYING`, `DEAD_LETTERED`, or `FAILED` and close the
   attempt row. Commit.
6. `XACK`.

Side threads: a worker heartbeat (`workers.last_heartbeat_at` every 5 s) and a lease
extender (`jobs.lease_expires_at` every `lease/3` while a handler runs). On
`SIGTERM`/`SIGINT` the worker stops reading, finishes the in-flight job, commits,
acks, marks itself `draining`, deletes its consumer if nothing is pending for it,
marks itself `dead`, and exits 0 (docs/03 section 3.9).

One in-flight job per worker process in the first milestones (`COUNT 1`);
horizontal scale is more processes. A thread pool with `COUNT n` is a later,
isolated change.

### Scheduler (`queueforge.scheduler`)
Stateless sweeper, the only component that reasons about time. Runs one tick per
second; every step is its own small transaction using `FOR UPDATE SKIP LOCKED`, so
running two or three replicas is safe and gives availability. Ships as a separate
Compose service so worker restarts and scheduler restarts are independent.

### Domain (`queueforge.domain`)
Pure Python: `Job`, `JobStatus`, the transition table and `transition()` guard,
`BackoffPolicy`, the error taxonomy (`RetryableError`, `NonRetryableError`), and
the retry decision function. Fully unit-testable without Docker.

## 1.4 Package layout

```
queueforge/
  __init__.py
  config.py            # pydantic-settings: DATABASE_URL, REDIS_URL, lease/grace tunables
  logging.py           # structlog JSON, context binding (job_id, attempt, worker_id)
  events.py            # log event names, asserted on by tests
  identity.py          # process ids for workers and schedulers ({host}-{pid}-{hex})
  cli.py               # `queueforge worker|scheduler|migrate|purge` (M5)
  healthcheck.py       # liveness file: touch(), `python -m queueforge.healthcheck` (M5)
  domain/
    job.py             # Job, NewJob, JobAttempt, DeadLetter dataclasses; JobStatus enum
    state_machine.py   # ALLOWED_TRANSITIONS, transition(), CLAIMABLE_STATUSES
    retry.py           # BackoffPolicy, decide_after_failure()
    scheduling.py      # Sweep enum, DueJob, ExpiredLease
    errors.py          # RetryableError, NonRetryableError, UnknownJobTypeError, error payloads
    idempotency.py     # canonical JSON, request fingerprint
  services/
    jobs.py            # submit_job(), enqueue(), get_job(), list_jobs(), list_dead_letters()
    execution.py       # JobStore protocol + SqlJobStore: claim, complete, fail, extend_lease,
                       # heartbeat, worker registration and drain (worker side)
    sweeps.py          # SweepStore protocol + SqlSweepStore, sweep_batch(), run_sweep()
    liveness.py        # expire_leases(), reclaim_idle(), mark_dead_workers(), prune_consumers()
    maintenance.py     # purge(): retention of finished jobs and dead worker rows (M5)
  persistence/
    db.py              # engine, session factory
    models.py          # SQLAlchemy ORM models (JobRow, ...)
    repositories.py    # every SQL statement: insert, claim, finish, sweeps, dead letters
    migrate.py         # `queueforge migrate` (Alembic configured in code)
    migrations/        # Alembic environment and versions, shipped in the package
  queue/
    protocol.py        # Queue protocol + Message dataclass
    redis_streams.py   # Redis Streams adapter
    redis_client.py    # client construction (no implicit retries), ping
    memory.py          # in-memory fake for unit tests
  api/
    app.py             # FastAPI factory, lifespan (engine + redis pool)
    routes/jobs.py     # POST /jobs, GET /jobs/{id}, GET /jobs
    routes/dead_letters.py  # GET /dead-letters
    routes/health.py
    schemas.py         # request/response models
    errors.py          # {"error": {code, message, details}} envelope; database errors -> 503
    pagination.py      # opaque keyset cursors
    deps.py            # session + queue dependencies
  worker/
    main.py            # `queueforge worker --queues default`; signal handling
    loop.py            # read -> claim -> run -> record outcome (retry decision) -> ack; drain
    registry.py        # @job_handler("name") decorator, lookup
    context.py         # JobContext passed to handlers
    builtin_handlers.py  # echo, sleep, fail, flaky
    heartbeat.py       # HeartbeatThread, LeaseKeeper
  scheduler/
    main.py            # `queueforge scheduler`
    loop.py            # tick: lease expiry, pending/retry/queued-timeout sweeps, reclaim,
                       # dead workers, consumer pruning
tests/
  unit/                # no Docker: domain, backoff, state machine, fake queue
  integration/         # real Postgres + Redis via Compose: API, worker, scheduler
  load/                # k6: submit_and_wait.js (`docker compose run --rm k6`)
docker-compose.yml     # postgres, redis (AOF on), migrate (one-shot), api, worker (x2),
                       # scheduler (x2), k6 (profile `load`)
Dockerfile             # multi-stage; one image for every process, non-root
pyproject.toml
.github/workflows/ci.yml
docs/
```

Dependency direction, top to bottom, enforced by an import-linter contract in CI:

| Layer | Packages | May import |
|---|---|---|
| Command line | `cli` (M5) | everything below except `api` (served by uvicorn) |
| Entrypoints | `api`, `worker`, `scheduler` (independent of each other) | everything below |
| Application services | `services` | `persistence`, `queue`, `domain` |
| Adapters | `persistence`, `queue` (independent of each other) | `domain` |
| Domain | `domain` | nothing in the project; no frameworks, no I/O |

`config`, `logging`, `events`, `identity` and `healthcheck` sit outside the
layers and may be imported anywhere except `domain`.

`services` was added in M1 (see [06-implementation-notes.md](06-implementation-notes.md)):
the API and the scheduler both need "publish, then mark QUEUED", and sibling
entrypoints may not share code directly.

## 1.5 Key decisions and the alternatives rejected

| Decision | Alternative | Why this one |
|---|---|---|
| Sync SQLAlchemy + sync redis-py everywhere; FastAPI endpoints are plain `def` (run in FastAPI's threadpool) | asyncio + asyncpg + redis asyncio | Handlers are arbitrary, usually blocking code. Async would force either a second engine for the worker or `run_in_executor` around every handler. One engine type, simpler tests. The API is not the bottleneck of a job system. |
| Payload stored only in Postgres; Redis message is `job_id + attempt` | Payload in the message | One source of truth. The worker must hit Postgres for the CAS claim anyway. Small messages keep the stream cheap. |
| Retries scheduled via `jobs.scheduled_at` + scheduler sweep | Redis sorted set of delayed messages moved by a Lua script | One place to reason about time, one store to inspect, and `FOR UPDATE SKIP LOCKED` makes multi-replica safety trivial. The ZSET is the scaling path if the sweep query ever gets hot. |
| Dead-letter queue = `status=DEAD_LETTERED` + `dead_letters` table | A second Redis stream `qf:dlq:{queue}` | Two stores for the same fact would be two sources of truth. A table is queryable, replayable, and durable. |
| Worker heartbeats in Postgres | Redis key with TTL | Durable, queryable for the future dashboard, and no second liveness mechanism. One small `UPDATE` per worker every 5 s is negligible. |
| Lease-based lost-job detection (`lease_expires_at`) as the primary signal; PEL idle time only for message hygiene | Rely on PEL idle time alone | The lease is per job and extended by the worker while it runs, so long jobs do not need a huge global visibility timeout. Postgres is authoritative anyway. |
| Separate `scheduler` process | Sweeps inside every worker | Independent restarts and clearer logs. Same code either way; the sweeps are safe to run anywhere. |

## 1.6 Request flow: `POST /jobs`

1. Validate body into `JobCreate` (`job_type`, `payload`, optional `queue`,
   `max_attempts`, `Idempotency-Key` header).
2. Transaction: `INSERT INTO jobs (... status='PENDING')`. With an idempotency
   key the insert is `ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT
   NULL DO NOTHING RETURNING *`. No row back means the key exists: read that job.
   Same request fingerprint: return it with `200`. Different fingerprint: `422`.
3. Commit. **Commit before enqueue**, otherwise a fast worker could receive the
   message and find no row.
4. `XADD qf:stream:{queue} * job_id ... attempt 1`. On success,
   `UPDATE jobs SET status='QUEUED' WHERE id=:id AND status='PENDING'`.
   On Redis failure: log at WARNING, leave `PENDING`, still return `202`.
5. Return `202 Accepted` with the job representation and `Location: /jobs/{id}`.

If two requests with the same idempotency key race, Postgres makes the second
insert wait on the first transaction's uncommitted index entry. When the first
commits, the second insert does nothing and the follow-up read (a fresh snapshot
under read committed) finds the winner. No transaction aborts and nothing is
logged as an error. Full analysis: [06-implementation-notes.md](06-implementation-notes.md), M1.

## 1.7 Job execution flow (worker)

```sql
-- step 2: claim (fenced by attempt number carried in the message)
UPDATE jobs
   SET status = 'RUNNING',
       attempts = attempts + 1,
       locked_by = :worker_id,
       locked_at = now(),
       lease_expires_at = now() + :lease_interval,
       started_at = COALESCE(started_at, now())
 WHERE id = :job_id
   AND status IN ('PENDING', 'QUEUED', 'RETRYING')
   AND attempts = :message_attempt - 1
RETURNING *;
```

`PENDING` and `RETRYING` are accepted because a delivered message is proof the job
is in the stream even if its publisher (the API, or the scheduler's retry sweep)
has not committed `QUEUED` yet, or crashed before doing so (docs/03 section 3.4).

```sql
-- step 5: outcome (fenced by owner and attempt; zero rows = lease was lost)
UPDATE jobs
   SET status = :new_status, result = :result, last_error = :error,
       scheduled_at = :scheduled_at, finished_at = :finished_at,
       locked_by = NULL, locked_at = NULL, lease_expires_at = NULL
 WHERE id = :job_id
   AND status = 'RUNNING'
   AND locked_by = :worker_id
   AND attempts = :attempt;
```

Zero rows means the scheduler expired this worker's lease and the job was
reassigned. The worker logs `job.lease_lost`, discards its result, and still
`XACK`s its own message, because the message's only purpose (delivery of attempt
`n`) is over.
