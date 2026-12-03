# 5. Milestone plan

Rules that apply to every milestone:

- One milestone per pull request-sized change. Each is runnable and tested before
  the next starts.
- Distributed behaviour is preceded by a short written analysis of the race
  conditions and failure modes it introduces, referencing the numbered entries in
  [04-failure-and-retry-semantics.md](04-failure-and-retry-semantics.md), and each
  named race gets a test that reproduces it.
- Unit tests (`tests/unit`) run with no services. Integration tests
  (`tests/integration`, marker `integration`) run against the real Postgres and
  Redis from `docker compose up -d postgres redis`; each test starts from a
  truncated schema and a `FLUSHDB`. CI runs both.
- Target Python 3.10+ locally (the machine has 3.10.11); the Docker image uses
  3.12. No 3.11-only syntax (`StrEnum`, `Self` without `typing_extensions`, etc.).

---

## M0: Skeleton, tooling, Compose, CI

**Scope**
- `pyproject.toml` (package `queueforge`, dependencies pinned: fastapi, uvicorn,
  sqlalchemy 2, psycopg 3, alembic, redis, pydantic-settings, structlog; dev: pytest,
  pytest-cov, ruff, mypy, import-linter).
- `config.py` (pydantic-settings, `.env.example`), `logging.py` (structlog JSON).
- `docker-compose.yml`: `postgres:16`, `redis:7 --appendonly yes`, `api` service
  (placeholders for `worker` and `scheduler` added in M2/M3). `Dockerfile`.
- FastAPI app factory with `GET /health` checking Postgres and Redis.
- `.github/workflows/ci.yml`: ruff, mypy, import-linter, pytest with Postgres and
  Redis service containers.
- `git init`, `.gitignore`, `README.md` pointing at `docs/`.

**Tests**
- Settings load from environment with sane defaults.
- `/health` returns `ok` with both services up, `degraded` with Redis down, `503`
  with Postgres down (Redis and Postgres faked at the client boundary).

**Done when** `docker compose up` serves `/health`, and CI is green on the first push.

---

## M1: Domain model, persistence, and the REST API (no queue yet)

**Scope**
- `domain`: `JobStatus`, `Job`, `ALLOWED_TRANSITIONS`, `transition()`,
  `BackoffPolicy`, `decide_after_failure()`, error classes.
- `persistence`: SQLAlchemy models for all four tables, Alembic initial migration
  (including CHECK constraints, partial indexes, `updated_at` trigger), repository
  functions `create_job`, `get_job`, `list_jobs` (keyset pagination, filters on
  `status`, `job_type`, `queue`), `find_by_idempotency_key`.
- `api`: `POST /jobs` (creates `PENDING`, idempotency keys, `202`/`200`/`422`),
  `GET /jobs/{id}` (includes attempt history), `GET /jobs`.

**Races to explain first:** R5 (concurrent idempotency keys).

**Tests**
- Unit: every legal and illegal transition; backoff bounds and cap for attempts
  1 to 12; `decide_after_failure` for all four branches.
- Integration: migration applies from empty DB; CHECK constraints reject invalid
  rows; create/get/list with pagination cursors; idempotent replay returns the
  same job with `200`; mismatched fingerprint returns `422`; **20 threads
  submitting the same key concurrently yield exactly one row**.

**Done when** a client can submit and inspect jobs, and the schema matches
[02-database-model.md](02-database-model.md) exactly.

---

## M2: Redis Streams queue and a single worker (happy path)

**Scope**
- `queue/protocol.py`, `queue/redis_streams.py` (publish, read, ack, ensure group
  with `BUSYGROUP` handling), `queue/memory.py` fake.
- API publishes after commit and marks `QUEUED` conditionally.
- `worker`: registry decorator, `JobContext`, main loop (read, CAS claim,
  `job_attempts` insert, run, fenced outcome write for `SUCCEEDED` only, `XACK`),
  worker row registration, structured log events. Failures in this milestone are
  written as `FAILED` regardless of type (retry semantics arrive in M3).
- Compose `worker` service. Example handlers: `echo`, `sleep`, `fail`.

**Races to explain first:** R1 (lost update on `QUEUED`), R2 (duplicate delivery),
R3 (stale attempt), R6 (`BUSYGROUP`).

**Tests**
- Unit: worker loop against the in-memory queue and a fake repository: claim
  rejected means ack without running; handler result stored.
- Integration: end-to-end submit to `SUCCEEDED` with real Redis and Postgres;
  **the same message `XADD`ed twice runs the handler exactly once**; a message
  with `attempt=1` for a job whose `attempts` is already 1 is acked and skipped;
  API `UPDATE -> QUEUED` after a completed job does not overwrite `SUCCEEDED`.

**Done when** `docker compose up` processes submitted jobs to `SUCCEEDED` with two
worker replicas and no duplicates under a 1 000-job burst.

---

## M3: Failures, retries with backoff, dead-letter queue, scheduler

**Scope**
- Worker outcome path uses `decide_after_failure()`: `FAILED`, `RETRYING`,
  `DEAD_LETTERED`, `dead_letters` insert, `last_error` capture with truncated
  traceback.
- `scheduler` service with three sweeps: pending-grace, retry-due, queued-timeout.
  Each uses `FOR UPDATE SKIP LOCKED`, publishes, then marks `QUEUED`.
- `GET /dead-letters`.

**Races to explain first:** R4 (two schedulers), R10 (queued-timeout false
positives), crash matrix rows 1, 2, 7, 8.

**Tests**
- Unit: sweep functions against fake queue + repository; backoff schedule.
- Integration: handler failing 5 times yields 5 `job_attempts` rows,
  `DEAD_LETTERED`, one `dead_letters` row; `NonRetryableError` yields `FAILED`
  with one attempt; `scheduled_at` respected within tick tolerance; **two
  scheduler instances running against 500 due jobs publish exactly 500
  messages**; a `PENDING` job with no message is enqueued after the grace period;
  Redis flushed while jobs are `QUEUED` leads to all being recovered by the
  queued-timeout sweep (with the timeout set to a few seconds for the test).

**Done when** a flaky handler is retried with visible backoff and exhausted jobs
appear in the DLQ, with two schedulers running.

---

## M4: Worker liveness: heartbeats, leases, lost-job recovery, graceful shutdown

**Scope**
- Worker heartbeat thread (`workers.last_heartbeat_at`), lease-extension thread
  with the fenced `UPDATE`, `ctx.lease_lost`.
- Scheduler: lease-expiry sweep (records `outcome='lost'`, applies retry policy),
  `XAUTOCLAIM` re-publish sweep, dead-worker sweep, idle-consumer pruning.
- Signal handling and drain sequence; Compose `stop_grace_period`.

**Races to explain first:** R7, R8, R11, R12, R13, crash matrix rows 3 to 6 and
11 to 13.

**Tests**
- Unit: lease thread stops extending after outcome; fenced extension returns
  `lease_lost`.
- Integration: **`kill -9` a worker mid-handler moves the job to `RETRYING` then
  `SUCCEEDED` on another worker, with one `lost` attempt row**; a message stranded
  in a dead consumer's PEL is reclaimed and processed once; a worker with an
  expired lease that later finishes has its result discarded and the job is not
  double-completed; `SIGTERM` during a 3 s handler lets the handler complete,
  leaves `SUCCEEDED`, worker row `dead`, consumer removed, exit code 0;
  dead-worker sweep marks a worker with a stale heartbeat.

**Done when** killing any single process at any moment (API, worker, scheduler,
Redis) never loses a job and never completes one twice, demonstrated by a chaos
test that kills a random worker every 2 s during a 2 000-job run.

---

## M5: Hardening, load testing, documentation, release

**Scope**
- Multi-stage `Dockerfile`, non-root user, health checks in Compose, `replicas`
  for worker and scheduler.
- k6 scripts in `tests/load`: submit N jobs at a target rate, then poll until all
  are terminal; assert `SUCCEEDED == N`, report submit p95 and end-to-end p95.
  (As built, the latency threshold is on `job_latency`, measured by the database
  clock; the client's end-to-end time is reported too. docs/06 M5.)
- CI job that runs the k6 test against Compose (as built: the README's command,
  unchanged).
- README: quick start, handler authoring guide, configuration reference, operations
  runbook (what each status means, how to read the DLQ, what to do when Redis is
  down). Architecture decision records distilled from `docs/`.
- `queueforge` CLI: `worker`, `scheduler`, `migrate`, `purge --older-than`.

**Done when** a stranger can clone, `docker compose up`, run the k6 test, and read
the results and the docs without asking a question.

---

## Later milestones (not scheduled)

| # | Feature | Design hook already in place |
|---|---|---|
| L1 | Rate limiting per `job_type` or client | Token bucket in Redis checked at claim time; API-side 429 for submission bursts |
| L2 | Priorities | `jobs.priority` column exists; ordered `XREADGROUP` across `qf:stream:{queue}:{prio}` |
| L3 | Scheduled jobs (`run_at`) | `scheduled_at` + the retry-due sweep already do this; only the API needs a field |
| L4 | Cancellation | New `CANCELLED` terminal status; `QUEUED`/`RETRYING` cancel is a conditional update; `RUNNING` cancel sets a flag the lease thread surfaces via `ctx.cancelled` |
| L5 | Metrics | Prometheus endpoint on API and worker: queue depth, queue age, attempts, DLQ size, lease losses |
| L6 | Dashboard | Read-only UI over `GET /jobs`, `GET /workers`, `GET /dead-letters` |
| L7 | Hard timeouts | Process-per-job executor so a runaway handler can be killed |
| L8 | Kafka / RabbitMQ adapter | Second implementation of the `Queue` protocol |
| L9 | Kubernetes | Deployments for api/worker/scheduler; the drain protocol already fits pod termination |
