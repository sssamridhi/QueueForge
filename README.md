# QueueForge

A distributed background-job processing platform. Clients submit jobs over a
REST API; worker processes execute them asynchronously while the platform tracks
status, retries failures with backoff, dead-letters exhausted jobs, deduplicates
submissions with idempotency keys, and reports worker liveness.

**Stack:** Python, FastAPI, PostgreSQL, Redis Streams, SQLAlchemy, Docker Compose,
PyTest, k6, GitHub Actions.

## Status

| Milestone | State |
|---|---|
| Design (docs 1 to 5) | done |
| M0 skeleton, config, logging, `/health`, Compose, CI | done |
| M1 domain model, persistence, REST API | next |
| M2 Redis Streams queue and worker | planned |
| M3 retries, backoff, dead-letter queue, scheduler | planned |
| M4 heartbeats, leases, lost-job recovery, graceful shutdown | planned |
| M5 hardening, k6 load tests, docs | planned |

## Quick start

Prerequisites: Docker with Compose v2. On Windows, Docker Desktop needs the
WSL 2 backend (`wsl --install` from an elevated PowerShell, then reboot).

```bash
docker compose up -d --build --wait
```

```bash
curl -s http://localhost:8000/health
```

The response reports each dependency separately. Postgres down means `down`
(HTTP 503) because the API cannot persist jobs; Redis down means `degraded`
(HTTP 200) because jobs are still accepted and enqueued once Redis returns.

Interactive API docs: <http://localhost:8000/docs>.

## Local development

```bash
python -m venv .venv
```

```bash
.venv/Scripts/pip install -e ".[dev]"
```

Run the API against the Compose services (`docker compose up -d postgres redis`):

```bash
.venv/Scripts/uvicorn queueforge.api.app:create_app --factory --reload
```

Checks, exactly as CI runs them:

```bash
.venv/Scripts/ruff check . && .venv/Scripts/ruff format --check . && .venv/Scripts/mypy && .venv/Scripts/lint-imports
```

```bash
.venv/Scripts/pytest
```

Integration tests (marker `integration`) need live Postgres and Redis. They skip
with a message when the services are unreachable locally and fail in CI.
Run only the unit tests with `pytest -m "not integration"`.

## Configuration

Every setting is an environment variable with a working default; `.env.example`
lists them all with explanations. Copy it to `.env` to override locally.

## Design documents

1. [Architecture](docs/01-architecture.md): components, principles, package layout, request and execution flows.
2. [Database model](docs/02-database-model.md): tables, constraints, indexes, state machine, invariants.
3. [Queue semantics](docs/03-queue-semantics.md): Redis Streams usage, the claim protocol, leases, delivery guarantees.
4. [Failure and retry semantics](docs/04-failure-and-retry-semantics.md): error taxonomy, backoff, dead-letter queue, crash matrix, race conditions.
5. [Milestone plan](docs/05-milestones.md): scope, races to explain, and tests for each milestone.

## Job lifecycle

```
PENDING -> QUEUED -> RUNNING -> SUCCEEDED
                        |
                        +--> FAILED           (non-retryable error; client must fix input)
                        +--> RETRYING -> QUEUED  (exponential backoff with jitter)
                        +--> DEAD_LETTERED    (retries exhausted; operator inspects/replays)
```

## Core guarantees

- Jobs are durable once `POST /jobs` returns `202`. PostgreSQL is the source of truth; Redis only carries delivery signals.
- Exactly one worker claims a given attempt (compare-and-set in PostgreSQL, fenced by attempt number).
- Handler execution is at-least-once. Handlers must be idempotent on `job_id`.
- Every background loop is safe to run with multiple replicas.
