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
| M1 domain model, persistence, REST API, idempotency keys | done |
| M2 Redis Streams queue and worker | next |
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

## Using the API

Submit a job. The `Idempotency-Key` header is optional and makes retries safe:

```bash
curl -s -X POST http://localhost:8000/jobs -H "Content-Type: application/json" -H "Idempotency-Key: order-42" -d '{"job_type": "send_email", "payload": {"to": "user@example.com"}, "max_attempts": 3}'
```

| Response | Meaning |
|---|---|
| `202 Accepted` | New job created. `Location` points at it. |
| `200 OK` with `Idempotent-Replayed: true` | Same key and same body as an earlier request: the original job is returned, nothing new is created. |
| `422` with code `idempotency_key_reused` | Same key, different body. `details.existing_job_id` names the original job. |
| `422` with `detail` list | The body failed validation. |

Read one job, including its attempt history:

```bash
curl -s http://localhost:8000/jobs/<id>
```

List jobs, newest first. Filters combine; `status` may repeat. Follow
`next_cursor` until it is `null`:

```bash
curl -s "http://localhost:8000/jobs?status=PENDING&status=QUEUED&job_type=send_email&limit=50"
```

Application errors share one shape:

```json
{"error": {"code": "job_not_found", "message": "No job with id ...", "details": null}}
```

## Local development

```bash
python -m venv .venv
```

```bash
.venv/Scripts/pip install -e ".[dev]"
```

Apply migrations to the Compose database, then run the API against it:

```bash
docker compose up -d postgres redis && .venv/Scripts/queueforge-migrate upgrade
```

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
6. [Implementation notes](docs/06-implementation-notes.md): per-milestone race analysis, measurements, and design changes made while building.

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
