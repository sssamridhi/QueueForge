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
| M2 Redis Streams queue and worker | done |
| M3 retries, backoff, dead-letter queue, scheduler | done |
| M4 heartbeats, leases, lost-job recovery, graceful shutdown | done |
| M5 hardening, k6 load tests, docs, `queueforge` CLI, retention | done |

## Quick start

Prerequisites: Docker with Compose v2. On Windows, Docker Desktop needs the
WSL 2 backend (`wsl --install` from an elevated PowerShell, then reboot).

```bash
git clone https://github.com/sssamridhi/QueueForge.git
cd QueueForge
docker compose up -d --build --wait
```

That builds one image and starts Postgres, Redis, a one-shot migration, the API,
two workers and two schedulers, and waits until every health check passes.

```bash
curl -s http://localhost:8000/health
```

The response reports each dependency separately. Postgres down means `down`
(HTTP 503) because the API cannot persist jobs; Redis down means `degraded`
(HTTP 200) because jobs are still accepted and enqueued once Redis returns.

Interactive API docs: <http://localhost:8000/docs>.

### Run the load test

```bash
docker compose run --rm k6
```

[k6](https://k6.io) submits 20 jobs per second for 60 seconds, follows every job
until it finishes, and prints a summary. The run passes when every job
`SUCCEEDED` (`job_succeeded` 100%), no submission was dropped, and two 95th
percentiles are under their limits: `POST /jobs` latency (`submit_duration`,
500 ms), and the time from a job being saved to it finishing (`job_latency`,
2 s, by the database clock). CI runs this exact command on every push. Change the
load with `-e`:

```bash
docker compose run --rm -e RATE=50 -e DURATION=2m k6
```

How to read the summary, and the other options: [runbook](docs/runbook.md#load-testing),
[configuration](docs/configuration.md#load-test-k6). Numbers measured on this
project are in [docs/06](docs/06-implementation-notes.md) under M5.

## Using the API

Submit a job. The `Idempotency-Key` header is optional and makes retries safe:

```bash
curl -s -X POST http://localhost:8000/jobs -H "Content-Type: application/json" -H "Idempotency-Key: order-42" -d '{"job_type": "echo", "payload": {"to": "user@example.com"}, "max_attempts": 3}'
```

| Response | Meaning |
|---|---|
| `202 Accepted` | New job created. `Location` points at it. |
| `200 OK` with `Idempotent-Replayed: true` | Same key and same body as an earlier request: the original job is returned, nothing new is created. |
| `422` with code `idempotency_key_reused` | Same key, different body. `details.existing_job_id` names the original job. |
| `422` with `detail` list | The body failed validation. |
| `503` with `Retry-After` | The database is unavailable. Retry; with the same `Idempotency-Key` a retry can never create a duplicate. |

A worker picks the job up within milliseconds. `echo` is a built-in handler that
returns its payload as the result; see [Workers and handlers](#workers-and-handlers).

Read one job, including its attempt history:

```bash
curl -s http://localhost:8000/jobs/<id>
```

List jobs, newest first. Filters combine; `status` may repeat. Follow
`next_cursor` until it is `null`:

```bash
curl -s "http://localhost:8000/jobs?status=SUCCEEDED&status=FAILED&job_type=echo&limit=50"
```

Jobs whose retries ran out land in the dead-letter queue, newest first, with
their final error (paginate with `next_cursor`, filter with `job_type` and `queue`):

```bash
curl -s "http://localhost:8000/dead-letters?limit=20"
```

Application errors share one shape:

```json
{"error": {"code": "job_not_found", "message": "No job with id ...", "details": null}}
```

## Workers and handlers

`docker compose up` starts two worker replicas. A handler is a plain function
registered under a job type; it receives the payload and a context with the
job id, attempt number and a logger, and returns a JSON-serialisable result.
The [handler guide](docs/handlers.md) covers errors, idempotency, long jobs,
testing, and shipping handlers in the image.

```python
from queueforge.worker.registry import job_handler
from queueforge.domain.errors import NonRetryableError


@job_handler("send_email")
def send_email(payload, ctx):
    if "to" not in payload:
        raise NonRetryableError("payload needs 'to'")  # never worth retrying
    ...  # must be idempotent on ctx.job_id: delivery is at-least-once
    return {"sent": True}
```

List your modules in `WORKER_HANDLER_MODULES` (comma-separated); the worker
imports them at startup. A job whose type has no handler fails with
`UnknownJobTypeError`. Built-in handlers for trying things out:

| Job type | Payload | Does |
|---|---|---|
| `echo` | anything | Returns the payload. |
| `sleep` | `{"seconds": 2.5}` | Sleeps (0 to 300 s), then reports how long. |
| `fail` | `{"retryable": true, "message": "..."}` | Raises a retryable or non-retryable error. |
| `flaky` | `{"fail_times": 2}` | Fails the first N attempts, then succeeds. |

### Failures and retries

| The handler... | The job becomes |
|---|---|
| returns | `SUCCEEDED`, with the return value as `result` |
| raises `NonRetryableError` (or the job type has no handler) | `FAILED`, at once |
| raises anything else, with attempts left | `RETRYING`, then `QUEUED` again after the backoff |
| raises anything else on its last attempt | `DEAD_LETTERED`, listed by `GET /dead-letters` |

Backoff is exponential with equal jitter: after failure *n* the job waits a
random delay between half of and the full `min(BACKOFF_CAP_SECONDS,
BACKOFF_BASE_SECONDS * 2^(n-1))`. With the defaults (2 s base, 300 s cap) that is
1 to 2 s, then 2 to 4 s, 4 to 8 s and so on. `max_attempts` (default 5, up to 50)
is set per job at submit time.

The `scheduler` service (two replicas in Compose; any number is safe) re-publishes
retries when their backoff ends, jobs the API could not publish (Redis down, or
the API crashed), and `QUEUED` jobs whose message Redis lost. See it work:

```bash
python scripts/retry_demo.py
```

Run a burst against the stack and verify each job ran exactly once:

```bash
python scripts/burst.py --jobs 1000
```

### Crashes and shutdown

A running job holds a lease (`LEASE_SECONDS`, default 60). Its worker extends it
every third of a lease while the handler runs, and heartbeats every
`WORKER_HEARTBEAT_SECONDS`. If the worker dies, the lease runs out, and the
scheduler records the attempt as `lost` and applies the retry policy, so the
job is retried on another worker. A lost attempt counts towards `max_attempts`.
Messages a dead worker read but never finished are reclaimed after one lease.
A handler that might outlive its lease can watch `ctx.lease_lost`: once set,
another worker may own the job and this result will be discarded.

`SIGTERM` (`docker compose stop`) lets the worker finish the job in hand, record
and acknowledge it, deregister, and exit 0. A second signal exits at once. The
worker's `stop_grace_period` is 75 s, longer than the default lease.

Kill workers at random during a 2000-job run and check every job still
succeeds exactly once (a short lease makes recovery quick):

```bash
LEASE_SECONDS=10 docker compose up -d --build --scale worker=4
```

```bash
python scripts/chaos.py --jobs 2000
```

Add `--services worker,scheduler,api` to kill schedulers and the API as well;
one container is down at a time.

## Operations

The [runbook](docs/runbook.md) covers what healthy looks like, what each status
means, working the dead-letter queue, Redis and Postgres outages, scaling, and
retention. In short:

- Every process logs JSON lines with an `event` field (names in
  `queueforge/events.py`). Workers and schedulers have Compose health checks.
- `queueforge purge --older-than 30d` deletes finished jobs and dead worker rows
  older than that; run it from cron. Dead-lettered jobs are kept unless you add
  `--include-dead-letters`.

## The `queueforge` command

One command runs every process; the image's default command runs the API.

```
queueforge worker [--queues a,b]      claim and run jobs until SIGTERM, then drain
queueforge scheduler                  retries, sweeps, lease expiry, reclaim
queueforge migrate [upgrade|current]  database migrations
queueforge purge --older-than 30d     retention (see the runbook)
```

`queueforge COMMAND --help` lists each one's options.

## Local development

```bash
python -m venv .venv
```

```bash
.venv/Scripts/pip install -e ".[dev]"
```

Apply migrations to the Compose database, then run the API against it:

```bash
docker compose up -d postgres redis && .venv/Scripts/queueforge migrate
```

```bash
.venv/Scripts/uvicorn queueforge.api.app:create_app --factory --reload
```

```bash
.venv/Scripts/queueforge worker --queues default
```

```bash
.venv/Scripts/queueforge scheduler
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

Every setting is an environment variable with a working default. The
[configuration reference](docs/configuration.md) lists them all with what they
do and which process reads them; `.env.example` has the same list, ready to copy
to `.env`.

## Documentation

Guides:

- [Writing job handlers](docs/handlers.md)
- [Operations runbook](docs/runbook.md)
- [Configuration reference](docs/configuration.md)
- [Architecture decision records](docs/adr/README.md): the ten decisions the design rests on, one page each

Design documents, the design of record:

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
- A job whose worker dies is recovered once its lease expires; a stalled worker's late result is discarded, never written over its successor's.
