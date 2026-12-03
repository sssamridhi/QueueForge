# Configuration reference

Every setting is an environment variable with a working default. Names are the
upper-case form of the fields in `queueforge/config.py`. Locally, a `.env` file in
the working directory is read too: copy [`.env.example`](../.env.example), which
lists the same settings. Invalid values stop the process at startup with a
message naming the setting.

"Read by" says which processes use a setting. The API, worker, scheduler and the
`queueforge migrate` and `purge` commands all read the connection and logging
settings.

## Connections

| Setting | Default | Read by | Meaning |
|---|---|---|---|
| `DATABASE_URL` | `postgresql+psycopg://queueforge:queueforge@localhost:5432/queueforge` | all | SQLAlchemy URL. A plain `postgresql://` is rewritten to the psycopg 3 driver. |
| `REDIS_URL` | `redis://localhost:6379/0` | API, worker, scheduler | Redis URL, including the database number. |
| `DB_POOL_SIZE` | `5` | all | Connections kept open per process. Connections beyond it are opened on demand and closed after use. |
| `DB_CONNECT_TIMEOUT_SECONDS` | `5` | all | Postgres connect timeout. |
| `REDIS_SOCKET_TIMEOUT_SECONDS` | `5` | API, worker, scheduler | Redis connect and read timeout. Must exceed `WORKER_BLOCK_MS`. |
| `HEALTH_PROBE_TIMEOUT_SECONDS` | `2` | API | Deadline for both `/health` probes, which run concurrently; a probe that misses it counts as failed. |

## Logging

| Setting | Default | Read by | Meaning |
|---|---|---|---|
| `LOG_LEVEL` | `INFO` | all | `DEBUG`, `INFO`, `WARNING`, `ERROR` or `CRITICAL`. |
| `LOG_FORMAT` | `json` | all | `json`: one JSON object per line, for machines. `console`: coloured, for humans. |

## Jobs, retries and recovery

| Setting | Default | Read by | Meaning |
|---|---|---|---|
| `DEFAULT_MAX_ATTEMPTS` | `5` | API | Attempts a job gets when the client does not say (1 to 50). |
| `BACKOFF_BASE_SECONDS` | `2` | worker, scheduler | Retry delay after failure *n* is random in `[raw/2, raw]` with `raw = min(cap, base * 2^(n-1))`. |
| `BACKOFF_CAP_SECONDS` | `300` | worker, scheduler | Upper bound for that delay. Must be at least the base. |
| `LEASE_SECONDS` | `60` | worker, scheduler | How long a running job may go unrenewed before it counts as lost. Workers renew every third of it. Worker and scheduler must agree. Shorter means faster recovery from a crashed worker and more renewal writes. |
| `WORKER_HEARTBEAT_SECONDS` | `5` | worker | Interval between worker heartbeats (and liveness-file touches). |
| `WORKER_DEAD_AFTER_SECONDS` | `30` | scheduler | A worker silent this long is marked `dead`. Only its row changes; its jobs wait for their leases. At least twice the heartbeat. |
| `PENDING_GRACE_SECONDS` | `10` | scheduler | `PENDING` jobs older than this are published by the scheduler (the API could not, or crashed before it did). |
| `QUEUED_TIMEOUT_SECONDS` | `600` | scheduler | `QUEUED` jobs untouched this long are published again, in case Redis lost their message. A backlog longer than this causes harmless duplicate messages. |
| `CONSUMER_PRUNE_IDLE_SECONDS` | `86400` | scheduler | Redis consumers of dead workers that are empty and idle this long are deleted. |
| `SCHEDULER_TICK_SECONDS` | `1` | scheduler | Pause between scheduler ticks. |
| `SCHEDULER_BATCH_SIZE` | `100` | scheduler | Jobs locked and published per sweep transaction (1 to 1000). Workers claiming those jobs wait for the transaction. |

## Workers

| Setting | Default | Read by | Meaning |
|---|---|---|---|
| `WORKER_QUEUES` | `default` | worker | Queues to consume, comma-separated. `queueforge worker --queues` overrides it. |
| `WORKER_BLOCK_MS` | `2000` | worker | How long one read waits for a message. Also how long an idle worker takes to notice `SIGTERM`. Below `REDIS_SOCKET_TIMEOUT_SECONDS`. |
| `WORKER_HANDLER_MODULES` | `queueforge.worker.builtin_handlers` | worker | Modules imported at startup to register handlers, comma-separated. See [handlers.md](handlers.md). |

## Health checks

| Setting | Default | Read by | Meaning |
|---|---|---|---|
| `LIVENESS_FILE` | unset (`/tmp/queueforge.alive` in the image) | worker, scheduler | File touched after every heartbeat or tick, for `python -m queueforge.healthcheck FILE MAX_AGE`. Unset: no file. |

## API processes

Read by uvicorn, which serves the API, not by QueueForge.

| Setting | Default | Meaning |
|---|---|---|
| `WEB_CONCURRENCY` | `1` (`2` in Compose) | uvicorn processes in the API container. One process uses at most one CPU core (ADR 0008); each has its own `DB_POOL_SIZE` connections. |

## Load test (k6)

Read by `tests/load/submit_and_wait.js`, not by QueueForge. Pass them with `-e`,
for example `docker compose run --rm -e RATE=50 -e DURATION=2m k6`. Compose
passes `RATE`, `DURATION`, `SUBMIT_P95_MS` and `JOB_P95_MS` through from the shell
or `.env` as well.

| Variable | Default | Meaning |
|---|---|---|
| `RATE` | `20` | Jobs submitted per second. |
| `DURATION` | `60s` | How long to submit for. |
| `SUBMIT_P95_MS` | `500` | Threshold for the 95th percentile of `POST /jobs`. |
| `JOB_P95_MS` | `2000` | Threshold for the 95th percentile of `job_latency`: from the job being saved to it finishing, by the database clock. |
| `POLL_INTERVAL`, `JOB_TIMEOUT`, `JOB_TYPE`, `PAYLOAD` | `0.5`, `60`, `echo`, a small object | Polling period and give-up time in seconds, and the job to submit. |
