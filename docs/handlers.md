# Writing job handlers

A handler is the code a worker runs for one job type. This guide covers the
contract, errors and retries, long-running jobs, testing, and shipping handlers
in the worker image. The guarantees behind it are in
[docs/04](04-failure-and-retry-semantics.md) section 4.2.

## The shape of a handler

```python
# myapp/handlers.py
from typing import Any

from queueforge.domain.errors import NonRetryableError
from queueforge.worker.context import JobContext
from queueforge.worker.registry import job_handler


@job_handler("send_email")
def send_email(payload: dict[str, Any], ctx: JobContext) -> dict[str, Any]:
    to = payload.get("to")
    if not isinstance(to, str) or "@" not in to:
        raise NonRetryableError(f"payload.to must be an email address, got {to!r}")
    message_id = mailer.send(to=to, body=payload.get("body", ""), dedupe_key=str(ctx.job_id))
    ctx.log.info("email.sent", message_id=message_id)
    return {"message_id": message_id}
```

- `payload` is the JSON object the client submitted (at most 64 KiB).
- The return value becomes the job's `result`. It must be JSON-serialisable and
  at most 64 KiB once encoded, or `None`. Anything else fails the job with a
  non-retryable error, because retrying would produce the same value.
- One handler per job type. Registering a second one for the same type raises at
  import time.

Job types are 1 to 100 characters: letters, digits and `_ . : -`, starting with a
letter or digit.

## Loading handlers

The worker imports the modules listed in `WORKER_HANDLER_MODULES` (comma-separated)
at startup, which runs their `@job_handler` decorators. The default loads only the
built-in examples. Keep them alongside yours if you want them:

```bash
WORKER_HANDLER_MODULES=myapp.handlers,queueforge.worker.builtin_handlers
```

A job whose type no worker has a handler for fails with `UnknownJobTypeError`
(status `FAILED`, not retried).

## What `ctx` holds

| Field | Meaning |
|---|---|
| `job_id` | The job's UUID. Stable across attempts: use it as the idempotency key for anything the handler does outside QueueForge. |
| `job_type`, `queue` | As submitted. |
| `attempt`, `max_attempts` | This attempt's number (1-based) and the job's budget. `attempt == max_attempts` is the last try. |
| `worker_id` | The worker running this attempt. |
| `lease_lost` | A `threading.Event`. Set when this worker's lease on the job was lost: see [Long-running jobs](#long-running-jobs). |
| `log` | A structlog logger bound to `worker_id`. Every line logged while the handler runs, through it or any other logger, also carries `job_id`, `attempt`, `queue` and `job_type`. |

## Errors and retries

| The handler | The job becomes |
|---|---|
| returns | `SUCCEEDED` |
| raises `NonRetryableError` | `FAILED` at once. Use it when the input is wrong and a retry would fail the same way. |
| raises `RetryableError`, or any other exception, with attempts left | `RETRYING`, then queued again after an exponential backoff with jitter |
| raises it on the last attempt | `DEAD_LETTERED`, listed by `GET /dead-letters` |

The error's type, message and a traceback (up to 8 KiB) are stored on the attempt
and on the job as `last_error`. Validate the payload first and raise
`NonRetryableError` on bad input. Otherwise a malformed job burns through every
attempt and ends in the dead-letter queue, where it means "the platform could not
do this" rather than "you asked for something impossible".

`max_attempts` is set per job when it is submitted (default `DEFAULT_MAX_ATTEMPTS`,
5). An attempt lost to a crashed worker counts toward it.

## Idempotency: the one rule

Delivery is at least once. The same attempt can run twice: after a worker dies
mid-handler, or when a worker stalls past its lease while another takes over.
QueueForge guarantees that only one result is recorded, not that the code ran
once. So:

- Pass `ctx.job_id` (or something derived from it) as the idempotency key to
  external APIs that accept one (payments, email providers, webhooks).
- Make writes upserts keyed by `job_id`, or check before acting.
- Do not count on "this is attempt 1, so nothing has happened yet". A previous
  attempt may have got halfway.

## Long-running jobs

A running job holds a lease of `LEASE_SECONDS` (default 60), renewed by the worker
every third of that while the handler runs. You do not need to do anything for a
job that takes longer than the lease. Two things do need care:

- **Stop when the lease is lost.** If the worker cannot renew the lease (it was
  partitioned from Postgres, or stalled past expiry), another worker may already
  be running the job, and this attempt's result will be discarded. Check
  `ctx.lease_lost` at safe points in long loops:

  ```python
  for chunk in chunks:
      if ctx.lease_lost.is_set():
          return None  # someone else owns the job now; this result is discarded
      process(chunk)
  ```

  For waits, `ctx.lease_lost.wait(timeout=seconds)` sleeps but wakes early on a
  loss. The built-in `sleep` handler does exactly that.

- **Release the GIL.** The lease is renewed from a thread. Pure-Python loops and
  I/O are fine. A C extension that holds the GIL for longer than a lease can starve
  it, which looks like a dead worker. Split such work up, or raise `LEASE_SECONDS`.

## Shutdown

On `SIGTERM` (`docker compose stop`, a deploy) a worker stops reading new messages,
finishes the job in hand, records its outcome, and exits 0. Set the container's
stop grace period above your longest job; Compose uses 75 s. A job cut off by a
`SIGKILL` is recovered once its lease expires, as a lost attempt.

## Queues

Jobs go to the `default` queue unless the client sets `"queue": "emails"`.
Workers consume the queues in `WORKER_QUEUES` (comma-separated, default `default`).
Use separate queues to keep slow job types from delaying fast ones, with workers
dedicated to each. Queue names are lowercase letters, digits, `_` and `-`.

## Testing a handler

A handler is a plain function. Call it with a `JobContext`:

```python
import threading
import uuid

import pytest
import structlog

from myapp.handlers import send_email
from queueforge.domain.errors import NonRetryableError
from queueforge.worker.context import JobContext


def make_ctx(attempt: int = 1) -> JobContext:
    return JobContext(
        job_id=uuid.uuid4(),
        job_type="send_email",
        queue="default",
        attempt=attempt,
        max_attempts=5,
        worker_id="test",
        lease_lost=threading.Event(),
        log=structlog.get_logger("test"),
    )


def test_a_bad_address_is_not_retried() -> None:
    with pytest.raises(NonRetryableError):
        send_email({"to": "nobody"}, make_ctx())
```

To run it end to end, submit a job to a local stack (`docker compose up`) with
your module in `WORKER_HANDLER_MODULES`, and read `GET /jobs/{id}`.

## Shipping handlers in the image

The QueueForge image runs every process. Build your own on top of it, with your
handlers on the Python path:

```dockerfile
FROM queueforge:latest
COPY myapp /app/myapp
ENV PYTHONPATH=/app \
    WORKER_HANDLER_MODULES=myapp.handlers
```

Build the base image from this repository with `docker build -t queueforge .`,
then point the Compose `worker` service at your image. Only workers need the
handlers: the API accepts any well-formed job type.
