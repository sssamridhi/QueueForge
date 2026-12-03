"""Example handlers, registered by default. Useful for demos, smoke and load tests.

- ``echo``: returns its payload.
- ``sleep``: sleeps ``payload["seconds"]`` (0 to 300), stopping early if the lease is lost.
- ``fail``: always raises; ``payload["retryable"]`` (default true) picks the error type.
- ``flaky``: fails its first ``payload["fail_times"]`` attempts, then succeeds.
"""

from __future__ import annotations

from typing import Any

from queueforge.domain.errors import NonRetryableError, RetryableError
from queueforge.worker.context import JobContext
from queueforge.worker.registry import job_handler

MAX_SLEEP_SECONDS = 300.0


def _number(payload: dict[str, Any], key: str, default: float) -> float:
    value = payload.get(key, default)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise NonRetryableError(f"payload.{key} must be a number, got {value!r}")
    return float(value)


@job_handler("echo")
def echo(payload: dict[str, Any], ctx: JobContext) -> dict[str, Any]:  # noqa: ARG001
    return payload


@job_handler("sleep")
def sleep(payload: dict[str, Any], ctx: JobContext) -> dict[str, Any]:
    seconds = _number(payload, "seconds", 1.0)
    if not 0 <= seconds <= MAX_SLEEP_SECONDS:
        raise NonRetryableError(f"payload.seconds must be in [0, {MAX_SLEEP_SECONDS:g}]")
    interrupted = ctx.lease_lost.wait(timeout=seconds)
    return {"slept_seconds": seconds, "interrupted": interrupted}


@job_handler("fail")
def fail(payload: dict[str, Any], ctx: JobContext) -> None:  # noqa: ARG001
    message = str(payload.get("message", "requested failure"))
    if payload.get("retryable", True):
        raise RetryableError(message)
    raise NonRetryableError(message)


@job_handler("flaky")
def flaky(payload: dict[str, Any], ctx: JobContext) -> dict[str, Any]:
    fail_times = int(_number(payload, "fail_times", 1))
    if ctx.attempt <= fail_times:
        raise RetryableError(f"planned failure {ctx.attempt} of {fail_times}")
    return {"succeeded_on_attempt": ctx.attempt}
