"""Errors a job handler raises to steer the retry policy.

Any exception that is not a ``NonRetryableError`` counts as retryable: infra
hiccups are the common case, and a deterministic failure simply exhausts its
attempts and lands in the dead-letter queue where a human sees it.
"""

from __future__ import annotations

import traceback
from typing import Any


class JobError(Exception):
    """Base class for errors raised deliberately by job handlers."""


class RetryableError(JobError):
    """Transient failure: try again after backoff."""


class NonRetryableError(JobError):
    """The input itself is bad: retrying cannot help. The job ends FAILED."""


class UnknownJobTypeError(NonRetryableError):
    def __init__(self, job_type: str) -> None:
        super().__init__(f"no handler registered for job type {job_type!r}")
        self.job_type = job_type


MAX_TRACEBACK_CHARS = 8 * 1024
MAX_ERROR_MESSAGE_CHARS = 2 * 1024


def describe_exception(exc: BaseException, attempt: int) -> dict[str, object]:
    """The ``last_error`` / ``job_attempts.error`` document for a failed attempt.

    The traceback keeps its *tail* when truncated: the innermost frames, where
    the error was raised, are the useful part.
    """
    formatted = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    if len(formatted) > MAX_TRACEBACK_CHARS:
        formatted = "...(truncated)\n" + formatted[-MAX_TRACEBACK_CHARS:]
    return {
        "type": type(exc).__name__,
        "message": str(exc)[:MAX_ERROR_MESSAGE_CHARS],
        "traceback": formatted,
        "attempt": attempt,
    }


def lease_expired_error(attempt: int, worker_id: str | None) -> dict[str, Any]:
    """The ``last_error`` recorded for a lost attempt (docs/04 section 4.1)."""
    holder = worker_id or "an unknown worker"
    return {
        "type": "LeaseExpired",
        "message": (
            f"the lease held by {holder} expired before an outcome was recorded: the "
            "worker crashed, was killed, or could not extend its lease in time"
        ),
        "traceback": None,
        "attempt": attempt,
    }
