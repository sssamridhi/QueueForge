"""Errors a job handler raises to steer the retry policy.

Any exception that is not a ``NonRetryableError`` counts as retryable: infra
hiccups are the common case, and a deterministic failure simply exhausts its
attempts and lands in the dead-letter queue where a human sees it.
"""

from __future__ import annotations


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
