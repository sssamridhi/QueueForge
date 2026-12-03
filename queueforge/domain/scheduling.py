"""The scheduler's sweeps (docs/03 section 3.7, docs/04 section 4.6).

Each sweep finds jobs that should have a message in Redis but may not, publishes
their next attempt, and marks them ``QUEUED``. Pure vocabulary: the SQL lives in
the persistence layer and the batching in the services layer.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from enum import Enum

from queueforge.domain.job import JobStatus


class Sweep(str, Enum):
    # PENDING older than the grace period: the API crashed before publishing, or
    # Redis was down at submit time (crash matrix rows 1 and 9).
    PENDING = "pending"
    # RETRYING whose backoff has elapsed.
    RETRY = "retry"
    # QUEUED for longer than the queued timeout: the message was probably lost
    # with Redis (crash matrix row 10). False positives cost a duplicate (R10).
    QUEUED_TIMEOUT = "queued_timeout"

    @property
    def swept_status(self) -> JobStatus:
        return _SWEPT_STATUS[self]


_SWEPT_STATUS = {
    Sweep.PENDING: JobStatus.PENDING,
    Sweep.RETRY: JobStatus.RETRYING,
    Sweep.QUEUED_TIMEOUT: JobStatus.QUEUED,
}


@dataclass(frozen=True)
class DueJob:
    """What a sweep needs to publish a job's next attempt."""

    id: uuid.UUID
    queue: str
    attempts: int

    @property
    def next_attempt(self) -> int:
        return self.attempts + 1


@dataclass(frozen=True)
class ExpiredLease:
    """A RUNNING job whose lease ran out: its attempt is lost (docs/04 section 4.1)."""

    id: uuid.UUID
    attempts: int
    max_attempts: int
    locked_by: str | None
