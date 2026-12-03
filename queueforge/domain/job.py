"""Job entity and the value objects around it.

Enums mix in ``str`` so their ``.value`` round-trips through JSON and the
database unchanged. Python 3.11+ changed how ``format()`` renders mixed-in
enums, so code always uses ``.value`` explicitly rather than relying on str().
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any

DEFAULT_QUEUE = "default"
MAX_PAYLOAD_BYTES = 64 * 1024
MAX_RESULT_BYTES = 64 * 1024
MIN_MAX_ATTEMPTS = 1
MAX_MAX_ATTEMPTS = 50


class JobStatus(str, Enum):
    PENDING = "PENDING"
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    RETRYING = "RETRYING"
    DEAD_LETTERED = "DEAD_LETTERED"

    @property
    def is_terminal(self) -> bool:
        return self in TERMINAL_STATUSES


TERMINAL_STATUSES: frozenset[JobStatus] = frozenset(
    {JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.DEAD_LETTERED}
)


class AttemptOutcome(str, Enum):
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    LOST = "lost"


class WorkerStatus(str, Enum):
    ALIVE = "alive"
    DRAINING = "draining"
    DEAD = "dead"


@dataclass(frozen=True)
class NewJob:
    """Everything needed to insert a job. The database fills in the rest."""

    job_type: str
    payload: dict[str, Any]
    queue: str = DEFAULT_QUEUE
    max_attempts: int = 5
    idempotency_key: str | None = None
    request_fingerprint: str | None = None
    id: uuid.UUID = field(default_factory=uuid.uuid4)

    def __post_init__(self) -> None:
        if not MIN_MAX_ATTEMPTS <= self.max_attempts <= MAX_MAX_ATTEMPTS:
            raise ValueError(
                f"max_attempts must be in [{MIN_MAX_ATTEMPTS}, {MAX_MAX_ATTEMPTS}], "
                f"got {self.max_attempts}"
            )
        if (self.idempotency_key is None) != (self.request_fingerprint is None):
            raise ValueError("idempotency_key and request_fingerprint go together")


@dataclass(frozen=True)
class Job:
    id: uuid.UUID
    job_type: str
    queue: str
    status: JobStatus
    payload: dict[str, Any]
    result: Any
    last_error: dict[str, Any] | None
    attempts: int
    max_attempts: int
    priority: int
    idempotency_key: str | None
    request_fingerprint: str | None
    scheduled_at: datetime | None
    locked_by: str | None
    locked_at: datetime | None
    lease_expires_at: datetime | None
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


@dataclass(frozen=True)
class JobAttempt:
    id: int
    job_id: uuid.UUID
    attempt_number: int
    worker_id: str
    outcome: AttemptOutcome
    error: dict[str, Any] | None
    started_at: datetime
    finished_at: datetime | None


@dataclass(frozen=True)
class DeadLetter:
    """A job that exhausted its retries (docs/04 section 4.5). ``replayed_at`` is
    set when an operator replays it; until then the entry is active."""

    id: int
    job_id: uuid.UUID
    queue: str
    job_type: str
    reason: str
    attempts: int
    final_error: dict[str, Any] | None
    dead_lettered_at: datetime
    replayed_at: datetime | None
