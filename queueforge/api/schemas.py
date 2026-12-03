"""Request and response models for the HTTP API."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from queueforge.domain.idempotency import canonical_json
from queueforge.domain.job import (
    DEFAULT_QUEUE,
    MAX_MAX_ATTEMPTS,
    MAX_PAYLOAD_BYTES,
    MIN_MAX_ATTEMPTS,
    AttemptOutcome,
    DeadLetter,
    Job,
    JobAttempt,
    JobStatus,
)

JOB_TYPE_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,99}$"
QUEUE_PATTERN = r"^[a-z0-9_-]{1,100}$"


class JobCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    job_type: str = Field(
        pattern=JOB_TYPE_PATTERN,
        description="Name of a registered handler, e.g. `send_email`.",
        examples=["send_email"],
    )
    payload: dict[str, Any] = Field(
        default_factory=dict,
        description=(
            f"Arguments for the handler: a JSON object of at most {MAX_PAYLOAD_BYTES} bytes."
        ),
        examples=[{"to": "user@example.com"}],
    )
    queue: str = Field(default=DEFAULT_QUEUE, pattern=QUEUE_PATTERN)
    max_attempts: int | None = Field(
        default=None,
        ge=MIN_MAX_ATTEMPTS,
        le=MAX_MAX_ATTEMPTS,
        description="Attempts before dead-lettering. Omit for the server default.",
    )

    @field_validator("payload")
    @classmethod
    def _payload_is_bounded_json(cls, payload: dict[str, Any]) -> dict[str, Any]:
        try:
            encoded = canonical_json(payload).encode("utf-8")
        except ValueError as exc:
            raise ValueError(
                "payload must be valid JSON: NaN and Infinity are not allowed"
            ) from exc
        if len(encoded) > MAX_PAYLOAD_BYTES:
            raise ValueError(
                f"payload is {len(encoded)} bytes as JSON; the limit is {MAX_PAYLOAD_BYTES}"
            )
        return payload


class JobOut(BaseModel):
    id: uuid.UUID
    job_type: str
    queue: str
    status: JobStatus
    payload: dict[str, Any]
    result: Any = None
    last_error: dict[str, Any] | None = None
    attempts: int
    max_attempts: int
    idempotency_key: str | None = None
    scheduled_at: datetime | None = None
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None

    @classmethod
    def from_domain(cls, job: Job) -> JobOut:
        return cls.model_validate(job, from_attributes=True)


class AttemptOut(BaseModel):
    attempt_number: int
    worker_id: str
    outcome: AttemptOutcome
    error: dict[str, Any] | None = None
    started_at: datetime
    finished_at: datetime | None = None

    @classmethod
    def from_domain(cls, attempt: JobAttempt) -> AttemptOut:
        return cls.model_validate(attempt, from_attributes=True)


class JobDetailOut(JobOut):
    attempt_history: list[AttemptOut] = Field(default_factory=list)

    @classmethod
    def from_domain_with_attempts(cls, job: Job, attempts: list[JobAttempt]) -> JobDetailOut:
        base = JobOut.from_domain(job).model_dump()
        return cls(**base, attempt_history=[AttemptOut.from_domain(a) for a in attempts])


class DeadLetterOut(BaseModel):
    id: int
    job_id: uuid.UUID
    queue: str
    job_type: str
    reason: str = Field(description="Why the job was dead-lettered, e.g. `max_attempts_exceeded`.")
    attempts: int
    final_error: dict[str, Any] | None = None
    dead_lettered_at: datetime

    @classmethod
    def from_domain(cls, entry: DeadLetter) -> DeadLetterOut:
        return cls.model_validate(entry, from_attributes=True)


class DeadLetterListOut(BaseModel):
    items: list[DeadLetterOut]
    next_cursor: str | None = Field(
        default=None, description="Pass as `cursor` to get the next page. Absent on the last page."
    )


class JobListOut(BaseModel):
    items: list[JobOut]
    next_cursor: str | None = Field(
        default=None, description="Pass as `cursor` to get the next page. Absent on the last page."
    )


class ErrorBody(BaseModel):
    code: str
    message: str
    details: dict[str, Any] | None = None


class ErrorOut(BaseModel):
    error: ErrorBody
