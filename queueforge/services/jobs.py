"""Job use cases: submit, inspect, list."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Any

import structlog
from sqlalchemy.orm import Session

from queueforge import events
from queueforge.domain.idempotency import request_fingerprint
from queueforge.domain.job import Job, JobAttempt, NewJob
from queueforge.persistence import repositories
from queueforge.persistence.repositories import JobFilter, JobPage, KeysetPosition

log = structlog.get_logger("queueforge.services.jobs")


class IdempotencyKeyReusedError(Exception):
    """The key was already used for a request with a different fingerprint."""

    def __init__(self, key: str, existing_job_id: uuid.UUID) -> None:
        super().__init__(f"idempotency key {key!r} was already used for a different request")
        self.key = key
        self.existing_job_id = existing_job_id


@dataclass(frozen=True)
class SubmitJobCommand:
    job_type: str
    payload: dict[str, Any]
    queue: str
    max_attempts: int | None = None
    idempotency_key: str | None = None


@dataclass(frozen=True)
class SubmitResult:
    job: Job
    created: bool


def submit_job(
    session: Session, command: SubmitJobCommand, *, default_max_attempts: int
) -> SubmitResult:
    """Persist a new PENDING job, or return the job an idempotency key already names.

    The insert commits before anything else happens. From M2 the job is then
    published to the queue; a worker that receives the message must find the
    row (docs/01 section 1.6, "commit before enqueue").
    """
    fingerprint = (
        request_fingerprint(
            job_type=command.job_type,
            queue=command.queue,
            payload=command.payload,
            max_attempts=command.max_attempts,
        )
        if command.idempotency_key is not None
        else None
    )
    new = NewJob(
        job_type=command.job_type,
        payload=command.payload,
        queue=command.queue,
        max_attempts=command.max_attempts or default_max_attempts,
        idempotency_key=command.idempotency_key,
        request_fingerprint=fingerprint,
    )

    with session.begin():
        job, created = repositories.insert_job(session, new)

    bound = log.bind(job_id=str(job.id), job_type=job.job_type, queue=job.queue)
    if created:
        bound.info(events.JOB_SUBMITTED, idempotency_key=job.idempotency_key)
        return SubmitResult(job=job, created=True)

    if job.request_fingerprint != fingerprint:
        bound.warning(events.JOB_IDEMPOTENCY_KEY_REUSED, idempotency_key=command.idempotency_key)
        assert command.idempotency_key is not None  # created=False implies a key
        raise IdempotencyKeyReusedError(command.idempotency_key, job.id)

    bound.info(events.JOB_IDEMPOTENT_REPLAY, idempotency_key=job.idempotency_key)
    return SubmitResult(job=job, created=False)


def get_job(session: Session, job_id: uuid.UUID) -> tuple[Job, list[JobAttempt]] | None:
    with session.begin():
        job = repositories.get_job(session, job_id)
        if job is None:
            return None
        return job, repositories.list_attempts(session, job_id)


def list_jobs(
    session: Session, job_filter: JobFilter, *, limit: int, after: KeysetPosition | None
) -> JobPage:
    with session.begin():
        return repositories.list_jobs(session, job_filter, limit=limit, after=after)
