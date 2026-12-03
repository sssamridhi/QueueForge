"""Job use cases: submit (insert, publish, mark QUEUED), inspect, list."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import structlog
from sqlalchemy.exc import InterfaceError, OperationalError
from sqlalchemy.orm import Session

from queueforge import events
from queueforge.domain.idempotency import request_fingerprint
from queueforge.domain.job import Job, JobAttempt, JobStatus, NewJob
from queueforge.persistence import repositories
from queueforge.persistence.repositories import (
    DeadLetterFilter,
    DeadLetterPage,
    DeadLetterPosition,
    JobFilter,
    JobPage,
    KeysetPosition,
)
from queueforge.queue.protocol import Queue, QueueUnavailableError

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
    session: Session, queue: Queue, command: SubmitJobCommand, *, default_max_attempts: int
) -> SubmitResult:
    """Persist a new job and hand it to the queue, or return the job a key already names.

    Order matters (docs/01 section 1.6): the insert commits before publishing, so
    a worker that receives the message always finds the row. An idempotent
    replay does not publish again.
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
        return SubmitResult(job=enqueue(session, queue, job), created=True)

    if job.request_fingerprint != fingerprint:
        bound.warning(events.JOB_IDEMPOTENCY_KEY_REUSED, idempotency_key=command.idempotency_key)
        assert command.idempotency_key is not None  # created=False implies a key
        raise IdempotencyKeyReusedError(command.idempotency_key, job.id)

    bound.info(events.JOB_IDEMPOTENT_REPLAY, idempotency_key=job.idempotency_key)
    return SubmitResult(job=job, created=False)


def enqueue(
    session: Session,
    queue: Queue,
    job: Job,
    *,
    from_statuses: Sequence[JobStatus] = (JobStatus.PENDING,),
) -> Job:
    """Publish the job's next attempt, then mark it QUEUED. Returns the job as it now is.

    Publish first (docs/01 principle 6): a crash in between leaves a message
    for a PENDING job, which workers may claim, rather than a QUEUED job with
    no message. Neither step failing loses the job: it is already committed.

    - Queue unreachable: the job stays in its current status; the scheduler's
      sweeps publish it later (crash matrix rows 1 and 9).
    - Marking QUEUED finds nothing to update (R1): a worker already claimed the
      job, possibly finished it. The job is re-read and returned as it is.
    - Marking QUEUED fails on a database error: the message is out and workers
      claim from PENDING (crash matrix row 2).
    """
    attempt = job.attempts + 1
    bound = log.bind(job_id=str(job.id), queue=job.queue, attempt=attempt)
    try:
        message_id = queue.publish(job.queue, job.id, attempt)
    except QueueUnavailableError as exc:
        bound.warning(events.JOB_ENQUEUE_DEFERRED, reason="queue_unavailable", error=str(exc))
        return job

    try:
        with session.begin():
            queued = repositories.mark_queued(session, job.id, from_statuses=from_statuses)
            current = queued if queued is not None else repositories.get_job(session, job.id)
    except (OperationalError, InterfaceError) as exc:
        bound.warning(events.JOB_ENQUEUE_DEFERRED, reason="mark_queued_failed", error=str(exc))
        return job

    bound.info(events.JOB_ENQUEUED, message_id=message_id, marked_queued=queued is not None)
    return current if current is not None else job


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


def list_dead_letters(
    session: Session,
    dl_filter: DeadLetterFilter,
    *,
    limit: int,
    after: DeadLetterPosition | None,
) -> DeadLetterPage:
    with session.begin():
        return repositories.list_dead_letters(session, dl_filter, limit=limit, after=after)
