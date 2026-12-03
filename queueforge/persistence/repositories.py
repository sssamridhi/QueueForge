"""Repository functions: the only code that issues SQL against the job tables.

Every function takes a ``Session`` and runs inside the caller's transaction;
none of them commit. They return domain objects, never ORM rows.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import Uuid, func, literal, select, tuple_, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from queueforge.domain.job import (
    AttemptOutcome,
    Job,
    JobAttempt,
    JobStatus,
    NewJob,
    WorkerStatus,
)
from queueforge.domain.state_machine import CLAIMABLE_STATUSES, transition
from queueforge.persistence.models import JobAttemptRow, JobRow, WorkerRow

# Re-reading after an idempotency conflict only fails if the conflicting row was
# deleted in between, which needs a purge racing a submit. Bounded retry.
_IDEMPOTENT_INSERT_TRIES = 3


class RepositoryError(RuntimeError):
    pass


@dataclass(frozen=True)
class JobFilter:
    statuses: Sequence[JobStatus] = ()
    job_type: str | None = None
    queue: str | None = None


@dataclass(frozen=True)
class KeysetPosition:
    """The (created_at, id) of the last row on the previous page."""

    created_at: datetime
    id: uuid.UUID


@dataclass(frozen=True)
class JobPage:
    items: list[Job]
    next_position: KeysetPosition | None


def to_job(row: JobRow) -> Job:
    return Job(
        id=row.id,
        job_type=row.job_type,
        queue=row.queue,
        status=JobStatus(row.status),
        payload=row.payload,
        result=row.result,
        last_error=row.last_error,
        attempts=row.attempts,
        max_attempts=row.max_attempts,
        priority=row.priority,
        idempotency_key=row.idempotency_key,
        request_fingerprint=row.request_fingerprint,
        scheduled_at=row.scheduled_at,
        locked_by=row.locked_by,
        locked_at=row.locked_at,
        lease_expires_at=row.lease_expires_at,
        created_at=row.created_at,
        updated_at=row.updated_at,
        started_at=row.started_at,
        finished_at=row.finished_at,
    )


def to_attempt(row: JobAttemptRow) -> JobAttempt:
    return JobAttempt(
        id=row.id,
        job_id=row.job_id,
        attempt_number=row.attempt_number,
        worker_id=row.worker_id,
        outcome=AttemptOutcome(row.outcome),
        error=row.error,
        started_at=row.started_at,
        finished_at=row.finished_at,
    )


def _values(new: NewJob) -> dict[str, object]:
    return {
        "id": new.id,
        "job_type": new.job_type,
        "queue": new.queue,
        "status": JobStatus.PENDING,
        "payload": new.payload,
        "max_attempts": new.max_attempts,
        "idempotency_key": new.idempotency_key,
        "request_fingerprint": new.request_fingerprint,
    }


def insert_job(session: Session, new: NewJob) -> tuple[Job, bool]:
    """Insert a PENDING job. Returns ``(job, created)``.

    Without an idempotency key this is a plain insert and ``created`` is True.

    With a key, it is ``INSERT ... ON CONFLICT DO NOTHING RETURNING``: no row
    back means another transaction already committed (or was committing) a job
    with that key; Postgres made this statement wait for it, so the follow-up
    read sees it. Returns ``(existing_job, False)``. See docs/06 M1, race R5.
    """
    if new.idempotency_key is None:
        row = session.scalars(pg_insert(JobRow).values(**_values(new)).returning(JobRow)).one()
        return to_job(row), True

    for _ in range(_IDEMPOTENT_INSERT_TRIES):
        statement = (
            pg_insert(JobRow)
            .values(**_values(new))
            .on_conflict_do_nothing(
                index_elements=[JobRow.idempotency_key],
                index_where=JobRow.idempotency_key.is_not(None),
            )
            .returning(JobRow)
        )
        inserted = session.scalars(statement).one_or_none()
        if inserted is not None:
            return to_job(inserted), True
        existing = find_by_idempotency_key(session, new.idempotency_key)
        if existing is not None:
            return existing, False
    raise RepositoryError(
        f"idempotency key {new.idempotency_key!r} kept conflicting with a row that then vanished"
    )


def find_by_idempotency_key(session: Session, key: str) -> Job | None:
    row = session.scalars(select(JobRow).where(JobRow.idempotency_key == key)).one_or_none()
    return to_job(row) if row is not None else None


def get_job(session: Session, job_id: uuid.UUID) -> Job | None:
    row = session.get(JobRow, job_id, populate_existing=True)
    return to_job(row) if row is not None else None


def list_attempts(session: Session, job_id: uuid.UUID) -> list[JobAttempt]:
    rows = session.scalars(
        select(JobAttemptRow)
        .where(JobAttemptRow.job_id == job_id)
        .order_by(JobAttemptRow.attempt_number)
    )
    return [to_attempt(row) for row in rows]


def list_jobs(
    session: Session,
    job_filter: JobFilter,
    *,
    limit: int,
    after: KeysetPosition | None = None,
) -> JobPage:
    """Newest first, keyset-paginated on ``(created_at, id)``.

    The cursor is the full pair compared as a row value: many jobs created in
    one transaction share ``created_at`` (``now()`` is the transaction start),
    so ``created_at`` alone would skip or repeat rows at a page boundary.
    """
    if limit < 1:
        raise ValueError("limit must be >= 1")

    statement = select(JobRow)
    if job_filter.statuses:
        statement = statement.where(JobRow.status.in_(list(job_filter.statuses)))
    if job_filter.job_type is not None:
        statement = statement.where(JobRow.job_type == job_filter.job_type)
    if job_filter.queue is not None:
        statement = statement.where(JobRow.queue == job_filter.queue)
    if after is not None:
        statement = statement.where(
            tuple_(JobRow.created_at, JobRow.id)
            < tuple_(literal(after.created_at, JobRow.created_at.type), literal(after.id, Uuid))
        )
    statement = statement.order_by(JobRow.created_at.desc(), JobRow.id.desc()).limit(limit + 1)

    rows = list(session.scalars(statement))
    items = [to_job(row) for row in rows[:limit]]
    has_more = len(rows) > limit
    next_position = (
        KeysetPosition(created_at=items[-1].created_at, id=items[-1].id)
        if has_more and items
        else None
    )
    return JobPage(items=items, next_position=next_position)


# --- Claim protocol (docs/03 section 3.4) -----------------------------------------
#
# Every status write below names the status it expects in its WHERE clause, and
# the worker-side writes also name the owner and the attempt. Zero rows updated
# is a normal answer ("someone else got there first"), never an error.


def _expect_transition(sources: Sequence[JobStatus], target: JobStatus) -> None:
    for source in sources:
        transition(source, target)


def mark_queued(
    session: Session,
    job_id: uuid.UUID,
    *,
    from_statuses: Sequence[JobStatus] = (JobStatus.PENDING,),
) -> Job | None:
    """``status -> QUEUED`` only if the job is still in one of ``from_statuses``.

    R1: the API marks QUEUED after publishing, by which time a fast worker may
    already have claimed or finished the job. The guard makes that a no-op.
    """
    _expect_transition(from_statuses, JobStatus.QUEUED)
    row = session.scalars(
        update(JobRow)
        .where(JobRow.id == job_id, JobRow.status.in_(list(from_statuses)))
        .values(status=JobStatus.QUEUED)
        .returning(JobRow),
        execution_options={"synchronize_session": False},
    ).one_or_none()
    return to_job(row) if row is not None else None


def claim_job(
    session: Session,
    job_id: uuid.UUID,
    *,
    message_attempt: int,
    worker_id: str,
    lease: timedelta,
) -> Job | None:
    """Compare-and-set ``PENDING|QUEUED -> RUNNING`` fenced by the attempt number.

    Returns the claimed job, or None if the message is a duplicate (R2) or
    stale (R3). Also inserts the ``job_attempts`` row in the same transaction;
    its unique key is the backstop if the fence were ever bypassed.
    """
    row = session.scalars(
        update(JobRow)
        .where(
            JobRow.id == job_id,
            JobRow.status.in_(list(CLAIMABLE_STATUSES)),
            JobRow.attempts == message_attempt - 1,
        )
        .values(
            status=JobStatus.RUNNING,
            attempts=JobRow.attempts + 1,
            locked_by=worker_id,
            locked_at=func.now(),
            lease_expires_at=func.now() + lease,
            started_at=func.coalesce(JobRow.started_at, func.now()),
        )
        .returning(JobRow),
        execution_options={"synchronize_session": False},
    ).one_or_none()
    if row is None:
        return None
    session.execute(
        pg_insert(JobAttemptRow).values(
            job_id=job_id, attempt_number=row.attempts, worker_id=worker_id
        )
    )
    session.execute(
        update(WorkerRow).where(WorkerRow.id == worker_id).values(current_job_id=job_id)
    )
    return to_job(row)


def _finish(
    session: Session,
    *,
    job_id: uuid.UUID,
    attempt: int,
    worker_id: str,
    target: JobStatus,
    outcome: AttemptOutcome,
    job_values: dict[str, object],
    attempt_error: dict[str, Any] | None,
    counter: str,
) -> Job | None:
    """Fenced ``RUNNING -> target``: only the owner of this exact attempt may write it.

    Zero rows means the lease was lost and the job may belong to someone else
    now (R13); the caller discards its result.
    """
    transition(JobStatus.RUNNING, target)
    row = session.scalars(
        update(JobRow)
        .where(
            JobRow.id == job_id,
            JobRow.status == JobStatus.RUNNING,
            JobRow.locked_by == worker_id,
            JobRow.attempts == attempt,
        )
        .values(
            status=target,
            locked_by=None,
            locked_at=None,
            lease_expires_at=None,
            **job_values,
        )
        .returning(JobRow),
        execution_options={"synchronize_session": False},
    ).one_or_none()
    if row is None:
        return None
    session.execute(
        update(JobAttemptRow)
        .where(
            JobAttemptRow.job_id == job_id,
            JobAttemptRow.attempt_number == attempt,
            JobAttemptRow.outcome == AttemptOutcome.RUNNING,
        )
        .values(outcome=outcome, error=attempt_error, finished_at=func.now())
    )
    column = getattr(WorkerRow, counter)
    session.execute(
        update(WorkerRow)
        .where(WorkerRow.id == worker_id)
        .values({counter: column + 1, "current_job_id": None})
    )
    return to_job(row)


def complete_job(
    session: Session, job_id: uuid.UUID, *, attempt: int, worker_id: str, result: Any
) -> Job | None:
    return _finish(
        session,
        job_id=job_id,
        attempt=attempt,
        worker_id=worker_id,
        target=JobStatus.SUCCEEDED,
        outcome=AttemptOutcome.SUCCEEDED,
        job_values={"result": result, "finished_at": func.now()},
        attempt_error=None,
        counter="succeeded_count",
    )


def fail_job(
    session: Session,
    job_id: uuid.UUID,
    *,
    attempt: int,
    worker_id: str,
    error: dict[str, Any],
) -> Job | None:
    """Terminal failure. M3 replaces the fixed FAILED target with the retry decision."""
    return _finish(
        session,
        job_id=job_id,
        attempt=attempt,
        worker_id=worker_id,
        target=JobStatus.FAILED,
        outcome=AttemptOutcome.FAILED,
        job_values={"last_error": error, "finished_at": func.now()},
        attempt_error=error,
        counter="failed_count",
    )


# --- Workers ----------------------------------------------------------------------


def register_worker(
    session: Session, *, worker_id: str, hostname: str, pid: int, queues: Sequence[str]
) -> None:
    """Insert the worker as alive. Idempotent, so ``Worker.start`` may retry after a
    commit whose acknowledgement was lost without tripping over its own row."""
    insert = pg_insert(WorkerRow).values(
        id=worker_id, hostname=hostname, pid=pid, queues=list(queues)
    )
    session.execute(
        insert.on_conflict_do_update(
            index_elements=[WorkerRow.id],
            set_={
                "hostname": insert.excluded.hostname,
                "pid": insert.excluded.pid,
                "queues": insert.excluded.queues,
                "status": WorkerStatus.ALIVE,
                "last_heartbeat_at": func.now(),
                "stopped_at": None,
            },
        )
    )


def mark_worker_stopped(session: Session, worker_id: str) -> None:
    session.execute(
        update(WorkerRow)
        .where(WorkerRow.id == worker_id)
        .values(status=WorkerStatus.DEAD, stopped_at=func.now(), current_job_id=None)
    )
