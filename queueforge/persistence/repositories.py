"""Repository functions: the only code that issues SQL against the job tables.

Every function takes a ``Session`` and runs inside the caller's transaction;
none of them commit. They return domain objects, never ORM rows.
"""

from __future__ import annotations

import uuid
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import (
    BigInteger,
    Interval,
    Row,
    Uuid,
    bindparam,
    delete,
    func,
    insert,
    literal,
    select,
    text,
    tuple_,
    update,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import InstrumentedAttribute, Session
from sqlalchemy.sql.expression import CTE, Select, TextualSelect

from queueforge.domain.job import (
    TERMINAL_STATUSES,
    AttemptOutcome,
    DeadLetter,
    Job,
    JobAttempt,
    JobStatus,
    NewJob,
    WorkerStatus,
)
from queueforge.domain.retry import RetryDecision
from queueforge.domain.scheduling import DueJob, ExpiredLease, Sweep
from queueforge.domain.state_machine import CLAIMABLE_STATUSES, transition
from queueforge.persistence.models import DeadLetterRow, JobAttemptRow, JobRow, WorkerRow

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


def to_job(row: JobRow | Row[Any]) -> Job:
    """From an ORM row or a Core row of ``jobs``: both name their fields after the columns."""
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


def to_attempt(row: JobAttemptRow | Row[Any]) -> JobAttempt:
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


# --- The API's hot path -------------------------------------------------------------
#
# Every submit and every status poll runs these, so they are built once, as Core
# statements with bound parameters. A statement object memoises its cache key, so
# running it again costs only binding the values. Building one per call
# (``.values(**row)``, ``RETURNING JobRow`` through the ORM) spent several
# milliseconds of CPU per request on coercion, cache keys and ORM result handling.
# ``INSERT ... ON CONFLICT`` is SQL text because SQLAlchemy cannot cache its
# PostgreSQL ``insert()`` construct and compiled it on every submit (docs/06 M5).

_jobs = JobRow.metadata.tables[JobRow.__tablename__]
_attempts = JobAttemptRow.metadata.tables[JobAttemptRow.__tablename__]
_INSERT_COLUMNS = (
    "id",
    "job_type",
    "queue",
    "status",
    "payload",
    "max_attempts",
    "idempotency_key",
    "request_fingerprint",
)

_INSERT_JOB = insert(_jobs).returning(*_jobs.c)


def _insert_unless_key_exists() -> TextualSelect:
    """``INSERT ... ON CONFLICT DO NOTHING RETURNING``, typed like the table."""
    columns = ", ".join(_INSERT_COLUMNS)
    values = ", ".join(f":{name}" for name in _INSERT_COLUMNS)
    returning = ", ".join(column.name for column in _jobs.c)
    return (
        text(
            f"INSERT INTO jobs ({columns}) VALUES ({values}) "
            "ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING "
            f"RETURNING {returning}"
        )
        .bindparams(*(bindparam(name, type_=_jobs.c[name].type) for name in _INSERT_COLUMNS))
        .columns(*_jobs.c)
    )


_INSERT_JOB_UNLESS_KEY_EXISTS = _insert_unless_key_exists()
_JOB_BY_ID = select(*_jobs.c).where(_jobs.c.id == bindparam("job_id"))
_JOB_BY_KEY = select(*_jobs.c).where(_jobs.c.idempotency_key == bindparam("key"))
_ATTEMPTS_OF_JOB = (
    select(*_attempts.c)
    .where(_attempts.c.job_id == bindparam("job_id"))
    .order_by(_attempts.c.attempt_number)
)
_MARK_QUEUED = (
    update(_jobs)
    .where(
        _jobs.c.id == bindparam("job_id"),
        _jobs.c.status.in_(bindparam("from_statuses", expanding=True)),
    )
    .values(status=JobStatus.QUEUED)
    .returning(*_jobs.c)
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
        return to_job(session.execute(_INSERT_JOB, _values(new)).one()), True

    for _ in range(_IDEMPOTENT_INSERT_TRIES):
        inserted = session.execute(_INSERT_JOB_UNLESS_KEY_EXISTS, _values(new)).one_or_none()
        if inserted is not None:
            return to_job(inserted), True
        existing = find_by_idempotency_key(session, new.idempotency_key)
        if existing is not None:
            return existing, False
    raise RepositoryError(
        f"idempotency key {new.idempotency_key!r} kept conflicting with a row that then vanished"
    )


def find_by_idempotency_key(session: Session, key: str) -> Job | None:
    row = session.execute(_JOB_BY_KEY, {"key": key}).one_or_none()
    return to_job(row) if row is not None else None


def get_job(session: Session, job_id: uuid.UUID) -> Job | None:
    row = session.execute(_JOB_BY_ID, {"job_id": job_id}).one_or_none()
    return to_job(row) if row is not None else None


def list_attempts(session: Session, job_id: uuid.UUID) -> list[JobAttempt]:
    return [to_attempt(row) for row in session.execute(_ATTEMPTS_OF_JOB, {"job_id": job_id})]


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
    row = session.execute(
        _MARK_QUEUED, {"job_id": job_id, "from_statuses": list(from_statuses)}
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
    """Compare-and-set ``PENDING|QUEUED|RETRYING -> RUNNING`` fenced by the attempt number.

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


def _failure_values(decision: RetryDecision, error: dict[str, Any]) -> dict[str, object]:
    """Job columns for a failed attempt under ``decision``."""
    values: dict[str, object] = {"last_error": error}
    if decision.status is JobStatus.RETRYING:
        if decision.delay_seconds is None:
            raise ValueError("a RETRYING decision needs a delay")
        # The caller drew the jitter; Postgres sets the deadline (R9).
        delay = literal(timedelta(seconds=decision.delay_seconds), Interval)
        values["scheduled_at"] = func.now() + delay
    else:
        values["finished_at"] = func.now()
    return values


def _insert_dead_letter(
    session: Session, job: Job, decision: RetryDecision, error: dict[str, Any]
) -> None:
    session.execute(
        pg_insert(DeadLetterRow).values(
            job_id=job.id,
            queue=job.queue,
            job_type=job.job_type,
            reason=decision.dead_letter_reason or "unknown",
            attempts=job.attempts,
            final_error=error,
        )
    )


def fail_job(
    session: Session,
    job_id: uuid.UUID,
    *,
    attempt: int,
    worker_id: str,
    error: dict[str, Any],
    decision: RetryDecision,
) -> Job | None:
    """Record a failed attempt and apply the retry decision (docs/04 section 4.4).

    One fenced transaction: the attempt row, the job's new status and, when the
    job is dead-lettered, its ``dead_letters`` row. If the fence matches nothing
    the lease was lost and none of it is written.
    """
    job = _finish(
        session,
        job_id=job_id,
        attempt=attempt,
        worker_id=worker_id,
        target=decision.status,
        outcome=AttemptOutcome.FAILED,
        job_values=_failure_values(decision, error),
        attempt_error=error,
        counter="failed_count",
    )
    if job is not None and decision.status is JobStatus.DEAD_LETTERED:
        _insert_dead_letter(session, job, decision, error)
    return job


def extend_lease(
    session: Session, job_id: uuid.UUID, *, attempt: int, worker_id: str, lease: timedelta
) -> bool:
    """Push the lease out by ``lease`` from now. False means the lease is gone (R7, R8).

    Deliberately does not require the old lease to be unexpired: reviving a
    lease nobody has reclaimed yet is harmless (R15, docs/06 M4).
    """
    result = session.execute(
        update(JobRow)
        .where(
            JobRow.id == job_id,
            JobRow.status == JobStatus.RUNNING,
            JobRow.locked_by == worker_id,
            JobRow.attempts == attempt,
        )
        .values(lease_expires_at=func.now() + lease),
        execution_options={"synchronize_session": False},
    )
    return int(result.rowcount) == 1  # type: ignore[attr-defined]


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


def mark_worker_draining(session: Session, worker_id: str) -> None:
    session.execute(
        update(WorkerRow)
        .where(WorkerRow.id == worker_id, WorkerRow.status == WorkerStatus.ALIVE)
        .values(status=WorkerStatus.DRAINING)
    )


def heartbeat(session: Session, worker_id: str) -> str:
    """Refresh ``last_heartbeat_at``. Returns ``"ok"``, ``"revived"`` when the
    dead-worker sweep had declared this live worker dead, or ``"missing"``."""
    beat = session.execute(
        update(WorkerRow)
        .where(WorkerRow.id == worker_id, WorkerRow.status != WorkerStatus.DEAD)
        .values(last_heartbeat_at=func.now())
    )
    if int(beat.rowcount):  # type: ignore[attr-defined]
        return "ok"
    revived = session.execute(
        update(WorkerRow)
        .where(WorkerRow.id == worker_id, WorkerRow.status == WorkerStatus.DEAD)
        .values(status=WorkerStatus.ALIVE, stopped_at=None, last_heartbeat_at=func.now())
    )
    return "revived" if int(revived.rowcount) else "missing"  # type: ignore[attr-defined]


def mark_dead_workers(session: Session, *, dead_after: timedelta) -> list[str]:
    """Workers whose heartbeat is older than ``dead_after`` become ``dead`` (R12).

    Only the workers table changes. Jobs belong to their lease, not to a worker
    row: a worker wrongly declared dead keeps its job until the lease expires.
    """
    return list(
        session.scalars(
            update(WorkerRow)
            .where(
                WorkerRow.status.in_([WorkerStatus.ALIVE, WorkerStatus.DRAINING]),
                WorkerRow.last_heartbeat_at < func.now() - literal(dead_after, Interval),
            )
            .values(status=WorkerStatus.DEAD, stopped_at=func.now(), current_job_id=None)
            .returning(WorkerRow.id)
        )
    )


def live_worker_ids(session: Session, worker_ids: Sequence[str]) -> set[str]:
    if not worker_ids:
        return set()
    return set(
        session.scalars(
            select(WorkerRow.id).where(
                WorkerRow.id.in_(list(worker_ids)),
                WorkerRow.status.in_([WorkerStatus.ALIVE, WorkerStatus.DRAINING]),
            )
        )
    )


# --- Lease expiry (docs/06 M4) ------------------------------------------------------


def lock_expired_leases(session: Session, *, limit: int) -> list[ExpiredLease]:
    """Lock RUNNING jobs whose lease has expired, oldest expiry first (R13)."""
    rows = session.execute(
        select(JobRow.id, JobRow.attempts, JobRow.max_attempts, JobRow.locked_by)
        .where(JobRow.status == JobStatus.RUNNING, JobRow.lease_expires_at < func.now())
        .order_by(JobRow.lease_expires_at)
        .limit(limit)
        .with_for_update(skip_locked=True)
    ).all()
    return [
        ExpiredLease(
            id=row.id, attempts=row.attempts, max_attempts=row.max_attempts, locked_by=row.locked_by
        )
        for row in rows
    ]


def expire_lease(
    session: Session, lease: ExpiredLease, *, decision: RetryDecision, error: dict[str, Any]
) -> Job | None:
    """Record attempt ``lease.attempts`` as lost and apply ``decision``.

    Fenced on the attempt and on the lease still being expired, so a worker that
    extended or finished in the meantime wins and this writes nothing (R13, R15).
    """
    transition(JobStatus.RUNNING, decision.status)
    row = session.scalars(
        update(JobRow)
        .where(
            JobRow.id == lease.id,
            JobRow.status == JobStatus.RUNNING,
            JobRow.attempts == lease.attempts,
            JobRow.lease_expires_at < func.now(),
        )
        .values(
            status=decision.status,
            locked_by=None,
            locked_at=None,
            lease_expires_at=None,
            **_failure_values(decision, error),
        )
        .returning(JobRow),
        execution_options={"synchronize_session": False},
    ).one_or_none()
    if row is None:
        return None
    session.execute(
        update(JobAttemptRow)
        .where(
            JobAttemptRow.job_id == lease.id,
            JobAttemptRow.attempt_number == lease.attempts,
            JobAttemptRow.outcome == AttemptOutcome.RUNNING,
        )
        .values(outcome=AttemptOutcome.LOST, error=error, finished_at=func.now())
    )
    if lease.locked_by is not None:
        session.execute(
            update(WorkerRow)
            .where(WorkerRow.id == lease.locked_by, WorkerRow.current_job_id == lease.id)
            .values(current_job_id=None)
        )
    job = to_job(row)
    if decision.status is JobStatus.DEAD_LETTERED:
        _insert_dead_letter(session, job, decision, error)
    return job


# --- Retention (docs/06 M5) ---------------------------------------------------------


def _terminal_only(statuses: Sequence[JobStatus]) -> list[JobStatus]:
    chosen = list(statuses)
    if not chosen or not set(chosen) <= TERMINAL_STATUSES:
        raise ValueError(f"purge deletes terminal jobs only, got {sorted(s.value for s in chosen)}")
    return chosen


def _purgeable_jobs(statuses: Sequence[JobStatus], older_than: timedelta) -> tuple[Any, ...]:
    return (
        JobRow.status.in_(_terminal_only(statuses)),
        JobRow.finished_at < func.now() - literal(older_than, Interval),
    )


def _locked_batch(query: Select[Any]) -> CTE:
    """``WITH batch AS MATERIALIZED (query FOR UPDATE SKIP LOCKED)``, for a DELETE.

    Not ``DELETE ... WHERE id IN (SELECT ... LIMIT n FOR UPDATE SKIP LOCKED)``: the
    planner may run that subquery as the inner side of a nested-loop semi-join,
    once per outer row, and each run skips the rows this statement has already
    deleted, so ``LIMIT n`` applies per run and the "batch" becomes every eligible
    row (found in M5 by the R20 test, docs/06). A materialized CTE runs once.
    """
    return query.with_for_update(skip_locked=True).cte("batch").prefix_with("MATERIALIZED")


def purge_jobs(
    session: Session, *, statuses: Sequence[JobStatus], older_than: timedelta, limit: int
) -> Counter[JobStatus]:
    """Delete up to ``limit`` terminal jobs in ``statuses`` that finished more than
    ``older_than`` ago, oldest first. Their attempts and dead letters go with them
    (``ON DELETE CASCADE``). Returns how many of each status were deleted.

    The batch is selected ``FOR UPDATE SKIP LOCKED``: a row someone else holds is
    left for the next run (R19), and concurrent purges take disjoint batches
    (R20). The ``DELETE`` names the statuses again, like every status write.
    """
    batch = _locked_batch(
        select(JobRow.id)
        .where(*_purgeable_jobs(statuses, older_than))
        .order_by(JobRow.finished_at)
        .limit(limit)
    )
    deleted = session.scalars(
        delete(JobRow)
        .where(JobRow.id.in_(select(batch.c.id)), JobRow.status.in_(list(statuses)))
        .returning(JobRow.status)
    )
    return Counter(deleted)


def count_purgeable_jobs(
    session: Session, *, statuses: Sequence[JobStatus], older_than: timedelta
) -> Counter[JobStatus]:
    rows = session.execute(
        select(JobRow.status, func.count())
        .where(*_purgeable_jobs(statuses, older_than))
        .group_by(JobRow.status)
    )
    return Counter({status: int(count) for status, count in rows})


def _purgeable_workers(older_than: timedelta) -> tuple[Any, ...]:
    return (
        WorkerRow.status == WorkerStatus.DEAD,
        WorkerRow.last_heartbeat_at < func.now() - literal(older_than, Interval),
    )


def purge_dead_workers(session: Session, *, older_than: timedelta, limit: int) -> int:
    """Delete up to ``limit`` dead worker rows silent for more than ``older_than``.

    A worker that was only presumed dead and is still running finds its row
    missing at its next heartbeat and registers again (M4). Jobs refer to
    workers by ``locked_by`` text, not a foreign key, so nothing cascades.
    """
    batch = _locked_batch(
        select(WorkerRow.id)
        .where(*_purgeable_workers(older_than))
        .order_by(WorkerRow.last_heartbeat_at)
        .limit(limit)
    )
    deleted = session.scalars(
        delete(WorkerRow)
        .where(WorkerRow.id.in_(select(batch.c.id)), WorkerRow.status == WorkerStatus.DEAD)
        .returning(WorkerRow.id)
    )
    return len(deleted.all())


def count_purgeable_workers(session: Session, *, older_than: timedelta) -> int:
    return int(
        session.scalar(
            select(func.count()).select_from(WorkerRow).where(*_purgeable_workers(older_than))
        )
        or 0
    )


# --- Scheduler sweeps (docs/06 M3) -----------------------------------------------


def lock_due_jobs(
    session: Session,
    sweep: Sweep,
    *,
    limit: int,
    pending_grace: timedelta,
    queued_timeout: timedelta,
) -> list[DueJob]:
    """Lock up to ``limit`` jobs the sweep should publish, oldest first.

    ``FOR UPDATE SKIP LOCKED`` gives concurrent scheduler replicas disjoint
    batches (R4). The locks are held until the caller's transaction ends, so the
    caller publishes and marks ``QUEUED`` inside the same transaction. Every
    comparison is against the database clock (R9).
    """
    status = sweep.swept_status
    age_column: InstrumentedAttribute[datetime] | InstrumentedAttribute[datetime | None]
    if sweep is Sweep.PENDING:
        age_column = JobRow.updated_at
        due = JobRow.updated_at < func.now() - literal(pending_grace, Interval)
    elif sweep is Sweep.RETRY:
        age_column = JobRow.scheduled_at
        due = JobRow.scheduled_at <= func.now()
    else:
        age_column = JobRow.updated_at
        due = JobRow.updated_at < func.now() - literal(queued_timeout, Interval)

    rows = session.execute(
        select(JobRow.id, JobRow.queue, JobRow.attempts)
        .where(JobRow.status == status, due)
        .order_by(age_column)
        .limit(limit)
        .with_for_update(skip_locked=True)
    ).all()
    return [DueJob(id=row.id, queue=row.queue, attempts=row.attempts) for row in rows]


def requeue(session: Session, job_ids: Sequence[uuid.UUID], *, from_status: JobStatus) -> int:
    """``from_status -> QUEUED`` for jobs a sweep just published. Returns rows updated.

    The caller holds these rows' locks, so the guard cannot fail today; it is
    kept because every status write names the status it expects. For
    ``QUEUED -> QUEUED`` the update only refreshes ``updated_at`` (via the
    trigger), which restarts the queued-timeout clock (R10).
    """
    transition(from_status, JobStatus.QUEUED)
    if not job_ids:
        return 0
    result = session.execute(
        update(JobRow)
        .where(JobRow.id.in_(list(job_ids)), JobRow.status == from_status)
        .values(status=JobStatus.QUEUED),
        execution_options={"synchronize_session": False},
    )
    return int(result.rowcount)  # type: ignore[attr-defined]


# --- Dead letters -------------------------------------------------------------------


@dataclass(frozen=True)
class DeadLetterFilter:
    job_type: str | None = None
    queue: str | None = None


@dataclass(frozen=True)
class DeadLetterPosition:
    """The (dead_lettered_at, id) of the last entry on the previous page."""

    dead_lettered_at: datetime
    id: int


@dataclass(frozen=True)
class DeadLetterPage:
    items: list[DeadLetter]
    next_position: DeadLetterPosition | None


def to_dead_letter(row: DeadLetterRow) -> DeadLetter:
    return DeadLetter(
        id=row.id,
        job_id=row.job_id,
        queue=row.queue,
        job_type=row.job_type,
        reason=row.reason,
        attempts=row.attempts,
        final_error=row.final_error,
        dead_lettered_at=row.dead_lettered_at,
        replayed_at=row.replayed_at,
    )


def list_dead_letters(
    session: Session,
    dl_filter: DeadLetterFilter,
    *,
    limit: int,
    after: DeadLetterPosition | None = None,
) -> DeadLetterPage:
    """Active entries (not replayed), newest first, keyset-paginated."""
    if limit < 1:
        raise ValueError("limit must be >= 1")
    statement = select(DeadLetterRow).where(DeadLetterRow.replayed_at.is_(None))
    if dl_filter.job_type is not None:
        statement = statement.where(DeadLetterRow.job_type == dl_filter.job_type)
    if dl_filter.queue is not None:
        statement = statement.where(DeadLetterRow.queue == dl_filter.queue)
    if after is not None:
        statement = statement.where(
            tuple_(DeadLetterRow.dead_lettered_at, DeadLetterRow.id)
            < tuple_(
                literal(after.dead_lettered_at, DeadLetterRow.dead_lettered_at.type),
                literal(after.id, BigInteger),
            )
        )
    statement = statement.order_by(
        DeadLetterRow.dead_lettered_at.desc(), DeadLetterRow.id.desc()
    ).limit(limit + 1)

    rows = list(session.scalars(statement))
    items = [to_dead_letter(row) for row in rows[:limit]]
    next_position = (
        DeadLetterPosition(dead_lettered_at=items[-1].dead_lettered_at, id=items[-1].id)
        if len(rows) > limit and items
        else None
    )
    return DeadLetterPage(items=items, next_position=next_position)
