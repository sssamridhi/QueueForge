"""Job execution bookkeeping for workers: claim, record the outcome, register.

The worker loop depends only on the ``JobStore`` protocol, so it can be unit
tested against an in-memory fake. ``SqlJobStore`` is the real implementation:
each method is one short transaction, and connection-level database errors
surface as ``StoreUnavailableError`` so the worker can retry without knowing
anything about SQLAlchemy.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Protocol

from sqlalchemy.exc import InterfaceError, OperationalError
from sqlalchemy.orm import Session, sessionmaker

from queueforge.domain.job import Job, JobStatus
from queueforge.domain.retry import RetryDecision
from queueforge.persistence import repositories


class StoreUnavailableError(RuntimeError):
    """The database could not be reached or the transaction was aborted; safe to retry."""


@dataclass(frozen=True)
class ClaimResult:
    """``job`` is set when the claim succeeded. Otherwise ``current_status`` and
    ``current_attempts`` describe the row that refused it (None if it is missing),
    so the worker can log a duplicate (R2) apart from a stale delivery (R3)."""

    job: Job | None
    current_status: JobStatus | None = None
    current_attempts: int | None = None


class JobStore(Protocol):
    def register_worker(
        self, worker_id: str, *, hostname: str, pid: int, queues: Sequence[str]
    ) -> None: ...

    def mark_worker_stopped(self, worker_id: str) -> None: ...

    def mark_worker_draining(self, worker_id: str) -> None: ...

    def heartbeat(self, worker_id: str) -> str:
        """``"ok"``, ``"revived"`` (the dead-worker sweep had given up on us) or
        ``"missing"`` (the row is gone)."""
        ...

    def extend_lease(self, job: Job, *, worker_id: str) -> bool:
        """False when the lease is gone (R7, R8): stop and let the outcome be fenced."""
        ...

    def claim(self, job_id: uuid.UUID, *, attempt: int, worker_id: str) -> ClaimResult: ...

    def complete(self, job: Job, *, worker_id: str, result: Any) -> bool:
        """False when the write was fenced off: the lease was lost (R13)."""
        ...

    def fail(
        self, job: Job, *, worker_id: str, error: dict[str, Any], decision: RetryDecision
    ) -> bool:
        """Apply ``decision`` (FAILED, RETRYING or DEAD_LETTERED). False when the
        write was fenced off: the lease was lost (R13)."""
        ...


class SqlJobStore:
    def __init__(self, session_factory: sessionmaker[Session], *, lease_seconds: int) -> None:
        self._factory = session_factory
        self._lease = timedelta(seconds=lease_seconds)

    @contextmanager
    def _transaction(self) -> Iterator[Session]:
        try:
            with self._factory() as session, session.begin():
                yield session
        except (OperationalError, InterfaceError) as exc:
            raise StoreUnavailableError(str(exc)) from exc

    def register_worker(
        self, worker_id: str, *, hostname: str, pid: int, queues: Sequence[str]
    ) -> None:
        with self._transaction() as session:
            repositories.register_worker(
                session, worker_id=worker_id, hostname=hostname, pid=pid, queues=queues
            )

    def mark_worker_stopped(self, worker_id: str) -> None:
        with self._transaction() as session:
            repositories.mark_worker_stopped(session, worker_id)

    def mark_worker_draining(self, worker_id: str) -> None:
        with self._transaction() as session:
            repositories.mark_worker_draining(session, worker_id)

    def heartbeat(self, worker_id: str) -> str:
        with self._transaction() as session:
            return repositories.heartbeat(session, worker_id)

    def extend_lease(self, job: Job, *, worker_id: str) -> bool:
        with self._transaction() as session:
            return repositories.extend_lease(
                session, job.id, attempt=job.attempts, worker_id=worker_id, lease=self._lease
            )

    def claim(self, job_id: uuid.UUID, *, attempt: int, worker_id: str) -> ClaimResult:
        with self._transaction() as session:
            job = repositories.claim_job(
                session, job_id, message_attempt=attempt, worker_id=worker_id, lease=self._lease
            )
            if job is not None:
                return ClaimResult(job=job)
            current = repositories.get_job(session, job_id)
            if current is None:
                return ClaimResult(job=None)
            return ClaimResult(
                job=None, current_status=current.status, current_attempts=current.attempts
            )

    def complete(self, job: Job, *, worker_id: str, result: Any) -> bool:
        with self._transaction() as session:
            done = repositories.complete_job(
                session, job.id, attempt=job.attempts, worker_id=worker_id, result=result
            )
            return done is not None

    def fail(
        self, job: Job, *, worker_id: str, error: dict[str, Any], decision: RetryDecision
    ) -> bool:
        with self._transaction() as session:
            done = repositories.fail_job(
                session,
                job.id,
                attempt=job.attempts,
                worker_id=worker_id,
                error=error,
                decision=decision,
            )
            return done is not None
