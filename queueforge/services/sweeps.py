"""Scheduler sweeps: publish the next attempt of jobs that have no live message.

One batch is one transaction (docs/06 M3):

1. lock up to ``batch_size`` due jobs with ``FOR UPDATE SKIP LOCKED`` (R4);
2. publish each job's next attempt, stopping at the first Redis failure;
3. mark the published jobs ``QUEUED``, guarded by the swept status;
4. commit.

Publishing before the commit follows principle 6: a crash in between leaves a
message for a job still in its swept status, which workers may claim (R14,
crash matrix rows 2 and 8), rather than a ``QUEUED`` job with no message.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator, Sequence
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import Protocol

import structlog
from sqlalchemy.exc import InterfaceError, OperationalError
from sqlalchemy.orm import Session, sessionmaker

from queueforge import events
from queueforge.domain.scheduling import DueJob, Sweep
from queueforge.persistence import repositories
from queueforge.queue.protocol import Queue, QueueUnavailableError
from queueforge.services.execution import StoreUnavailableError

log = structlog.get_logger("queueforge.scheduler")


class SweepBatch(Protocol):
    @property
    def jobs(self) -> Sequence[DueJob]: ...

    def requeue(self, job_ids: Sequence[uuid.UUID]) -> int: ...


class SweepStore(Protocol):
    def batch(self, sweep: Sweep, *, limit: int) -> AbstractContextManager[SweepBatch]:
        """Lock a batch of due jobs; commit on a clean exit, roll back on an exception."""
        ...


@dataclass(frozen=True)
class SweepResult:
    sweep: Sweep
    found: int = 0
    published: int = 0
    requeued: int = 0
    # Redis failed mid-sweep; the rest waits for the next tick.
    deferred: bool = False


def sweep_batch(store: SweepStore, queue: Queue, sweep: Sweep, *, batch_size: int) -> SweepResult:
    """Process one batch. Exceptions other than a Redis outage roll the batch back."""
    with store.batch(sweep, limit=batch_size) as batch:
        published: list[uuid.UUID] = []
        deferred = False
        for job in batch.jobs:
            try:
                queue.publish(job.queue, job.id, job.next_attempt)
            except QueueUnavailableError as exc:
                # Keep what was published: those messages exist, so mark them QUEUED.
                deferred = True
                log.warning(
                    events.SCHEDULER_SWEEP_DEFERRED,
                    sweep=sweep.value,
                    error=str(exc),
                    published=len(published),
                    remaining=len(batch.jobs) - len(published),
                )
                break
            published.append(job.id)
        requeued = batch.requeue(published)
        return SweepResult(
            sweep=sweep,
            found=len(batch.jobs),
            published=len(published),
            requeued=requeued,
            deferred=deferred,
        )


def run_sweep(
    store: SweepStore, queue: Queue, sweep: Sweep, *, batch_size: int, max_batches: int
) -> SweepResult:
    """Batches until one comes back short, Redis fails, or ``max_batches`` is reached
    (which bounds a tick; the rest is picked up next tick)."""
    total = SweepResult(sweep=sweep)
    for _ in range(max_batches):
        result = sweep_batch(store, queue, sweep, batch_size=batch_size)
        total = SweepResult(
            sweep=sweep,
            found=total.found + result.found,
            published=total.published + result.published,
            requeued=total.requeued + result.requeued,
            deferred=result.deferred,
        )
        if result.deferred or result.found < batch_size:
            break
    return total


class _SqlBatch:
    def __init__(self, session: Session, sweep: Sweep, jobs: list[DueJob]) -> None:
        self._session = session
        self._sweep = sweep
        self._jobs = jobs

    @property
    def jobs(self) -> Sequence[DueJob]:
        return self._jobs

    def requeue(self, job_ids: Sequence[uuid.UUID]) -> int:
        return repositories.requeue(self._session, job_ids, from_status=self._sweep.swept_status)


class SqlSweepStore:
    def __init__(
        self,
        session_factory: sessionmaker[Session],
        *,
        pending_grace: timedelta,
        queued_timeout: timedelta,
    ) -> None:
        self._factory = session_factory
        self._pending_grace = pending_grace
        self._queued_timeout = queued_timeout

    @contextmanager
    def batch(self, sweep: Sweep, *, limit: int) -> Iterator[SweepBatch]:
        try:
            with self._factory() as session, session.begin():
                jobs = repositories.lock_due_jobs(
                    session,
                    sweep,
                    limit=limit,
                    pending_grace=self._pending_grace,
                    queued_timeout=self._queued_timeout,
                )
                yield _SqlBatch(session, sweep, jobs)
        except (OperationalError, InterfaceError) as exc:
            raise StoreUnavailableError(str(exc)) from exc
