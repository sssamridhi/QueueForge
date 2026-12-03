"""Retention: ``queueforge purge`` (docs/02 section 2.5, races R16 to R20 in docs/04).

Deletes terminal jobs, with their attempts and dead letters, and dead worker rows
older than a cutoff. Each batch is its own transaction, so a purge that dies
part-way leaves only whole jobs behind and the next run continues (crash matrix
row 16). Dead-lettered jobs are kept unless asked for explicitly: they are the
operator's to-do list.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import timedelta

import structlog
from sqlalchemy.orm import Session, sessionmaker

from queueforge import events
from queueforge.domain.job import JobStatus
from queueforge.persistence import repositories

log = structlog.get_logger("queueforge.purge")

# Every timer in the system is far shorter (lease 60 s, pending grace 10 s, queued
# timeout 10 min, backoff cap 5 min), so by then a job's last message has normally
# been acked and its last client retry has given up (R16, R17).
MIN_RETENTION = timedelta(hours=1)


@dataclass(frozen=True)
class PurgeRequest:
    older_than: timedelta
    include_dead_letters: bool = False
    batch_size: int = 500
    dry_run: bool = False

    def __post_init__(self) -> None:
        if self.older_than < MIN_RETENTION:
            floor, asked = _human(MIN_RETENTION), _human(self.older_than)
            raise ValueError(f"--older-than must be at least {floor}, got {asked}")
        if self.batch_size < 1:
            raise ValueError("batch size must be at least 1")

    @property
    def statuses(self) -> tuple[JobStatus, ...]:
        kept = (JobStatus.SUCCEEDED, JobStatus.FAILED)
        return (*kept, JobStatus.DEAD_LETTERED) if self.include_dead_letters else kept


@dataclass
class PurgeResult:
    jobs: Counter[JobStatus] = field(default_factory=Counter)
    workers: int = 0
    batches: int = 0
    dry_run: bool = False
    stopped: bool = False

    @property
    def total_jobs(self) -> int:
        return sum(self.jobs.values())


def purge(
    session_factory: sessionmaker[Session],
    request: PurgeRequest,
    *,
    should_stop: Callable[[], bool] = lambda: False,
) -> PurgeResult:
    """Delete (or, with ``dry_run``, count) what ``request`` selects.

    Loops batch by batch until a batch comes back short. ``should_stop`` is
    checked between batches, so a signal ends the run at a batch boundary.
    """
    result = PurgeResult(dry_run=request.dry_run)
    if request.dry_run:
        with session_factory() as session, session.begin():
            result.jobs = repositories.count_purgeable_jobs(
                session, statuses=request.statuses, older_than=request.older_than
            )
            result.workers = repositories.count_purgeable_workers(
                session, older_than=request.older_than
            )
        _log_completed(request, result)
        return result

    def jobs_batch(session: Session) -> int:
        deleted = repositories.purge_jobs(
            session,
            statuses=request.statuses,
            older_than=request.older_than,
            limit=request.batch_size,
        )
        result.jobs.update(deleted)
        return sum(deleted.values())

    def workers_batch(session: Session) -> int:
        count = repositories.purge_dead_workers(
            session, older_than=request.older_than, limit=request.batch_size
        )
        result.workers += count
        return count

    for kind, batch in (("jobs", jobs_batch), ("workers", workers_batch)):
        while True:
            if should_stop():
                result.stopped = True
                _log_completed(request, result)
                return result
            with session_factory() as session, session.begin():
                count = batch(session)
            if count:
                result.batches += 1
                log.debug(events.PURGE_BATCH, kind=kind, deleted=count)
            if count < request.batch_size:
                break
    _log_completed(request, result)
    return result


def _log_completed(request: PurgeRequest, result: PurgeResult) -> None:
    log.info(
        events.PURGE_COMPLETED,
        dry_run=result.dry_run,
        stopped=result.stopped,
        older_than=_human(request.older_than),
        include_dead_letters=request.include_dead_letters,
        jobs={status.value: count for status, count in sorted(result.jobs.items())},
        workers=result.workers,
        batches=result.batches,
    )


def parse_age(text: str) -> timedelta:
    """``30d``, ``12h``, ``90m`` or ``3600s`` (a bare number is seconds)."""
    units = {"d": 86400, "h": 3600, "m": 60, "s": 1}
    value = text.strip().lower()
    unit = value[-1:] if value[-1:] in units else "s"
    number = value[:-1] if value[-1:] in units else value
    try:
        amount = float(number)
    except ValueError:
        raise ValueError(f"not an age: {text!r} (use for example 30d, 12h, 90m)") from None
    if amount < 0:
        raise ValueError(f"not an age: {text!r} (negative)")
    return timedelta(seconds=amount * units[unit])


def _human(age: timedelta) -> str:
    seconds = int(age.total_seconds())
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60)):
        if seconds and seconds % size == 0:
            return f"{seconds // size}{unit}"
    return f"{seconds}s"
