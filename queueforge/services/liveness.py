"""Scheduler-side recovery of work whose owner went away (docs/06 M4).

- ``expire_leases``: RUNNING jobs whose lease ran out lose that attempt; the retry
  policy moves them to RETRYING or DEAD_LETTERED (crash matrix rows 4, 6, 13).
- ``reclaim_idle``: messages stuck in a consumer's pending list are re-published
  and acked (rows 3 and 5); the claim fence rejects any that are no longer needed.
- ``mark_dead_workers``: workers whose heartbeat stopped are marked dead (R12).
- ``prune_consumers``: idle, empty consumers of dead workers are removed (R12).

The lease is the only authority over a running job. Nothing here moves a job
because its worker looks dead.
"""

from __future__ import annotations

import random
from collections.abc import Iterator, Sequence
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Protocol

import structlog
from sqlalchemy.exc import InterfaceError, OperationalError
from sqlalchemy.orm import Session, sessionmaker

from queueforge import events
from queueforge.domain.errors import lease_expired_error
from queueforge.domain.job import Job, JobStatus
from queueforge.domain.retry import BackoffPolicy, FailureKind, RetryDecision, decide_after_failure
from queueforge.domain.scheduling import ExpiredLease
from queueforge.persistence import repositories
from queueforge.queue.protocol import Queue
from queueforge.services.execution import StoreUnavailableError

log = structlog.get_logger("queueforge.scheduler")


class ExpiredBatch(Protocol):
    @property
    def leases(self) -> Sequence[ExpiredLease]: ...

    def expire(
        self, lease: ExpiredLease, *, decision: RetryDecision, error: dict[str, Any]
    ) -> Job | None: ...


class LivenessStore(Protocol):
    def expired_batch(self, *, limit: int) -> AbstractContextManager[ExpiredBatch]:
        """Lock a batch of expired leases; commit on a clean exit."""
        ...

    def mark_dead_workers(self, *, dead_after: timedelta) -> list[str]: ...

    def live_worker_ids(self, worker_ids: Sequence[str]) -> set[str]: ...


@dataclass(frozen=True)
class LeaseSweepResult:
    found: int = 0
    retried: int = 0
    dead_lettered: int = 0


def expire_leases(
    store: LivenessStore,
    *,
    policy: BackoffPolicy,
    batch_size: int,
    max_batches: int,
    rng: random.Random | None = None,
) -> LeaseSweepResult:
    found = retried = dead_lettered = 0
    for _ in range(max_batches):
        with store.expired_batch(limit=batch_size) as batch:
            for lease in batch.leases:
                decision = decide_after_failure(
                    FailureKind.LOST, lease.attempts, lease.max_attempts, policy, rng
                )
                error = lease_expired_error(lease.attempts, lease.locked_by)
                job = batch.expire(lease, decision=decision, error=error)
                if job is None:
                    continue  # the worker finished or extended first (R13, R15)
                if job.status is JobStatus.DEAD_LETTERED:
                    dead_lettered += 1
                else:
                    retried += 1
                log.warning(
                    events.JOB_LEASE_EXPIRED,
                    job_id=str(lease.id),
                    attempt=lease.attempts,
                    worker_id=lease.locked_by,
                    new_status=job.status.value,
                    retry_in_s=(
                        round(decision.delay_seconds, 2) if decision.delay_seconds else None
                    ),
                )
            count = len(batch.leases)
        found += count
        if count < batch_size:
            break
    return LeaseSweepResult(found=found, retried=retried, dead_lettered=dead_lettered)


@dataclass(frozen=True)
class ReclaimResult:
    reclaimed: int = 0
    deleted: int = 0


def reclaim_idle(
    queue: Queue, *, consumer: str, min_idle_ms: int, count: int = 100, max_pages: int = 10
) -> ReclaimResult:
    """Re-publish pending entries idle for ``min_idle_ms``, then ack the originals.

    Publish before ack, as everywhere: a crash in between leaves two copies and
    the claim fence rejects one. A copy for a job that is running, finished or
    has moved on is rejected as a duplicate or stale delivery.
    """
    reclaimed = deleted = 0
    for name in queue.queues():
        start = "0-0"
        for _ in range(max_pages):
            page = queue.reclaim(name, consumer, min_idle_ms=min_idle_ms, start=start, count=count)
            for message in page.messages:
                queue.publish(message.queue, message.job_id, message.attempt)
                queue.ack(message)
                reclaimed += 1
            if page.deleted_ids:
                # Trimmed by MAXLEN while pending: the queued-timeout sweep recovers them.
                log.warning(events.QUEUE_PENDING_TRIMMED, queue=name, count=len(page.deleted_ids))
                deleted += len(page.deleted_ids)
            start = page.next_start
            if start == "0-0":
                break
    if reclaimed:
        log.info(events.SCHEDULER_RECLAIMED, reclaimed=reclaimed, deleted=deleted)
    return ReclaimResult(reclaimed=reclaimed, deleted=deleted)


def mark_dead_workers(store: LivenessStore, *, dead_after: timedelta) -> list[str]:
    dead = store.mark_dead_workers(dead_after=dead_after)
    for worker_id in dead:
        log.warning(events.WORKER_MARKED_DEAD, worker_id=worker_id)
    return dead


def prune_consumers(queue: Queue, store: LivenessStore, *, idle_ms: int) -> int:
    """Delete consumers that are empty, idle for ``idle_ms`` and not a live worker.

    ``DELCONSUMER`` discards a consumer's pending entries, so the liveness check
    matters: only a reading worker can acquire entries, and a reading worker
    heartbeats (docs/06 M4).
    """
    pruned = 0
    for name in queue.queues():
        candidates = [
            c.name for c in queue.consumers(name) if c.pending == 0 and c.idle_ms > idle_ms
        ]
        live = store.live_worker_ids(candidates)
        for consumer in candidates:
            if consumer in live:
                continue
            discarded = queue.delete_consumer(name, consumer)
            pruned += 1
            if discarded:
                log.error(
                    events.CONSUMER_PRUNED, queue=name, consumer=consumer, discarded=discarded
                )
            else:
                log.info(events.CONSUMER_PRUNED, queue=name, consumer=consumer, discarded=0)
    return pruned


class _SqlExpiredBatch:
    def __init__(self, session: Session, leases: list[ExpiredLease]) -> None:
        self._session = session
        self._leases = leases

    @property
    def leases(self) -> Sequence[ExpiredLease]:
        return self._leases

    def expire(
        self, lease: ExpiredLease, *, decision: RetryDecision, error: dict[str, Any]
    ) -> Job | None:
        return repositories.expire_lease(self._session, lease, decision=decision, error=error)


class SqlLivenessStore:
    def __init__(self, session_factory: sessionmaker[Session]) -> None:
        self._factory = session_factory

    @contextmanager
    def _transaction(self) -> Iterator[Session]:
        try:
            with self._factory() as session, session.begin():
                yield session
        except (OperationalError, InterfaceError) as exc:
            raise StoreUnavailableError(str(exc)) from exc

    @contextmanager
    def expired_batch(self, *, limit: int) -> Iterator[ExpiredBatch]:
        with self._transaction() as session:
            yield _SqlExpiredBatch(session, repositories.lock_expired_leases(session, limit=limit))

    def mark_dead_workers(self, *, dead_after: timedelta) -> list[str]:
        with self._transaction() as session:
            return repositories.mark_dead_workers(session, dead_after=dead_after)

    def live_worker_ids(self, worker_ids: Sequence[str]) -> set[str]:
        with self._transaction() as session:
            return repositories.live_worker_ids(session, worker_ids)
