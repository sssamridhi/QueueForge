"""In-memory stand-ins for the worker's and scheduler's collaborators, for unit tests."""

from __future__ import annotations

import threading
import uuid
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from typing import Any

from queueforge.domain.job import Job, JobStatus
from queueforge.domain.retry import RetryDecision
from queueforge.domain.scheduling import DueJob, ExpiredLease, Sweep
from queueforge.domain.state_machine import CLAIMABLE_STATUSES
from queueforge.queue.memory import InMemoryQueue
from queueforge.queue.protocol import Message, QueueUnavailableError
from queueforge.services.execution import ClaimResult, StoreUnavailableError


def make_job(**overrides: Any) -> Job:
    now = datetime.now(timezone.utc)
    fields: dict[str, Any] = {
        "id": uuid.uuid4(),
        "job_type": "echo",
        "queue": "default",
        "status": JobStatus.QUEUED,
        "payload": {},
        "result": None,
        "last_error": None,
        "attempts": 0,
        "max_attempts": 5,
        "priority": 0,
        "idempotency_key": None,
        "request_fingerprint": None,
        "scheduled_at": None,
        "locked_by": None,
        "locked_at": None,
        "lease_expires_at": None,
        "created_at": now,
        "updated_at": now,
        "started_at": None,
        "finished_at": None,
    }
    fields.update(overrides)
    return Job(**fields)


class FakeStore:
    """Implements ``JobStore`` with the same fencing rules as the SQL version."""

    def __init__(self, journal: list[str] | None = None) -> None:
        self.jobs: dict[uuid.UUID, Job] = {}
        self.journal = journal if journal is not None else []
        self.workers: dict[str, str] = {}
        self.claim_outages = 0
        self.record_outages = 0
        self.register_outages = 0
        self.lose_lease = False
        self.heartbeat_outages = 0
        self.extend_outages = 0
        self.heartbeats = 0
        self.extensions = 0
        self.dead_letters: list[tuple[uuid.UUID, str | None]] = []
        self._lock = threading.Lock()

    def add(self, **overrides: Any) -> Job:
        job = make_job(**overrides)
        self.jobs[job.id] = job
        return job

    def register_worker(self, worker_id: str, *, hostname: str, pid: int, queues: Any) -> None:
        if self.register_outages:
            self.register_outages -= 1
            raise StoreUnavailableError("database down")
        self.journal.append("register")
        self.workers[worker_id] = "alive"

    def mark_worker_stopped(self, worker_id: str) -> None:
        self.journal.append("deregister")
        self.workers[worker_id] = "dead"

    def mark_worker_draining(self, worker_id: str) -> None:
        self.journal.append("draining")
        if self.workers.get(worker_id) == "alive":
            self.workers[worker_id] = "draining"

    def heartbeat(self, worker_id: str) -> str:
        with self._lock:
            if self.heartbeat_outages:
                self.heartbeat_outages -= 1
                raise StoreUnavailableError("database down")
            self.heartbeats += 1
            state = self.workers.get(worker_id)
            if state is None:
                return "missing"
            self.workers[worker_id] = "alive"
            return "revived" if state == "dead" else "ok"

    def extend_lease(self, job: Job, *, worker_id: str) -> bool:
        with self._lock:
            if self.extend_outages:
                self.extend_outages -= 1
                raise StoreUnavailableError("database down")
            self.extensions += 1
            current = self.jobs[job.id]
            return not (
                self.lose_lease
                or current.status is not JobStatus.RUNNING
                or current.locked_by != worker_id
                or current.attempts != job.attempts
            )

    def claim(self, job_id: uuid.UUID, *, attempt: int, worker_id: str) -> ClaimResult:
        with self._lock:
            if self.claim_outages:
                self.claim_outages -= 1
                raise StoreUnavailableError("database down")
            job = self.jobs.get(job_id)
            if job is None:
                return ClaimResult(job=None)
            if job.status in CLAIMABLE_STATUSES and job.attempts == attempt - 1:
                claimed = replace(
                    job, status=JobStatus.RUNNING, attempts=job.attempts + 1, locked_by=worker_id
                )
                self.jobs[job_id] = claimed
                self.journal.append("claim")
                return ClaimResult(job=claimed)
            return ClaimResult(job=None, current_status=job.status, current_attempts=job.attempts)

    def _finish(self, job: Job, worker_id: str, **changes: Any) -> bool:
        with self._lock:
            if self.record_outages:
                self.record_outages -= 1
                raise StoreUnavailableError("database down")
            current = self.jobs[job.id]
            fenced = (
                self.lose_lease
                or current.status is not JobStatus.RUNNING
                or current.locked_by != worker_id
                or current.attempts != job.attempts
            )
            if fenced:
                return False
            self.jobs[job.id] = replace(current, locked_by=None, **changes)
            return True

    def complete(self, job: Job, *, worker_id: str, result: Any) -> bool:
        self.journal.append("complete")
        return self._finish(job, worker_id, status=JobStatus.SUCCEEDED, result=result)

    def fail(
        self, job: Job, *, worker_id: str, error: dict[str, Any], decision: RetryDecision
    ) -> bool:
        self.journal.append("fail")
        now = datetime.now(timezone.utc)
        changes: dict[str, Any] = {"status": decision.status, "last_error": error}
        if decision.status is JobStatus.RETRYING:
            assert decision.delay_seconds is not None
            changes["scheduled_at"] = now + timedelta(seconds=decision.delay_seconds)
        else:
            changes["finished_at"] = now
        done = self._finish(job, worker_id, **changes)
        if done and decision.status is JobStatus.DEAD_LETTERED:
            self.dead_letters.append((job.id, decision.dead_letter_reason))
        return done


class JournalQueue(InMemoryQueue):
    """InMemoryQueue that records acks in a shared journal and can fail acks on demand."""

    def __init__(self, journal: list[str]) -> None:
        super().__init__()
        self.journal = journal
        self.ack_outages = 0

    def ack(self, message: Message) -> None:
        if self.ack_outages:
            self.ack_outages -= 1
            raise QueueUnavailableError("redis down")
        self.journal.append("ack")
        super().ack(message)


@dataclass
class FakeSweepStore:
    """Implements ``SweepStore``: a batch takes the oldest due jobs; leaving the
    ``with`` block normally commits the requeue, an exception rolls it back."""

    due: dict[Sweep, list[DueJob]] = field(default_factory=dict)
    requeued: dict[Sweep, list[uuid.UUID]] = field(default_factory=dict)
    outage: bool = False
    batches: int = 0

    def add_due(self, sweep: Sweep, count: int, *, attempts: int = 0) -> list[DueJob]:
        jobs = [DueJob(id=uuid.uuid4(), queue="default", attempts=attempts) for _ in range(count)]
        self.due.setdefault(sweep, []).extend(jobs)
        return jobs

    @contextmanager
    def batch(self, sweep: Sweep, *, limit: int) -> Iterator[_FakeBatch]:
        if self.outage:
            raise StoreUnavailableError("database down")
        self.batches += 1
        batch = _FakeBatch(list(self.due.get(sweep, [])[:limit]))
        yield batch  # an exception here propagates: nothing below runs (rollback)
        done = set(batch.requeued)
        self.due[sweep] = [job for job in self.due.get(sweep, []) if job.id not in done]
        self.requeued.setdefault(sweep, []).extend(batch.requeued)


@dataclass
class _FakeBatch:
    jobs: Sequence[DueJob]
    requeued: list[uuid.UUID] = field(default_factory=list)

    def requeue(self, job_ids: Sequence[uuid.UUID]) -> int:
        self.requeued.extend(job_ids)
        return len(job_ids)


class FailingQueue(InMemoryQueue):
    """Publishes ``succeed`` messages, then raises ``error`` on every publish."""

    def __init__(self, succeed: int, error: Exception) -> None:
        super().__init__()
        self.succeed = succeed
        self.error = error

    def publish(self, queue: str, job_id: uuid.UUID, attempt: int) -> str:
        if self.succeed <= 0:
            raise self.error
        self.succeed -= 1
        return super().publish(queue, job_id, attempt)


@dataclass
class FakeLivenessStore:
    """Implements ``LivenessStore``. ``raced`` leases are ones a worker finished or
    extended between the lock and the update: ``expire`` returns None for them."""

    leases: list[ExpiredLease] = field(default_factory=list)
    expired: list[tuple[ExpiredLease, RetryDecision, dict[str, Any]]] = field(default_factory=list)
    raced: set[uuid.UUID] = field(default_factory=set)
    stale_workers: list[str] = field(default_factory=list)
    live: set[str] = field(default_factory=set)
    outage: bool = False
    calls: list[str] = field(default_factory=list)

    def add_lease(self, *, attempts: int = 1, max_attempts: int = 5) -> ExpiredLease:
        lease = ExpiredLease(
            id=uuid.uuid4(), attempts=attempts, max_attempts=max_attempts, locked_by="w-gone"
        )
        self.leases.append(lease)
        return lease

    @contextmanager
    def expired_batch(self, *, limit: int) -> Iterator[_FakeExpiredBatch]:
        if self.outage:
            raise StoreUnavailableError("database down")
        self.calls.append("expired_batch")
        batch = _FakeExpiredBatch(self.leases[:limit], self.raced)
        yield batch
        self.leases = self.leases[len(batch.leases) :]
        self.expired.extend(batch.expired)

    def mark_dead_workers(self, *, dead_after: timedelta) -> list[str]:
        if self.outage:
            raise StoreUnavailableError("database down")
        self.calls.append("dead_workers")
        dead, self.stale_workers = self.stale_workers, []
        return dead

    def live_worker_ids(self, worker_ids: Sequence[str]) -> set[str]:
        if self.outage:
            raise StoreUnavailableError("database down")
        return set(worker_ids) & self.live


@dataclass
class _FakeExpiredBatch:
    leases: Sequence[ExpiredLease]
    raced: set[uuid.UUID]
    expired: list[tuple[ExpiredLease, RetryDecision, dict[str, Any]]] = field(default_factory=list)

    def expire(
        self, lease: ExpiredLease, *, decision: RetryDecision, error: dict[str, Any]
    ) -> Job | None:
        if lease.id in self.raced:
            return None
        self.expired.append((lease, decision, error))
        return make_job(id=lease.id, status=decision.status, attempts=lease.attempts)
