"""The worker loop: read -> claim -> run -> record outcome -> ack.

Ordering rules (docs/01 section 1.1):

- Ack only after the outcome is committed (principle 4). A crash in between
  leaves the message pending; a redelivered copy is rejected by the claim fence.
- A message that has been read is always finished: claimed and run, or rejected
  and acked. The stop flag is checked before reading, never after (R11).

Retry rules, from docs/06 M2:

- Reading from Redis fails: back off (0.5 s doubling to 30 s) and try again.
- Claiming fails on a database error: retry the same message, because
  ``XREADGROUP >`` never hands a pending message out again. A stop request
  abandons it unacked for M4's reclaim sweep.
- Recording the outcome fails: retry for up to one lease interval, then give up
  without acking (crash matrix row 11).
- Acking fails: retry briefly, then leave it; a redelivery is fenced off.

Liveness (docs/06 M4): a heartbeat thread runs from ``start`` to ``shutdown``, and
a lease keeper extends each job's lease while its handler runs. The keeper is
stopped and joined before the outcome is written (R7).

Drain (docs/03 section 3.9): after ``stop`` the loop finishes the message in hand,
then ``shutdown`` stops the heartbeat, marks the worker ``draining``, deletes its
consumer if nothing is pending for it, and marks it ``dead``.

Failure handling (docs/04 sections 4.1 and 4.4): ``NonRetryableError`` (which
includes unknown job types and unusable results) ends the job as ``FAILED``; any
other ``Exception`` is retryable and the job becomes ``RETRYING`` with backoff,
or ``DEAD_LETTERED`` once ``max_attempts`` is used up. ``KeyboardInterrupt`` and
``SystemExit`` are not caught: they propagate to shutdown, and the lease path
(M4) recovers the attempt.
"""

from __future__ import annotations

import os
import random
import socket
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

import structlog

from queueforge import events, healthcheck
from queueforge.domain.errors import NonRetryableError, describe_exception
from queueforge.domain.idempotency import canonical_json
from queueforge.domain.job import MAX_RESULT_BYTES, Job, JobStatus
from queueforge.domain.retry import (
    BackoffPolicy,
    FailureKind,
    RetryDecision,
    decide_after_failure,
)
from queueforge.identity import make_process_id
from queueforge.queue.protocol import Message, Queue, QueueUnavailableError
from queueforge.services.execution import ClaimResult, JobStore, StoreUnavailableError
from queueforge.worker.context import JobContext
from queueforge.worker.heartbeat import HeartbeatThread, LeaseKeeper
from queueforge.worker.registry import HandlerRegistry

log = structlog.get_logger("queueforge.worker")

RECONNECT_BACKOFF = BackoffPolicy(base_seconds=0.5, cap_seconds=30.0)
ACK_TRIES = 3


def make_worker_id(hostname: str | None = None, pid: int | None = None) -> str:
    """``{hostname}-{pid}-{8 hex}``; see ``queueforge.identity``."""
    return make_process_id(hostname, pid)


@dataclass(frozen=True)
class WorkerConfig:
    worker_id: str
    queues: list[str]
    block_ms: int = 2000
    lease_seconds: int = 60
    # Backoff between attempts of a failing job (docs/04 section 4.3).
    retry_policy: BackoffPolicy = field(default_factory=BackoffPolicy)
    heartbeat_seconds: float = 5.0
    # Defaults to a third of the lease, so two extensions can fail before it lapses.
    lease_extend_seconds: float | None = None
    # Touched at start and after every heartbeat, outage or not (docs/06 M5).
    liveness_file: str | None = None

    @property
    def extend_every(self) -> float:
        if self.lease_extend_seconds is not None:
            return self.lease_extend_seconds
        return self.lease_seconds / 3


@dataclass(frozen=True)
class _Success:
    result: Any


@dataclass(frozen=True)
class _Failure:
    exc: Exception
    error: dict[str, Any]
    decision: RetryDecision


class Worker:
    def __init__(
        self,
        config: WorkerConfig,
        *,
        queue: Queue,
        store: JobStore,
        registry: HandlerRegistry,
        stop: threading.Event | None = None,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
        backoff: BackoffPolicy = RECONNECT_BACKOFF,
        rng: random.Random | None = None,
    ) -> None:
        if not config.queues:
            raise ValueError("a worker needs at least one queue")
        self.config = config
        self.queue = queue
        self.store = store
        self.registry = registry
        self.stop = stop if stop is not None else threading.Event()
        self._sleep = sleep
        self._monotonic = monotonic
        self._backoff = backoff
        self._rng = rng
        self._heartbeat: HeartbeatThread | None = None
        self._redis_failures = 0
        self.log = log.bind(worker_id=config.worker_id)

    # --- lifecycle -----------------------------------------------------------------

    def start(self) -> bool:
        """Register in the workers table and make sure consumer groups exist.

        Retries until it succeeds or a stop is requested; returns False if stopped.
        """
        failures = 0
        while not self.stop.is_set():
            try:
                self._register()
                self.queue.ensure_groups(self.config.queues)
            except (StoreUnavailableError, QueueUnavailableError) as exc:
                failures += 1
                delay = self._backoff.delay(failures)
                self.log.warning(
                    events.WORKER_START_RETRY, error=str(exc), retry_in_s=round(delay, 2)
                )
                self.stop.wait(delay)
                continue
            if self._heartbeat is None:  # start() may run twice; one heartbeat per worker
                self._heartbeat = HeartbeatThread(
                    self.store,
                    self.config.worker_id,
                    interval=self.config.heartbeat_seconds,
                    log=self.log,
                    on_missing=self._register,
                    on_beat=self._touch_liveness,
                )
                self._heartbeat.start()
            self._touch_liveness()
            self.log.info(
                events.WORKER_STARTED, queues=self.config.queues, handlers=self.registry.names()
            )
            return True
        return False

    def _register(self) -> None:
        self.store.register_worker(
            self.config.worker_id,
            hostname=socket.gethostname(),
            pid=os.getpid(),
            queues=self.config.queues,
        )

    def _touch_liveness(self) -> None:
        healthcheck.touch(self.config.liveness_file)

    def run(self) -> None:
        """Process messages until ``stop`` is set, then deregister."""
        if not self.start():
            return
        try:
            while not self.stop.is_set():
                self.run_once()
        finally:
            self.shutdown()

    def shutdown(self) -> None:
        """The drain sequence after the last message is finished (docs/03 section 3.9).

        Best effort throughout: a step that fails is logged and skipped, because
        the scheduler's sweeps clean up anything left behind.
        """
        if self._heartbeat is not None:
            self._heartbeat.stop()
        try:
            self.store.mark_worker_draining(self.config.worker_id)
            self.log.info(events.WORKER_DRAINING)
        except StoreUnavailableError as exc:
            self.log.warning(events.WORKER_DRAIN_MARK_FAILED, error=str(exc))
        try:
            self._remove_consumer()
        finally:  # an unexpected Redis error must not leave the row claiming we are alive
            try:
                self.store.mark_worker_stopped(self.config.worker_id)
            except StoreUnavailableError as exc:
                self.log.warning(events.WORKER_DEREGISTER_FAILED, error=str(exc))
        self.log.info(events.WORKER_STOPPED)

    def _remove_consumer(self) -> None:
        """``XGROUP DELCONSUMER`` discards the consumer's pending entries, so only
        delete it when it has none; otherwise the reclaim sweep needs them."""
        me = self.config.worker_id
        for queue in self.config.queues:
            try:
                mine = [c for c in self.queue.consumers(queue) if c.name == me]
                if not mine:
                    continue
                if mine[0].pending:
                    self.log.warning(
                        events.WORKER_CONSUMER_KEPT, queue=queue, pending=mine[0].pending
                    )
                    continue
                self.queue.delete_consumer(queue, me)
            except QueueUnavailableError as exc:
                self.log.warning(events.WORKER_CONSUMER_REMOVE_FAILED, queue=queue, error=str(exc))

    # --- one iteration -------------------------------------------------------------

    def run_once(self) -> int:
        """Read at most one message and see it through. Returns how many were processed."""
        if self.stop.is_set():  # R11: never read once asked to stop
            return 0
        try:
            messages = self.queue.read(
                self.config.queues, self.config.worker_id, self.config.block_ms
            )
        except QueueUnavailableError as exc:
            self._redis_failures += 1
            delay = self._backoff.delay(self._redis_failures)
            self.log.warning(
                events.REDIS_RECONNECT,
                error=str(exc),
                failures=self._redis_failures,
                retry_in_s=round(delay, 2),
            )
            self.stop.wait(delay)
            return 0
        self._redis_failures = 0

        for message in messages:
            self.process(message)
        return len(messages)

    def process(self, message: Message) -> None:
        structlog.contextvars.bind_contextvars(
            job_id=str(message.job_id), attempt=message.attempt, queue=message.queue
        )
        try:
            self._process(message)
        finally:
            structlog.contextvars.unbind_contextvars("job_id", "attempt", "queue", "job_type")

    def _process(self, message: Message) -> None:
        claim = self._claim(message)
        if claim is None:
            self.log.warning(events.JOB_CLAIM_ABANDONED, message_id=message.message_id)
            return  # stopping while the database is down: leave it pending for reclaim
        if claim.job is None:
            self._log_rejection(message, claim)
            self._ack(message)
            return

        job = claim.job
        structlog.contextvars.bind_contextvars(job_type=job.job_type)
        self.log.info(events.JOB_CLAIMED, message_id=message.message_id)

        lease_lost = threading.Event()
        started = self._monotonic()
        with LeaseKeeper(
            self.store,
            job,
            self.config.worker_id,
            interval=self.config.extend_every,
            lost=lease_lost,
            log=self.log,
        ):
            outcome = self._execute(job, lease_lost)
        # The keeper is stopped and joined here, before the outcome is written (R7).
        duration_ms = round((self._monotonic() - started) * 1000, 1)

        recorded = self._record(job, outcome)
        if recorded is None:
            return  # gave up after a lease interval; not acked, see module docstring
        if not recorded:
            self.log.warning(events.JOB_LEASE_LOST, duration_ms=duration_ms)
        elif isinstance(outcome, _Success):
            self.log.info(events.JOB_SUCCEEDED, duration_ms=duration_ms)
        else:
            self._log_failure(job, outcome, duration_ms)
        self._ack(message)

    # --- steps ---------------------------------------------------------------------

    def _claim(self, message: Message) -> ClaimResult | None:
        failures = 0
        while True:
            try:
                return self.store.claim(
                    message.job_id, attempt=message.attempt, worker_id=self.config.worker_id
                )
            except StoreUnavailableError as exc:
                if self.stop.is_set():
                    return None
                failures += 1
                delay = self._backoff.delay(failures)
                self.log.warning(
                    events.DB_RETRY, step="claim", error=str(exc), retry_in_s=round(delay, 2)
                )
                self.stop.wait(delay)

    def _log_rejection(self, message: Message, claim: ClaimResult) -> None:
        if claim.current_status is None:
            # The API commits before publishing, so the row was there once: `queueforge
            # purge` deleted it after the job finished, and this is a late copy (R16).
            self.log.warning(events.JOB_MISSING, message_id=message.message_id)
        elif (
            claim.current_status is JobStatus.RUNNING and claim.current_attempts == message.attempt
        ):
            self.log.info(events.JOB_DUPLICATE_DELIVERY, message_id=message.message_id)
        else:
            self.log.info(
                events.JOB_STALE_DELIVERY,
                message_id=message.message_id,
                current_status=claim.current_status.value,
                current_attempts=claim.current_attempts,
            )

    def _log_failure(self, job: Job, outcome: _Failure, duration_ms: float) -> None:
        details = {
            "duration_ms": duration_ms,
            "error_type": outcome.error["type"],
            "error": outcome.error["message"],
            "max_attempts": job.max_attempts,
        }
        decision = outcome.decision
        if decision.status is JobStatus.RETRYING:
            assert decision.delay_seconds is not None
            self.log.warning(
                events.JOB_RETRY_SCHEDULED, retry_in_s=round(decision.delay_seconds, 2), **details
            )
        elif decision.status is JobStatus.DEAD_LETTERED:
            self.log.error(events.JOB_DEAD_LETTERED, reason=decision.dead_letter_reason, **details)
        else:
            self.log.warning(events.JOB_FAILED, **details)

    def _execute(self, job: Job, lease_lost: threading.Event) -> _Success | _Failure:
        ctx = JobContext(
            job_id=job.id,
            job_type=job.job_type,
            queue=job.queue,
            attempt=job.attempts,
            max_attempts=job.max_attempts,
            worker_id=self.config.worker_id,
            lease_lost=lease_lost,
            log=self.log,
        )
        try:
            handler = self.registry.get(job.job_type)
            result = handler(job.payload, ctx)
            _check_result(result)
        except Exception as exc:
            kind = (
                FailureKind.NON_RETRYABLE
                if isinstance(exc, NonRetryableError)
                else FailureKind.RETRYABLE
            )
            decision = decide_after_failure(
                kind, job.attempts, job.max_attempts, self.config.retry_policy, self._rng
            )
            return _Failure(exc=exc, error=describe_exception(exc, job.attempts), decision=decision)
        return _Success(result=result)

    def _record(self, job: Job, outcome: _Success | _Failure) -> bool | None:
        """Write the outcome; True if written, False if fenced off, None if abandoned."""
        deadline = self._monotonic() + self.config.lease_seconds
        failures = 0
        while True:
            try:
                if isinstance(outcome, _Success):
                    return self.store.complete(
                        job, worker_id=self.config.worker_id, result=outcome.result
                    )
                return self.store.fail(
                    job,
                    worker_id=self.config.worker_id,
                    error=outcome.error,
                    decision=outcome.decision,
                )
            except StoreUnavailableError as exc:
                failures += 1
                if self._monotonic() >= deadline:
                    self.log.error(events.JOB_OUTCOME_ABANDONED, error=str(exc), tries=failures)
                    return None
                delay = self._backoff.delay(failures)
                self.log.warning(
                    events.DB_RETRY,
                    step="record_outcome",
                    error=str(exc),
                    retry_in_s=round(delay, 2),
                )
                # Not interruptible by stop: a finished job's outcome is worth waiting for.
                self._sleep(delay)

    def _ack(self, message: Message) -> None:
        for attempt in range(1, ACK_TRIES + 1):
            try:
                self.queue.ack(message)
                return
            except QueueUnavailableError as exc:
                if attempt == ACK_TRIES:
                    # Harmless: a redelivered copy is rejected by the claim fence.
                    self.log.warning(
                        events.QUEUE_ACK_FAILED, message_id=message.message_id, error=str(exc)
                    )
                    return
                self._sleep(self._backoff.delay(attempt))


def _check_result(result: Any) -> None:
    """The result is stored as JSONB, so it must be finite JSON of bounded size."""
    try:
        encoded = canonical_json(result).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise NonRetryableError(f"handler result is not JSON-serialisable: {exc}") from exc
    if len(encoded) > MAX_RESULT_BYTES:
        raise NonRetryableError(
            f"handler result is {len(encoded)} bytes as JSON; the limit is {MAX_RESULT_BYTES}"
        )
