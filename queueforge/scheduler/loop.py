"""The scheduler tick: liveness, then every sweep, then wait ``tick_seconds``.

Stateless and safe to run as several replicas (R4): every sweep locks its batch
with ``SKIP LOCKED``, and ``XAUTOCLAIM`` hands an idle entry to one caller. A
database outage skips the rest of the tick; a Redis outage defers only the step
that hit it. The stop flag ends the loop after the current tick (docs/03
section 3.8).

Order within a tick (docs/06 M4):

1. lease expiry: lost attempts become ``RETRYING`` or ``DEAD_LETTERED``;
2. the M3 sweeps: pending, retry (publishes what step 1 made due), queued timeout;
3. ``XAUTOCLAIM`` reclaim of entries idle for a lease (crash matrix rows 3, 5);
4. dead workers (rows only, never jobs);
5. every ``prune_every_ticks`` ticks, consumer pruning.
"""

from __future__ import annotations

import random
import threading
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import timedelta

import structlog

from queueforge import events, healthcheck
from queueforge.domain.retry import BackoffPolicy
from queueforge.domain.scheduling import Sweep
from queueforge.queue.protocol import Queue, QueueUnavailableError
from queueforge.services.execution import StoreUnavailableError
from queueforge.services.liveness import (
    LeaseSweepResult,
    LivenessStore,
    ReclaimResult,
    expire_leases,
    mark_dead_workers,
    prune_consumers,
    reclaim_idle,
)
from queueforge.services.sweeps import SweepResult, SweepStore, run_sweep

log = structlog.get_logger("queueforge.scheduler")

ALL_SWEEPS: tuple[Sweep, ...] = (Sweep.PENDING, Sweep.RETRY, Sweep.QUEUED_TIMEOUT)


@dataclass(frozen=True)
class LivenessConfig:
    lease_seconds: int = 60
    # The policy applied to a lost attempt; the same one workers use for failures.
    retry_policy: BackoffPolicy = field(default_factory=BackoffPolicy)
    worker_dead_after_seconds: int = 30
    consumer_prune_idle_seconds: int = 86400
    prune_every_ticks: int = 60


@dataclass(frozen=True)
class SchedulerConfig:
    scheduler_id: str
    tick_seconds: float = 1.0
    batch_size: int = 100
    # Bounds one tick: 10 batches of 100 is 1000 jobs per sweep per tick.
    max_batches: int = 10
    sweeps: Sequence[Sweep] = ALL_SWEEPS
    liveness: LivenessConfig = field(default_factory=LivenessConfig)
    # Touched after every tick, whatever it found (docs/06 M5).
    liveness_file: str | None = None

    @property
    def reclaim_consumer(self) -> str:
        return f"scheduler:{self.scheduler_id}"


@dataclass(frozen=True)
class LivenessResult:
    leases: LeaseSweepResult
    reclaim: ReclaimResult | None = None  # None: Redis unavailable
    dead_workers: tuple[str, ...] = ()
    pruned: int | None = None  # None: not this tick, or unavailable


class Scheduler:
    def __init__(
        self,
        config: SchedulerConfig,
        *,
        store: SweepStore,
        queue: Queue,
        liveness: LivenessStore | None = None,
        stop: threading.Event | None = None,
        rng: random.Random | None = None,
    ) -> None:
        if config.batch_size < 1 or config.max_batches < 1:
            raise ValueError("batch_size and max_batches must be >= 1")
        if config.liveness.prune_every_ticks < 1:
            raise ValueError("prune_every_ticks must be >= 1")
        self.config = config
        self.store = store
        self.queue = queue
        self.liveness = liveness
        self.stop = stop if stop is not None else threading.Event()
        self._rng = rng
        self._ticks = 0
        self.last_liveness: LivenessResult | None = None
        self.log = log.bind(scheduler_id=config.scheduler_id)

    def run(self) -> None:
        self.log.info(
            events.SCHEDULER_STARTED,
            tick_seconds=self.config.tick_seconds,
            sweeps=[sweep.value for sweep in self.config.sweeps],
            liveness=self.liveness is not None,
        )
        while not self.stop.is_set():
            self.tick()
            healthcheck.touch(self.config.liveness_file)
            self.stop.wait(self.config.tick_seconds)
        self.log.info(events.SCHEDULER_STOPPED)

    def tick(self) -> list[SweepResult]:
        self._ticks += 1
        if self.liveness is not None:
            self.last_liveness = self.check_liveness(self.liveness)
            if self.last_liveness is None:
                return []  # database down: every sweep needs it; try again next tick
        results: list[SweepResult] = []
        for sweep in self.config.sweeps:
            try:
                result = run_sweep(
                    self.store,
                    self.queue,
                    sweep,
                    batch_size=self.config.batch_size,
                    max_batches=self.config.max_batches,
                )
            except StoreUnavailableError as exc:
                self.log.warning(events.DB_RETRY, step=f"sweep_{sweep.value}", error=str(exc))
                break
            results.append(result)
            if result.found:
                self.log.info(
                    events.SCHEDULER_SWEPT,
                    sweep=sweep.value,
                    found=result.found,
                    published=result.published,
                    requeued=result.requeued,
                    deferred=result.deferred,
                )
        if self.liveness is not None:
            self._after_sweeps(self.liveness)
        self.log.debug(events.SCHEDULER_TICK, sweeps=len(results))
        return results

    # --- liveness ------------------------------------------------------------------

    def check_liveness(self, store: LivenessStore) -> LivenessResult | None:
        """Lease expiry, before the sweeps so the retry sweep sees what it made due.

        Returns None if the database is unavailable.
        """
        cfg = self.config.liveness
        try:
            leases = expire_leases(
                store,
                policy=cfg.retry_policy,
                batch_size=self.config.batch_size,
                max_batches=self.config.max_batches,
                rng=self._rng,
            )
        except StoreUnavailableError as exc:
            self.log.warning(events.DB_RETRY, step="lease_expiry", error=str(exc))
            return None
        if leases.found:
            self.log.info(
                events.SCHEDULER_SWEPT,
                sweep="lease_expiry",
                found=leases.found,
                retried=leases.retried,
                dead_lettered=leases.dead_lettered,
            )
        return LivenessResult(leases=leases)

    def _after_sweeps(self, store: LivenessStore) -> None:
        cfg = self.config.liveness
        current = self.last_liveness
        assert current is not None
        reclaim: ReclaimResult | None = None
        try:
            reclaim = reclaim_idle(
                self.queue,
                consumer=self.config.reclaim_consumer,
                min_idle_ms=cfg.lease_seconds * 1000,
                count=self.config.batch_size,
                max_pages=self.config.max_batches,
            )
        except QueueUnavailableError as exc:
            self.log.warning(events.SCHEDULER_SWEEP_DEFERRED, sweep="reclaim", error=str(exc))

        dead: list[str] = []
        try:
            dead = mark_dead_workers(
                store, dead_after=timedelta(seconds=cfg.worker_dead_after_seconds)
            )
        except StoreUnavailableError as exc:
            self.log.warning(events.DB_RETRY, step="dead_workers", error=str(exc))

        pruned: int | None = None
        if (self._ticks - 1) % cfg.prune_every_ticks == 0:  # the first tick, then every N
            try:
                pruned = prune_consumers(
                    self.queue, store, idle_ms=cfg.consumer_prune_idle_seconds * 1000
                )
            except (StoreUnavailableError, QueueUnavailableError) as exc:
                self.log.warning(
                    events.SCHEDULER_SWEEP_DEFERRED, sweep="prune_consumers", error=str(exc)
                )
        self.last_liveness = LivenessResult(
            leases=current.leases, reclaim=reclaim, dead_workers=tuple(dead), pruned=pruned
        )
