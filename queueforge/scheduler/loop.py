"""The scheduler tick: run every sweep, then wait ``tick_seconds``.

Stateless and safe to run as several replicas (R4): every sweep locks its batch
with ``SKIP LOCKED``. A database outage skips the rest of the tick; a Redis
outage defers only the sweep that hit it. The stop flag ends the loop after the
current tick (docs/03 section 3.8).
"""

from __future__ import annotations

import threading
from collections.abc import Sequence
from dataclasses import dataclass

import structlog

from queueforge import events
from queueforge.domain.scheduling import Sweep
from queueforge.queue.protocol import Queue
from queueforge.services.execution import StoreUnavailableError
from queueforge.services.sweeps import SweepResult, SweepStore, run_sweep

log = structlog.get_logger("queueforge.scheduler")

ALL_SWEEPS: tuple[Sweep, ...] = (Sweep.PENDING, Sweep.RETRY, Sweep.QUEUED_TIMEOUT)


@dataclass(frozen=True)
class SchedulerConfig:
    scheduler_id: str
    tick_seconds: float = 1.0
    batch_size: int = 100
    # Bounds one tick: 10 batches of 100 is 1000 jobs per sweep per tick.
    max_batches: int = 10
    sweeps: Sequence[Sweep] = ALL_SWEEPS


class Scheduler:
    def __init__(
        self,
        config: SchedulerConfig,
        *,
        store: SweepStore,
        queue: Queue,
        stop: threading.Event | None = None,
    ) -> None:
        if config.batch_size < 1 or config.max_batches < 1:
            raise ValueError("batch_size and max_batches must be >= 1")
        self.config = config
        self.store = store
        self.queue = queue
        self.stop = stop if stop is not None else threading.Event()
        self.log = log.bind(scheduler_id=config.scheduler_id)

    def run(self) -> None:
        self.log.info(
            events.SCHEDULER_STARTED,
            tick_seconds=self.config.tick_seconds,
            sweeps=[sweep.value for sweep in self.config.sweeps],
        )
        while not self.stop.is_set():
            self.tick()
            self.stop.wait(self.config.tick_seconds)
        self.log.info(events.SCHEDULER_STOPPED)

    def tick(self) -> list[SweepResult]:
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
                break  # every sweep needs the database; try again next tick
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
        self.log.debug(events.SCHEDULER_TICK, sweeps=len(results))
        return results
