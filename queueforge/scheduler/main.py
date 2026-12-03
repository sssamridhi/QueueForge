"""Scheduler entrypoint: ``queueforge-scheduler``.

Every ``SCHEDULER_TICK_SECONDS`` it expires lost leases, runs the pending, retry
and queued-timeout sweeps, reclaims idle stream entries, marks silent workers
dead, and now and then prunes abandoned consumers. Any number of replicas may
run. SIGTERM and SIGINT end the loop after the current tick.
"""

from __future__ import annotations

import argparse
import signal
import sys
import threading
from collections.abc import Sequence
from datetime import timedelta
from types import FrameType

import structlog

from queueforge import events
from queueforge.config import get_settings
from queueforge.domain.retry import BackoffPolicy
from queueforge.identity import make_process_id
from queueforge.logging import configure_logging
from queueforge.persistence.db import create_engine_from_settings, create_session_factory
from queueforge.queue.redis_client import create_redis_client
from queueforge.queue.redis_streams import RedisStreamsQueue
from queueforge.scheduler.loop import LivenessConfig, Scheduler, SchedulerConfig
from queueforge.services.liveness import SqlLivenessStore
from queueforge.services.sweeps import SqlSweepStore

log = structlog.get_logger("queueforge.scheduler")


def main(argv: Sequence[str] | None = None) -> int:
    # Before any slow setup: as PID 1 an unhandled SIGTERM would be ignored.
    stop = threading.Event()

    def request_stop(signum: int, _frame: FrameType | None) -> None:
        log.info(events.SCHEDULER_STOP_REQUESTED, signal=signal.Signals(signum).name)
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    settings = get_settings()
    parser = argparse.ArgumentParser(prog="queueforge-scheduler", description=__doc__)
    parser.parse_args(argv)

    configure_logging(settings.log_level, settings.log_format)
    engine = create_engine_from_settings(settings)
    redis = create_redis_client(settings)
    factory = create_session_factory(engine)

    scheduler = Scheduler(
        SchedulerConfig(
            scheduler_id=make_process_id(),
            tick_seconds=settings.scheduler_tick_seconds,
            batch_size=settings.scheduler_batch_size,
            liveness_file=settings.liveness_file,
            liveness=LivenessConfig(
                lease_seconds=settings.lease_seconds,
                retry_policy=BackoffPolicy(
                    base_seconds=settings.backoff_base_seconds,
                    cap_seconds=settings.backoff_cap_seconds,
                ),
                worker_dead_after_seconds=settings.worker_dead_after_seconds,
                consumer_prune_idle_seconds=settings.consumer_prune_idle_seconds,
            ),
        ),
        store=SqlSweepStore(
            factory,
            pending_grace=timedelta(seconds=settings.pending_grace_seconds),
            queued_timeout=timedelta(seconds=settings.queued_timeout_seconds),
        ),
        queue=RedisStreamsQueue(redis),
        liveness=SqlLivenessStore(factory),
        stop=stop,
    )
    try:
        scheduler.run()
    finally:
        engine.dispose()
        redis.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
