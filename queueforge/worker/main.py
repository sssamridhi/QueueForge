"""Worker entrypoint: ``queueforge-worker [--queues default,emails] [--handlers mod1,mod2]``.

SIGTERM and SIGINT ask the worker to stop: it finishes the message in hand,
records and acks it, then drains (docs/03 section 3.9) and exits 0. A second
signal exits at once with status 1; the job's lease expires and the scheduler
recovers it.
"""

from __future__ import annotations

import argparse
import os
import signal
import sys
import threading
from collections.abc import Callable, Sequence
from types import FrameType

import structlog

from queueforge import events
from queueforge.config import get_settings
from queueforge.domain.retry import BackoffPolicy
from queueforge.logging import configure_logging
from queueforge.persistence.db import create_engine_from_settings, create_session_factory
from queueforge.queue.redis_client import create_redis_client
from queueforge.queue.redis_streams import RedisStreamsQueue
from queueforge.services.execution import SqlJobStore
from queueforge.worker.loop import Worker, WorkerConfig, make_worker_id
from queueforge.worker.registry import default_registry, load_handler_modules

log = structlog.get_logger("queueforge.worker")


def _csv(value: str) -> list[str]:
    return [item.strip() for item in value.split(",") if item.strip()]


def make_stop_handler(
    stop: threading.Event, hard_exit: Callable[[int], object] = os._exit
) -> Callable[[int, FrameType | None], None]:
    """First signal: drain. Second signal: exit now, skipping cleanup."""

    def handle(signum: int, _frame: FrameType | None) -> None:
        name = signal.Signals(signum).name
        if stop.is_set():
            log.warning(events.WORKER_HARD_EXIT, signal=name)
            hard_exit(1)
            return
        log.info(events.WORKER_STOP_REQUESTED, signal=name)
        stop.set()

    return handle


def main(argv: Sequence[str] | None = None) -> int:
    # First, before any slow setup: in a container this process may be PID 1, and
    # the kernel drops a signal to PID 1 that has no handler, so a SIGTERM during
    # startup would otherwise be ignored until the orchestrator's SIGKILL.
    stop = threading.Event()
    handler = make_stop_handler(stop)
    signal.signal(signal.SIGTERM, handler)
    signal.signal(signal.SIGINT, handler)

    settings = get_settings()
    parser = argparse.ArgumentParser(prog="queueforge-worker", description=__doc__)
    parser.add_argument("--queues", default=settings.worker_queues)
    parser.add_argument("--handlers", default=settings.worker_handler_modules)
    args = parser.parse_args(argv)

    configure_logging(settings.log_level, settings.log_format)
    load_handler_modules(_csv(args.handlers))

    engine = create_engine_from_settings(settings)
    redis = create_redis_client(settings)

    worker = Worker(
        WorkerConfig(
            worker_id=make_worker_id(),
            queues=_csv(args.queues),
            block_ms=settings.worker_block_ms,
            lease_seconds=settings.lease_seconds,
            heartbeat_seconds=settings.worker_heartbeat_seconds,
            liveness_file=settings.liveness_file,
            retry_policy=BackoffPolicy(
                base_seconds=settings.backoff_base_seconds,
                cap_seconds=settings.backoff_cap_seconds,
            ),
        ),
        queue=RedisStreamsQueue(redis),
        store=SqlJobStore(create_session_factory(engine), lease_seconds=settings.lease_seconds),
        registry=default_registry,
        stop=stop,
    )
    try:
        worker.run()
    finally:
        engine.dispose()
        redis.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
