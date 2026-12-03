"""Worker entrypoint: ``queueforge-worker [--queues default,emails] [--handlers mod1,mod2]``.

SIGTERM and SIGINT ask the worker to stop: it finishes the message in hand,
records and acks it, deregisters and exits 0. The full drain protocol
(draining status, consumer removal, second-signal hard exit) arrives in M4.
"""

from __future__ import annotations

import argparse
import signal
import sys
import threading
from collections.abc import Sequence
from types import FrameType

import structlog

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


def main(argv: Sequence[str] | None = None) -> int:
    settings = get_settings()
    parser = argparse.ArgumentParser(prog="queueforge-worker", description=__doc__)
    parser.add_argument("--queues", default=settings.worker_queues)
    parser.add_argument("--handlers", default=settings.worker_handler_modules)
    args = parser.parse_args(argv)

    configure_logging(settings.log_level, settings.log_format)
    load_handler_modules(_csv(args.handlers))

    engine = create_engine_from_settings(settings)
    redis = create_redis_client(settings)
    stop = threading.Event()

    def request_stop(signum: int, _frame: FrameType | None) -> None:
        log.info("worker.stop_requested", signal=signal.Signals(signum).name)
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    worker = Worker(
        WorkerConfig(
            worker_id=make_worker_id(),
            queues=_csv(args.queues),
            block_ms=settings.worker_block_ms,
            lease_seconds=settings.lease_seconds,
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
