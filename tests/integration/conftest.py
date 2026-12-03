"""Fixtures shared by the integration tests that run workers and sweeps."""

from __future__ import annotations

import contextlib
import threading
import time
import uuid
from collections import Counter
from collections.abc import Callable, Iterator
from datetime import timedelta
from typing import Any

import pytest
import redis
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker
from tests.support.flow import FAST, FAST_RETRY, LEASE_SECONDS

from queueforge.domain.errors import NonRetryableError, RetryableError
from queueforge.domain.retry import BackoffPolicy
from queueforge.persistence.db import create_session_factory
from queueforge.queue.redis_streams import RedisStreamsQueue
from queueforge.services.execution import SqlJobStore
from queueforge.services.sweeps import SqlSweepStore
from queueforge.worker.context import JobContext
from queueforge.worker.loop import Worker, WorkerConfig
from queueforge.worker.registry import HandlerRegistry


@pytest.fixture
def factory(clean_db: Engine) -> sessionmaker[Session]:
    return create_session_factory(clean_db)


@pytest.fixture
def rq(clean_redis: redis.Redis) -> RedisStreamsQueue:
    return RedisStreamsQueue(clean_redis)


@pytest.fixture
def store(factory: sessionmaker[Session]) -> SqlJobStore:
    return SqlJobStore(factory, lease_seconds=LEASE_SECONDS)


@pytest.fixture
def make_sweep_store(factory: sessionmaker[Session]) -> Callable[..., SqlSweepStore]:
    def make(*, pending_grace: float = 10.0, queued_timeout: float = 600.0) -> SqlSweepStore:
        return SqlSweepStore(
            factory,
            pending_grace=timedelta(seconds=pending_grace),
            queued_timeout=timedelta(seconds=queued_timeout),
        )

    return make


@pytest.fixture
def runs() -> Counter[uuid.UUID]:
    """How many times a handler ran for each job: what R2 must keep at one."""
    return Counter()


@pytest.fixture
def release() -> threading.Event:
    """Lets a ``hold`` job finish."""
    return threading.Event()


@pytest.fixture
def registry(runs: Counter[uuid.UUID], release: threading.Event) -> HandlerRegistry:
    registry = HandlerRegistry()
    lock = threading.Lock()

    def count(ctx: JobContext) -> None:
        with lock:
            runs[ctx.job_id] += 1

    @registry.handler("echo")
    def echo(payload: dict[str, Any], ctx: JobContext) -> Any:
        count(ctx)
        return payload

    @registry.handler("slow_echo")
    def slow_echo(payload: dict[str, Any], ctx: JobContext) -> Any:
        count(ctx)
        time.sleep(0.02)
        return payload

    @registry.handler("boom")
    def boom(payload: dict[str, Any], ctx: JobContext) -> Any:
        count(ctx)
        raise RuntimeError("downstream timed out")

    @registry.handler("bad_input")
    def bad_input(payload: dict[str, Any], ctx: JobContext) -> Any:
        count(ctx)
        raise NonRetryableError("missing recipient")

    @registry.handler("hold")
    def hold(payload: dict[str, Any], ctx: JobContext) -> Any:
        """Runs until the test sets the ``release`` event."""
        count(ctx)
        release.wait(timeout=30)
        return {"lease_lost": ctx.lease_lost.is_set()}

    @registry.handler("flaky")
    def flaky(payload: dict[str, Any], ctx: JobContext) -> Any:
        count(ctx)
        if ctx.attempt <= int(payload["fail_times"]):
            raise RetryableError(f"planned failure {ctx.attempt}")
        return {"succeeded_on_attempt": ctx.attempt}

    return registry


@pytest.fixture
def make_worker(
    rq: RedisStreamsQueue, store: SqlJobStore, registry: HandlerRegistry
) -> Iterator[Callable[..., Worker]]:
    started: list[Worker] = []

    def make(
        name: str = "w1", *, start: bool = True, retry_policy: BackoffPolicy = FAST_RETRY
    ) -> Worker:
        worker = Worker(
            WorkerConfig(
                worker_id=f"{name}-{uuid.uuid4().hex[:6]}",
                queues=["default"],
                block_ms=50,
                lease_seconds=LEASE_SECONDS,
                retry_policy=retry_policy,
            ),
            queue=rq,
            store=store,
            registry=registry,
            backoff=FAST,
        )
        if start:
            assert worker.start()
        started.append(worker)
        return worker

    yield make
    for worker in started:
        worker.stop.set()
        # Stops the heartbeat thread, which would otherwise outlive the test and
        # re-register its row in the next test's freshly truncated tables.
        with contextlib.suppress(Exception):
            worker.shutdown()
