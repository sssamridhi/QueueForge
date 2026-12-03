"""The database and Redis clients must fail fast when their server is unreachable.

Nothing listens on TCP port 1, so these tests need no live services. They guard
against library defaults that silently retry with backoff: a health probe that
takes ten seconds to say "down" is worse than useless behind a load balancer.
"""

from __future__ import annotations

from time import perf_counter

import pytest

from queueforge.config import Settings
from queueforge.persistence import db
from queueforge.persistence.db import create_engine_from_settings
from queueforge.queue import redis_client
from queueforge.queue.redis_client import create_redis_client

FAIL_FAST_BUDGET_SECONDS = 3.0


def test_redis_ping_fails_fast_when_unreachable(clean_env: None) -> None:
    settings = Settings(
        _env_file=None,
        redis_url="redis://127.0.0.1:1/0",
        redis_socket_timeout_seconds=0.5,
        worker_block_ms=100,
    )
    client = create_redis_client(settings)

    started = perf_counter()
    with pytest.raises(Exception, match="onnect"):
        redis_client.ping(client)
    elapsed = perf_counter() - started

    assert elapsed < FAIL_FAST_BUDGET_SECONDS, f"redis ping took {elapsed:.1f}s"


def test_redis_client_has_no_implicit_retries(settings: Settings) -> None:
    client = create_redis_client(settings)
    retry = client.get_retry()
    assert retry is not None
    assert retry.get_retries() == 0


def test_postgres_ping_fails_fast_when_unreachable(clean_env: None) -> None:
    settings = Settings(
        _env_file=None,
        database_url="postgresql+psycopg://u:p@127.0.0.1:1/db",
        db_connect_timeout_seconds=1,
    )
    engine = create_engine_from_settings(settings)

    started = perf_counter()
    with pytest.raises(Exception, match="onnect"):
        db.ping(engine)
    elapsed = perf_counter() - started
    engine.dispose()

    assert elapsed < FAIL_FAST_BUDGET_SECONDS, f"postgres ping took {elapsed:.1f}s"
