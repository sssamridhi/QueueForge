from __future__ import annotations

import threading
from collections.abc import Callable, Iterator
from time import perf_counter
from typing import Any

import pytest
import redis
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError

from queueforge import __version__
from queueforge.api.app import create_app
from queueforge.api.deps import get_engine, get_redis
from queueforge.api.health import ComponentStatus, overall, run_probes
from queueforge.config import Settings


class FakeRedis:
    """Stands in for redis.Redis at the client boundary."""

    def __init__(self, *, reachable: bool) -> None:
        self.reachable = reachable

    def ping(self) -> bool:
        if not self.reachable:
            raise redis.ConnectionError("Error 111 connecting to redis:6379. Connection refused.")
        return True


class HangingRedis:
    """PING blocks until released, like a lookup for a hostname that no longer resolves."""

    def __init__(self, release: threading.Event) -> None:
        self.release = release

    def ping(self) -> bool:
        self.release.wait(timeout=10)
        raise redis.ConnectionError("Name or service not known")


@pytest.fixture
def release() -> Iterator[threading.Event]:
    """Unblocks hanging fakes at teardown so no probe thread outlives the test."""
    event = threading.Event()
    yield event
    event.set()


class BrokenEngine:
    """Stands in for a SQLAlchemy Engine whose database is unreachable."""

    def connect(self) -> Any:
        raise OperationalError("SELECT 1", {}, ConnectionRefusedError("connection refused"))


ClientFactory = Callable[[Any, Any], TestClient]


PROBE_DEADLINE_SECONDS = 0.3


@pytest.fixture
def make_client(settings: Settings) -> ClientFactory:
    fast = settings.model_copy(update={"health_probe_timeout_seconds": PROBE_DEADLINE_SECONDS})

    def _make(engine: Any, client: Any) -> TestClient:
        app = create_app(fast)
        app.dependency_overrides[get_engine] = lambda: engine
        app.dependency_overrides[get_redis] = lambda: client
        return TestClient(app)

    return _make


def test_ok_when_both_dependencies_answer(make_client: ClientFactory) -> None:
    with make_client(create_engine("sqlite://"), FakeRedis(reachable=True)) as http:
        response = http.get("/health")

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["version"] == __version__
    assert body["postgres"]["ok"] is True
    assert body["postgres"]["error"] is None
    assert body["postgres"]["latency_ms"] >= 0
    assert body["redis"]["ok"] is True
    assert body["redis"]["latency_ms"] >= 0


def test_degraded_when_only_redis_is_down(make_client: ClientFactory) -> None:
    with make_client(create_engine("sqlite://"), FakeRedis(reachable=False)) as http:
        response = http.get("/health")

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "degraded"
    assert body["postgres"]["ok"] is True
    assert body["redis"]["ok"] is False
    assert body["redis"]["error"].startswith("ConnectionError:")
    assert body["redis"]["latency_ms"] is None


def test_down_with_503_when_postgres_is_down(make_client: ClientFactory) -> None:
    with make_client(BrokenEngine(), FakeRedis(reachable=True)) as http:
        response = http.get("/health")

    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "down"
    assert body["postgres"]["ok"] is False
    assert body["postgres"]["error"].startswith("OperationalError:")
    assert body["redis"]["ok"] is True


def test_down_when_everything_is_down(make_client: ClientFactory) -> None:
    with make_client(BrokenEngine(), FakeRedis(reachable=False)) as http:
        response = http.get("/health")

    assert response.status_code == 503
    assert response.json()["status"] == "down"


def test_hung_redis_probe_is_cut_off_at_the_deadline_and_reported_degraded(
    make_client: ClientFactory, release: threading.Event
) -> None:
    with make_client(create_engine("sqlite://"), HangingRedis(release)) as http:
        started = perf_counter()
        response = http.get("/health")
        elapsed = perf_counter() - started

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "degraded"
    assert body["postgres"]["ok"] is True
    assert body["redis"] == {
        "ok": False,
        "latency_ms": None,
        "error": f"TimeoutError: no answer within {PROBE_DEADLINE_SECONDS:g}s",
    }
    assert elapsed < PROBE_DEADLINE_SECONDS + 1.0, f"/health took {elapsed:.2f}s"


def test_probes_run_concurrently_so_latency_is_the_slowest_not_the_sum() -> None:
    barrier = threading.Barrier(2, timeout=2)

    def check() -> None:
        # Both probes must be running at the same time to get past the barrier.
        barrier.wait()

    started = perf_counter()
    results = run_probes({"a": check, "b": check}, timeout_seconds=2.0)
    elapsed = perf_counter() - started

    assert results["a"].ok is True, results["a"].error
    assert results["b"].ok is True, results["b"].error
    assert elapsed < 1.0


def test_probe_that_finishes_in_time_keeps_its_own_error(release: threading.Event) -> None:
    def refused() -> None:
        raise ConnectionRefusedError("connection refused")

    def hangs() -> None:
        release.wait(timeout=10)

    results = run_probes({"refused": refused, "hangs": hangs}, timeout_seconds=0.2)

    assert results["refused"].error == "ConnectionRefusedError: connection refused"
    assert results["hangs"].error == "TimeoutError: no answer within 0.2s"


@pytest.mark.parametrize(
    ("postgres_ok", "redis_ok", "expected"),
    [
        (True, True, "ok"),
        (True, False, "degraded"),
        (False, True, "down"),
        (False, False, "down"),
    ],
)
def test_overall_status_rules(postgres_ok: bool, redis_ok: bool, expected: str) -> None:
    result = overall(ComponentStatus(ok=postgres_ok), ComponentStatus(ok=redis_ok))
    assert result == expected


def test_lifespan_builds_and_disposes_resources(settings: Settings) -> None:
    app = create_app(settings)
    with TestClient(app):
        assert app.state.settings is settings
        assert str(app.state.engine.url).startswith("postgresql+psycopg://")
        assert app.state.redis is not None
