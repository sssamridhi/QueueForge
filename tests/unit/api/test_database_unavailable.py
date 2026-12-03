"""An unreachable database is a 503 with Retry-After, never a 500 (crash matrix row 11).

Nothing listens on TCP port 1, so no live services are needed: the connection is
refused at once.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient
from structlog.testing import capture_logs

from queueforge import events
from queueforge.api.app import create_app
from queueforge.config import Settings


@pytest.fixture
def http(clean_env: None) -> Iterator[TestClient]:
    settings = Settings(
        _env_file=None,
        database_url="postgresql+psycopg://u:secret-password@127.0.0.1:1/db",
        redis_url="redis://127.0.0.1:1/0",
        db_connect_timeout_seconds=1,
        redis_socket_timeout_seconds=0.5,
        worker_block_ms=100,
    )
    with TestClient(create_app(settings), raise_server_exceptions=False) as client:
        yield client


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("POST", "/jobs"),
        ("GET", "/jobs"),
        ("GET", "/jobs/7d1f1d0e-1d1e-4a52-9f0e-63b1d1a0c001"),
        ("GET", "/dead-letters"),
    ],
)
def test_database_errors_are_a_503_with_retry_after(
    http: TestClient, method: str, path: str
) -> None:
    with capture_logs() as logs:
        response = http.request(method, path, json={"job_type": "echo"})

    assert response.status_code == 503
    assert response.headers["Retry-After"] == "1"
    error = response.json()["error"]
    assert error["code"] == "database_unavailable"
    assert "Idempotency-Key" in error["message"]
    # Driver messages can name hosts and credentials; none of that reaches the client.
    assert "127.0.0.1" not in response.text
    assert "secret-password" not in response.text
    assert events.API_DATABASE_UNAVAILABLE in [entry["event"] for entry in logs]
