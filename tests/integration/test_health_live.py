from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from queueforge.api.app import create_app
from queueforge.config import Settings

pytestmark = pytest.mark.integration


def test_health_reports_ok_against_live_postgres_and_redis(live_services: Settings) -> None:
    with TestClient(create_app(live_services)) as http:
        response = http.get("/health")

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["postgres"]["ok"] is True
    assert body["redis"]["ok"] is True
