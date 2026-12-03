from __future__ import annotations

import uuid
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.engine import Engine

from queueforge.api.app import create_app
from queueforge.config import Settings


@pytest.fixture
def http(live_services: Settings, clean_db: Engine, clean_redis: object) -> Iterator[TestClient]:
    with TestClient(create_app(live_services)) as client:
        yield client


def submit(http: TestClient, body: dict[str, Any] | None = None, key: str | None = None) -> Any:
    headers = {"Idempotency-Key": key} if key else {}
    return http.post("/jobs", json=body or {"job_type": "send_email"}, headers=headers)


def test_submit_creates_a_queued_job_and_points_at_it(http: TestClient) -> None:
    response = submit(http, {"job_type": "send_email", "payload": {"to": "a@example.com"}})

    assert response.status_code == 202
    job = response.json()
    assert response.headers["Location"] == f"/jobs/{job['id']}"
    assert "Idempotent-Replayed" not in response.headers
    # Persisted, published to Redis, then marked QUEUED (docs/01 section 1.6).
    assert job["status"] == "QUEUED"
    assert job["job_type"] == "send_email"
    assert job["payload"] == {"to": "a@example.com"}
    assert job["queue"] == "default"
    assert (job["attempts"], job["max_attempts"]) == (0, 5)
    assert job["result"] is None
    assert job["last_error"] is None
    assert job["idempotency_key"] is None
    uuid.UUID(job["id"])


def test_submit_honours_queue_and_max_attempts(http: TestClient) -> None:
    job = submit(http, {"job_type": "report", "queue": "bulk", "max_attempts": 3}).json()
    assert (job["queue"], job["max_attempts"]) == ("bulk", 3)


def test_get_returns_the_job_with_an_attempt_history(http: TestClient) -> None:
    created = submit(http).json()

    response = http.get(f"/jobs/{created['id']}")

    assert response.status_code == 200
    job = response.json()
    assert job["id"] == created["id"]
    assert job["status"] == "QUEUED"
    assert job["attempt_history"] == []


def test_unknown_job_is_a_404_with_an_error_code(http: TestClient) -> None:
    response = http.get(f"/jobs/{uuid.uuid4()}")
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "job_not_found"


def test_same_key_and_body_replays_the_original_job(http: TestClient) -> None:
    body = {"job_type": "send_email", "payload": {"to": "a@example.com", "n": 1}}
    first = submit(http, body, key="order-42")
    # Same JSON object, different key order: still the same request.
    second = submit(
        http, {"payload": {"n": 1, "to": "a@example.com"}, "job_type": "send_email"}, key="order-42"
    )

    assert first.status_code == 202
    assert second.status_code == 200
    assert second.headers["Idempotent-Replayed"] == "true"
    assert second.headers["Location"] == first.headers["Location"]
    assert second.json()["id"] == first.json()["id"]
    assert second.json()["idempotency_key"] == "order-42"
    assert len(http.get("/jobs").json()["items"]) == 1


def test_same_key_with_a_different_body_is_refused(http: TestClient) -> None:
    original = submit(http, {"job_type": "send_email", "payload": {"to": "a"}}, key="k").json()

    response = submit(http, {"job_type": "send_email", "payload": {"to": "b"}}, key="k")

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "idempotency_key_reused"
    assert error["details"] == {"existing_job_id": original["id"]}


def test_explicit_default_max_attempts_is_a_different_request(http: TestClient) -> None:
    submit(http, {"job_type": "send_email"}, key="k2")
    response = submit(http, {"job_type": "send_email", "max_attempts": 5}, key="k2")
    assert response.status_code == 422


def test_without_a_key_identical_bodies_make_separate_jobs(http: TestClient) -> None:
    assert submit(http).json()["id"] != submit(http).json()["id"]


def test_list_pages_newest_first_with_opaque_cursors(http: TestClient) -> None:
    created = [submit(http, {"job_type": "t", "payload": {"i": i}}).json()["id"] for i in range(5)]

    seen: list[str] = []
    url = "/jobs?limit=2"
    pages = []
    while url:
        body = http.get(url).json()
        pages.append(len(body["items"]))
        seen.extend(item["id"] for item in body["items"])
        url = f"/jobs?limit=2&cursor={body['next_cursor']}" if body["next_cursor"] else ""

    assert pages == [2, 2, 1]
    assert seen == list(reversed(created))


def test_list_filters(http: TestClient) -> None:
    submit(http, {"job_type": "email", "queue": "default"})
    submit(http, {"job_type": "email", "queue": "bulk"})
    submit(http, {"job_type": "report"})

    def count(query: str) -> int:
        return len(http.get(f"/jobs?{query}").json()["items"])

    assert count("job_type=email") == 2
    assert count("queue=bulk") == 1
    assert count("job_type=email&queue=default") == 1
    assert count("status=QUEUED") == 3
    assert count("status=PENDING") == 0
    assert count("status=QUEUED&status=PENDING") == 3


def test_submit_while_redis_is_down_is_accepted_and_left_pending(
    live_services: Settings, clean_db: Engine
) -> None:
    """Postgres is the durability boundary: no Redis means later delivery, not refusal."""
    unreachable = live_services.model_copy(
        update={
            "redis_url": "redis://127.0.0.1:1/0",
            "redis_socket_timeout_seconds": 1.0,
            "worker_block_ms": 100,
        }
    )
    with TestClient(create_app(unreachable)) as client:
        response = client.post("/jobs", json={"job_type": "send_email"})
        assert response.status_code == 202
        assert response.json()["status"] == "PENDING"
        fetched = client.get(response.headers["Location"]).json()
    assert fetched["status"] == "PENDING"
