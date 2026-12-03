"""Request validation runs before any database access, so no services are needed."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from queueforge.api.app import create_app
from queueforge.config import Settings
from queueforge.domain.job import MAX_PAYLOAD_BYTES


@pytest.fixture
def http(settings: Settings) -> Iterator[TestClient]:
    with TestClient(create_app(settings)) as client:
        yield client


def _errors(response: Any) -> list[str]:
    assert response.status_code == 422, response.text
    return [".".join(str(p) for p in error["loc"]) for error in response.json()["detail"]]


@pytest.mark.parametrize(
    ("body", "location"),
    [
        ({}, "body.job_type"),
        ({"job_type": ""}, "body.job_type"),
        ({"job_type": "has space"}, "body.job_type"),
        ({"job_type": "x" * 101}, "body.job_type"),
        ({"job_type": "-leading-dash"}, "body.job_type"),
        ({"job_type": "ok", "queue": "UPPER"}, "body.queue"),
        ({"job_type": "ok", "queue": ""}, "body.queue"),
        ({"job_type": "ok", "max_attempts": 0}, "body.max_attempts"),
        ({"job_type": "ok", "max_attempts": 51}, "body.max_attempts"),
        ({"job_type": "ok", "payload": [1, 2]}, "body.payload"),
        ({"job_type": "ok", "payload": "text"}, "body.payload"),
        ({"job_type": "ok", "unexpected": 1}, "body.unexpected"),
    ],
)
def test_invalid_bodies_are_rejected(http: TestClient, body: dict[str, Any], location: str) -> None:
    assert location in _errors(http.post("/jobs", json=body))


def test_validation_errors_do_not_echo_the_submitted_input(http: TestClient) -> None:
    response = http.post("/jobs", json={"job_type": "ok", "max_attempts": 999})
    assert response.status_code == 422
    (error,) = response.json()["detail"]
    assert set(error) == {"type", "loc", "msg"}
    assert "999" not in response.text


def test_payload_over_the_size_limit_is_rejected(http: TestClient) -> None:
    body = {"job_type": "ok", "payload": {"blob": "x" * MAX_PAYLOAD_BYTES}}
    response = http.post("/jobs", json=body)
    assert "body.payload" in _errors(response)
    assert "limit" in response.text


@pytest.mark.parametrize("literal", ["NaN", "Infinity", "-Infinity"])
def test_non_finite_numbers_are_rejected_not_a_server_error(http: TestClient, literal: str) -> None:
    raw = '{"job_type": "ok", "payload": {"x": ' + literal + "}}"
    response = http.post("/jobs", content=raw, headers={"Content-Type": "application/json"})
    assert "body.payload" in _errors(response)


@pytest.mark.parametrize("key", ["", "k" * 256])
def test_idempotency_key_length_is_bounded(http: TestClient, key: str) -> None:
    response = http.post("/jobs", json={"job_type": "ok"}, headers={"Idempotency-Key": key})
    assert "header.Idempotency-Key" in _errors(response)


@pytest.mark.parametrize(
    ("query", "location"),
    [
        ("limit=0", "query.limit"),
        ("limit=201", "query.limit"),
        ("status=DONE", "query.status"),
    ],
)
def test_invalid_list_queries_are_rejected(http: TestClient, query: str, location: str) -> None:
    # List-valued parameters report the offending index too: query.status.0
    assert any(loc.startswith(location) for loc in _errors(http.get(f"/jobs?{query}")))


def test_malformed_job_id_is_rejected(http: TestClient) -> None:
    assert "path.job_id" in _errors(http.get("/jobs/not-a-uuid"))


def test_malformed_cursor_is_a_400_with_an_error_code(http: TestClient) -> None:
    response = http.get("/jobs?cursor=garbage")
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_cursor"
