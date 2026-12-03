from __future__ import annotations

import math

import pytest

from queueforge.domain.idempotency import canonical_json, request_fingerprint


def fp(**overrides: object) -> str:
    request: dict[str, object] = {
        "job_type": "send_email",
        "queue": "default",
        "payload": {"to": "a@example.com", "n": 1},
        "max_attempts": None,
    }
    request.update(overrides)
    return request_fingerprint(**request)  # type: ignore[arg-type]


def test_fingerprint_is_a_sha256_hex_digest() -> None:
    value = fp()
    assert len(value) == 64
    int(value, 16)


def test_payload_key_order_does_not_matter() -> None:
    assert fp(payload={"to": "a@example.com", "n": 1}) == fp(
        payload={"n": 1, "to": "a@example.com"}
    )


@pytest.mark.parametrize(
    "change",
    [
        {"job_type": "send_sms"},
        {"queue": "emails"},
        {"payload": {"to": "b@example.com", "n": 1}},
        {"payload": {"to": "a@example.com", "n": 1.5}},
        {"max_attempts": 3},
    ],
)
def test_any_field_change_changes_the_fingerprint(change: dict[str, object]) -> None:
    assert fp(**change) != fp()


def test_omitted_max_attempts_differs_from_an_explicit_default() -> None:
    assert fp(max_attempts=None) != fp(max_attempts=5)


def test_unicode_is_hashed_stably() -> None:
    assert fp(payload={"name": "Zoë"}) == fp(payload={"name": "Zoë"})


@pytest.mark.parametrize("bad", [math.nan, math.inf, -math.inf])
def test_canonical_json_rejects_non_finite_numbers(bad: float) -> None:
    with pytest.raises(ValueError, match="JSON compliant"):
        canonical_json({"x": bad})
