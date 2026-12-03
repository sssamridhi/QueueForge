from __future__ import annotations

import base64
import uuid
from datetime import datetime, timezone

import pytest

from queueforge.api.pagination import InvalidCursorError, decode_cursor, encode_cursor
from queueforge.persistence.repositories import KeysetPosition


def test_cursor_round_trips_with_microsecond_precision() -> None:
    position = KeysetPosition(
        created_at=datetime(2026, 12, 3, 10, 15, 0, 123456, tzinfo=timezone.utc),
        id=uuid.uuid4(),
    )
    cursor = encode_cursor(position)
    assert "=" not in cursor
    assert decode_cursor(cursor) == position


@pytest.mark.parametrize(
    "cursor",
    [
        "not-base64!!",
        base64.urlsafe_b64encode(b"not json").decode(),
        base64.urlsafe_b64encode(b'{"c": "2026-12-03T10:15:00+00:00"}').decode(),
        base64.urlsafe_b64encode(b'{"c": "yesterday", "i": "x"}').decode(),
        # A naive timestamp would compare wrongly against timestamptz.
        base64.urlsafe_b64encode(
            b'{"c": "2026-12-03T10:15:00", "i": "3f2c3f2c-3f2c-3f2c-3f2c-3f2c3f2c3f2c"}'
        ).decode(),
        "",
    ],
)
def test_malformed_cursors_are_rejected(cursor: str) -> None:
    with pytest.raises(InvalidCursorError, match="malformed"):
        decode_cursor(cursor)
