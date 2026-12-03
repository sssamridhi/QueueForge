"""Opaque keyset cursors for the list endpoints.

A cursor is base64url (unpadded) of a small JSON document holding the sort key
of the last row on the previous page: ``(created_at, id)`` for jobs and
``(dead_lettered_at, id)`` for dead letters. Clients must treat it as opaque;
the format can change without notice.
"""

from __future__ import annotations

import base64
import binascii
import json
import uuid
from datetime import datetime
from typing import Any

from queueforge.persistence.repositories import DeadLetterPosition, KeysetPosition

DEFAULT_PAGE_SIZE = 50
MAX_PAGE_SIZE = 200

_MALFORMED = "cursor is malformed; use next_cursor from a previous page"


class InvalidCursorError(ValueError):
    pass


def _pack(document: dict[str, str]) -> str:
    raw = json.dumps(document, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _unpack(cursor: str) -> tuple[datetime, Any]:
    """The cursor's timestamp (timezone-aware) and its raw id field."""
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        document = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")))
        timestamp = datetime.fromisoformat(document["c"])
        raw_id = document["i"]
    except (binascii.Error, UnicodeError, ValueError, KeyError, TypeError) as exc:
        raise InvalidCursorError(_MALFORMED) from exc
    if timestamp.tzinfo is None:
        raise InvalidCursorError(_MALFORMED)
    return timestamp, raw_id


def encode_cursor(position: KeysetPosition) -> str:
    return _pack({"c": position.created_at.isoformat(), "i": str(position.id)})


def decode_cursor(cursor: str) -> KeysetPosition:
    created_at, raw_id = _unpack(cursor)
    try:
        job_id = uuid.UUID(raw_id)
    except (ValueError, TypeError, AttributeError) as exc:
        raise InvalidCursorError(_MALFORMED) from exc
    return KeysetPosition(created_at=created_at, id=job_id)


def encode_dead_letter_cursor(position: DeadLetterPosition) -> str:
    return _pack({"c": position.dead_lettered_at.isoformat(), "i": str(position.id)})


def decode_dead_letter_cursor(cursor: str) -> DeadLetterPosition:
    dead_lettered_at, raw_id = _unpack(cursor)
    if not isinstance(raw_id, str) or not raw_id.isdecimal():
        raise InvalidCursorError(_MALFORMED)
    return DeadLetterPosition(dead_lettered_at=dead_lettered_at, id=int(raw_id))
