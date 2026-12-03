"""Opaque keyset cursors for ``GET /jobs``.

A cursor is base64url (unpadded) of a small JSON document holding the
``(created_at, id)`` of the last row on the previous page. Clients must treat it
as opaque; the format can change without notice.
"""

from __future__ import annotations

import base64
import binascii
import json
import uuid
from datetime import datetime

from queueforge.persistence.repositories import KeysetPosition


class InvalidCursorError(ValueError):
    pass


def encode_cursor(position: KeysetPosition) -> str:
    document = {"c": position.created_at.isoformat(), "i": str(position.id)}
    raw = json.dumps(document, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def decode_cursor(cursor: str) -> KeysetPosition:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        document = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")))
        created_at = datetime.fromisoformat(document["c"])
        job_id = uuid.UUID(document["i"])
    except (binascii.Error, UnicodeError, ValueError, KeyError, TypeError) as exc:
        raise InvalidCursorError(
            "cursor is malformed; use next_cursor from a previous page"
        ) from exc
    if created_at.tzinfo is None:
        raise InvalidCursorError("cursor is malformed; use next_cursor from a previous page")
    return KeysetPosition(created_at=created_at, id=job_id)
