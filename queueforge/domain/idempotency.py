"""Request fingerprints for idempotent submission (docs/04 section 4.8)."""

from __future__ import annotations

import hashlib
import json
from typing import Any


def canonical_json(value: Any) -> str:
    """JSON with sorted keys and no insignificant whitespace: equal values, equal text.

    Raises ``ValueError`` for NaN and Infinity. Python's json module accepts
    them but they are not JSON, and PostgreSQL's jsonb rejects them.
    """
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )


def request_fingerprint(
    *, job_type: str, queue: str, payload: dict[str, Any], max_attempts: int | None
) -> str:
    """SHA-256 over the request as submitted.

    ``max_attempts`` is fingerprinted as given, ``None`` when omitted, not as the
    server default it resolves to. Replaying an identical request after the
    default changes is still a replay, not a key reuse.
    """
    document = {
        "job_type": job_type,
        "queue": queue,
        "payload": payload,
        "max_attempts": max_attempts,
    }
    return hashlib.sha256(canonical_json(document).encode("utf-8")).hexdigest()
