from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class JobContext:
    """What a handler knows about the attempt it is running.

    ``lease_lost`` is set if the worker learns its lease expired (M4): the job may
    already be running elsewhere and this attempt's result will be discarded, so
    long handlers should check it at safe points and stop.
    """

    job_id: uuid.UUID
    job_type: str
    queue: str
    attempt: int
    max_attempts: int
    worker_id: str
    lease_lost: threading.Event
    log: Any
