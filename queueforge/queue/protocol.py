"""The delivery-queue contract shared by every adapter (docs/03-queue-semantics.md).

A message names a job and the attempt it authorises; it never carries the
payload. Delivery is at-least-once: the Postgres claim decides whether a
message still means anything.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

GROUP = "qf:workers"
STREAM_PREFIX = "qf:stream:"
MAX_STREAM_LENGTH = 1_000_000


def stream_key(queue: str) -> str:
    return f"{STREAM_PREFIX}{queue}"


def queue_name(stream: str) -> str:
    return stream.removeprefix(STREAM_PREFIX)


class QueueUnavailableError(RuntimeError):
    """The queue backend could not be reached. Callers decide whether to retry."""


@dataclass(frozen=True)
class Message:
    queue: str
    message_id: str
    job_id: uuid.UUID
    attempt: int


class Queue(Protocol):
    def ensure_groups(self, queues: Sequence[str]) -> None:
        """Create the consumer group on each queue's stream if missing. Idempotent."""

    def publish(self, queue: str, job_id: uuid.UUID, attempt: int) -> str:
        """Append a delivery message; returns its id. Raises ``QueueUnavailableError``."""

    def read(self, queues: Sequence[str], consumer: str, block_ms: int) -> list[Message]:
        """Up to one never-delivered message, waiting at most ``block_ms``.

        Raises ``QueueUnavailableError``. Recreates missing consumer groups itself.
        """

    def ack(self, message: Message) -> None:
        """Remove the message from the group's pending list. Raises ``QueueUnavailableError``."""
