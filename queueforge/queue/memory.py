"""In-memory ``Queue`` with consumer-group semantics, for unit tests.

Mirrors what the worker relies on: per-queue append-only logs, one group, a
pending list per message until acked, ``read`` returning only never-delivered
entries, and failure injection for outage tests.
"""

from __future__ import annotations

import itertools
import threading
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field

from queueforge.queue.protocol import Message, QueueUnavailableError


@dataclass
class _Stream:
    entries: list[Message] = field(default_factory=list)
    next_index: int = 0
    pending: dict[str, str] = field(default_factory=dict)  # message_id -> consumer


class InMemoryQueue:
    def __init__(self) -> None:
        self._streams: dict[str, _Stream] = {}
        self._ids = itertools.count(1)
        self._lock = threading.Condition()
        self.unavailable = False
        self.published: list[Message] = []
        self.acked: list[Message] = []

    def _check(self) -> None:
        if self.unavailable:
            raise QueueUnavailableError("in-memory queue marked unavailable")

    def ensure_groups(self, queues: Sequence[str]) -> None:
        self._check()
        with self._lock:
            for queue in queues:
                self._streams.setdefault(queue, _Stream())

    def publish(self, queue: str, job_id: uuid.UUID, attempt: int) -> str:
        self._check()
        with self._lock:
            message = Message(
                queue=queue, message_id=f"{next(self._ids)}-0", job_id=job_id, attempt=attempt
            )
            self._streams.setdefault(queue, _Stream()).entries.append(message)
            self.published.append(message)
            self._lock.notify_all()
            return message.message_id

    def read(self, queues: Sequence[str], consumer: str, block_ms: int) -> list[Message]:
        self._check()
        with self._lock:
            deadline_waited = False
            while True:
                for queue in queues:
                    stream = self._streams.setdefault(queue, _Stream())
                    if stream.next_index < len(stream.entries):
                        message = stream.entries[stream.next_index]
                        stream.next_index += 1
                        stream.pending[message.message_id] = consumer
                        return [message]
                if deadline_waited or block_ms <= 0:
                    return []
                self._lock.wait(timeout=block_ms / 1000)
                deadline_waited = True

    def ack(self, message: Message) -> None:
        self._check()
        with self._lock:
            stream = self._streams.get(message.queue)
            if stream is not None and stream.pending.pop(message.message_id, None) is not None:
                self.acked.append(message)

    def pending(self, queue: str) -> dict[str, str]:
        with self._lock:
            return dict(self._streams.get(queue, _Stream()).pending)

    def backlog(self, queue: str) -> int:
        with self._lock:
            stream = self._streams.get(queue, _Stream())
            return len(stream.entries) - stream.next_index
