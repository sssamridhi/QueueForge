"""In-memory ``Queue`` with consumer-group semantics, for unit tests.

Mirrors what the worker and scheduler rely on: per-queue append-only logs, one
group, a pending list per message until acked, ``read`` returning only
never-delivered entries, ``reclaim`` taking over idle pending entries, consumer
bookkeeping, and failure injection for outage tests.
"""

from __future__ import annotations

import itertools
import threading
import time
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field

from queueforge.queue.protocol import ConsumerInfo, Message, QueueUnavailableError, Reclaimed


@dataclass
class _Stream:
    entries: list[Message] = field(default_factory=list)
    next_index: int = 0
    pending: dict[str, str] = field(default_factory=dict)  # message_id -> consumer
    delivered_at: dict[str, float] = field(default_factory=dict)  # message_id -> clock
    consumers: dict[str, float] = field(default_factory=dict)  # name -> last seen


class InMemoryQueue:
    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._streams: dict[str, _Stream] = {}
        self._ids = itertools.count(1)
        self._lock = threading.Condition()
        self._clock = clock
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
                    stream.consumers[consumer] = self._clock()
                    if stream.next_index < len(stream.entries):
                        message = stream.entries[stream.next_index]
                        stream.next_index += 1
                        stream.pending[message.message_id] = consumer
                        stream.delivered_at[message.message_id] = self._clock()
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
                stream.delivered_at.pop(message.message_id, None)
                self.acked.append(message)

    def queues(self) -> list[str]:
        self._check()
        with self._lock:
            return sorted(self._streams)

    def reclaim(
        self,
        queue: str,
        consumer: str,
        *,
        min_idle_ms: int,
        start: str = "0-0",  # noqa: ARG002 - one page holds everything here
        count: int = 100,
    ) -> Reclaimed:
        self._check()
        with self._lock:
            stream = self._streams.setdefault(queue, _Stream())
            stream.consumers[consumer] = self._clock()
            now = self._clock()
            by_id = {m.message_id: m for m in stream.entries}
            taken: list[Message] = []
            for message_id in list(stream.pending):
                idle_ms = (now - stream.delivered_at[message_id]) * 1000
                if idle_ms >= min_idle_ms and len(taken) < count:
                    stream.pending[message_id] = consumer
                    stream.delivered_at[message_id] = now
                    taken.append(by_id[message_id])
            return Reclaimed(messages=taken, deleted_ids=[], next_start="0-0")

    def consumers(self, queue: str) -> list[ConsumerInfo]:
        self._check()
        with self._lock:
            stream = self._streams.get(queue, _Stream())
            now = self._clock()
            return [
                ConsumerInfo(
                    name=name,
                    pending=sum(1 for owner in stream.pending.values() if owner == name),
                    idle_ms=int((now - seen) * 1000),
                )
                for name, seen in sorted(stream.consumers.items())
            ]

    def delete_consumer(self, queue: str, consumer: str) -> int:
        self._check()
        with self._lock:
            stream = self._streams.get(queue)
            if stream is None or stream.consumers.pop(consumer, None) is None:
                return 0
            owned = [mid for mid, owner in stream.pending.items() if owner == consumer]
            for message_id in owned:
                del stream.pending[message_id]
                stream.delivered_at.pop(message_id, None)
            return len(owned)

    # --- test helpers ------------------------------------------------------------------

    def pending(self, queue: str) -> dict[str, str]:
        with self._lock:
            return dict(self._streams.get(queue, _Stream()).pending)

    def backlog(self, queue: str) -> int:
        with self._lock:
            stream = self._streams.get(queue, _Stream())
            return len(stream.entries) - stream.next_index
