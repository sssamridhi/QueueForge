"""Redis Streams implementation of the ``Queue`` protocol."""

from __future__ import annotations

import contextlib
import uuid
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any

import redis
import structlog

from queueforge import events
from queueforge.queue.protocol import (
    GROUP,
    MAX_STREAM_LENGTH,
    STREAM_PREFIX,
    ConsumerInfo,
    Message,
    QueueUnavailableError,
    Reclaimed,
    queue_name,
    stream_key,
)

log = structlog.get_logger("queueforge.queue")

_UNAVAILABLE = (redis.ConnectionError, redis.TimeoutError)


class RedisStreamsQueue:
    def __init__(self, client: redis.Redis) -> None:
        self._client = client

    def ensure_groups(self, queues: Sequence[str]) -> None:
        for queue in queues:
            try:
                self._client.xgroup_create(stream_key(queue), GROUP, id="0", mkstream=True)
            except redis.ResponseError as exc:
                # R6: every worker creates the group at startup; all but one lose.
                if "BUSYGROUP" not in str(exc):
                    raise
            except _UNAVAILABLE as exc:
                raise QueueUnavailableError(str(exc)) from exc

    def publish(self, queue: str, job_id: uuid.UUID, attempt: int) -> str:
        fields: dict[Any, Any] = {
            "job_id": str(job_id),
            "attempt": str(attempt),
            # Informational only; nothing compares it with a stored timestamp.
            "enqueued_at": datetime.now(timezone.utc).isoformat(),
        }
        try:
            message_id = self._client.xadd(
                stream_key(queue), fields, maxlen=MAX_STREAM_LENGTH, approximate=True
            )
        except _UNAVAILABLE as exc:
            raise QueueUnavailableError(str(exc)) from exc
        return str(message_id)

    def read(self, queues: Sequence[str], consumer: str, block_ms: int) -> list[Message]:
        # redis-py stubs type these loosely (sync and async share one signature).
        streams: dict[Any, Any] = {stream_key(queue): ">" for queue in queues}
        # BLOCK 0 means "wait forever" to Redis. The protocol (and the in-memory
        # fake) mean "do not wait", so send no BLOCK at all for block_ms <= 0.
        block = block_ms if block_ms > 0 else None
        response: Any
        try:
            try:
                response = self._client.xreadgroup(GROUP, consumer, streams, count=1, block=block)
            except redis.ResponseError as exc:
                # Streams and groups vanish when Redis restarts empty or is flushed.
                if "NOGROUP" not in str(exc):
                    raise
                log.warning(events.QUEUE_GROUPS_RECREATED, queues=list(queues))
                self.ensure_groups(queues)
                response = self._client.xreadgroup(GROUP, consumer, streams, count=1, block=block)
        except _UNAVAILABLE as exc:
            raise QueueUnavailableError(str(exc)) from exc

        messages: list[Message] = []
        for stream, entries in response or []:
            for message_id, fields in entries:
                parsed = self._parse(str(stream), str(message_id), fields)
                if parsed is not None:
                    messages.append(parsed)
        return messages

    def ack(self, message: Message) -> None:
        try:
            self._client.xack(stream_key(message.queue), GROUP, message.message_id)
        except _UNAVAILABLE as exc:
            raise QueueUnavailableError(str(exc)) from exc

    def queues(self) -> list[str]:
        try:
            keys = self._client.scan_iter(match=f"{STREAM_PREFIX}*", _type="STREAM", count=1000)
            return sorted(queue_name(str(key)) for key in keys)
        except _UNAVAILABLE as exc:
            raise QueueUnavailableError(str(exc)) from exc

    def reclaim(
        self, queue: str, consumer: str, *, min_idle_ms: int, start: str = "0-0", count: int = 100
    ) -> Reclaimed:
        stream = stream_key(queue)
        response: Any
        try:
            response = self._client.xautoclaim(
                stream, GROUP, consumer, min_idle_ms, start_id=start, count=count
            )
        except redis.ResponseError as exc:
            if "NOGROUP" not in str(exc):
                raise
            # Nothing can be pending in a group that does not exist yet.
            self.ensure_groups([queue])
            return Reclaimed(messages=[], deleted_ids=[], next_start="0-0")
        except _UNAVAILABLE as exc:
            raise QueueUnavailableError(str(exc)) from exc

        next_start, entries = str(response[0]), response[1]
        deleted = [str(i) for i in response[2]] if len(response) > 2 else []
        messages = []
        for message_id, fields in entries:
            # An entry trimmed by MAXLEN can come back as (id, None) on some versions.
            if fields is None:
                deleted.append(str(message_id))
                continue
            parsed = self._parse(stream, str(message_id), fields)
            if parsed is not None:
                messages.append(parsed)
        return Reclaimed(messages=messages, deleted_ids=deleted, next_start=next_start)

    def consumers(self, queue: str) -> list[ConsumerInfo]:
        info: Any
        try:
            info = self._client.xinfo_consumers(stream_key(queue), GROUP)
        except redis.ResponseError as exc:
            if "NOGROUP" in str(exc) or "no such key" in str(exc):
                return []
            raise
        except _UNAVAILABLE as exc:
            raise QueueUnavailableError(str(exc)) from exc
        return [
            ConsumerInfo(name=str(c["name"]), pending=int(c["pending"]), idle_ms=int(c["idle"]))
            for c in info
        ]

    def delete_consumer(self, queue: str, consumer: str) -> int:
        discarded: Any
        try:
            discarded = self._client.xgroup_delconsumer(stream_key(queue), GROUP, consumer)
        except redis.ResponseError as exc:
            if "NOGROUP" in str(exc) or "no such key" in str(exc):
                return 0
            raise
        except _UNAVAILABLE as exc:
            raise QueueUnavailableError(str(exc)) from exc
        return int(discarded)

    def _parse(self, stream: str, message_id: str, fields: dict[str, str]) -> Message | None:
        queue = queue_name(stream)
        try:
            return Message(
                queue=queue,
                message_id=message_id,
                job_id=uuid.UUID(fields["job_id"]),
                attempt=int(fields["attempt"]),
            )
        except (KeyError, ValueError, TypeError):
            # A poison message can never be processed; acknowledging it keeps it
            # from sitting in the pending list forever.
            log.error(
                events.QUEUE_MALFORMED_MESSAGE, queue=queue, message_id=message_id, fields=fields
            )
            # If this ack fails the entry stays pending, which is harmless: '>' never
            # hands it out again.
            with contextlib.suppress(*_UNAVAILABLE):
                self._client.xack(stream, GROUP, message_id)
            return None
