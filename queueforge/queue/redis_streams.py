"""Redis Streams implementation of the ``Queue`` protocol."""

from __future__ import annotations

import contextlib
import uuid
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any

import redis
import structlog

from queueforge.queue.protocol import (
    GROUP,
    MAX_STREAM_LENGTH,
    Message,
    QueueUnavailableError,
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
        response: Any
        try:
            try:
                response = self._client.xreadgroup(
                    GROUP, consumer, streams, count=1, block=block_ms
                )
            except redis.ResponseError as exc:
                # Streams and groups vanish when Redis restarts empty or is flushed.
                if "NOGROUP" not in str(exc):
                    raise
                log.warning("queue.groups_recreated", queues=list(queues))
                self.ensure_groups(queues)
                response = self._client.xreadgroup(
                    GROUP, consumer, streams, count=1, block=block_ms
                )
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
            log.error("queue.malformed_message", queue=queue, message_id=message_id, fields=fields)
            # If this ack fails the entry stays pending, which is harmless: '>' never
            # hands it out again.
            with contextlib.suppress(*_UNAVAILABLE):
                self._client.xack(stream, GROUP, message_id)
            return None
