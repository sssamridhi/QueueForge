"""The fake must behave like a consumer group, or the worker unit tests prove nothing."""

from __future__ import annotations

import uuid

import pytest

from queueforge.queue.memory import InMemoryQueue
from queueforge.queue.protocol import QueueUnavailableError


def test_messages_are_delivered_once_and_pending_until_acked() -> None:
    queue = InMemoryQueue()
    job_id = uuid.uuid4()
    queue.publish("default", job_id, 1)

    (message,) = queue.read(["default"], "c1", 0)
    assert (message.job_id, message.attempt, message.queue) == (job_id, 1, "default")
    assert queue.read(["default"], "c2", 0) == []  # never handed out twice
    assert queue.pending("default") == {message.message_id: "c1"}

    queue.ack(message)
    assert queue.pending("default") == {}


def test_reads_span_several_queues() -> None:
    queue = InMemoryQueue()
    queue.publish("b", uuid.uuid4(), 1)
    assert [m.queue for m in queue.read(["a", "b"], "c", 0)] == ["b"]


def test_unavailable_queue_raises() -> None:
    queue = InMemoryQueue()
    queue.unavailable = True
    with pytest.raises(QueueUnavailableError):
        queue.publish("default", uuid.uuid4(), 1)
