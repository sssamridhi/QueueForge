"""Every adapter call maps an unreachable Redis to QueueUnavailableError.

Nothing listens on TCP port 1, so no live services are needed.
"""

from __future__ import annotations

import uuid

import pytest

from queueforge.config import Settings
from queueforge.queue.protocol import Message, QueueUnavailableError
from queueforge.queue.redis_client import create_redis_client
from queueforge.queue.redis_streams import RedisStreamsQueue


@pytest.fixture
def rq(clean_env: None) -> RedisStreamsQueue:
    settings = Settings(
        _env_file=None,
        redis_url="redis://127.0.0.1:1/0",
        redis_socket_timeout_seconds=0.5,
        worker_block_ms=100,
    )
    return RedisStreamsQueue(create_redis_client(settings))


def test_ensure_groups(rq: RedisStreamsQueue) -> None:
    with pytest.raises(QueueUnavailableError):
        rq.ensure_groups(["default"])


def test_publish(rq: RedisStreamsQueue) -> None:
    with pytest.raises(QueueUnavailableError):
        rq.publish("default", uuid.uuid4(), 1)


def test_read(rq: RedisStreamsQueue) -> None:
    with pytest.raises(QueueUnavailableError):
        rq.read(["default"], "c1", 100)


def test_ack(rq: RedisStreamsQueue) -> None:
    with pytest.raises(QueueUnavailableError):
        rq.ack(Message(queue="default", message_id="1-0", job_id=uuid.uuid4(), attempt=1))
