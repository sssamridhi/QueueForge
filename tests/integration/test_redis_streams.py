"""The Redis Streams adapter against a real Redis (DB 15)."""

from __future__ import annotations

import threading
import uuid
from time import perf_counter

import pytest
import redis
from structlog.testing import capture_logs

from queueforge.queue.protocol import GROUP, stream_key
from queueforge.queue.redis_streams import RedisStreamsQueue


@pytest.fixture
def rq(clean_redis: redis.Redis) -> RedisStreamsQueue:
    queue = RedisStreamsQueue(clean_redis)
    queue.ensure_groups(["default"])
    return queue


def pending(client: redis.Redis, queue: str = "default") -> int:
    return int(client.xpending(stream_key(queue), GROUP)["pending"])


def test_publish_read_ack_round_trip(rq: RedisStreamsQueue, clean_redis: redis.Redis) -> None:
    job_id = uuid.uuid4()
    message_id = rq.publish("default", job_id, 3)

    (message,) = rq.read(["default"], "c1", 100)

    assert (message.queue, message.message_id) == ("default", message_id)
    assert (message.job_id, message.attempt) == (job_id, 3)
    assert pending(clean_redis) == 1
    rq.ack(message)
    assert pending(clean_redis) == 0


def test_messages_carry_no_payload(rq: RedisStreamsQueue, clean_redis: redis.Redis) -> None:
    rq.publish("default", uuid.uuid4(), 1)
    ((_, fields),) = clean_redis.xrange(stream_key("default"))
    assert set(fields) == {"job_id", "attempt", "enqueued_at"}


def test_a_message_goes_to_one_consumer_only(rq: RedisStreamsQueue) -> None:
    rq.publish("default", uuid.uuid4(), 1)
    assert len(rq.read(["default"], "c1", 100)) == 1
    assert rq.read(["default"], "c2", 100) == []


def test_an_empty_read_blocks_for_about_block_ms(rq: RedisStreamsQueue) -> None:
    started = perf_counter()
    assert rq.read(["default"], "c1", 200) == []
    assert 0.15 <= perf_counter() - started < 2.0


def test_one_read_spans_several_queues(clean_redis: redis.Redis) -> None:
    rq = RedisStreamsQueue(clean_redis)
    rq.ensure_groups(["default", "emails"])
    job_id = uuid.uuid4()
    rq.publish("emails", job_id, 1)

    (message,) = rq.read(["default", "emails"], "c1", 100)

    assert (message.queue, message.job_id) == ("emails", job_id)


def test_concurrent_group_creation_is_harmless(clean_redis: redis.Redis) -> None:
    """R6: every worker creates the groups at startup; exactly one wins, none fails."""
    barrier = threading.Barrier(8)
    errors: list[BaseException] = []

    def start() -> None:
        try:
            barrier.wait()
            RedisStreamsQueue(clean_redis).ensure_groups(["default", "emails"])
        except BaseException as exc:  # pragma: no cover - reported below
            errors.append(exc)

    threads = [threading.Thread(target=start) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []
    for queue in ("default", "emails"):
        groups = clean_redis.xinfo_groups(stream_key(queue))
        assert [g["name"] for g in groups] == [GROUP]


def test_groups_are_recreated_after_redis_loses_them(
    rq: RedisStreamsQueue, clean_redis: redis.Redis
) -> None:
    """Redis restarted empty: the next XADD recreates the stream without a group."""
    clean_redis.flushdb()
    job_id = uuid.uuid4()
    rq.publish("default", job_id, 1)

    with capture_logs() as logs:
        (message,) = rq.read(["default"], "c1", 100)

    assert message.job_id == job_id  # groups start at id 0, so nothing is skipped
    assert [entry["event"] for entry in logs] == ["queue.groups_recreated"]


def test_malformed_messages_are_acked_and_skipped(
    rq: RedisStreamsQueue, clean_redis: redis.Redis
) -> None:
    key = stream_key("default")
    clean_redis.xadd(key, {"unexpected": "field"})
    clean_redis.xadd(key, {"job_id": "not-a-uuid", "attempt": "1"})
    clean_redis.xadd(key, {"job_id": str(uuid.uuid4()), "attempt": "one"})

    with capture_logs() as logs:
        for _ in range(3):
            assert rq.read(["default"], "c1", 100) == []

    assert [entry["event"] for entry in logs] == ["queue.malformed_message"] * 3
    assert pending(clean_redis) == 0
