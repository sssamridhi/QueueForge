"""Redis client construction and liveness probe."""

from __future__ import annotations

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from queueforge.config import Settings


def create_redis_client(settings: Settings) -> redis.Redis:
    """Build the process-wide client. The connection is opened lazily on first command.

    redis-py 6 retries connection errors three times with exponential backoff by
    default (up to about ten seconds). That hides outages from callers and makes
    ``/health`` hang while Redis is down, so retries are disabled here; the worker
    and scheduler run their own explicit, logged reconnect loops.
    """
    client: redis.Redis = redis.Redis.from_url(
        settings.redis_url,
        decode_responses=True,
        socket_timeout=settings.redis_socket_timeout_seconds,
        socket_connect_timeout=settings.redis_socket_timeout_seconds,
        retry=Retry(NoBackoff(), retries=0),
    )
    return client


def ping(client: redis.Redis) -> None:
    """Raise if Redis does not answer PING."""
    client.ping()
