"""
Redis-backed sliding-window rate limiter.
"""

from __future__ import annotations

import time

try:
    import redis.asyncio as aioredis
except ImportError:  # pragma: no cover
    aioredis = None  # type: ignore


class RedisRateLimiter:
    """Sliding-window rate limiter using Redis sorted sets."""

    def __init__(
        self,
        redis_client: aioredis.Redis,
        *,
        prefix: str = "ratelimit",
        window_seconds: int = 60,
        max_requests: int = 100,
    ) -> None:
        self._redis = redis_client
        self._prefix = prefix
        self._window = window_seconds
        self._max = max_requests

    def _key(self, identifier: str) -> str:
        return f"{self._prefix}:{identifier}"

    async def is_allowed(self, identifier: str) -> tuple[bool, int | None]:
        """
        Check if request is allowed.

        Returns (allowed, retry_after_seconds).
        """
        now = time.time()
        key = self._key(identifier)
        pipe = self._redis.pipeline()
        pipe.zremrangebyscore(key, 0, now - self._window)
        pipe.zadd(key, {str(now): now})
        pipe.zcard(key)
        pipe.expire(key, self._window + 1)
        _, _, count, _ = await pipe.execute()

        if count > self._max:
            return False, self._window
        return True, None
