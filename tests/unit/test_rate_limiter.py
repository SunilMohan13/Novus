"""Unit tests for Redis-backed sliding-window rate limiter."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from rate_limiter import RedisRateLimiter


class _PipelineStub:
    """Async pipeline stub that returns a configurable zcard count."""

    def __init__(self, count: int) -> None:
        self._count = count

    def zremrangebyscore(self, *args):
        return self

    def zadd(self, *args):
        return self

    def zcard(self, *args):
        return self

    def expire(self, *args):
        return self

    async def execute(self):
        return [None, None, self._count, True]


@pytest.mark.asyncio
async def test_rate_limiter_allows_under_limit() -> None:
    redis = MagicMock()
    redis.pipeline = MagicMock(return_value=_PipelineStub(count=1))
    limiter = RedisRateLimiter(redis, window_seconds=60, max_requests=5)

    allowed, retry_after = await limiter.is_allowed("user-1")

    assert allowed is True
    assert retry_after is None


@pytest.mark.asyncio
async def test_rate_limiter_blocks_over_limit() -> None:
    redis = MagicMock()
    redis.pipeline = MagicMock(return_value=_PipelineStub(count=2))
    limiter = RedisRateLimiter(redis, window_seconds=60, max_requests=1)

    allowed, retry_after = await limiter.is_allowed("user-2")

    assert allowed is False
    assert retry_after == 60


def test_rate_limiter_key_prefix() -> None:
    redis = MagicMock()
    limiter = RedisRateLimiter(redis, prefix="gateway", max_requests=100)
    assert limiter._key("tenant-a") == "gateway:tenant-a"
