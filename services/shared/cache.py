"""
Redis-backed cache with optional semantic key hashing.
"""

from __future__ import annotations

import hashlib
import json
import logging
from typing import Any

try:
    import redis.asyncio as aioredis
except ImportError:  # pragma: no cover
    aioredis = None  # type: ignore

logger = logging.getLogger(__name__)


class RedisCache:
    """Async Redis cache for query and agent results."""

    def __init__(
        self,
        redis_client: aioredis.Redis,
        *,
        prefix: str = "novus",
        default_ttl: int = 3600,
    ) -> None:
        self._redis = redis_client
        self._prefix = prefix
        self._ttl = default_ttl

    def _key(self, namespace: str, raw_key: str) -> str:
        digest = hashlib.sha256(raw_key.encode()).hexdigest()
        return f"{self._prefix}:{namespace}:{digest}"

    async def get(self, namespace: str, raw_key: str) -> Any | None:
        data = await self._redis.get(self._key(namespace, raw_key))
        if data is None:
            return None
        try:
            return json.loads(data)
        except json.JSONDecodeError:
            return None

    async def set(
        self,
        namespace: str,
        raw_key: str,
        value: Any,
        ttl: int | None = None,
    ) -> None:
        # set(ex=...) rather than setex: redis-py deprecated setex, and its warning
        # was printing on every cache write.
        await self._redis.set(
            self._key(namespace, raw_key),
            json.dumps(value, default=str),
            ex=ttl or self._ttl,
        )

    async def delete(self, namespace: str, raw_key: str) -> None:
        await self._redis.delete(self._key(namespace, raw_key))
