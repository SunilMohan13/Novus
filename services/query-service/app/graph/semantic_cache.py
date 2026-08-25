"""
Multi-level semantic cache: exact -> semantic -> retrieval plan.
"""

from __future__ import annotations

import hashlib
import json
import logging
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)


class MultiLevelSemanticCache:
    """Three-tier cache backed by Redis (via RedisCache) or in-memory fallback."""

    LEVELS = ("exact", "semantic", "retrieval_plan")

    def __init__(self, redis_cache: Optional[Any] = None) -> None:
        self._redis = redis_cache
        self._memory: Dict[str, Any] = {}

    def _exact_key(self, tenant_id: str, query: str) -> str:
        return f"{tenant_id}:{hashlib.sha256(query.encode()).hexdigest()}"

    def _semantic_key(self, tenant_id: str, domain: Optional[str], intent: Optional[str]) -> str:
        payload = json.dumps({"domain": domain, "intent": intent}, sort_keys=True)
        return f"{tenant_id}:sem:{hashlib.sha256(payload.encode()).hexdigest()}"

    async def get_exact(self, tenant_id: str, query: str) -> Optional[Any]:
        key = self._exact_key(tenant_id, query)
        if self._redis:
            return await self._redis.get("exact", key)
        return self._memory.get(f"exact:{key}")

    async def set_exact(self, tenant_id: str, query: str, value: Any, ttl: int = 3600) -> None:
        key = self._exact_key(tenant_id, query)
        if self._redis:
            await self._redis.set("exact", key, value, ttl=ttl)
        else:
            self._memory[f"exact:{key}"] = value

    async def get_semantic(
        self,
        tenant_id: str,
        domain: Optional[str],
        intent: Optional[str],
    ) -> Optional[Any]:
        key = self._semantic_key(tenant_id, domain, intent)
        if self._redis:
            return await self._redis.get("semantic", key)
        return self._memory.get(f"semantic:{key}")

    async def set_semantic(
        self,
        tenant_id: str,
        domain: Optional[str],
        intent: Optional[str],
        value: Any,
        ttl: int = 1800,
    ) -> None:
        key = self._semantic_key(tenant_id, domain, intent)
        if self._redis:
            await self._redis.set("semantic", key, value, ttl=ttl)
        else:
            self._memory[f"semantic:{key}"] = value

    async def get_retrieval_plan(self, tenant_id: str, query: str) -> Optional[Any]:
        key = self._exact_key(tenant_id, f"plan:{query}")
        if self._redis:
            return await self._redis.get("retrieval_plan", key)
        return self._memory.get(f"plan:{key}")

    async def set_retrieval_plan(
        self,
        tenant_id: str,
        query: str,
        plan: Any,
        ttl: int = 900,
    ) -> None:
        key = self._exact_key(tenant_id, f"plan:{query}")
        if self._redis:
            await self._redis.set("retrieval_plan", key, plan, ttl=ttl)
        else:
            self._memory[f"plan:{key}"] = plan
