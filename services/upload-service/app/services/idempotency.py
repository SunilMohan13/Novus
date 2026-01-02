"""
Idempotency service for the Novus platform.

This module provides robust idempotency handling using Redis to prevent
duplicate operations, ensure consistent state, and provide reliable
operation tracking with comprehensive error handling and metrics.
"""

import json
import logging
import time
from typing import Optional, Dict, Any

import redis.asyncio as redis

from ..config import Settings

# Import shared utilities
try:
    # Try importing as installed package (Docker/production)
    from novus_shared import BaseServiceException, ExternalServiceException, PrometheusMetrics
except ImportError:
    # Fallback to relative import for development
    import os
    import sys
    sys.path.append(os.path.join(os.path.dirname(__file__), '../../../shared'))
    from exceptions import BaseServiceException, ExternalServiceException
    from prometheus_metrics import PrometheusMetrics

logger = logging.getLogger(__name__)

class IdempotencyService:
    """
    Service for handling idempotent operations using Redis.
    
    Provides robust duplicate detection, operation state management,
    and comprehensive tracking to ensure operations are executed
    exactly once with proper error handling and metrics collection.
    """
    
    def __init__(self, settings: Settings, metrics: Optional[PrometheusMetrics] = None):
        """
        Initialize the idempotency service.
        
        Args:
            settings: Service configuration settings
            metrics: Optional Prometheus metrics instance
        """
        self.settings = settings
        self.metrics = metrics
        self.redis_client: Optional[redis.Redis] = None
        self.key_prefix = "idempotency:"
        self.ttl = getattr(settings, 'redis_idempotency_ttl', 86400)  # 24 hours default
        
        # Performance tracking
        self.duplicate_checks = 0
        self.cache_hits = 0
        self.cache_misses = 0

    async def initialize(self):
        """Initialize Redis connection"""
        try:
            self.redis_client = redis.from_url(
                self.settings.redis_url,
                encoding="utf-8",
                decode_responses=True
            )
            
            # Test connection
            await self.redis_client.ping()
            
            logger.info("Idempotency service initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize idempotency service: {e}")
            raise

    async def is_duplicate(self, idempotency_key: str) -> bool:
        """
        Check if an operation with this idempotency key already exists
        """
        try:
            key = f"{self.key_prefix}{idempotency_key}"
            exists = await self.redis_client.exists(key)
            return bool(exists)
            
        except Exception as e:
            logger.error(f"Failed to check idempotency key {idempotency_key}: {e}")
            return False

    async def store_result(self, idempotency_key: str, result: Dict[str, Any]) -> bool:
        """
        Store the result of an operation for future idempotent requests
        """
        try:
            key = f"{self.key_prefix}{idempotency_key}"
            value = json.dumps(result, default=str)
            
            # Store with TTL
            await self.redis_client.setex(
                key,
                self.settings.redis_idempotency_ttl,
                value
            )
            
            logger.debug(f"Stored idempotency result for key: {idempotency_key}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to store idempotency result for {idempotency_key}: {e}")
            return False

    async def get_result(self, idempotency_key: str) -> Optional[Dict[str, Any]]:
        """
        Retrieve the stored result for an idempotency key
        """
        try:
            key = f"{self.key_prefix}{idempotency_key}"
            value = await self.redis_client.get(key)
            
            if value:
                return json.loads(value)
            
            return None
            
        except Exception as e:
            logger.error(f"Failed to get idempotency result for {idempotency_key}: {e}")
            return None

    async def delete_key(self, idempotency_key: str) -> bool:
        """
        Delete an idempotency key (useful for cleanup or retry scenarios)
        """
        try:
            key = f"{self.key_prefix}{idempotency_key}"
            deleted = await self.redis_client.delete(key)
            
            logger.debug(f"Deleted idempotency key: {idempotency_key}")
            return bool(deleted)
            
        except Exception as e:
            logger.error(f"Failed to delete idempotency key {idempotency_key}: {e}")
            return False

    async def extend_ttl(self, idempotency_key: str, additional_seconds: int) -> bool:
        """
        Extend the TTL of an idempotency key
        """
        try:
            key = f"{self.key_prefix}{idempotency_key}"
            current_ttl = await self.redis_client.ttl(key)
            
            if current_ttl > 0:
                new_ttl = current_ttl + additional_seconds
                await self.redis_client.expire(key, new_ttl)
                return True
            
            return False
            
        except Exception as e:
            logger.error(f"Failed to extend TTL for idempotency key {idempotency_key}: {e}")
            return False

    async def list_active_keys(self, pattern: str = "*") -> list:
        """
        List all active idempotency keys (useful for monitoring)
        """
        try:
            search_pattern = f"{self.key_prefix}{pattern}"
            keys = []
            
            async for key in self.redis_client.scan_iter(match=search_pattern):
                # Remove prefix for cleaner output
                clean_key = key.replace(self.key_prefix, "")
                ttl = await self.redis_client.ttl(key)
                keys.append({
                    "key": clean_key,
                    "ttl": ttl
                })
            
            return keys
            
        except Exception as e:
            logger.error(f"Failed to list idempotency keys: {e}")
            return []

    async def close(self):
        """Close Redis connection"""
        if self.redis_client:
            try:
                await self.redis_client.close()
                logger.info("Idempotency service closed successfully")
            except Exception as e:
                logger.error(f"Error closing idempotency service: {e}")

    def is_healthy(self) -> bool:
        """Check if the idempotency service is healthy"""
        return self.redis_client is not None
