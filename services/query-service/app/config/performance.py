"""
Performance optimization configuration for query-service.

This module provides configuration settings and utilities for optimizing
query processing performance, including caching, timeouts, and resource limits.
"""

from typing import Dict, Any
from dataclasses import dataclass


@dataclass
class PerformanceConfig:
    """Performance optimization configuration."""
    
    # Caching settings
    enable_caching: bool = True
    cache_ttl_seconds: int = 300  # 5 minutes
    max_cache_size: int = 1000
    
    # Timeout settings
    query_timeout_seconds: float = 10.0
    collection_resolution_timeout: float = 5.0
    embedding_timeout_seconds: float = 30.0
    llm_timeout_seconds: float = 60.0
    
    # Connection settings
    max_concurrent_requests: int = 100
    max_keepalive_connections: int = 20
    connection_pool_size: int = 100
    
    # Agent pipeline settings
    enable_parallel_agents: bool = True
    max_parallel_agents: int = 3
    agent_timeout_seconds: float = 30.0
    
    # Performance thresholds
    slow_query_threshold_seconds: float = 5.0
    very_slow_query_threshold_seconds: float = 10.0
    
    # Resource limits
    max_retrieval_results: int = 100
    max_context_length: int = 8000
    
    def get_optimized_settings(self) -> Dict[str, Any]:
        """Get optimized settings dictionary."""
        return {
            "caching": {
                "enabled": self.enable_caching,
                "ttl": self.cache_ttl_seconds,
                "max_size": self.max_cache_size
            },
            "timeouts": {
                "query": self.query_timeout_seconds,
                "collection_resolution": self.collection_resolution_timeout,
                "embedding": self.embedding_timeout_seconds,
                "llm": self.llm_timeout_seconds,
                "agent": self.agent_timeout_seconds
            },
            "connections": {
                "max_concurrent": self.max_concurrent_requests,
                "keepalive": self.max_keepalive_connections,
                "pool_size": self.connection_pool_size
            },
            "agents": {
                "parallel_enabled": self.enable_parallel_agents,
                "max_parallel": self.max_parallel_agents
            },
            "limits": {
                "max_results": self.max_retrieval_results,
                "max_context": self.max_context_length
            }
        }


# Default performance configuration
DEFAULT_PERFORMANCE_CONFIG = PerformanceConfig()

# High-performance configuration for production
HIGH_PERFORMANCE_CONFIG = PerformanceConfig(
    cache_ttl_seconds=600,  # 10 minutes
    max_cache_size=2000,
    query_timeout_seconds=8.0,  # Stricter timeout
    max_concurrent_requests=200,
    max_parallel_agents=4,
    slow_query_threshold_seconds=3.0,  # More aggressive
    very_slow_query_threshold_seconds=6.0
)

# Low-latency configuration for real-time applications
LOW_LATENCY_CONFIG = PerformanceConfig(
    cache_ttl_seconds=120,  # 2 minutes
    query_timeout_seconds=5.0,
    collection_resolution_timeout=2.0,
    embedding_timeout_seconds=15.0,
    llm_timeout_seconds=30.0,
    max_parallel_agents=5,
    slow_query_threshold_seconds=2.0,
    very_slow_query_threshold_seconds=4.0
)
