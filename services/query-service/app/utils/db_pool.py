"""
Database connection pooling and optimization utilities.

This module provides connection pooling, query optimization,
and database health monitoring for improved performance.
"""

import asyncio
import logging
import time
from typing import Dict, Any, List, Optional, AsyncContextManager
from contextlib import asynccontextmanager
from dataclasses import dataclass
import threading
from urllib.parse import urlparse

import weaviate
from arango import ArangoClient
from opensearchpy import OpenSearch, AsyncOpenSearch

logger = logging.getLogger(__name__)


@dataclass
class ConnectionStats:
    """Connection pool statistics."""
    total_connections: int = 0
    active_connections: int = 0
    idle_connections: int = 0
    failed_connections: int = 0
    avg_response_time: float = 0.0
    last_health_check: Optional[float] = None


class DatabaseConnectionPool:
    """
    Centralized database connection pool manager.
    
    Manages connections to Weaviate, ArangoDB, and OpenSearch
    with health monitoring and automatic reconnection.
    """
    
    def __init__(self):
        self._weaviate_client: Optional[weaviate.WeaviateClient] = None
        self._arango_client: Optional[ArangoClient] = None
        self._arango_db = None
        self._opensearch_client: Optional[OpenSearch] = None
        self._async_opensearch_client: Optional[AsyncOpenSearch] = None
        
        self._stats = {
            'weaviate': ConnectionStats(),
            'arango': ConnectionStats(),
            'opensearch': ConnectionStats()
        }
        
        self._lock = threading.RLock()
        self._health_check_interval = 300  # 5 minutes
        self._last_health_check = {}
        
    async def initialize_weaviate(self, weaviate_url: str) -> weaviate.WeaviateClient:
        """
        Initialize Weaviate connection with retry logic.
        
        Args:
            weaviate_url: Weaviate server URL
            
        Returns:
            weaviate.WeaviateClient: Connected client
        """
        with self._lock:
            if self._weaviate_client and self._is_weaviate_healthy():
                return self._weaviate_client
            
            try:
                parsed = urlparse(weaviate_url)
                host = parsed.hostname or "weaviate"
                port = parsed.port or 8080
                
                start_time = time.time()
                
                self._weaviate_client = weaviate.connect_to_custom(
                    http_host=host,
                    http_port=port,
                    http_secure=False,
                    grpc_host=host,
                    grpc_port=50051,
                    grpc_secure=False,
                    timeout_config=weaviate.config.Timeout(
                        init=30,
                        query=60,
                        insert=120
                    )
                )
                
                # Test connection
                if self._weaviate_client.is_ready():
                    response_time = time.time() - start_time
                    self._stats['weaviate'].avg_response_time = response_time
                    self._stats['weaviate'].total_connections += 1
                    self._stats['weaviate'].active_connections = 1
                    
                    logger.info(f"Weaviate connection established in {response_time:.3f}s")
                    return self._weaviate_client
                else:
                    raise Exception("Weaviate not ready")
                    
            except Exception as e:
                self._stats['weaviate'].failed_connections += 1
                logger.error(f"Failed to connect to Weaviate: {e}")
                self._weaviate_client = None
                raise
    
    def _is_weaviate_healthy(self) -> bool:
        """Check if Weaviate connection is healthy."""
        try:
            return (self._weaviate_client and 
                   self._weaviate_client.is_ready() and
                   self._should_skip_health_check('weaviate'))
        except Exception:
            return False
    
    def initialize_arango(self, arango_url: str, database: str, 
                         username: str, password: str):
        """
        Initialize ArangoDB connection with connection pooling.
        
        Args:
            arango_url: ArangoDB server URL
            database: Database name
            username: Username
            password: Password
            
        Returns:
            ArangoDB database instance
        """
        with self._lock:
            if self._arango_db and self._is_arango_healthy():
                return self._arango_db
            
            try:
                start_time = time.time()
                
                # Create client with connection pooling
                self._arango_client = ArangoClient(
                    hosts=arango_url,
                    http_max_retries=3,
                    http_retry_delay=1.0,
                    request_timeout=30
                )
                
                self._arango_db = self._arango_client.db(
                    database,
                    username=username,
                    password=password
                )
                
                # Test connection
                self._arango_db.version()
                
                response_time = time.time() - start_time
                self._stats['arango'].avg_response_time = response_time
                self._stats['arango'].total_connections += 1
                self._stats['arango'].active_connections = 1
                
                logger.info(f"ArangoDB connection established in {response_time:.3f}s")
                return self._arango_db
                
            except Exception as e:
                self._stats['arango'].failed_connections += 1
                logger.error(f"Failed to connect to ArangoDB: {e}")
                self._arango_db = None
                raise
    
    def _is_arango_healthy(self) -> bool:
        """Check if ArangoDB connection is healthy."""
        try:
            if not self._arango_db or not self._should_skip_health_check('arango'):
                return False
            self._arango_db.version()
            return True
        except Exception:
            return False
    
    def initialize_opensearch(self, opensearch_url: str) -> OpenSearch:
        """
        Initialize OpenSearch connection with optimization.
        
        Args:
            opensearch_url: OpenSearch server URL
            
        Returns:
            OpenSearch: Connected client
        """
        with self._lock:
            if self._opensearch_client and self._is_opensearch_healthy():
                return self._opensearch_client
            
            try:
                start_time = time.time()
                
                self._opensearch_client = OpenSearch(
                    opensearch_url,
                    timeout=30,
                    max_retries=3,
                    retry_on_timeout=True,
                    http_compress=True
                )
                
                # Test connection
                self._opensearch_client.info()
                
                response_time = time.time() - start_time
                self._stats['opensearch'].avg_response_time = response_time
                self._stats['opensearch'].total_connections += 1
                self._stats['opensearch'].active_connections = 1
                
                logger.info(f"OpenSearch connection established in {response_time:.3f}s")
                return self._opensearch_client
                
            except Exception as e:
                self._stats['opensearch'].failed_connections += 1
                logger.error(f"Failed to connect to OpenSearch: {e}")
                self._opensearch_client = None
                raise
    
    def _is_opensearch_healthy(self) -> bool:
        """Check if OpenSearch connection is healthy."""
        try:
            if not self._opensearch_client or not self._should_skip_health_check('opensearch'):
                return False
            self._opensearch_client.info()
            return True
        except Exception:
            return False
    
    def _should_skip_health_check(self, service: str) -> bool:
        """Check if we should skip health check based on interval."""
        now = time.time()
        last_check = self._last_health_check.get(service, 0)
        
        if now - last_check < self._health_check_interval:
            return True
        
        self._last_health_check[service] = now
        return False
    
    @asynccontextmanager
    async def get_weaviate_client(self) -> AsyncContextManager[weaviate.WeaviateClient]:
        """Get Weaviate client with automatic health checking."""
        client = self._weaviate_client
        if not client or not self._is_weaviate_healthy():
            raise Exception("Weaviate client not available or unhealthy")
        
        try:
            yield client
        except Exception as e:
            logger.error(f"Weaviate operation failed: {e}")
            # Mark connection as potentially unhealthy
            self._last_health_check['weaviate'] = 0
            raise
    
    def get_arango_db(self):
        """Get ArangoDB instance with health checking."""
        if not self._arango_db or not self._is_arango_healthy():
            raise Exception("ArangoDB not available or unhealthy")
        return self._arango_db
    
    def get_opensearch_client(self) -> OpenSearch:
        """Get OpenSearch client with health checking."""
        if not self._opensearch_client or not self._is_opensearch_healthy():
            raise Exception("OpenSearch client not available or unhealthy")
        return self._opensearch_client
    
    def get_connection_stats(self) -> Dict[str, ConnectionStats]:
        """Get connection pool statistics."""
        return self._stats.copy()
    
    async def health_check_all(self) -> Dict[str, bool]:
        """Perform health check on all connections."""
        results = {}
        
        # Check Weaviate
        try:
            if self._weaviate_client:
                results['weaviate'] = self._weaviate_client.is_ready()
            else:
                results['weaviate'] = False
        except Exception:
            results['weaviate'] = False
        
        # Check ArangoDB
        try:
            if self._arango_db:
                self._arango_db.version()
                results['arango'] = True
            else:
                results['arango'] = False
        except Exception:
            results['arango'] = False
        
        # Check OpenSearch
        try:
            if self._opensearch_client:
                self._opensearch_client.info()
                results['opensearch'] = True
            else:
                results['opensearch'] = False
        except Exception:
            results['opensearch'] = False
        
        return results
    
    def close_all(self):
        """Close all database connections."""
        with self._lock:
            if self._weaviate_client:
                try:
                    self._weaviate_client.close()
                except Exception as e:
                    logger.warning(f"Error closing Weaviate client: {e}")
                finally:
                    self._weaviate_client = None
            
            if self._arango_client:
                try:
                    self._arango_client.close()
                except Exception as e:
                    logger.warning(f"Error closing ArangoDB client: {e}")
                finally:
                    self._arango_client = None
                    self._arango_db = None
            
            if self._opensearch_client:
                try:
                    self._opensearch_client.close()
                except Exception as e:
                    logger.warning(f"Error closing OpenSearch client: {e}")
                finally:
                    self._opensearch_client = None


# Global connection pool instance
_connection_pool: Optional[DatabaseConnectionPool] = None


def get_connection_pool() -> DatabaseConnectionPool:
    """Get or create global connection pool instance."""
    global _connection_pool
    if _connection_pool is None:
        _connection_pool = DatabaseConnectionPool()
    return _connection_pool


async def initialize_database_connections(settings) -> DatabaseConnectionPool:
    """
    Initialize all database connections with the connection pool.
    
    Args:
        settings: Application settings
        
    Returns:
        DatabaseConnectionPool: Initialized connection pool
    """
    pool = get_connection_pool()
    
    # Initialize connections
    await pool.initialize_weaviate(settings.weaviate_url)
    pool.initialize_arango(
        settings.arango_url,
        settings.arango_database,
        settings.arango_username,
        settings.arango_password
    )
    pool.initialize_opensearch(settings.opensearch_url)
    
    logger.info("All database connections initialized successfully")
    return pool
