"""
Collection resolution service for the Weaviate Manager.

This module handles dynamic collection resolution by interfacing with the
collection registry service to map logical collection names to physical
Weaviate collections based on tenant and metadata information.
"""

import asyncio
import logging
from typing import Dict, Any, Optional

import httpx
from prometheus_client import Counter, Histogram

from ..config import Settings

# Configure logging
logger = logging.getLogger(__name__)

# Prometheus metrics
COLLECTION_RESOLUTIONS_TOTAL = Counter(
    'weaviate_collection_resolutions_total',
    'Total collection resolution attempts',
    ['status']
)

COLLECTION_RESOLUTION_DURATION = Histogram(
    'weaviate_collection_resolution_seconds',
    'Time spent resolving collections'
)


class CollectionResolver:
    """
    Resolves logical collection names to physical Weaviate collections.
    
    Interfaces with the collection registry service to determine appropriate
    collection routing based on tenant information and document metadata.
    """
    
    def __init__(self, settings: Settings) -> None:
        """
        Initialize the collection resolver.
        
        Args:
            settings: Configuration settings for the service
        """
        self.settings = settings
        self.http: Optional[httpx.AsyncClient] = None
        logger.info("CollectionResolver initialized")

    async def initialize(self) -> None:
        """
        Initialize HTTP client for collection registry communication.
        
        Raises:
            Exception: If HTTP client initialization fails
        """
        try:
            # Use await to make this properly async
            await asyncio.sleep(0)  # Small async operation to satisfy linter
            self.http = httpx.AsyncClient(
                timeout=self.settings.collection_registry_timeout,
                follow_redirects=True
            )
            logger.info("Collection resolver HTTP client initialized")
        except Exception as e:
            logger.error(f"Failed to initialize collection resolver: {e}")
            raise

    async def resolve_collection(
        self, 
        tenant_id: str, 
        metadata: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Resolve logical collection name to physical collection configuration.
        
        Args:
            tenant_id: Unique identifier for the tenant
            metadata: Document metadata containing topic, device, version info
            
        Returns:
            Dictionary containing collection resolution information including:
            - logical_name: The logical collection identifier
            - physical_collection: Physical collection name in Weaviate
            - tenant_id: Tenant identifier
            - routing_info: Additional routing configuration
            
        Raises:
            Exception: If resolution fails and no fallback is available
        """
        logical_name = self._build_logical_name(metadata)
        
        if not self.http:
            logger.error("HTTP client not initialized")
            return self._get_fallback_collection(logical_name, tenant_id)
        
        try:
            with COLLECTION_RESOLUTION_DURATION.time():
                url = f"{self.settings.collection_registry_url}/resolve/{logical_name}"
                logger.debug(f"Resolving collection: {logical_name} for tenant: {tenant_id}")
                
                response = await self.http.get(
                    url,
                    params={"tenant_id": tenant_id}
                )
                
                if response.status_code == 200:
                    data = response.json()
                    data["tenant_id"] = tenant_id
                    
                    COLLECTION_RESOLUTIONS_TOTAL.labels(status="success").inc()
                    logger.info(
                        f"Successfully resolved collection {logical_name} "
                        f"to {data.get('physical_collection', 'unknown')}"
                    )
                    return data
                    
                elif response.status_code == 404:
                    logger.warning(f"Collection {logical_name} not found in registry")
                    COLLECTION_RESOLUTIONS_TOTAL.labels(status="not_found").inc()
                else:
                    logger.warning(
                        f"Collection resolution failed with status {response.status_code}"
                    )
                    COLLECTION_RESOLUTIONS_TOTAL.labels(status="error").inc()
                    
        except httpx.TimeoutException:
            logger.error(f"Timeout resolving collection {logical_name}")
            COLLECTION_RESOLUTIONS_TOTAL.labels(status="timeout").inc()
        except Exception as e:
            logger.error(f"Error resolving collection {logical_name}: {e}")
            COLLECTION_RESOLUTIONS_TOTAL.labels(status="error").inc()
        
        # Return fallback configuration
        return self._get_fallback_collection(logical_name, tenant_id)

    def _build_logical_name(self, metadata: Dict[str, Any]) -> str:
        """
        Build logical collection name from metadata.
        
        Args:
            metadata: Document metadata dictionary
            
        Returns:
            Logical collection name string
        """
        topic = metadata.get("topic", "Device")
        device = metadata.get("device", "Generic")
        version = metadata.get("version", "v1")
        
        # Sanitize components for collection naming
        topic = self._sanitize_name_component(topic)
        device = self._sanitize_name_component(device)
        version = self._sanitize_name_component(version)
        
        logical_name = f"{topic}_{device}_{version}"
        logger.debug(f"Built logical name: {logical_name}")
        return logical_name

    def _sanitize_name_component(self, component: str) -> str:
        """
        Sanitize a name component for use in collection names.
        
        Args:
            component: Name component to sanitize
            
        Returns:
            Sanitized component string
        """
        if not component:
            return "Unknown"
        
        # Replace spaces and special characters with underscores
        sanitized = "".join(c if c.isalnum() else "_" for c in component)
        
        # Remove consecutive underscores and trim
        sanitized = "_".join(part for part in sanitized.split("_") if part)
        
        return sanitized or "Unknown"

    def _get_fallback_collection(
        self, 
        logical_name: str, 
        tenant_id: str
    ) -> Dict[str, Any]:
        """
        Get fallback collection configuration when resolution fails.
        
        Args:
            logical_name: Logical collection name
            tenant_id: Tenant identifier
            
        Returns:
            Fallback collection configuration
        """
        fallback_config = {
            "logical_name": logical_name,
            "physical_collection": self.settings.default_class_name,
            "tenant_id": tenant_id,
            "routing_info": {},
            "fallback": True
        }
        
        logger.info(
            f"Using fallback collection configuration for {logical_name}: "
            f"{self.settings.default_class_name}"
        )
        
        return fallback_config

    async def close(self) -> None:
        """Close HTTP client and cleanup resources."""
        if self.http:
            try:
                await self.http.aclose()
                logger.info("Collection resolver HTTP client closed")
            except Exception as e:
                logger.error(f"Error closing collection resolver: {e}")
        self.http = None

