"""
Vector indexing service for the Weaviate Manager.

This module handles vector indexing operations including batch processing,
collection management, and object preparation for storage in Weaviate.
"""

import asyncio
import logging
from typing import Dict, Any, List, Optional, Union

from prometheus_client import Counter, Histogram

from ..config import Settings
from .weaviate_client import WeaviateManager

# Configure logging
logger = logging.getLogger(__name__)

# Prometheus metrics
VECTOR_INDEXING_OPERATIONS = Counter(
    'weaviate_vector_indexing_operations_total',
    'Total vector indexing operations',
    ['operation', 'status', 'collection']
)

VECTOR_INDEXING_DURATION = Histogram(
    'weaviate_vector_indexing_duration_seconds',
    'Time spent on vector indexing operations',
    ['operation']
)

OBJECTS_INDEXED_TOTAL = Counter(
    'weaviate_objects_indexed_total',
    'Total objects indexed in Weaviate',
    ['collection']
)


class VectorIndexer:
    """
    Handles vector indexing operations for the Weaviate Manager.
    
    Manages the preparation and storage of vector embeddings and associated
    metadata in Weaviate collections with proper error handling and metrics.
    """
    
    def __init__(self, settings: Settings) -> None:
        """
        Initialize the vector indexer.
        
        Args:
            settings: Configuration settings for the service
        """
        self.settings = settings
        self.manager: Optional[WeaviateManager] = None
        logger.info("VectorIndexer initialized")

    async def initialize(self) -> None:
        """
        Initialize the vector indexer.
        
        Note: The WeaviateManager instance is set externally by the worker
        to avoid circular dependencies.
        """
        # Use await to make this properly async
        await asyncio.sleep(0)  # Small async operation for proper async pattern
        logger.info("Vector indexer initialization completed")

    async def index_vectors(
        self,
        chunks: List[Dict[str, Any]],
        collection_info: Dict[str, Any],
        tenant_id: str,
        original_metadata: Optional[Dict[str, Any]] = None
    ) -> int:
        """
        Index vectors into the appropriate Weaviate collection.
        
        Args:
            chunks: List of chunk objects containing vectors and metadata
            collection_info: Collection resolution information
            tenant_id: Unique identifier for the tenant
            original_metadata: Original document metadata for dynamic class creation
            
        Returns:
            Number of successfully indexed objects
            
        Raises:
            Exception: If indexing fails and cannot be recovered
        """
        if not chunks:
            logger.warning("No chunks provided for indexing")
            return 0
        
        if not self.manager:
            logger.error("WeaviateManager not available for indexing")
            VECTOR_INDEXING_OPERATIONS.labels(
                operation="index_vectors",
                status="error",
                collection="unknown"
            ).inc()
            raise RuntimeError("WeaviateManager not initialized")
        
        # Get physical collection name
        class_name = collection_info.get(
            "physical_collection", 
            self.settings.default_class_name
        )
        
        logger.info(
            f"Indexing {len(chunks)} vectors for tenant {tenant_id} "
            f"in collection {class_name}"
        )
        
        try:
            with VECTOR_INDEXING_DURATION.labels(operation="index_vectors").time():
                # Ensure dynamic class exists before inserting
                if self.settings.enable_dynamic_classes:
                    try:
                        await self.manager.create_dynamic_class(
                            class_name, 
                            original_metadata or {}
                        )
                    except Exception as e:
                        logger.warning(
                            f"Failed to create dynamic class {class_name}: {e}. "
                            "Proceeding with default class."
                        )
                
                # Prepare objects and vectors for indexing
                prepared_data = self._prepare_vectors_for_indexing(chunks, tenant_id)
                
                if not prepared_data["objects"]:
                    logger.warning("No valid objects prepared for indexing")
                    return 0
                
                # Perform batch indexing
                expected = len(prepared_data["objects"])
                indexed_count = await self.manager.batch_insert(
                    class_name,
                    prepared_data["objects"],
                    prepared_data["vectors"]
                )
                
                OBJECTS_INDEXED_TOTAL.labels(collection=class_name).inc(indexed_count)
                
                # A batch Weaviate only partly accepted leaves a hole in the index that
                # nothing downstream can detect, so it is raised rather than returned:
                # the caller marks the event failed and the message reaches the DLQ
                # instead of the document being reported as ingested.
                if indexed_count < expected:
                    raise RuntimeError(
                        f"Weaviate accepted only {indexed_count}/{expected} objects for "
                        f"collection {class_name}; see the preceding rejection log"
                    )
                
                # Record metrics
                VECTOR_INDEXING_OPERATIONS.labels(
                    operation="index_vectors",
                    status="success",
                    collection=class_name
                ).inc()
                
                logger.info(
                    f"Successfully indexed {indexed_count}/{len(chunks)} objects "
                    f"in collection {class_name}"
                )
                
                return indexed_count
                
        except Exception as e:
            logger.error(f"Vector indexing failed for collection {class_name}: {e}")
            VECTOR_INDEXING_OPERATIONS.labels(
                operation="index_vectors",
                status="error",
                collection=class_name
            ).inc()
            raise

    def _prepare_vectors_for_indexing(
        self,
        chunks: List[Dict[str, Any]],
        tenant_id: str
    ) -> Dict[str, List[Any]]:
        """
        Prepare chunk objects and vectors for Weaviate indexing.
        
        Args:
            chunks: List of chunk objects containing vectors and metadata
            tenant_id: Unique identifier for the tenant
            
        Returns:
            Dictionary containing prepared objects and vectors lists
        """
        prepared_objects = []
        prepared_vectors = []
        skipped_count = 0
        
        for chunk in chunks:
            try:
                # Create a copy to avoid modifying original
                properties = chunk.copy()
                
                # Extract vector/embedding - try both field names
                vector = properties.pop("embedding", None)
                if vector is None:
                    vector = properties.pop("vector", None)
                
                if vector is None:
                    logger.debug(f"Skipping chunk without vector: {chunk.get('chunk_id', 'unknown')}")
                    skipped_count += 1
                    continue
                
                # Validate vector format
                if not isinstance(vector, (list, tuple)) or not vector:
                    logger.warning(f"Invalid vector format for chunk: {chunk.get('chunk_id', 'unknown')}")
                    skipped_count += 1
                    continue
                
                # Remove fields that should not be in properties
                self._clean_properties_for_weaviate(properties)
                
                # Ensure tenant_id is set
                properties.setdefault("tenant_id", tenant_id)
                
                # Add processing metadata
                properties.setdefault(
                    "indexed_at",
                    asyncio.get_event_loop().time()
                )
                
                prepared_objects.append(properties)
                prepared_vectors.append(vector)
                
            except Exception as e:
                logger.error(f"Error preparing chunk for indexing: {e}")
                skipped_count += 1
                continue
        
        if skipped_count > 0:
            logger.warning(f"Skipped {skipped_count} chunks during preparation")
        
        return {
            "objects": prepared_objects,
            "vectors": prepared_vectors
        }

    def _clean_properties_for_weaviate(self, properties: Dict[str, Any]) -> None:
        """
        Clean properties dictionary for Weaviate v4 compatibility.
        
        Removes fields that should not be included in the properties
        when storing objects in Weaviate.
        
        Args:
            properties: Properties dictionary to clean (modified in-place)
        """
        # Fields that should be removed from properties
        fields_to_remove = {
            "id", "_id", "vector", "embedding",
            "uuid", "_uuid", "_additional"
        }
        
        for field in fields_to_remove:
            properties.pop(field, None)
        
        # Ensure proper data types for known fields
        if "page_number" in properties:
            try:
                properties["page_number"] = int(properties["page_number"])
            except (ValueError, TypeError):
                properties.pop("page_number", None)
        
        if "chunk_index" in properties:
            try:
                properties["chunk_index"] = int(properties["chunk_index"])
            except (ValueError, TypeError):
                properties.pop("chunk_index", None)
        
        if "token_count" in properties:
            try:
                properties["token_count"] = int(properties["token_count"])
            except (ValueError, TypeError):
                properties.pop("token_count", None)

    def get_indexing_stats(self) -> Dict[str, Any]:
        """
        Get indexing statistics and health information.
        
        Returns:
            Dictionary containing indexing statistics
        """
        return {
            "manager_available": self.manager is not None,
            "manager_healthy": (
                self.manager.is_healthy() 
                if self.manager else False
            ),
            "settings": {
                "batch_size": self.settings.weaviate_batch_size,
                "dynamic_classes_enabled": self.settings.enable_dynamic_classes,
                "default_class": self.settings.default_class_name
            }
        }

