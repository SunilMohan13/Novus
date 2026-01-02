import asyncio
import logging
from typing import List, Dict, Any, Optional
from datetime import datetime, timezone

import weaviate
import httpx
from weaviate.exceptions import WeaviateBaseError as WeaviateException
from urllib.parse import urlparse
from tenacity import retry, stop_after_attempt, wait_exponential
from weaviate.classes.config import Property, DataType, Configure

from ..config import Settings

logger = logging.getLogger(__name__)

class WeaviateManager:
    """
    Manages Weaviate client connections and schema operations
    """
    
    def __init__(self, settings: Settings):
        self.settings = settings
        self.client = None
        self.http: Optional[httpx.AsyncClient] = None
        # Central list of allowed properties for the default schema. Only these will be inserted
        self.allowed_properties = {
            "chunk_id",
            "text",
            "summary",
            "chunk_type",
            "content_type",  # Added for content type support
            "topic",
            "device",
            "version",
            "version_range",
            "class_name",
            "pdf_name",
            "tenant_id",
            "acl_level",
            "weaviate_collection",
            "kg_node_id",
            "provenance_uri",
            "meta_embedding_id",
            "page_number",
            "chunk_index",
            "token_count",
            "chunk_quality_score",  # Added for quality scoring
            "processing_timestamp",  # Added for processing metadata
            "embedding_model",  # Added for tracking model used
            "embedding_dimensions",  # Added for dimension tracking
            "section_title",  # Added for document structure
            "heading_level",  # Added for hierarchical structure
            "document_summary",  # Added for document-level context
            "created_at",
            "updated_at",
            "is_procedure",
            "contains_commands",
            "contains_error_codes",
            # NEW: Dynamic LLM-extracted metadata fields for enhanced retrieval
            "domain",  # Document domain (networking, finance, legal, etc.)
            "document_type",  # Document type (manual, report, guide, etc.)
            "main_topic",  # Primary topic of the chunk
            "confidence_score",  # Overall confidence score for metadata quality
            "language",  # Document language (en, es, fr, etc.)
        }
        
        # Dynamic class configurations for different content types
        self.content_type_configs = {
            "technical": {
                "description": "Technical documentation and procedures",
                "vector_config": {"distance": "cosine"},
                "additional_properties": ["technical_category", "complexity_level"]
            },
            "structured": {
                "description": "Structured data like tables and lists", 
                "vector_config": {"distance": "cosine"},
                "additional_properties": ["table_headers", "data_structure"]
            },
            "mixed": {
                "description": "Mixed content with text and structural elements",
                "vector_config": {"distance": "cosine"},
                "additional_properties": ["structure_type", "primary_content"]
            }
        }

    async def initialize(self):
        """Initialize Weaviate client with retry logic"""
        max_retries = 5
        retry_delay = 2
        
        for attempt in range(max_retries):
            try:
                # Initialize Weaviate v4 client
                parsed = urlparse(self.settings.weaviate_url)
                host = parsed.hostname or "weaviate"
                port = parsed.port or 8080
                
                logger.info(f"Attempting to connect to Weaviate at {host}:{port} (attempt {attempt + 1}/{max_retries})")
                
                self.client = weaviate.connect_to_custom(
                    http_host=host,
                    http_port=port,
                    http_secure=False,
                    grpc_host=host,
                    grpc_port=50051,
                    grpc_secure=False,
                )
                # REST client for schema operations not covered by the Python client
                self.http = httpx.AsyncClient(base_url=f"http://{host}:{port}", timeout=30)
                
                # Test the connection
                self.client.collections.list_all()
                
                # Ensure default schema exists
                await self._ensure_default_schema()
                
                logger.info("Weaviate manager initialized successfully")
                return
                
            except Exception as e:
                logger.warning(f"Failed to connect to Weaviate (attempt {attempt + 1}/{max_retries}): {e}")
                if self.client:
                    try:
                        self.client.close()
                    except:
                        pass
                    self.client = None
                
                if attempt < max_retries - 1:
                    logger.info(f"Retrying in {retry_delay} seconds...")
                    await asyncio.sleep(retry_delay)
                    retry_delay *= 2  # Exponential backoff
                else:
                    logger.error(f"Failed to initialize Weaviate manager after {max_retries} attempts: {e}")
                    raise

    async def _ensure_default_schema(self):
        """Ensure the default DocChunk class exists"""
        try:
            # Prefer REST schema check so we can validate vectorConfig/dimensions
            existing_schema = await self._rest_get_class(self.settings.default_class_name)
            if not existing_schema:
                await self._create_default_class()
            else:
                # Validate vector dimensions; recreate if mismatched
                existing_dims = None
                try:
                    vc = existing_schema.get("vectorConfig") or {}
                    default_space = vc.get("default") or {}
                    existing_dims = default_space.get("dimensions")
                except Exception:
                    existing_dims = None
                
                # Only recreate if dimensions are explicitly set and different
                # If existing_dims is None, assume schema is valid to preserve data
                if existing_dims is not None and existing_dims != self.settings.vector_dimensions:
                    logger.warning(
                        f"Collection {self.settings.default_class_name} has dimensions={existing_dims}; expected {self.settings.vector_dimensions}. Recreating."
                    )
                    await self._rest_delete_class(self.settings.default_class_name)
                    await self._create_default_class()
                elif existing_dims is None:
                    logger.info(f"Default collection {self.settings.default_class_name} already exists (dimensions not specified in schema - preserving existing data)")
                else:
                    logger.info(f"Default collection {self.settings.default_class_name} already exists with correct dimensions")
                
        except Exception as e:
            logger.error(f"Failed to ensure default schema: {e}")
            raise

    async def _create_default_class(self):
        """Create the default DocChunk class, supporting both new and legacy endpoints."""
        body = {
            "class": self.settings.default_class_name,
            "description": "Document chunks for RAG system",
            "vectorizer": "none",
            "vectorIndexType": "hnsw",
            "vectorIndexConfig": {
                "efConstruction": self.settings.hnsw_ef_construction,
                "maxConnections": self.settings.hnsw_max_connections,
            },
            "vectorConfig": {
                "default": {
                    "vectorizer": "none",
                    "distance": "cosine",
                    "dimensions": self.settings.vector_dimensions,
                }
            },
            "properties": [
                {"name": "chunk_id", "dataType": ["text"]},
                {"name": "text", "dataType": ["text"]},
                {"name": "summary", "dataType": ["text"]},
                {"name": "chunk_type", "dataType": ["text"]},
                {"name": "topic", "dataType": ["text"]},
                {"name": "device", "dataType": ["text"]},
                {"name": "version", "dataType": ["text"]},
                {"name": "version_range", "dataType": ["text"]},
                {"name": "class_name", "dataType": ["text"]},
                {"name": "pdf_name", "dataType": ["text"]},
                {"name": "tenant_id", "dataType": ["text"]},
                {"name": "acl_level", "dataType": ["text"]},
                {"name": "weaviate_collection", "dataType": ["text"]},
                {"name": "kg_node_id", "dataType": ["text"]},
                {"name": "provenance_uri", "dataType": ["text"]},
                {"name": "meta_embedding_id", "dataType": ["text"]},
                {"name": "page_number", "dataType": ["int"]},
                {"name": "chunk_index", "dataType": ["int"]},
                {"name": "token_count", "dataType": ["int"]},
                {"name": "created_at", "dataType": ["date"]},
                {"name": "updated_at", "dataType": ["date"]},
                {"name": "is_procedure", "dataType": ["boolean"]},
                {"name": "contains_commands", "dataType": ["boolean"]},
                {"name": "contains_error_codes", "dataType": ["boolean"]},
                # NEW: Dynamic LLM-extracted metadata properties for enhanced retrieval
                {"name": "domain", "dataType": ["text"]},
                {"name": "document_type", "dataType": ["text"]},
                {"name": "main_topic", "dataType": ["text"]},
                {"name": "confidence_score", "dataType": ["number"]},
                {"name": "language", "dataType": ["text"]},
            ],
        }
        try:
            # Try new endpoint first
            r = await self.http.post("/v1/schema/classes", json=body)
            r.raise_for_status()
            logger.info(f"Created default class: {self.settings.default_class_name}")
        except Exception as e:
            # If 405, try legacy endpoint
            if hasattr(e, 'response') and getattr(e.response, 'status_code', None) == 405:
                logger.warning("/v1/schema/classes not allowed, retrying with legacy /v1/schema endpoint.")
                try:
                    legacy_body = body.copy()
                    # Remove vectorConfig for legacy endpoint
                    legacy_body.pop("vectorConfig", None)
                    r = await self.http.post("/v1/schema", json=legacy_body)
                    r.raise_for_status()
                    logger.info(f"Created default class (legacy endpoint): {self.settings.default_class_name}")
                except Exception as e2:
                    logger.error(f"Failed to create default class with legacy endpoint: {e2}")
                    raise
            else:
                logger.error(f"Failed to create default class: {e}")

    async def create_content_type_class(self, content_type: str, tenant_id: str = None) -> str:
        """
        Dynamically create a Weaviate class for specific content type
        """
        try:
            # Generate class name for content type
            class_suffix = content_type.capitalize()
            if tenant_id:
                class_name = f"{self.settings.default_class_name}_{tenant_id}_{class_suffix}"
            else:
                class_name = f"{self.settings.default_class_name}_{class_suffix}"
            
            # Check if class already exists
            try:
                existing_classes = self.client.collections.list_all()
                existing_class_names = []
                for c in existing_classes:
                    if hasattr(c, 'name'):
                        existing_class_names.append(c.name)
                    elif isinstance(c, str):
                        existing_class_names.append(c)
                    else:
                        # Try to get name from various possible attributes
                        name = getattr(c, 'class_name', None) or getattr(c, 'className', None) or str(c)
                        existing_class_names.append(name)
                
                if class_name in existing_class_names:
                    logger.info(f"Class {class_name} already exists")
                    return class_name
            except Exception as list_error:
                logger.warning(f"Could not list existing classes: {list_error}. Proceeding with class creation.")
            
            
            # Get content type configuration
            content_config = self.content_type_configs.get(content_type, self.content_type_configs["mixed"])
            
            # Build enhanced schema
            properties = [
                {"name": "chunk_id", "dataType": ["text"]},
                {"name": "text", "dataType": ["text"]},
                {"name": "summary", "dataType": ["text"]},
                {"name": "chunk_type", "dataType": ["text"]},
                {"name": "content_type", "dataType": ["text"]},
                {"name": "topic", "dataType": ["text"]},
                {"name": "device", "dataType": ["text"]},
                {"name": "version", "dataType": ["text"]},
                {"name": "tenant_id", "dataType": ["text"]},
                {"name": "chunk_quality_score", "dataType": ["number"]},
                {"name": "processing_timestamp", "dataType": ["date"]},
                {"name": "embedding_model", "dataType": ["text"]},
                {"name": "embedding_dimensions", "dataType": ["int"]},
                {"name": "section_title", "dataType": ["text"]},
                {"name": "heading_level", "dataType": ["int"]},
                {"name": "document_summary", "dataType": ["text"]},
                {"name": "page_number", "dataType": ["int"]},
                {"name": "chunk_index", "dataType": ["int"]},
                {"name": "token_count", "dataType": ["int"]},
                {"name": "created_at", "dataType": ["date"]},
                {"name": "updated_at", "dataType": ["date"]},
            ]
            
            # Add content-type specific properties
            for prop_name in content_config.get("additional_properties", []):
                properties.append({"name": prop_name, "dataType": ["text"]})
            
            schema_body = {
                "class": class_name,
                "description": content_config["description"],
                "vectorizer": "none",
                "vectorIndexType": "hnsw",
                "vectorIndexConfig": {
                    "efConstruction": self.settings.hnsw_ef_construction,
                    "maxConnections": self.settings.hnsw_max_connections,
                },
                "vectorConfig": {
                    "default": {
                        "vectorizer": "none",
                        "distance": content_config["vector_config"]["distance"],
                        "dimensions": self.settings.vector_dimensions,
                    }
                },
                "properties": properties
            }
            
            try:
                # Try new endpoint first
                response = await self.http.post("/v1/schema/classes", json=schema_body)
                response.raise_for_status()
                logger.info(f"Created content-type class: {class_name} for content type: {content_type}")
                return class_name
            except Exception as e:
                # If 405, try legacy endpoint
                if hasattr(e, 'response') and getattr(e.response, 'status_code', None) == 405:
                    logger.warning("/v1/schema/classes not allowed for content-type class, retrying with legacy /v1/schema endpoint.")
                    try:
                        legacy_body = schema_body.copy()
                        # Remove vectorConfig for legacy endpoint
                        legacy_body.pop("vectorConfig", None)
                        response = await self.http.post("/v1/schema", json=legacy_body)
                        response.raise_for_status()
                        logger.info(f"Created content-type class (legacy endpoint): {class_name} for content type: {content_type}")
                        return class_name
                    except Exception as e2:
                        logger.error(f"Failed to create content-type class with legacy endpoint: {e2}")
                        raise
                else:
                    logger.error(f"Failed to create content-type class: {e}")
                    raise
            
        except Exception as e:
            logger.error(f"Failed to create content-type class for {content_type}: {e}")
            # Fallback to default class
            return self.settings.default_class_name

    async def store_with_content_type(self, objects: List[Dict[str, Any]], content_type: str = "text") -> List[str]:
        """
        Enhanced storage with content-type awareness and dynamic class creation
        """
        try:
            if not objects:
                return []
            
            logger.info(f"Storing {len(objects)} objects with content type: {content_type}")
            
            # Group objects by tenant_id for class creation
            tenant_groups = {}
            for obj in objects:
                tenant_id = obj.get("tenant_id", "default")
                if tenant_id not in tenant_groups:
                    tenant_groups[tenant_id] = []
                tenant_groups[tenant_id].append(obj)
            
            all_stored_ids = []
            
            for tenant_id, tenant_objects in tenant_groups.items():
                # Create or get content-type specific class
                class_name = await self.create_content_type_class(content_type, tenant_id)
                
                # Prepare objects for storage
                prepared_objects = []
                for obj in tenant_objects:
                    prepared_obj = self._prepare_enhanced_object(obj, content_type)
                    prepared_objects.append(prepared_obj)
                
                # Store objects in batches
                batch_size = 100
                for i in range(0, len(prepared_objects), batch_size):
                    batch = prepared_objects[i:i + batch_size]
                    batch_ids = await self._store_batch_in_class(batch, class_name)
                    all_stored_ids.extend(batch_ids)
            
            logger.info(f"Successfully stored {len(all_stored_ids)} objects with content type: {content_type}")
            return all_stored_ids
            
        except Exception as e:
            logger.error(f"Enhanced storage failed for content type {content_type}: {e}")
            raise

    def _prepare_enhanced_object(self, obj: Dict[str, Any], content_type: str) -> Dict[str, Any]:
        """
        Prepare object with enhanced metadata and content-type specific processing
        """
        prepared = obj.copy()
        
        # Ensure content type is set
        prepared["content_type"] = content_type
        
        # Add processing metadata if not present
        if "processing_timestamp" not in prepared:
            # Ensure RFC3339 format with Z suffix for UTC
            prepared["processing_timestamp"] = datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')
        
        # Ensure quality score is present
        if "chunk_quality_score" not in prepared:
            prepared["chunk_quality_score"] = self._calculate_default_quality_score(obj)
        
        # Content-type specific enhancements
        if content_type == "technical":
            prepared = self._enhance_technical_object(prepared)
        elif content_type == "structured":
            prepared = self._enhance_structured_object(prepared)
        
        # Filter to allowed properties plus content-type specific ones
        content_config = self.content_type_configs.get(content_type, {})
        allowed_props = self.allowed_properties | set(content_config.get("additional_properties", []))
        
        filtered_obj = {k: v for k, v in prepared.items() if k in allowed_props}
        
        return filtered_obj

    def _calculate_default_quality_score(self, obj: Dict[str, Any]) -> float:
        """Calculate a default quality score for objects without one"""
        text = obj.get("text", "")
        
        if not text:
            return 0.1
        
        # Simple quality heuristics
        word_count = len(text.split())
        has_structure = any(marker in text for marker in [':', ';', '-', '•'])
        
        score = min(word_count / 100, 0.7)  # Word count component
        if has_structure:
            score += 0.2
        if len(text) > 50:
            score += 0.1
        
        return min(score, 1.0)

    def _enhance_technical_object(self, obj: Dict[str, Any]) -> Dict[str, Any]:
        """Add technical content specific enhancements"""
        text = obj.get("text", "")
        
        # Extract technical indicators
        technical_keywords = ["configure", "protocol", "interface", "command", "error", "procedure"]
        obj["complexity_level"] = "high" if any(kw in text.lower() for kw in technical_keywords) else "medium"
        
        return obj

    def _enhance_structured_object(self, obj: Dict[str, Any]) -> Dict[str, Any]:
        """Add structured content specific enhancements"""
        text = obj.get("text", "")
        
        # Detect structure type
        if "|" in text and text.count("|") > 5:
            obj["structure_type"] = "table"
        elif text.count("\n") > 3 and any(marker in text for marker in ["1.", "2.", "•", "-"]):
            obj["structure_type"] = "list"
        else:
            obj["structure_type"] = "mixed"
        
        return obj

    async def _store_batch_in_class(self, objects: List[Dict[str, Any]], class_name: str) -> List[str]:
        """Store a batch of objects in a specific class"""
        try:
            collection = self.client.collections.get(class_name)
            stored_ids = []
            
            # Use the batch API for better performance and error handling
            with collection.batch.dynamic() as batch:
                for obj in objects:
                    # Make a copy to avoid modifying the original object
                    obj_copy = obj.copy() if isinstance(obj, dict) else {}
                    
                    # Extract vector if present
                    vector = obj_copy.pop("embedding", None)
                    
                    # Ensure properties is a dictionary
                    if hasattr(obj_copy, '__dict__'):
                        # If it's an object with attributes, convert to dict
                        properties = obj_copy.__dict__
                    else:
                        properties = obj_copy
                    
                    # Add object to batch - properties should be a dict, not DataObject
                    result = batch.add_object(properties=properties, vector=vector)
                    if result:
                        stored_ids.append(str(result))
            
            # Check for any failed objects
            if hasattr(batch, 'failed_objects') and batch.failed_objects:
                failed_count = len(batch.failed_objects)
                logger.warning(f"Batch insertion failed for {failed_count} objects in class {class_name}")
                for failed_obj in batch.failed_objects:
                    logger.error(f"Failed object: {failed_obj}")
            
            logger.info(f"Successfully stored {len(stored_ids)} objects in class {class_name}")
            return stored_ids
            
        except Exception as e:
            logger.error(f"Failed to store batch in class {class_name}: {e}")
            raise

    async def query_by_content_type(self, 
                                  query_vector: List[float], 
                                  content_type: str = None,
                                  tenant_id: str = None,
                                  limit: int = 10,
                                  additional_filters: Dict[str, Any] = None) -> List[Dict[str, Any]]:
        """
        Enhanced query with content-type filtering and multi-class search
        """
        try:
            results = []
            
            # Determine target classes
            if content_type and tenant_id:
                # Query specific content-type class
                class_name = await self.create_content_type_class(content_type, tenant_id)
                class_results = await self._query_single_class(
                    class_name, query_vector, limit, additional_filters
                )
                results.extend(class_results)
            elif content_type:
                # Query all classes for this content type across tenants
                for suffix in ["default", tenant_id] if tenant_id else ["default"]:
                    class_name = f"{self.settings.default_class_name}_{suffix}_{content_type.capitalize()}"
                    try:
                        class_results = await self._query_single_class(
                            class_name, query_vector, limit, additional_filters
                        )
                        results.extend(class_results)
                    except Exception as e:
                        logger.debug(f"Class {class_name} not found or query failed: {e}")
            else:
                # Query default class
                class_results = await self._query_single_class(
                    self.settings.default_class_name, query_vector, limit, additional_filters
                )
                results.extend(class_results)
            
            # Sort by relevance and limit
            results.sort(key=lambda x: x.get("score", 0), reverse=True)
            return results[:limit]
            
        except Exception as e:
            logger.error(f"Enhanced query failed: {e}")
            raise

    async def _query_single_class(self, 
                                class_name: str, 
                                query_vector: List[float],
                                limit: int,
                                additional_filters: Dict[str, Any] = None) -> List[Dict[str, Any]]:
        """Query a single Weaviate class"""
        try:
            collection = self.client.collections.get(class_name)
            
            # Build query
            query_builder = collection.query.near_vector(
                near_vector=query_vector,
                limit=limit,
                return_metadata=["score", "vector"]
            )
            
            # Add filters if provided
            if additional_filters:
                # Convert filters to Weaviate v4 format
                # This is a simplified implementation
                pass
            
            response = query_builder
            
            # Process results
            results = []
            for item in response.objects:
                result = {
                    "id": str(item.uuid),
                    "score": item.metadata.score if item.metadata else 0.0,
                    **item.properties
                }
                results.append(result)
            
            return results
            
        except Exception as e:
            logger.debug(f"Query failed for class {class_name}: {e}")
            return []

    async def get_collection_stats(self, content_type: str = None) -> Dict[str, Any]:
        """Get statistics for collections, optionally filtered by content type"""
        try:
            stats = {
                "total_classes": 0,
                "total_objects": 0,
                "content_type_breakdown": {},
                "classes": []
            }
            
            # List all collections
            collections = self.client.collections.list_all()
            
            for collection in collections:
                class_name = collection.name
                
                # Filter by content type if specified
                if content_type:
                    if not class_name.endswith(f"_{content_type.capitalize()}"):
                        continue
                
                try:
                    # Get collection info
                    coll = self.client.collections.get(class_name)
                    
                    # This is a simplified way to get object count
                    # In practice, you might need to use aggregation queries
                    class_stats = {
                        "name": class_name,
                        "object_count": 0,  # Would need proper aggregation
                        "content_type": self._extract_content_type_from_class_name(class_name)
                    }
                    
                    stats["classes"].append(class_stats)
                    stats["total_classes"] += 1
                    
                except Exception as e:
                    logger.warning(f"Failed to get stats for class {class_name}: {e}")
            
            return stats
            
        except Exception as e:
            logger.error(f"Failed to get collection stats: {e}")
            return {"error": str(e)}

    def _extract_content_type_from_class_name(self, class_name: str) -> str:
        """Extract content type from class name"""
        for content_type in self.content_type_configs.keys():
            if class_name.endswith(f"_{content_type.capitalize()}"):
                return content_type
        return "default"

    async def create_dynamic_class(self, class_name: str, metadata: Dict[str, Any]) -> bool:
        """
        Create a dynamic class for specific document types (based on metadata)
        """
        try:
            if not self.settings.enable_dynamic_classes:
                logger.debug("Dynamic classes disabled")
                return False
            # Check if class already exists
            existing_classes = [c.name for c in self.client.collections.list_all()]
            if class_name in existing_classes:
                logger.info(f"Dynamic class {class_name} already exists")
                return True
            # Create class schema based on default but with custom name
            class_schema = await self._build_class_schema(class_name, metadata)
            self.client.collections.create(class_schema)
            logger.info(f"Created dynamic class: {class_name}")
            return True
        except Exception as e:
            logger.error(f"Failed to create dynamic class {class_name}: {e}")
            return False
    async def upsert_chunks_with_dynamic_collection(self, chunks: list, metadata: dict) -> int:
        """
        Upsert chunks into a dynamically created collection based on metadata, using cross-store ID.
        """
        # Build dynamic class name from metadata (e.g., topic_device_version)
        topic = metadata.get("topic", "Generic")
        device = metadata.get("device", "Device")
        version = metadata.get("version", "v1")
        class_name = f"{topic}_{device}_{version}".replace(" ", "_")
        await self.create_dynamic_class(class_name, metadata)
        # Prepare objects and vectors
        objects = []
        vectors = []
        for chunk in chunks:
            obj = chunk.copy()
            # Ensure cross-store ID is present
            obj["cross_store_id"] = chunk.get("chunk_id")
            # Surface the collection name for downstream Arango node linkage
            obj.setdefault("weaviate_collection", class_name)
            # Remove vector from properties
            vec = obj.pop("embedding", None)
            if vec is None:
                continue
            objects.append(obj)
            vectors.append(vec)
        if not objects:
            return 0
        return await self.batch_insert(class_name, objects, vectors)

    async def _build_class_schema(self, class_name: str, metadata: Dict[str, Any]) -> Dict[str, Any]:
        """
        Build class schema for dynamic classes
        """
        # Use the same schema as default class but with different name
        default_schema = await self._get_default_class_schema()
        default_schema["class"] = class_name
        default_schema["description"] = f"Dynamic class for {metadata.get('topic', 'unknown')} documents"
        
        return default_schema

    async def _get_default_class_schema(self) -> Dict[str, Any]:
        """Get the default class schema template"""
        # This would return the same schema as in _create_default_class
        # Simplified for brevity
        return {
            "name": self.settings.default_class_name,
            "vectorizer_config": {"none": {}},
            "vector_index_config": {"hnsw": {"ef_construction": self.settings.hnsw_ef_construction, "max_connections": self.settings.hnsw_max_connections}},
            "properties": [],
        }

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=4, max=10))
    async def batch_insert(
        self,
        class_name: str,
        objects: List[Dict[str, Any]],
        vectors: List[List[float]]
    ) -> int:
        """
        Batch insert objects with vectors into Weaviate
        """
        try:
            if len(objects) != len(vectors):
                raise ValueError("Objects and vectors count mismatch")
            
            # Basic diagnostics to catch common issues like vector-dimension mismatch
            vector_dims = sorted({len(v) for v in vectors if isinstance(v, (list, tuple))})
            if vector_dims:
                logger.info(f"Batch inserting {len(objects)} objects into {class_name} with vector dims {vector_dims}")
            else:
                logger.info(f"Batch inserting {len(objects)} objects into {class_name} (no vectors detected)")
            
            col = self.client.collections.get(class_name)

            # Use batch context manager for robust batch processing
            added_to_batch = 0
            failed_to_add = 0
            total = len(objects)
            success = 0
            batch_failed_count = 0
            with col.batch.dynamic() as batch:
                for i, (obj, vector) in enumerate(zip(objects, vectors)):
                    try:
                        prepared = self._prepare_object(obj)
                        reserved = {k: prepared.get(k) for k in ["id", "vector", "_id"] if k in prepared}
                        for k in reserved:
                            prepared.pop(k, None)
                        batch.add_object(properties=prepared, vector=vector)
                        added_to_batch += 1
                    except Exception as e:
                        failed_to_add += 1
                        logger.error(f"Failed to add item {i+1} to batch: {e}")
                        continue
            # Check for failed objects if available
            if hasattr(batch, 'failed_objects') and batch.failed_objects:
                batch_failed_count = len(batch.failed_objects)
                logger.error(f"Batch insertion failed for {batch_failed_count} objects")
            success = added_to_batch - batch_failed_count
            failed_items = failed_to_add + batch_failed_count
            logger.info(f"Batch upsert completed: {success} successful, {failed_items} failed")
            return success
            
        except Exception as e:
            logger.error(f"Batch insert failed: {e}")
            raise

    def _prepare_object(self, obj: Dict[str, Any]) -> Dict[str, Any]:
        """
        Prepare object for Weaviate insertion
        """
        # Ensure required fields and proper data types
        prepared = obj.copy()

        # Map common nested metadata to top-level allowed fields, then drop nested structures
        metadata = prepared.pop("metadata", {}) or {}
        if isinstance(metadata, dict):
            prepared.setdefault("topic", metadata.get("topic"))
            prepared.setdefault("device", metadata.get("device"))
            # "class" in metadata maps to class_name in schema
            if metadata.get("class") and not prepared.get("class_name"):
                prepared["class_name"] = metadata.get("class")
            # Prefer original filename for pdf_name if available, otherwise pdf_title
            if not prepared.get("pdf_name"):
                prepared["pdf_name"] = prepared.get("original_filename") or metadata.get("pdf_title")

        # Remove known nested/unmodeled structures that are not in schema
        for nested_key in [
            "pdf_metadata",
            "processing_metadata",
            "content_stats",
            "content_classification",
            "extraction_method",
        ]:
            prepared.pop(nested_key, None)

        # Remove auxiliary fields that must not be stored as properties
        for drop_key in [
            "id",
            "_id",
            "vector",
            "embedding",
            "event_id",
            "original_filename",
            "total_chunks",
            "heading_level",
            "section_title",
            "char_count",
            "word_count",
            "line_count",
            "embedding_model",
            "embedding_dimensions",
            "processing_timestamp",
        ]:
            prepared.pop(drop_key, None)
        
        # Add timestamps if not present
        now = datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')
        if 'created_at' not in prepared:
            prepared['created_at'] = now
        if 'updated_at' not in prepared:
            prepared['updated_at'] = now
        
        # Ensure boolean fields are properly typed
        for bool_field in ['is_procedure', 'contains_commands', 'contains_error_codes']:
            if bool_field in prepared:
                prepared[bool_field] = bool(prepared[bool_field])
        
        # Ensure integer fields are properly typed
        for int_field in ['page_number', 'chunk_index', 'token_count']:
            if int_field in prepared and prepared[int_field] is not None:
                prepared[int_field] = int(prepared[int_field])
        
        # Ensure arrays are lists
        for array_field in ['extracted_commands', 'extracted_error_codes']:
            if array_field in prepared and prepared[array_field] is not None:
                if not isinstance(prepared[array_field], list):
                    prepared[array_field] = [prepared[array_field]]

        # Finally, restrict to schema-allowed properties only
        filtered = {k: v for k, v in prepared.items() if k in self.allowed_properties}
        return filtered

    async def delete_by_filter(self, class_name: str, where_filter: Dict[str, Any]) -> int:
        """
        Delete objects by filter (for version updates)
        """
        try:
            # First, count objects to be deleted
            col = self.client.collections.get(class_name)
            # v4 suggests iterating to delete by filter; implement a simple delete_all for now
            # TODO: translate where_filter to v4 filters
            res = col.data.delete_many(where=None)
            deleted = getattr(res, "matches", 0)
            return deleted
            
        except Exception as e:
            logger.error(f"Failed to delete objects: {e}")
            return 0

    async def get_class_info(self, class_name: str) -> Optional[Dict[str, Any]]:
        """
        Get information about a Weaviate class
        """
        try:
            return self.client.collections.get(class_name).config.get()
            
        except WeaviateException as e:
            if "class not found" in str(e).lower():
                return None
            logger.error(f"Failed to get class info for {class_name}: {e}")
            return None

    def list_collections(self) -> List[str]:
        try:
            return self.client.collections.list_all()
        except Exception as e:
            logger.error(f"Failed to list collections: {e}")
            return []

    def get_collection_count(self, class_name: str) -> Optional[int]:
        try:
            col = self.client.collections.get(class_name)
            # Try aggregate count (v4 API)
            try:
                agg = col.aggregate.over_all(total_count=True)
                return getattr(agg, "total_count", None)
            except Exception:
                pass
            # Fallback not available without scanning; return None
            return None
        except Exception as e:
            logger.error(f"Failed to get object count for {class_name}: {e}")
            return None

    def get_status(self) -> Dict[str, Any]:
        try:
            ready = self.is_healthy()
            collections = self.list_collections() if ready else []
            counts: Dict[str, Optional[int]] = {}
            for name in collections:
                counts[name] = self.get_collection_count(name)
            return {
                "weaviate_url": self.settings.weaviate_url,
                "ready": ready,
                "collections": collections,
                "counts": counts,
            }
        except Exception as e:
            logger.error(f"Failed to build status: {e}")
            return {
                "weaviate_url": self.settings.weaviate_url,
                "ready": False,
                "collections": [],
                "counts": {},
                "error": str(e),
            }

    async def close(self):
        """Close Weaviate connections"""
        try:
            if self.client is not None:
                try:
                    self.client.close()
                except Exception:
                    pass
            if self.http is not None:
                try:
                    await self.http.aclose()
                except Exception:
                    pass
            logger.info("Weaviate manager closed")
        except Exception as e:
            logger.error(f"Error closing Weaviate manager: {e}")

    def is_healthy(self) -> bool:
        """Check if Weaviate is healthy"""
        try:
            return self.client.is_ready() if self.client else False
        except Exception:
            return False

    async def _rest_get_class(self, class_name: str) -> Optional[Dict[str, Any]]:
        try:
            r = await self.http.get(f"/v1/schema/{class_name}")
            if r.status_code == 200:
                return r.json()
            return None
        except Exception:
            return None

    async def _rest_delete_class(self, class_name: str) -> bool:
        try:
            r = await self.http.delete(f"/v1/schema/{class_name}")
            return r.status_code in (200, 204)
        except Exception:
            return False
