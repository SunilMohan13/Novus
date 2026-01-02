import asyncio
import logging
import uuid
from typing import List, Optional, Dict, Any
from datetime import datetime, timedelta

import motor.motor_asyncio
import redis.asyncio as redis

from ..models import CollectionInfo, CollectionStatus, RegistryStats
from ..config import Settings

logger = logging.getLogger(__name__)

class RegistryManager:
    """
    Manages the collection registry with MongoDB persistence and Redis caching
    """
    
    def __init__(self, settings: Settings):
        self.settings = settings
        self.mongo_client = None
        self.db = None
        self.collections_collection = None
        self.versions_collection = None
        self.redis_client = None

    async def initialize(self):
        """Initialize database connections"""
        try:
            # Initialize MongoDB
            self.mongo_client = motor.motor_asyncio.AsyncIOMotorClient(
                self.settings.mongo_uri
            )
            self.db = self.mongo_client[self.settings.mongo_database]
            self.collections_collection = self.db[self.settings.mongo_collections_collection]
            self.versions_collection = self.db[self.settings.mongo_versions_collection]
            
            # Create indexes
            await self._create_indexes()
            
            # Initialize Redis
            self.redis_client = redis.from_url(
                self.settings.redis_url,
                encoding="utf-8",
                decode_responses=True
            )
            await self.redis_client.ping()
            
            # Start background cleanup if enabled
            if self.settings.enable_automatic_cleanup:
                asyncio.create_task(self._periodic_cleanup())
            
            logger.info("Registry manager initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize registry manager: {e}")
            raise

    async def _create_indexes(self):
        """Create database indexes for performance"""
        try:
            # Collections indexes
            await self.collections_collection.create_index("logical_name", unique=True)
            await self.collections_collection.create_index("tenant_id")
            await self.collections_collection.create_index("status")
            await self.collections_collection.create_index([("metadata.topic", 1)])
            await self.collections_collection.create_index([("metadata.device", 1)])
            await self.collections_collection.create_index("created_at")
            
            # Versions indexes
            await self.versions_collection.create_index([("logical_name", 1), ("build_id", 1)], unique=True)
            await self.versions_collection.create_index([("logical_name", 1), ("status", 1)])
            await self.versions_collection.create_index("created_at")
            
        except Exception as e:
            logger.warning(f"Failed to create indexes: {e}")

    async def create_collection(
        self,
        logical_name: str,
        metadata: Dict[str, Any],
        tenant_id: str
    ) -> CollectionInfo:
        """
        Create a new collection mapping
        """
        try:
            # Check if collection already exists
            existing = await self.collections_collection.find_one({"logical_name": logical_name})
            if existing:
                raise ValueError(f"Collection {logical_name} already exists")
            
            # Generate physical collection name
            physical_collection = self._generate_physical_name(logical_name, metadata)
            
            # Create collection document
            collection_doc = {
                "logical_name": logical_name,
                "physical_collection": physical_collection,
                "tenant_id": tenant_id,
                "status": CollectionStatus.BUILDING,
                "metadata": metadata,
                "created_at": datetime.utcnow(),
                "updated_at": datetime.utcnow(),
                "size": 0,
                "last_indexed": None,
                "active_version": None,
                "total_versions": 0
            }
            
            # Insert into database
            result = await self.collections_collection.insert_one(collection_doc)
            collection_doc["_id"] = result.inserted_id
            
            # Cache the collection
            await self._cache_collection(logical_name, collection_doc)
            
            logger.info(f"Created collection: {logical_name} -> {physical_collection}")
            return CollectionInfo(**collection_doc)
            
        except Exception as e:
            logger.error(f"Failed to create collection {logical_name}: {e}")
            raise

    def _generate_physical_name(self, logical_name: str, metadata: Dict[str, Any]) -> str:
        """
        Generate physical collection name from logical name and metadata
        """
        if self.settings.enable_dynamic_classes:
            # Create dynamic class name
            topic = metadata.get("topic", "general")
            device = metadata.get("device", "unknown")
            version = metadata.get("version", "v1")
            
            # Clean names for Weaviate class naming requirements
            clean_topic = "".join(c for c in topic if c.isalnum()).capitalize()
            clean_device = "".join(c for c in device if c.isalnum()).capitalize()
            clean_version = "".join(c for c in version if c.isalnum()).capitalize()
            
            physical_name = f"{clean_topic}_{clean_device}_{clean_version}"
            
            if self.settings.use_uuid_in_physical_names:
                unique_id = str(uuid.uuid4())[:8]
                physical_name += f"_{unique_id}"
        else:
            # Use default class with metadata filtering
            physical_name = self.settings.default_weaviate_class
        
        return f"{self.settings.physical_collection_prefix}{physical_name}"

    async def list_collections(
        self,
        tenant_id: Optional[str] = None,
        status: Optional[CollectionStatus] = None,
        topic: Optional[str] = None,
        device: Optional[str] = None
    ) -> List[CollectionInfo]:
        """
        List collections with optional filtering
        """
        try:
            # Build query filter
            query_filter = {}
            
            if tenant_id:
                query_filter["tenant_id"] = tenant_id
            
            if status:
                query_filter["status"] = status
            
            if topic:
                query_filter["metadata.topic"] = topic
            
            if device:
                query_filter["metadata.device"] = device
            
            # Query database
            cursor = self.collections_collection.find(query_filter)
            collections = []
            
            async for doc in cursor:
                collections.append(CollectionInfo(**doc))
            
            logger.debug(f"Listed {len(collections)} collections")
            return collections
            
        except Exception as e:
            logger.error(f"Failed to list collections: {e}")
            return []

    async def get_collection(self, logical_name: str) -> Optional[CollectionInfo]:
        """
        Get collection by logical name
        """
        try:
            # Try cache first
            cached = await self._get_cached_collection(logical_name)
            if cached:
                return CollectionInfo(**cached)
            
            # Query database
            doc = await self.collections_collection.find_one({"logical_name": logical_name})
            if doc:
                # Cache the result
                await self._cache_collection(logical_name, doc)
                return CollectionInfo(**doc)
            
            return None
            
        except Exception as e:
            logger.error(f"Failed to get collection {logical_name}: {e}")
            return None

    async def update_collection(
        self,
        logical_name: str,
        updates: Dict[str, Any]
    ) -> Optional[CollectionInfo]:
        """
        Update collection information
        """
        try:
            # Add updated timestamp
            updates["updated_at"] = datetime.utcnow()
            
            # Update in database
            result = await self.collections_collection.find_one_and_update(
                {"logical_name": logical_name},
                {"$set": updates},
                return_document=True
            )
            
            if result:
                # Update cache
                await self._cache_collection(logical_name, result)
                logger.info(f"Updated collection: {logical_name}")
                return CollectionInfo(**result)
            
            return None
            
        except Exception as e:
            logger.error(f"Failed to update collection {logical_name}: {e}")
            return None

    async def delete_collection(self, logical_name: str) -> bool:
        """
        Mark collection as deprecated (soft delete)
        """
        try:
            updates = {
                "status": CollectionStatus.DEPRECATED,
                "updated_at": datetime.utcnow()
            }
            
            result = await self.collections_collection.update_one(
                {"logical_name": logical_name},
                {"$set": updates}
            )
            
            if result.modified_count > 0:
                # Remove from cache
                await self._remove_cached_collection(logical_name)
                logger.info(f"Marked collection as deprecated: {logical_name}")
                return True
            
            return False
            
        except Exception as e:
            logger.error(f"Failed to delete collection {logical_name}: {e}")
            return False

    async def resolve_collection(self, logical_name: str) -> Optional[Dict[str, Any]]:
        """
        Resolve logical collection name to physical collection info
        """
        try:
            collection = await self.get_collection(logical_name)
            if not collection or collection.status != CollectionStatus.ACTIVE:
                return None
            
            resolution = {
                "logical_name": logical_name,
                "physical_collection": collection.physical_collection,
                "tenant_id": collection.tenant_id,
                "status": collection.status,
                "version": collection.active_version or "v1",
                "metadata": collection.metadata,
                "routing_info": {
                    "use_dynamic_class": self.settings.enable_dynamic_classes,
                    "default_class": self.settings.default_weaviate_class,
                    "filters": self._generate_filters(collection.metadata)
                }
            }
            
            return resolution
            
        except Exception as e:
            logger.error(f"Failed to resolve collection {logical_name}: {e}")
            return None

    def _generate_filters(self, metadata: Dict[str, Any]) -> Dict[str, Any]:
        """
        Generate Weaviate filters from metadata
        """
        filters = {}
        
        # Add metadata-based filters
        for key in ["topic", "device", "version", "class", "tenant_id"]:
            if key in metadata:
                filters[key] = metadata[key]
        
        return filters

    async def batch_resolve_collections(self, logical_names: List[str]) -> Dict[str, Dict[str, Any]]:
        """
        Resolve multiple collections in batch
        """
        try:
            resolutions = {}
            
            # Use asyncio.gather for parallel resolution
            tasks = [self.resolve_collection(name) for name in logical_names]
            results = await asyncio.gather(*tasks, return_exceptions=True)
            
            for name, result in zip(logical_names, results):
                if isinstance(result, Exception):
                    logger.warning(f"Failed to resolve {name}: {result}")
                    resolutions[name] = None
                else:
                    resolutions[name] = result
            
            return resolutions
            
        except Exception as e:
            logger.error(f"Failed to batch resolve collections: {e}")
            return {}

    async def get_stats(self) -> RegistryStats:
        """
        Get registry statistics
        """
        try:
            # Count collections by status
            pipeline = [
                {"$group": {"_id": "$status", "count": {"$sum": 1}}}
            ]
            status_counts = {}
            async for doc in self.collections_collection.aggregate(pipeline):
                status_counts[doc["_id"]] = doc["count"]
            
            # Count by tenant
            pipeline = [
                {"$group": {"_id": "$tenant_id", "count": {"$sum": 1}}}
            ]
            tenant_counts = {}
            async for doc in self.collections_collection.aggregate(pipeline):
                tenant_counts[doc["_id"]] = doc["count"]
            
            # Count by topic
            pipeline = [
                {"$group": {"_id": "$metadata.topic", "count": {"$sum": 1}}}
            ]
            topic_counts = {}
            async for doc in self.collections_collection.aggregate(pipeline):
                topic_counts[doc["_id"] or "unknown"] = doc["count"]
            
            # Average size
            pipeline = [
                {"$group": {"_id": None, "avg_size": {"$avg": "$size"}}}
            ]
            avg_size = 0.0
            async for doc in self.collections_collection.aggregate(pipeline):
                avg_size = doc["avg_size"] or 0.0
            
            # Total versions
            total_versions = await self.versions_collection.count_documents({})
            
            return RegistryStats(
                total_collections=sum(status_counts.values()),
                active_collections=status_counts.get(CollectionStatus.ACTIVE, 0),
                deprecated_collections=status_counts.get(CollectionStatus.DEPRECATED, 0),
                building_collections=status_counts.get(CollectionStatus.BUILDING, 0),
                total_versions=total_versions,
                collections_by_tenant=tenant_counts,
                collections_by_topic=topic_counts,
                average_collection_size=avg_size
            )
            
        except Exception as e:
            logger.error(f"Failed to get stats: {e}")
            return RegistryStats(
                total_collections=0,
                active_collections=0,
                deprecated_collections=0,
                building_collections=0,
                total_versions=0,
                collections_by_tenant={},
                collections_by_topic={},
                average_collection_size=0.0
            )

    async def cleanup_deprecated(self) -> Dict[str, Any]:
        """
        Clean up deprecated collections and old versions
        """
        try:
            cutoff_date = datetime.utcnow() - timedelta(days=self.settings.default_retention_days)
            
            # Find deprecated collections older than retention period
            deprecated_query = {
                "status": CollectionStatus.DEPRECATED,
                "updated_at": {"$lt": cutoff_date}
            }
            
            deprecated_count = await self.collections_collection.count_documents(deprecated_query)
            
            # Delete deprecated collections
            delete_result = await self.collections_collection.delete_many(deprecated_query)
            
            # Clean up old versions
            old_versions_query = {
                "status": {"$in": [CollectionStatus.DEPRECATED, CollectionStatus.FAILED]},
                "created_at": {"$lt": cutoff_date}
            }
            
            old_versions_count = await self.versions_collection.count_documents(old_versions_query)
            versions_delete_result = await self.versions_collection.delete_many(old_versions_query)
            
            result = {
                "deprecated_collections_found": deprecated_count,
                "deprecated_collections_deleted": delete_result.deleted_count,
                "old_versions_found": old_versions_count,
                "old_versions_deleted": versions_delete_result.deleted_count,
                "cleanup_date": datetime.utcnow().isoformat()
            }
            
            logger.info(f"Cleanup completed: {result}")
            return result
            
        except Exception as e:
            logger.error(f"Cleanup failed: {e}")
            return {"error": str(e)}

    async def _cache_collection(self, logical_name: str, collection_doc: Dict[str, Any]):
        """Cache collection in Redis"""
        try:
            if self.redis_client:
                cache_key = f"collection:{logical_name}"
                # Remove MongoDB ObjectId for JSON serialization
                cache_doc = {k: v for k, v in collection_doc.items() if k != "_id"}
                
                # Convert datetime objects to ISO strings
                for key, value in cache_doc.items():
                    if isinstance(value, datetime):
                        cache_doc[key] = value.isoformat()
                
                await self.redis_client.hset(cache_key, mapping=cache_doc)
                await self.redis_client.expire(cache_key, self.settings.redis_cache_ttl)
        except Exception as e:
            logger.warning(f"Failed to cache collection {logical_name}: {e}")

    async def _get_cached_collection(self, logical_name: str) -> Optional[Dict[str, Any]]:
        """Get cached collection from Redis"""
        try:
            if self.redis_client:
                cache_key = f"collection:{logical_name}"
                cached_data = await self.redis_client.hgetall(cache_key)
                
                if cached_data:
                    # Convert ISO strings back to datetime objects
                    for key in ["created_at", "updated_at", "last_indexed"]:
                        if key in cached_data and cached_data[key]:
                            try:
                                cached_data[key] = datetime.fromisoformat(cached_data[key])
                            except ValueError:
                                cached_data[key] = None
                    
                    # Convert numeric fields
                    if "size" in cached_data:
                        cached_data["size"] = int(cached_data["size"])
                    if "total_versions" in cached_data:
                        cached_data["total_versions"] = int(cached_data["total_versions"])
                    
                    return cached_data
            
            return None
        except Exception as e:
            logger.warning(f"Failed to get cached collection {logical_name}: {e}")
            return None

    async def _remove_cached_collection(self, logical_name: str):
        """Remove collection from cache"""
        try:
            if self.redis_client:
                cache_key = f"collection:{logical_name}"
                await self.redis_client.delete(cache_key)
        except Exception as e:
            logger.warning(f"Failed to remove cached collection {logical_name}: {e}")

    async def _periodic_cleanup(self):
        """Periodic cleanup task"""
        while True:
            try:
                await asyncio.sleep(self.settings.cleanup_interval_hours * 3600)
                await self.cleanup_deprecated()
            except Exception as e:
                logger.error(f"Periodic cleanup error: {e}")

    async def close(self):
        """Close connections"""
        try:
            if self.mongo_client:
                self.mongo_client.close()
            
            if self.redis_client:
                await self.redis_client.close()
            
            logger.info("Registry manager connections closed")
        except Exception as e:
            logger.error(f"Error closing registry manager: {e}")
