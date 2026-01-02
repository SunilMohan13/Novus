import asyncio
import logging
import uuid
from typing import List, Optional, Dict, Any
from datetime import datetime

import motor.motor_asyncio

from ..models import VersionInfo, VersionStatus
from ..config import Settings

logger = logging.getLogger(__name__)

class VersionManager:
    """
    Manages collection versions with atomic switching and blue-green deployments
    """
    
    def __init__(self, settings: Settings):
        self.settings = settings
        self.mongo_client = None
        self.db = None
        self.versions_collection = None
        self.collections_collection = None

    async def initialize(self):
        """Initialize database connections"""
        try:
            # Use same MongoDB connection as registry manager
            self.mongo_client = motor.motor_asyncio.AsyncIOMotorClient(
                self.settings.mongo_uri
            )
            self.db = self.mongo_client[self.settings.mongo_database]
            self.versions_collection = self.db[self.settings.mongo_versions_collection]
            self.collections_collection = self.db[self.settings.mongo_collections_collection]
            
            logger.info("Version manager initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize version manager: {e}")
            raise

    async def create_version(
        self,
        logical_name: str,
        version_data: Dict[str, Any]
    ) -> VersionInfo:
        """
        Create a new version for a collection
        """
        try:
            # Generate build ID
            build_id = str(uuid.uuid4())
            
            # Determine version number
            existing_versions = await self.list_versions(logical_name)
            version_number = f"v{len(existing_versions) + 1}"
            
            # Generate physical collection name for this version
            physical_collection = f"{logical_name}_{build_id[:8]}"
            
            # Create version document
            version_doc = {
                "build_id": build_id,
                "logical_name": logical_name,
                "version": version_number,
                "status": VersionStatus.BUILDING,
                "physical_collection": physical_collection,
                "metadata": version_data.get("metadata", {}),
                "created_at": datetime.utcnow(),
                "activated_at": None,
                "size": 0,
                "chunk_count": 0,
                "build_config": version_data.get("build_config", {})
            }
            
            # Insert into database
            await self.versions_collection.insert_one(version_doc)
            
            logger.info(f"Created version {version_number} for {logical_name}: {build_id}")
            return VersionInfo(**version_doc)
            
        except Exception as e:
            logger.error(f"Failed to create version for {logical_name}: {e}")
            raise

    async def list_versions(self, logical_name: str) -> List[VersionInfo]:
        """
        List all versions for a collection
        """
        try:
            cursor = self.versions_collection.find(
                {"logical_name": logical_name}
            ).sort("created_at", -1)  # Most recent first
            
            versions = []
            async for doc in cursor:
                versions.append(VersionInfo(**doc))
            
            return versions
            
        except Exception as e:
            logger.error(f"Failed to list versions for {logical_name}: {e}")
            return []

    async def get_version(self, logical_name: str, build_id: str) -> Optional[VersionInfo]:
        """
        Get a specific version
        """
        try:
            doc = await self.versions_collection.find_one({
                "logical_name": logical_name,
                "build_id": build_id
            })
            
            if doc:
                return VersionInfo(**doc)
            
            return None
            
        except Exception as e:
            logger.error(f"Failed to get version {build_id} for {logical_name}: {e}")
            return None

    async def activate_version(self, logical_name: str, build_id: str) -> bool:
        """
        Atomically activate a new version (blue-green deployment)
        """
        try:
            # Start transaction for atomic operation
            async with await self.mongo_client.start_session() as session:
                async with session.start_transaction():
                    # 1. Verify the version exists and is ready
                    version_doc = await self.versions_collection.find_one(
                        {"logical_name": logical_name, "build_id": build_id},
                        session=session
                    )
                    
                    if not version_doc:
                        logger.error(f"Version {build_id} not found for {logical_name}")
                        return False
                    
                    if version_doc["status"] != VersionStatus.BUILDING:
                        logger.error(f"Version {build_id} is not ready for activation: {version_doc['status']}")
                        return False
                    
                    # 2. Get current active version
                    current_active = await self.versions_collection.find_one(
                        {"logical_name": logical_name, "status": VersionStatus.ACTIVE},
                        session=session
                    )
                    
                    # 3. Deactivate current version
                    if current_active:
                        await self.versions_collection.update_one(
                            {"_id": current_active["_id"]},
                            {"$set": {"status": VersionStatus.DEPRECATED}},
                            session=session
                        )
                        logger.info(f"Deactivated previous version: {current_active['build_id']}")
                    
                    # 4. Activate new version
                    await self.versions_collection.update_one(
                        {"logical_name": logical_name, "build_id": build_id},
                        {
                            "$set": {
                                "status": VersionStatus.ACTIVE,
                                "activated_at": datetime.utcnow()
                            }
                        },
                        session=session
                    )
                    
                    # 5. Update collection record
                    await self.collections_collection.update_one(
                        {"logical_name": logical_name},
                        {
                            "$set": {
                                "active_version": version_doc["version"],
                                "physical_collection": version_doc["physical_collection"],
                                "status": "active",
                                "updated_at": datetime.utcnow()
                            },
                            "$inc": {"total_versions": 1}
                        },
                        session=session
                    )
                    
                    logger.info(f"Successfully activated version {build_id} for {logical_name}")
                    return True
            
        except Exception as e:
            logger.error(f"Failed to activate version {build_id} for {logical_name}: {e}")
            return False

    async def get_active_version(self, logical_name: str) -> Optional[VersionInfo]:
        """
        Get the currently active version for a collection
        """
        try:
            doc = await self.versions_collection.find_one({
                "logical_name": logical_name,
                "status": VersionStatus.ACTIVE
            })
            
            if doc:
                return VersionInfo(**doc)
            
            return None
            
        except Exception as e:
            logger.error(f"Failed to get active version for {logical_name}: {e}")
            return None

    async def start_build(self, logical_name: str, build_config: Dict[str, Any]) -> str:
        """
        Start building a new version
        """
        try:
            # Create version entry
            version_data = {
                "metadata": build_config.get("metadata", {}),
                "build_config": build_config
            }
            
            version_info = await self.create_version(logical_name, version_data)
            
            # Here you could trigger the actual build process
            # For now, we just return the build_id
            
            return version_info.build_id
            
        except Exception as e:
            logger.error(f"Failed to start build for {logical_name}: {e}")
            raise

    async def update_build_progress(
        self,
        logical_name: str,
        build_id: str,
        progress_data: Dict[str, Any]
    ) -> bool:
        """
        Update build progress information
        """
        try:
            updates = {
                "size": progress_data.get("size", 0),
                "chunk_count": progress_data.get("chunk_count", 0)
            }
            
            # Update status if provided
            if "status" in progress_data:
                updates["status"] = progress_data["status"]
            
            result = await self.versions_collection.update_one(
                {"logical_name": logical_name, "build_id": build_id},
                {"$set": updates}
            )
            
            return result.modified_count > 0
            
        except Exception as e:
            logger.error(f"Failed to update build progress for {build_id}: {e}")
            return False

    async def mark_build_complete(self, logical_name: str, build_id: str) -> bool:
        """
        Mark a build as complete and ready for activation
        """
        try:
            result = await self.versions_collection.update_one(
                {"logical_name": logical_name, "build_id": build_id},
                {"$set": {"status": VersionStatus.BUILDING}}  # Ready for activation
            )
            
            if result.modified_count > 0:
                logger.info(f"Build {build_id} marked as complete for {logical_name}")
                return True
            
            return False
            
        except Exception as e:
            logger.error(f"Failed to mark build complete for {build_id}: {e}")
            return False

    async def mark_build_failed(self, logical_name: str, build_id: str, error: str) -> bool:
        """
        Mark a build as failed
        """
        try:
            result = await self.versions_collection.update_one(
                {"logical_name": logical_name, "build_id": build_id},
                {
                    "$set": {
                        "status": VersionStatus.FAILED,
                        "error": error
                    }
                }
            )
            
            if result.modified_count > 0:
                logger.info(f"Build {build_id} marked as failed for {logical_name}: {error}")
                return True
            
            return False
            
        except Exception as e:
            logger.error(f"Failed to mark build failed for {build_id}: {e}")
            return False

    async def cleanup_old_versions(self, logical_name: str) -> int:
        """
        Clean up old versions beyond the retention limit
        """
        try:
            # Get all versions for the collection
            versions = await self.list_versions(logical_name)
            
            # Keep active version + max_versions_per_collection - 1
            max_keep = self.settings.max_versions_per_collection
            
            if len(versions) <= max_keep:
                return 0  # Nothing to clean up
            
            # Sort by creation date (oldest first)
            versions_sorted = sorted(versions, key=lambda v: v.created_at)
            
            # Keep active version and most recent versions
            active_version = next((v for v in versions if v.status == VersionStatus.ACTIVE), None)
            versions_to_keep = set()
            
            if active_version:
                versions_to_keep.add(active_version.build_id)
            
            # Keep most recent versions
            recent_versions = sorted(
                [v for v in versions if v.status != VersionStatus.ACTIVE],
                key=lambda v: v.created_at,
                reverse=True
            )
            
            for version in recent_versions[:max_keep - (1 if active_version else 0)]:
                versions_to_keep.add(version.build_id)
            
            # Delete old versions
            versions_to_delete = [v for v in versions_sorted if v.build_id not in versions_to_keep]
            
            deleted_count = 0
            for version in versions_to_delete:
                result = await self.versions_collection.delete_one({
                    "logical_name": logical_name,
                    "build_id": version.build_id
                })
                if result.deleted_count > 0:
                    deleted_count += 1
            
            if deleted_count > 0:
                logger.info(f"Cleaned up {deleted_count} old versions for {logical_name}")
            
            return deleted_count
            
        except Exception as e:
            logger.error(f"Failed to cleanup old versions for {logical_name}: {e}")
            return 0

    async def rollback_to_previous(self, logical_name: str) -> bool:
        """
        Rollback to the previous active version
        """
        try:
            # Get current active version
            current_active = await self.get_active_version(logical_name)
            if not current_active:
                logger.error(f"No active version found for {logical_name}")
                return False
            
            # Get previous version (most recent deprecated version)
            previous_versions = await self.versions_collection.find({
                "logical_name": logical_name,
                "status": VersionStatus.DEPRECATED,
                "activated_at": {"$ne": None}
            }).sort("activated_at", -1).limit(1).to_list(1)
            
            if not previous_versions:
                logger.error(f"No previous version found for rollback: {logical_name}")
                return False
            
            previous_version = previous_versions[0]
            
            # Activate the previous version
            success = await self.activate_version(logical_name, previous_version["build_id"])
            
            if success:
                logger.info(f"Successfully rolled back {logical_name} to version {previous_version['version']}")
            
            return success
            
        except Exception as e:
            logger.error(f"Failed to rollback {logical_name}: {e}")
            return False

    async def close(self):
        """Close database connections"""
        try:
            if self.mongo_client:
                self.mongo_client.close()
            
            logger.info("Version manager connections closed")
        except Exception as e:
            logger.error(f"Error closing version manager: {e}")
