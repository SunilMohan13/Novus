"""
Collection Registry Service main module.

This module provides the FastAPI application for managing dynamic Weaviate collections
and versioning for the RAG system. It handles collection creation, versioning,
activation, and resolution of logical names to physical collections.
"""

import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Dict, List, Optional

from fastapi import Depends, FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import Counter, Histogram, make_asgi_app

from .config import get_settings
from .models import (
    CollectionCreateRequest,
    CollectionInfo,
    CollectionStatus,
    CollectionUpdateRequest,
    VersionInfo,
)
from .monitoring import setup_monitoring
from .services.registry_manager import RegistryManager
from .services.version_manager import VersionManager

# Prometheus metrics
REQUEST_COUNT = Counter(
    'collection_registry_requests_total', 
    'Total collection registry requests', 
    ['endpoint']
)
REQUEST_LATENCY = Histogram(
    'collection_registry_request_latency_seconds', 
    'Collection registry request latency', 
    ['endpoint']
)
COLLECTION_COUNT = Counter(
    'collection_registry_collections_total', 
    'Total collections managed'
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Manage application lifespan including startup and shutdown.
    
    Args:
        app: FastAPI application instance.
        
    Yields:
        None: During application runtime.
    """
    # Startup
    settings = get_settings()
    registry_manager = RegistryManager(settings)
    version_manager = VersionManager(settings)
    
    await registry_manager.initialize()
    await version_manager.initialize()
    
    # Store in app state
    app.state.registry_manager = registry_manager
    app.state.version_manager = version_manager
    
    yield
    
    # Shutdown
    await registry_manager.close()
    await version_manager.close()


def create_app() -> FastAPI:
    """
    Create and configure the FastAPI application.
    
    Returns:
        FastAPI: Configured FastAPI application instance.
    """
    app = FastAPI(
        title="Collection Registry Service",
        version="1.0.0",
        description="Manages dynamic Weaviate collections and versioning for the RAG system",
        lifespan=lifespan
    )

    try:
        from novus_shared import setup_otel, instrument_fastapi
        setup_otel(get_settings().service_name)
        instrument_fastapi(app)
    except ImportError:
        pass

    # Setup monitoring
    setup_monitoring(app)

    # Prometheus metrics endpoint
    app.mount("/metrics", make_asgi_app())

    # CORS middleware
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.get("/health")
    async def health_check() -> Dict[str, str]:
        """
        Health check endpoint.
        
        Returns:
            dict: Health status and service name.
        """
        REQUEST_COUNT.labels(endpoint="health").inc()
        return {"status": "healthy", "service": "collection-registry"}

    @app.post("/collections", response_model=CollectionInfo)
    async def create_collection(request: CollectionCreateRequest) -> CollectionInfo:
        """
        Create a new collection mapping.
        
        Args:
            request: Collection creation request containing logical name and metadata.
            
        Returns:
            CollectionInfo: Created collection information.
            
        Raises:
            HTTPException: If collection creation fails.
        """
        REQUEST_COUNT.labels(endpoint="create_collection").inc()
        
        with REQUEST_LATENCY.labels(endpoint="create_collection").time():
            try:
                registry_manager = app.state.registry_manager
                collection_info = await registry_manager.create_collection(
                    logical_name=request.logical_name,
                    metadata=request.metadata,
                    tenant_id=request.tenant_id
                )
                COLLECTION_COUNT.inc()
                return collection_info
            except Exception as e:
                raise HTTPException(status_code=500, detail=str(e))

    @app.get("/collections", response_model=List[CollectionInfo])
    async def list_collections(
        tenant_id: Optional[str] = None,
        status: Optional[CollectionStatus] = None,
        topic: Optional[str] = None,
        device: Optional[str] = None
    ) -> List[CollectionInfo]:
        """
        List collections with optional filtering.
        
        Args:
            tenant_id: Optional tenant ID filter.
            status: Optional collection status filter.
            topic: Optional topic filter.
            device: Optional device filter.
            
        Returns:
            List[CollectionInfo]: List of collections matching filters.
            
        Raises:
            HTTPException: If listing fails.
        """
        REQUEST_COUNT.labels(endpoint="list_collections").inc()
        
        try:
            registry_manager = app.state.registry_manager
            collections = await registry_manager.list_collections(
                tenant_id=tenant_id,
                status=status,
                topic=topic,
                device=device
            )
            return collections
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

    @app.get("/collections/{logical_name}", response_model=CollectionInfo)
    async def get_collection(logical_name: str) -> CollectionInfo:
        """
        Get collection information by logical name.
        
        Args:
            logical_name: The logical name of the collection.
            
        Returns:
            CollectionInfo: Collection information.
            
        Raises:
            HTTPException: If collection not found or retrieval fails.
        """
        REQUEST_COUNT.labels(endpoint="get_collection").inc()
        
        try:
            registry_manager = app.state.registry_manager
            collection = await registry_manager.get_collection(logical_name)
            if not collection:
                raise HTTPException(status_code=404, detail="Collection not found")
            return collection
        except HTTPException:
            raise
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

    @app.put("/collections/{logical_name}", response_model=CollectionInfo)
    async def update_collection(
        logical_name: str, 
        request: CollectionUpdateRequest
    ) -> CollectionInfo:
        """
        Update collection information.
        
        Args:
            logical_name: The logical name of the collection to update.
            request: Collection update request with fields to update.
            
        Returns:
            CollectionInfo: Updated collection information.
            
        Raises:
            HTTPException: If collection not found or update fails.
        """
        REQUEST_COUNT.labels(endpoint="update_collection").inc()
        
        try:
            registry_manager = app.state.registry_manager
            collection = await registry_manager.update_collection(
                logical_name=logical_name,
                updates=request.dict(exclude_unset=True)
            )
            if not collection:
                raise HTTPException(status_code=404, detail="Collection not found")
            return collection
        except HTTPException:
            raise
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

    @app.delete("/collections/{logical_name}")
    async def delete_collection(logical_name: str) -> Dict[str, str]:
        """
        Delete a collection (mark as deprecated).
        
        Args:
            logical_name: The logical name of the collection to delete.
            
        Returns:
            dict: Success message.
            
        Raises:
            HTTPException: If collection not found or deletion fails.
        """
        REQUEST_COUNT.labels(endpoint="delete_collection").inc()
        
        try:
            registry_manager = app.state.registry_manager
            success = await registry_manager.delete_collection(logical_name)
            if not success:
                raise HTTPException(status_code=404, detail="Collection not found")
            return {"message": "Collection marked for deletion"}
        except HTTPException:
            raise
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

    @app.post("/collections/{logical_name}/versions", response_model=VersionInfo)
    async def create_version(
        logical_name: str, 
        version_data: Dict[str, Any]
    ) -> VersionInfo:
        """
        Create a new version for a collection.
        
        Args:
            logical_name: The logical name of the collection.
            version_data: Version metadata and configuration.
            
        Returns:
            VersionInfo: Created version information.
            
        Raises:
            HTTPException: If version creation fails.
        """
        REQUEST_COUNT.labels(endpoint="create_version").inc()
        
        try:
            version_manager = app.state.version_manager
            version = await version_manager.create_version(
                logical_name=logical_name,
                version_data=version_data
            )
            return version
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

    @app.get("/collections/{logical_name}/versions", response_model=List[VersionInfo])
    async def list_versions(logical_name: str) -> List[VersionInfo]:
        """
        List all versions for a collection.
        
        Args:
            logical_name: The logical name of the collection.
            
        Returns:
            List[VersionInfo]: List of versions for the collection.
            
        Raises:
            HTTPException: If listing fails.
        """
        REQUEST_COUNT.labels(endpoint="list_versions").inc()
        
        try:
            version_manager = app.state.version_manager
            versions = await version_manager.list_versions(logical_name)
            return versions
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

    @app.post("/collections/{logical_name}/activate/{build_id}")
    async def activate_version(logical_name: str, build_id: str) -> Dict[str, str]:
        """
        Atomically activate a new version.
        
        Args:
            logical_name: The logical name of the collection.
            build_id: The build ID of the version to activate.
            
        Returns:
            dict: Success message.
            
        Raises:
            HTTPException: If activation fails or collection/build not found.
        """
        REQUEST_COUNT.labels(endpoint="activate_version").inc()
        
        try:
            version_manager = app.state.version_manager
            success = await version_manager.activate_version(logical_name, build_id)
            if not success:
                raise HTTPException(status_code=404, detail="Collection or build not found")
            return {"message": "Version activated successfully"}
        except HTTPException:
            raise
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

    @app.get("/collections/{logical_name}/active", response_model=VersionInfo)
    async def get_active_version(logical_name: str) -> VersionInfo:
        """
        Get the currently active version for a collection.
        
        Args:
            logical_name: The logical name of the collection.
            
        Returns:
            VersionInfo: Active version information.
            
        Raises:
            HTTPException: If no active version found or retrieval fails.
        """
        REQUEST_COUNT.labels(endpoint="get_active_version").inc()
        
        try:
            version_manager = app.state.version_manager
            version = await version_manager.get_active_version(logical_name)
            if not version:
                raise HTTPException(status_code=404, detail="No active version found")
            return version
        except HTTPException:
            raise
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

    @app.get("/resolve/{logical_name}")
    async def resolve_collection(logical_name: str) -> Dict[str, Any]:
        """
        Resolve logical collection name to physical collection info.
        
        This is the main API used by other services to get physical
        collection details from logical names.
        
        Args:
            logical_name: The logical name to resolve.
            
        Returns:
            Dict[str, Any]: Physical collection information.
            
        Raises:
            HTTPException: If collection not found or resolution fails.
        """
        REQUEST_COUNT.labels(endpoint="resolve_collection").inc()
        
        try:
            registry_manager = app.state.registry_manager
            resolution = await registry_manager.resolve_collection(logical_name)
            if not resolution:
                raise HTTPException(status_code=404, detail="Collection not found")
            return resolution
        except HTTPException:
            raise
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

    @app.post("/collections/batch-resolve")
    async def batch_resolve_collections(
        logical_names: List[str]
    ) -> Dict[str, Dict[str, Any]]:
        """
        Resolve multiple collections in a single request.
        
        Args:
            logical_names: List of logical names to resolve.
            
        Returns:
            Dict[str, Dict[str, Any]]: Mapping of logical names to their resolutions.
            
        Raises:
            HTTPException: If batch resolution fails.
        """
        REQUEST_COUNT.labels(endpoint="batch_resolve_collections").inc()
        
        try:
            registry_manager = app.state.registry_manager
            resolutions = await registry_manager.batch_resolve_collections(logical_names)
            return resolutions
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

    @app.post("/collections/{logical_name}/build")
    async def start_build(
        logical_name: str, 
        build_config: Dict[str, Any]
    ) -> Dict[str, str]:
        """
        Start building a new version of a collection.
        
        Args:
            logical_name: The logical name of the collection.
            build_config: Build configuration parameters.
            
        Returns:
            dict: Build ID and status.
            
        Raises:
            HTTPException: If build start fails.
        """
        REQUEST_COUNT.labels(endpoint="start_build").inc()
        
        try:
            version_manager = app.state.version_manager
            build_id = await version_manager.start_build(logical_name, build_config)
            return {"build_id": build_id, "status": "building"}
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

    @app.get("/stats")
    async def get_stats() -> Dict[str, Any]:
        """
        Get registry statistics.
        
        Returns:
            Dict[str, Any]: Registry statistics including collection counts and metrics.
            
        Raises:
            HTTPException: If stats retrieval fails.
        """
        REQUEST_COUNT.labels(endpoint="get_stats").inc()
        
        try:
            registry_manager = app.state.registry_manager
            stats = await registry_manager.get_stats()
            return stats
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

    @app.post("/cleanup")
    async def cleanup_deprecated() -> Dict[str, Any]:
        """
        Clean up deprecated collections and old versions.
        
        Returns:
            Dict[str, Any]: Cleanup results including number of items cleaned.
            
        Raises:
            HTTPException: If cleanup fails.
        """
        REQUEST_COUNT.labels(endpoint="cleanup_deprecated").inc()
        
        try:
            registry_manager = app.state.registry_manager
            result = await registry_manager.cleanup_deprecated()
            return result
        except Exception as e:
            raise HTTPException(status_code=500, detail=str(e))

    return app


app = create_app()


if __name__ == "__main__":
    import uvicorn
    
    # Create the app instance here to avoid double initialization
    application = create_app()
    uvicorn.run(
        application,
        host="0.0.0.0",
        port=8003,
        log_level="info",
        reload=False
    )
