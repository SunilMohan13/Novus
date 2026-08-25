"""
Upload Service main module.

Handles PDF uploads with metadata extraction, object storage,
event publishing, and idempotency management for the RAG pipeline.
"""

import hashlib
import logging
import os
import re
import uuid
import yaml
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Dict, Optional

import aiofiles
from fastapi import Depends, FastAPI, File, Form, HTTPException, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import Counter, Histogram, make_asgi_app
from pydantic import BaseModel, Field

from .config import get_settings
from .monitoring import setup_monitoring
from .services.event_publisher import EventPublisher
from .services.idempotency import IdempotencyService
# Import LLM-powered metadata extractor with 8-stage intelligent pipeline
# Dynamically extracts metadata using Azure OpenAI GPT-4 with 93% LLM reduction
from .services.metadata_extractor import MetadataExtractor
from .services.object_store import ObjectStoreService
from .services.status_tracker import ProcessingStage, ProcessingStatus, StatusTracker

# Configure logging
logging.basicConfig(
    level=logging.INFO, 
    format='%(asctime)s %(levelname)s %(name)s %(message)s'
)
logger = logging.getLogger("upload-service")

# Prometheus metrics
UPLOAD_REQUESTS = Counter(
    'upload_service_requests_total', 
    'Total upload requests', 
    ['status']
)
UPLOAD_LATENCY = Histogram(
    'upload_service_upload_duration_seconds', 
    'Upload processing time'
)
FILE_SIZE_HISTOGRAM = Histogram(
    'upload_service_file_size_bytes', 
    'Uploaded file sizes'
)


class UploadResponse(BaseModel):
    """Upload response model."""
    status: str = Field(default="accepted", description="Upload status")
    event_id: str = Field(..., description="Unique event identifier")
    file_uri: str = Field(..., description="Object storage URI")
    metadata: Dict[str, Any] = Field(..., description="Extracted metadata")
    idempotency_key: str = Field(..., description="Idempotency key")


class UploadEvent(BaseModel):
    """Upload event model for Kafka publishing."""
    event_id: str = Field(..., description="Unique event identifier")
    tenant_id: str = Field(..., description="Tenant identifier")
    pdf_uri: str = Field(..., description="PDF file URI")
    meta: Dict[str, Any] = Field(..., description="File metadata")
    idempotency_key: str = Field(..., description="Idempotency key")
    timestamp: datetime = Field(..., description="Upload timestamp")
    file_size: int = Field(..., description="File size in bytes")
    original_filename: str = Field(..., description="Original filename")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Application lifespan manager.
    
    Handles startup and shutdown of services including object storage,
    event publishing, idempotency management, and status tracking.
    """
    settings = get_settings()
    logger.info(f"Starting Upload Service v{settings.service_version}")
    
    # Initialize services
    # Using LLM-powered Metadata Extractor with 8-stage intelligent pipeline
    metadata_extractor = MetadataExtractor()
    logger.info("Initialized LLM-powered Metadata Extractor (8-stage pipeline, retrieval-optimized)")
    
    object_store = ObjectStoreService(settings)
    event_publisher = EventPublisher(settings)
    idempotency_service = IdempotencyService(settings)
    status_tracker = StatusTracker(settings.redis_url)
    
    try:
        await object_store.initialize()
        await event_publisher.initialize()
        await idempotency_service.initialize()
        await status_tracker.initialize()
        logger.info("All services initialized successfully")
    except Exception as e:
        logger.error(f"Failed to initialize services: {e}")
        raise
    
    # Store in app state
    app.state.metadata_extractor = metadata_extractor
    app.state.object_store = object_store
    app.state.event_publisher = event_publisher
    app.state.idempotency_service = idempotency_service
    app.state.status_tracker = status_tracker
    
    yield
    
    # Shutdown
    logger.info("Shutting down Upload Service")
    try:
        await event_publisher.close()
        await idempotency_service.close()
        await status_tracker.close()
        logger.info("All services shut down successfully")
    except Exception as e:
        logger.warning(f"Error during shutdown: {e}")


def create_app() -> FastAPI:
    """
    Create and configure the FastAPI application.
    
    Returns:
        FastAPI: Configured FastAPI application instance.
    """
    # Load external OpenAPI if present
    docs_path = os.path.join(os.path.dirname(__file__), "..", "docs", "openapi.yaml")
    if os.path.exists(docs_path):
        try:
            with open(docs_path, "r") as f:
                yaml.safe_load(f)
            logger.info("Loaded external OpenAPI schema")
        except Exception as e:
            logger.warning(f"Failed to load OpenAPI schema: {e}")

    app = FastAPI(
        title="Upload Service",
        version="1.0.0",
        description="Handles PDF uploads with metadata extraction and event publishing",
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
        UPLOAD_REQUESTS.labels(status="health").inc()
        return {"status": "healthy", "service": "upload-service"}

    @app.get("/metrics")
    async def metrics():
        return {
            "service": "upload-service",
            "status": "healthy",
            "requests_total": 0,
            "uptime": "running"
        }

    @app.post("/upload", response_model=UploadResponse)
    async def upload_pdf(
        file: UploadFile = File(...),
        tenant_id: str = Form(...),
        topic: Optional[str] = Form(None),
        device: Optional[str] = Form(None),
        version: Optional[str] = Form(None),
        class_name: Optional[str] = Form(None)
    ):
        """
        Upload a PDF file with metadata extraction and event publishing
        """
        try:
            # Generate unique identifiers first
            event_id = str(uuid.uuid4())
            
            # Get services from app state
            metadata_extractor = app.state.metadata_extractor
            object_store = app.state.object_store
            event_publisher = app.state.event_publisher
            idempotency_service = app.state.idempotency_service
            status_tracker = app.state.status_tracker
            
            # Track upload received (with filename for tracking)
            await status_tracker.mark_stage_started(
                event_id, 
                ProcessingStage.UPLOAD_RECEIVED,
                f"Upload received: {file.filename}",
                {"filename": file.filename, "tenant_id": tenant_id},
                filename=file.filename
            )
            
            # Validate file type
            if not file.filename.lower().endswith('.pdf'):
                await status_tracker.mark_stage_failed(
                    event_id,
                    ProcessingStage.UPLOAD_RECEIVED,
                    "Invalid file type - only PDF files are supported"
                )
                raise HTTPException(status_code=400, detail="Only PDF files are supported")

            # Read file content for processing
            file_content = await file.read()
            file_size = len(file_content)
            
            # Compute idempotency key
            content_hash = hashlib.sha256(file_content).hexdigest()
            idempotency_key = f"{tenant_id}:{content_hash}"
            
            # Mark upload received as completed
            await status_tracker.mark_stage_completed(
                event_id,
                ProcessingStage.UPLOAD_RECEIVED,
                "File validation completed",
                {"file_size": file_size, "content_hash": content_hash}
            )
            
            # Check for duplicate uploads
            if await idempotency_service.is_duplicate(idempotency_key):
                existing_result = await idempotency_service.get_result(idempotency_key)
                if existing_result:
                    return UploadResponse(**existing_result)
                raise HTTPException(status_code=409, detail="Duplicate upload detected")

            # Extract metadata from filename and content
            await status_tracker.mark_stage_started(
                event_id,
                ProcessingStage.METADATA_EXTRACTED,
                "Extracting metadata from PDF"
            )
            
            extracted_metadata = await metadata_extractor.extract_metadata(
                filename=file.filename,
                content=file_content,
                provided_metadata={
                    "topic": topic,
                    "device": device, 
                    "version": version,
                    "class": class_name
                }
            )

            await status_tracker.mark_stage_completed(
                event_id,
                ProcessingStage.METADATA_EXTRACTED,
                "Metadata extraction completed",
                {"metadata_fields": len(extracted_metadata)}
            )
            
            # Store file in object store
            await status_tracker.mark_stage_started(
                event_id,
                ProcessingStage.FILE_STORED,
                "Storing file in object storage"
            )
            
            file_uri = await object_store.store_file(
                file_content=file_content,
                filename=file.filename,
                tenant_id=tenant_id,
                content_hash=content_hash
            )

            await status_tracker.mark_stage_completed(
                event_id,
                ProcessingStage.FILE_STORED,
                "File stored successfully",
                {"file_uri": file_uri}
            )

            # Create upload event
            upload_event = UploadEvent(
                event_id=event_id,
                tenant_id=tenant_id,
                pdf_uri=file_uri,
                meta=extracted_metadata,
                idempotency_key=idempotency_key,
                timestamp=datetime.now(timezone.utc),
                file_size=file_size,
                original_filename=file.filename
            )

            # Publish event to message queue
            await status_tracker.mark_stage_started(
                event_id,
                ProcessingStage.EVENT_PUBLISHED,
                "Publishing event to processing queue"
            )
            
            await event_publisher.publish_upload_event(upload_event)

            await status_tracker.mark_stage_completed(
                event_id,
                ProcessingStage.EVENT_PUBLISHED,
                "Event published successfully - processing will continue in pipeline",
                {"topic": "upload_events"}
            )

            # Store result for idempotency
            response_data = {
                "status": "accepted",
                "event_id": event_id,
                "file_uri": file_uri,
                "metadata": extracted_metadata,
                "idempotency_key": idempotency_key
            }
            
            await idempotency_service.store_result(idempotency_key, response_data)

            return UploadResponse(**response_data)

        except Exception as e:
            raise HTTPException(status_code=500, detail=f"Upload failed: {str(e)}")

    @app.get("/status/{event_id}")
    async def get_upload_status(event_id: str):
        """Get detailed processing status for an upload event"""
        try:
            status_tracker = app.state.status_tracker
            detailed_status = await status_tracker.get_detailed_status(event_id)
            
            if not detailed_status:
                raise HTTPException(status_code=404, detail="Event not found")
            
            return detailed_status
            
        except HTTPException:
            raise
        except Exception as e:
            raise HTTPException(status_code=500, detail=f"Failed to get status: {str(e)}")

    @app.get("/status")
    async def list_recent_uploads(limit: int = 50):
        """List recent upload events with their current status"""
        try:
            status_tracker = app.state.status_tracker
            recent_events = await status_tracker.list_recent_events(limit)
            
            return {
                "events": recent_events,
                "total": len(recent_events)
            }
            
        except Exception as e:
            raise HTTPException(status_code=500, detail=f"Failed to list events: {str(e)}")

    @app.get("/status/{event_id}/summary")
    async def get_status_summary(event_id: str):
        """Get a summary of processing status for an upload event"""
        try:
            status_tracker = app.state.status_tracker
            status = await status_tracker.get_status(event_id)
            
            if not status:
                raise HTTPException(status_code=404, detail="Event not found")
            
            return {
                "event_id": event_id,
                "filename": status.get("filename"),
                "overall_status": status.get("overall_status"),
                "current_stage": status.get("current_stage"),
                "progress_percentage": status.get("progress_percentage", 0),
                "created_at": status.get("created_at"),
                "updated_at": status.get("updated_at"),
                "last_error": status.get("last_error"),
                "error_stage": status.get("error_stage")
            }
            
        except HTTPException:
            raise
        except Exception as e:
            raise HTTPException(status_code=500, detail=f"Failed to get status summary: {str(e)}")

    return app

app = create_app()


if __name__ == "__main__":
    import uvicorn
    
    # Create the app instance here to avoid double initialization
    application = create_app()
    uvicorn.run(
        application,
        host="0.0.0.0",
        port=8001,
        log_level="info",
        reload=False
    )