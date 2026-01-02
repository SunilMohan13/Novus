"""
Status tracking service for the Novus platform.

This module provides comprehensive status tracking for upload and processing
operations with Redis-based persistence, real-time updates, and detailed
progress monitoring across the entire pipeline.
"""

import asyncio
import json
import logging
import os
import time
from datetime import datetime, timezone
from enum import Enum
from typing import Dict, List, Optional, Any

import redis.asyncio as redis

# Import shared utilities
try:
    # Try importing as installed package (Docker/production)
    from novus_shared import BaseServiceException, ExternalServiceException, PrometheusMetrics
except ImportError:
    # Fallback to relative import for development
    import sys
    sys.path.append(os.path.join(os.path.dirname(__file__), '../../../shared'))
    from exceptions import BaseServiceException, ExternalServiceException
    from prometheus_metrics import PrometheusMetrics

logger = logging.getLogger(__name__)

class ProcessingStage(str, Enum):
    """Processing stages in the pipeline"""
    UPLOAD_RECEIVED = "upload_received"
    FILE_STORED = "file_stored"
    METADATA_EXTRACTED = "metadata_extracted"
    EVENT_PUBLISHED = "event_published"
    PDF_PROCESSING_STARTED = "pdf_processing_started"
    PDF_PROCESSING_COMPLETED = "pdf_processing_completed"
    CHUNKING_STARTED = "chunking_started"
    CHUNKING_COMPLETED = "chunking_completed"
    EMBEDDING_STARTED = "embedding_started"
    EMBEDDING_COMPLETED = "embedding_completed"
    VECTOR_STORE_STARTED = "vector_store_started"
    VECTOR_STORE_COMPLETED = "vector_store_completed"
    GRAPH_UPDATE_STARTED = "graph_update_started"
    GRAPH_UPDATE_COMPLETED = "graph_update_completed"
    PROCESSING_COMPLETED = "processing_completed"
    PROCESSING_FAILED = "processing_failed"

class ProcessingStatus(str, Enum):
    """Status of processing"""
    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"

class StatusUpdate:
    """Status update data structure"""
    def __init__(
        self,
        event_id: str,
        stage: ProcessingStage,
        status: ProcessingStatus,
        message: str = "",
        details: Optional[Dict[str, Any]] = None,
        error: Optional[str] = None,
        timestamp: Optional[datetime] = None
    ):
        self.event_id = event_id
        self.stage = stage
        self.status = status
        self.message = message
        self.details = details or {}
        self.error = error
        self.timestamp = timestamp or datetime.now(timezone.utc)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "event_id": self.event_id,
            "stage": self.stage.value,
            "status": self.status.value,
            "message": self.message,
            "details": self.details,
            "error": self.error,
            "timestamp": self.timestamp.isoformat()
        }

class StatusTracker:
    """
    Service for tracking processing status across the pipeline.
    
    Provides comprehensive status tracking with Redis persistence, metrics collection,
    and real-time progress monitoring for all upload and processing operations.
    """
    
    def __init__(self, redis_url: str = None, metrics: Optional[PrometheusMetrics] = None):
        """
        Initialize the status tracker.
        
        Args:
            redis_url: Redis connection URL
            metrics: Optional Prometheus metrics instance
        """
        self.redis_url = redis_url or os.getenv("REDIS_URL", "redis://redis:6379/0")
        self.metrics = metrics
        self.redis_client: Optional[redis.Redis] = None
        self.status_ttl = int(os.getenv("REDIS_STATUS_TTL", "604800"))  # 7 days default
        
        # Status tracking keys
        self.status_key_prefix = "status:"
        self.timeline_key_prefix = "timeline:"
        self.active_uploads_key = "active_uploads"
        
        # Performance tracking
        self.operation_counts = {}
        self.last_cleanup = datetime.now(timezone.utc)

    async def initialize(self):
        """Initialize Redis connection for status tracking"""
        try:
            self.redis_client = redis.from_url(
                self.redis_url,
                encoding="utf-8",
                decode_responses=True
            )
            await self.redis_client.ping()
            logger.info("Status tracker initialized with Redis")
        except Exception as e:
            logger.error(f"Failed to initialize status tracker: {e}")
            raise

    async def close(self):
        """Close Redis connection"""
        if self.redis_client:
            await self.redis_client.close()

    def _get_status_key(self, event_id: str) -> str:
        """Get Redis key for event status"""
        return f"status:{event_id}"

    def _get_stage_key(self, event_id: str, stage: ProcessingStage) -> str:
        """Get Redis key for specific stage"""
        return f"stage:{event_id}:{stage.value}"

    async def update_status(self, status_update: StatusUpdate, filename: Optional[str] = None):
        """Update processing status for an event"""
        try:
            if not self.redis_client:
                logger.warning("Redis client not initialized, skipping status update")
                return

            # Store the stage-specific update
            stage_key = self._get_stage_key(status_update.event_id, status_update.stage)
            await self.redis_client.setex(
                stage_key,
                self.status_ttl,
                json.dumps(status_update.to_dict())
            )

            # Update the overall status
            status_key = self._get_status_key(status_update.event_id)
            
            # Get current status to merge
            current_status = await self.get_status(status_update.event_id)
            if not current_status:
                current_status = {
                    "event_id": status_update.event_id,
                    "overall_status": ProcessingStatus.PENDING.value,
                    "current_stage": status_update.stage.value,
                    "stages": {},
                    "created_at": status_update.timestamp.isoformat(),
                    "updated_at": status_update.timestamp.isoformat(),
                    "progress_percentage": 0
                }
                # Add filename if provided during initial status creation
                if filename:
                    current_status["filename"] = filename

            # Update stage information
            current_status["stages"][status_update.stage.value] = status_update.to_dict()
            current_status["updated_at"] = status_update.timestamp.isoformat()

            # Calculate overall status and progress
            overall_status = self._calculate_overall_status(current_status["stages"])
            current_status["overall_status"] = overall_status
            progress_percentage = self._calculate_progress_percentage(current_status["stages"])
            
            # Ensure 100% progress when completed
            if overall_status == ProcessingStatus.COMPLETED.value:
                progress_percentage = 100
            
            current_status["progress_percentage"] = progress_percentage

            # Update current_stage based on overall status
            if overall_status == ProcessingStatus.COMPLETED.value:
                current_status["current_stage"] = "completed"
            elif overall_status == ProcessingStatus.FAILED.value:
                current_status["current_stage"] = "failed"
            else:
                current_status["current_stage"] = status_update.stage.value

            # Add error information if present
            if status_update.error:
                current_status["last_error"] = status_update.error
                current_status["error_stage"] = status_update.stage.value

            # Store updated status
            await self.redis_client.setex(
                status_key,
                self.status_ttl,
                json.dumps(current_status)
            )

            logger.debug(f"Status updated for event {status_update.event_id}: {status_update.stage.value} -> {status_update.status.value}")

        except Exception as e:
            logger.error(f"Failed to update status for event {status_update.event_id}: {e}")

    async def get_status(self, event_id: str) -> Optional[Dict[str, Any]]:
        """Get current processing status for an event"""
        try:
            if not self.redis_client:
                return None

            status_key = self._get_status_key(event_id)
            status_data = await self.redis_client.get(status_key)
            
            if status_data:
                return json.loads(status_data)
            return None

        except Exception as e:
            logger.error(f"Failed to get status for event {event_id}: {e}")
            return None

    async def get_detailed_status(self, event_id: str) -> Optional[Dict[str, Any]]:
        """Get detailed status including all stage information"""
        try:
            status = await self.get_status(event_id)
            if not status:
                return None

            # Add stage timeline
            stages = status.get("stages", {})
            timeline = []
            
            for stage_name, stage_data in stages.items():
                timeline.append({
                    "stage": stage_name,
                    "status": stage_data.get("status"),
                    "message": stage_data.get("message", ""),
                    "timestamp": stage_data.get("timestamp"),
                    "details": stage_data.get("details", {}),
                    "error": stage_data.get("error")
                })

            # Sort timeline by timestamp
            timeline.sort(key=lambda x: x["timestamp"] if x["timestamp"] else "")

            status["timeline"] = timeline
            status["stage_count"] = len(ProcessingStage)
            status["completed_stages"] = len([s for s in stages.values() if s.get("status") == ProcessingStatus.COMPLETED.value])

            return status

        except Exception as e:
            logger.error(f"Failed to get detailed status for event {event_id}: {e}")
            return None

    def _calculate_overall_status(self, stages: Dict[str, Any]) -> str:
        """Calculate overall processing status based on stage statuses"""
        if not stages:
            return ProcessingStatus.PENDING.value

        stage_statuses = [stage.get("status") for stage in stages.values()]

        # Check for failures
        if ProcessingStatus.FAILED.value in stage_statuses:
            return ProcessingStatus.FAILED.value

        # Check for cancellation
        if ProcessingStatus.CANCELLED.value in stage_statuses:
            return ProcessingStatus.CANCELLED.value

        # ONLY mark as completed if PROCESSING_COMPLETED stage exists AND is completed
        if ProcessingStage.PROCESSING_COMPLETED.value in stages:
            completed_stage = stages[ProcessingStage.PROCESSING_COMPLETED.value]
            if completed_stage.get("status") == ProcessingStatus.COMPLETED.value:
                logger.debug("PROCESSING_COMPLETED stage found and completed")
                return ProcessingStatus.COMPLETED.value
        
        # Alternative: Check if BOTH vector store AND graph update are completed
        final_stages = [
            ProcessingStage.VECTOR_STORE_COMPLETED.value,
            ProcessingStage.GRAPH_UPDATE_COMPLETED.value
        ]
        
        # Only mark completed if BOTH final stages exist and are completed
        if all(stage in stages for stage in final_stages):
            if all(stages[stage].get("status") == ProcessingStatus.COMPLETED.value 
                   for stage in final_stages):
                logger.debug("Both VECTOR_STORE and GRAPH_UPDATE completed")
                return ProcessingStatus.COMPLETED.value

        # If we have EVENT_PUBLISHED but no downstream stages yet, keep as IN_PROGRESS
        # This prevents showing "completed" just because upload succeeded
        if ProcessingStage.EVENT_PUBLISHED.value in stages:
            event_published = stages[ProcessingStage.EVENT_PUBLISHED.value]
            if event_published.get("status") == ProcessingStatus.COMPLETED.value:
                # Check if any downstream processing stages exist
                downstream_stages = [
                    ProcessingStage.PDF_PROCESSING_STARTED.value,
                    ProcessingStage.PDF_PROCESSING_COMPLETED.value,
                    ProcessingStage.CHUNKING_STARTED.value,
                    ProcessingStage.CHUNKING_COMPLETED.value,
                    ProcessingStage.EMBEDDING_STARTED.value,
                    ProcessingStage.EMBEDDING_COMPLETED.value,
                    ProcessingStage.VECTOR_STORE_STARTED.value,
                    ProcessingStage.VECTOR_STORE_COMPLETED.value,
                    ProcessingStage.GRAPH_UPDATE_STARTED.value,
                    ProcessingStage.GRAPH_UPDATE_COMPLETED.value
                ]
                
                has_downstream = any(stage in stages for stage in downstream_stages)
                if not has_downstream:
                    # Upload completed but PDF processing not started yet
                    logger.debug("Upload completed, waiting for PDF processing to start")
                    return ProcessingStatus.IN_PROGRESS.value

        # Check if any stage is in progress
        if ProcessingStatus.IN_PROGRESS.value in stage_statuses:
            return ProcessingStatus.IN_PROGRESS.value

        return ProcessingStatus.PENDING.value

    def _calculate_progress_percentage(self, stages: Dict[str, Any]) -> int:
        """Calculate progress percentage based on completed stages"""
        if not stages:
            return 0

        # Check if overall processing is completed based on final stages
        final_stages = [
            ProcessingStage.VECTOR_STORE_COMPLETED.value,
            ProcessingStage.GRAPH_UPDATE_COMPLETED.value,
            ProcessingStage.PROCESSING_COMPLETED.value
        ]
        
        final_stages_in_pipeline = [stage for stage in final_stages if stage in stages]
        if final_stages_in_pipeline:
            all_final_completed = all(
                stages[stage].get("status") == ProcessingStatus.COMPLETED.value
                for stage in final_stages_in_pipeline
            )
            if all_final_completed:
                return 100

        # Calculate based on actual stages present in this pipeline
        total_stages = len(stages)
        completed_stages = len([
            stage for stage in stages.values()
            if stage.get("status") == ProcessingStatus.COMPLETED.value
        ])

        if total_stages == 0:
            return 0

        return min(100, int((completed_stages / total_stages) * 100))

    async def mark_stage_started(self, event_id: str, stage: ProcessingStage, message: str = "", details: Optional[Dict[str, Any]] = None, filename: Optional[str] = None):
        """Mark a processing stage as started"""
        status_update = StatusUpdate(
            event_id=event_id,
            stage=stage,
            status=ProcessingStatus.IN_PROGRESS,
            message=message,
            details=details
        )
        await self.update_status(status_update, filename=filename)

    async def mark_stage_completed(self, event_id: str, stage: ProcessingStage, message: str = "", details: Optional[Dict[str, Any]] = None, filename: Optional[str] = None):
        """Mark a processing stage as completed"""
        status_update = StatusUpdate(
            event_id=event_id,
            stage=stage,
            status=ProcessingStatus.COMPLETED,
            message=message,
            details=details
        )
        await self.update_status(status_update, filename=filename)

    async def mark_stage_failed(self, event_id: str, stage: ProcessingStage, error: str, message: str = "", details: Optional[Dict[str, Any]] = None, filename: Optional[str] = None):
        """Mark a processing stage as failed"""
        status_update = StatusUpdate(
            event_id=event_id,
            stage=stage,
            status=ProcessingStatus.FAILED,
            message=message,
            details=details,
            error=error
        )
        await self.update_status(status_update, filename=filename)

    async def list_recent_events(self, limit: int = 50) -> List[Dict[str, Any]]:
        """List recent events with their current status"""
        try:
            if not self.redis_client:
                return []

            # Get all status keys
            status_keys = await self.redis_client.keys("status:*")
            
            events = []
            for key in status_keys[:limit]:
                status_data = await self.redis_client.get(key)
                if status_data:
                    status = json.loads(status_data)
                    events.append({
                        "event_id": status.get("event_id"),
                        "filename": status.get("filename"),  # Include filename
                        "overall_status": status.get("overall_status"),
                        "current_stage": status.get("current_stage"),
                        "progress_percentage": status.get("progress_percentage", 0),
                        "updated_at": status.get("updated_at"),
                        "created_at": status.get("created_at")
                    })

            # Sort by updated_at descending
            events.sort(key=lambda x: x.get("updated_at", ""), reverse=True)
            return events

        except Exception as e:
            logger.error(f"Failed to list recent events: {e}")
            return []

# Global instance that can be used across services
_global_tracker = None

async def get_status_tracker(service_name: str = "unknown") -> StatusTracker:
    """Get or create a global status tracker instance"""
    global _global_tracker
    
    if _global_tracker is None:
        _global_tracker = StatusTracker()
        await _global_tracker.initialize()
    
    return _global_tracker
