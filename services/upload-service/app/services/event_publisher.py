"""
Event publishing service for the Novus platform.

This module provides reliable event publishing to Kafka with retry logic,
error handling, metrics collection, and comprehensive logging for the
upload and processing pipeline.
"""

import asyncio
import json
import logging
import time
from typing import Dict, Any, Optional

from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

from ..config import Settings

# Import shared utilities
try:
    # Try importing as installed package (Docker/production)
    from novus_shared import BaseServiceException, ExternalServiceException, PrometheusMetrics
except ImportError:
    # Fallback to relative import for development
    import os
    import sys
    sys.path.append(os.path.join(os.path.dirname(__file__), '../../../shared'))
    from exceptions import BaseServiceException, ExternalServiceException
    from prometheus_metrics import PrometheusMetrics

logger = logging.getLogger(__name__)

class EventPublisher:
    """
    Service for publishing events to Kafka message queue.
    
    Provides reliable event publishing with automatic retries, error handling,
    metrics collection, and comprehensive logging for upload pipeline events.
    """
    
    def __init__(self, settings: Settings, metrics: Optional[PrometheusMetrics] = None):
        """
        Initialize the event publisher.
        
        Args:
            settings: Service configuration settings
            metrics: Optional Prometheus metrics instance
        """
        self.settings = settings
        self.metrics = metrics
        self.producer: Optional[KafkaProducer] = None
        
        # Performance tracking
        self.published_events = 0
        self.failed_events = 0
        self.retry_attempts = 0

    async def initialize(self):
        """Initialize Kafka producer"""
        try:
            # Retry connecting to Kafka until available with exponential backoff
            attempts = 0
            backoff_seconds = 2
            while True:
                try:
                    self.producer = KafkaProducer(
                        bootstrap_servers=self.settings.kafka_bootstrap_servers.split(','),
                        value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
                        key_serializer=lambda k: k.encode('utf-8') if k else None,
                        **self.settings.kafka_producer_config
                    )
                    logger.info("Event publisher initialized successfully")
                    break
                except (NoBrokersAvailable, KafkaError, OSError) as e:
                    attempts += 1
                    logger.warning("Kafka not available yet (%s), retrying... (%d)", str(e), attempts)
                    await asyncio.sleep(backoff_seconds)
                    backoff_seconds = min(backoff_seconds * 2, 30)
            
        except Exception as e:
            logger.error(f"Failed to initialize event publisher: {e}")
            raise

    async def publish_upload_event(self, upload_event) -> bool:
        """
        Publish upload event to Kafka topic
        """
        try:
            # Convert Pydantic model to dict
            event_data = upload_event.dict() if hasattr(upload_event, 'dict') else upload_event
            
            # Use tenant_id as partition key for ordered processing per tenant
            partition_key = event_data.get('tenant_id')
            
            # Publish to Kafka
            future = await asyncio.get_event_loop().run_in_executor(
                None,
                self._send_message,
                self.settings.kafka_upload_topic,
                partition_key,
                event_data
            )
            
            logger.info(f"Upload event published: {upload_event.event_id}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to publish upload event: {e}")
            return False

    def _send_message(self, topic: str, key: str, value: Dict[str, Any]):
        """
        Synchronous method to send message to Kafka
        """
        try:
            future = self.producer.send(topic, key=key, value=value)
            
            # Block until message is sent or timeout
            record_metadata = future.get(timeout=30)
            
            logger.debug(f"Message sent to topic {record_metadata.topic} "
                        f"partition {record_metadata.partition} "
                        f"offset {record_metadata.offset}")
            
            return record_metadata
            
        except KafkaError as e:
            logger.error(f"Kafka error sending message: {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error sending message: {e}")
            raise

    async def publish_status_update(self, event_id: str, status: str, details: Dict[str, Any] = None):
        """
        Publish status update event
        """
        try:
            status_event = {
                "event_id": event_id,
                "status": status,
                "timestamp": str(asyncio.get_event_loop().time()),
                "details": details or {}
            }
            
            await asyncio.get_event_loop().run_in_executor(
                None,
                self._send_message,
                "status_updates",
                event_id,
                status_event
            )
            
            logger.info(f"Status update published for event {event_id}: {status}")
            
        except Exception as e:
            logger.error(f"Failed to publish status update: {e}")

    async def close(self):
        """Close the Kafka producer"""
        if self.producer:
            try:
                await asyncio.get_event_loop().run_in_executor(
                    None,
                    self.producer.close,
                    30  # timeout in seconds
                )
                logger.info("Event publisher closed successfully")
            except Exception as e:
                logger.error(f"Error closing event publisher: {e}")

    def is_healthy(self) -> bool:
        """Check if the event publisher is healthy"""
        return self.producer is not None
