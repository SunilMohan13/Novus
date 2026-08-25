"""
Memory Service Worker for the Novus platform.

This module provides persistent memory management for user interactions,
feedback collection, conversation history, and user preferences with
enterprise-grade reliability and performance monitoring.
"""

import asyncio
import json
import logging
import signal
import time
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from typing import Dict, Any, Optional, List

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
from motor.motor_asyncio import AsyncIOMotorClient
import redis.asyncio as redis

from .config import get_settings

# Import shared utilities
try:
    # Try importing as installed package (Docker/production)
    from novus_shared import (
        setup_logging, PrometheusMetrics,
        BaseServiceException, ExternalServiceException, publish_to_dlq,
    )
except ImportError:
    # Fallback to relative import for development
    import os
    import sys
    sys.path.append(os.path.join(os.path.dirname(__file__), '../../shared'))
    from logging_config import setup_logging
    from prometheus_metrics import PrometheusMetrics
    from exceptions import BaseServiceException, ExternalServiceException
    from kafka_dlq import publish_to_dlq

try:
    from novus_shared import setup_otel, get_tracer
except ImportError:
    setup_otel = None  # type: ignore
    get_tracer = None  # type: ignore

# Initialize settings and logging
settings = get_settings()

# Setup basic logging for debugging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[logging.StreamHandler()]
)

logger = logging.getLogger(__name__)
logger.info("Memory service worker module loaded")

class MemoryWorker:
    """
    Memory service worker for processing user interactions and feedback.
    
    Handles persistent storage of user conversations, feedback, preferences,
    and provides intelligent memory management with cleanup and optimization.
    """
    
    def __init__(self):
        """Initialize the memory worker with configuration and metrics."""
        self.settings = get_settings()
        self.metrics = PrometheusMetrics(
            service_name=self.settings.service_name,
            service_version=self.settings.service_version
        )
        
        # Database connections
        self.mongo: Optional[AsyncIOMotorClient] = None
        self.db = None
        self.redis_client: Optional[redis.Redis] = None
        
        # Collections
        self.feedback_collection = None
        self.conversation_collection = None
        self.user_preferences_collection = None
        
        # Kafka consumer
        self.consumer: Optional[KafkaConsumer] = None
        self.producer: Optional[KafkaProducer] = None
        
        # Worker state
        self.running = False
        self.shutdown_event = asyncio.Event()
        
        # Performance tracking
        self.processed_messages = 0
        self.last_cleanup = datetime.now(timezone.utc)
        
        # Setup signal handlers
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully."""
        logger.info(f"Received signal {signum}, initiating graceful shutdown...")
        self.running = False
        self.shutdown_event.set()

    async def initialize(self) -> None:
        """
        Initialize MongoDB, Redis, and Kafka connections.
        
        Raises:
            BaseServiceException: If initialization fails.
        """
        try:
            logger.info("Starting memory service initialization...")
            
            if setup_otel is not None:
                setup_otel(self.settings.service_name)
            
            # Initialize MongoDB
            logger.info("Initializing MongoDB connection...")
            self.mongo = AsyncIOMotorClient(self.settings.mongo_uri)
            self.db = self.mongo.get_database(self.settings.mongo_db)
            self.feedback_collection = self.db.get_collection(self.settings.feedback_collection)
            self.conversation_collection = self.db.get_collection(self.settings.conversation_collection)
            self.user_preferences_collection = self.db.get_collection(self.settings.user_preferences_collection)
            
            # Test MongoDB connection
            await self.db.command('ping')
            logger.info("MongoDB connection established successfully")
            
            # Initialize Redis for caching
            if self.settings.enable_caching:
                logger.info("Initializing Redis connection...")
                self.redis_client = redis.Redis.from_url(
                    self.settings.redis_url,
                    decode_responses=True,
                    socket_timeout=self.settings.redis_timeout,
                    max_connections=self.settings.redis_connection_pool_size
                )
                await self.redis_client.ping()
                logger.info("Redis cache initialized successfully")
            
            # Initialize Kafka with limited retries
            logger.info("Initializing Kafka connection...")
            attempts = 0
            max_attempts = 10  # Limit retry attempts
            backoff_seconds = 2
            
            while attempts < max_attempts:
                try:
                    self.consumer = KafkaConsumer(
                        self.settings.kafka_feedback_topic,
                        bootstrap_servers=self.settings.kafka_bootstrap_servers.split(','),
                        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                        group_id="memory-workers",
                        enable_auto_commit=False,
                        auto_offset_reset='earliest',
                        api_version=(0, 10, 2),
                        consumer_timeout_ms=10000  # Add timeout
                    )
                    self.producer = KafkaProducer(
                        bootstrap_servers=self.settings.kafka_bootstrap_servers.split(','),
                        value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
                    )
                    logger.info("Kafka connection established successfully")
                    break
                except (KafkaError, OSError) as e:
                    attempts += 1
                    logger.warning(f"Kafka connection attempt {attempts}/{max_attempts} failed: {e}")
                    if attempts >= max_attempts:
                        logger.error("Max Kafka connection attempts reached, continuing without Kafka")
                        self.consumer = None
                        break
                    await asyncio.sleep(backoff_seconds)
                    backoff_seconds = min(backoff_seconds * 2, 30)
            
            # Initialize metrics
            logger.info("Initializing metrics...")
            # Metrics already initialized in __init__
            logger.info("Metrics initialized successfully")
            
            logger.info("Memory service initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize memory service: {e}")
            raise BaseServiceException(f"Initialization failed: {e}")

    def _consume_span(self, topic: str):
        """
        Return a tracing span context for one consumed Kafka message.
        
        Falls back to a no-op context when OpenTelemetry is unavailable.
        """
        tracer = get_tracer(__name__) if get_tracer is not None else None
        if tracer is None:
            return nullcontext()
        return tracer.start_as_current_span(
            f"consume.{topic}",
            attributes={
                "messaging.system": "kafka",
                "messaging.destination": topic,
                "messaging.kafka.consumer.group": "memory-workers",
            },
        )

    async def start(self) -> None:
        """
        Start the main worker loop to process Kafka messages.
        
        Processes feedback and conversation events while maintaining
        periodic cleanup and health monitoring.
        """
        self.running = True
        logger.info("Memory service worker started")
        
        try:
            while self.running and not self.shutdown_event.is_set():
                # Only try to poll if consumer is available
                if self.consumer:
                    message_batch = self.consumer.poll(timeout_ms=1000)
                    
                    if message_batch:
                        for topic_partition, messages in message_batch.items():
                            for msg in messages:
                                try:
                                    with self._consume_span(topic_partition.topic):
                                        await self.process_message(msg.value)
                                    self.consumer.commit()
                                    self.processed_messages += 1
                                except Exception as e:
                                    logger.error(f"Failed to process message at offset {msg.offset}: {e}")
                                    if self.producer:
                                        try:
                                            publish_to_dlq(
                                                self.producer,
                                                source_topic=topic_partition.topic,
                                                message=msg,
                                                error=e,
                                                service_name=self.settings.service_name,
                                            )
                                            self.producer.flush()
                                        except Exception as dlq_err:
                                            logger.error(f"Failed to publish to DLQ: {dlq_err}")
                else:
                    # No Kafka consumer, just wait
                    await asyncio.sleep(1.0)
                
                # Periodic cleanup
                if datetime.now(timezone.utc) - self.last_cleanup > timedelta(seconds=self.settings.memory_cleanup_interval):
                    await self.perform_cleanup()
                    self.last_cleanup = datetime.now(timezone.utc)
                
                # Update metrics
                self.metrics.set_gauge('active_connections', 1)
                
                await asyncio.sleep(0.05)
                
        except Exception as e:
            logger.error(f"Worker error: {e}")
            raise
        finally:
            await self.shutdown()

    async def process_message(self, data: Dict[str, Any]) -> None:
        """
        Process a single Kafka message (feedback or conversation event).
        
        Args:
            data: Message data containing event information.
            
        Raises:
            BaseServiceException: If message processing fails.
        """
        start_time = time.time()
        
        try:
            message_type = data.get('type', 'feedback')
            
            if message_type == 'feedback':
                await self.process_feedback(data)
            elif message_type == 'conversation':
                await self.process_conversation(data)
            elif message_type == 'user_preference':
                await self.process_user_preference(data)
            else:
                logger.warning(f"Unknown message type: {message_type}")
                return
            
            # Record metrics - simplified
            processing_time = time.time() - start_time
            logger.debug(f"Message processed in {processing_time:.3f}s")
            
        except Exception as e:
            logger.error(f"Failed to process message: {e}")
            raise BaseServiceException(f"Message processing failed: {e}")

    async def process_feedback(self, data: Dict[str, Any]) -> None:
        """
        Process and store user feedback events.
        
        Args:
            data: Feedback event data.
        """
        try:
            # Enrich feedback with metadata
            enriched_data = {
                **data,
                'ingested_at': datetime.now(timezone.utc),
                'processed_by': self.settings.service_name,
                'version': self.settings.service_version
            }
            
            # Store in MongoDB
            result = await self.feedback_collection.insert_one(enriched_data)
            
            # Cache frequently accessed feedback if caching enabled
            if self.settings.enable_caching and self.redis_client:
                cache_key = f"feedback:{result.inserted_id}"
                await self.redis_client.setex(
                    cache_key, 
                    self.settings.cache_ttl, 
                    json.dumps(enriched_data, default=str)
                )
            
            logger.info(f"Stored feedback event: {result.inserted_id}")
            
        except Exception as e:
            logger.error(f"Failed to store feedback: {e}")
            raise

    async def process_conversation(self, data: Dict[str, Any]) -> None:
        """
        Process and store conversation events.
        
        Args:
            data: Conversation event data.
        """
        try:
            # Enrich conversation with metadata
            enriched_data = {
                **data,
                'ingested_at': datetime.now(timezone.utc),
                'processed_by': self.settings.service_name
            }
            
            # Store in MongoDB
            await self.conversation_collection.insert_one(enriched_data)
            logger.info("Stored conversation event")
            
        except Exception as e:
            logger.error(f"Failed to store conversation: {e}")
            raise

    async def process_user_preference(self, data: Dict[str, Any]) -> None:
        """
        Process and store user preference updates.
        
        Args:
            data: User preference data.
        """
        try:
            user_id = data.get('user_id')
            preferences = data.get('preferences', {})
            
            # Upsert user preferences
            await self.user_preferences_collection.update_one(
                {'user_id': user_id},
                {
                    '$set': {
                        'preferences': preferences,
                        'updated_at': datetime.now(timezone.utc)
                    }
                },
                upsert=True
            )
            
            logger.info(f"Updated preferences for user: {user_id}")
            
        except Exception as e:
            logger.error(f"Failed to update user preferences: {e}")
            raise

    async def perform_cleanup(self) -> None:
        """
        Perform periodic cleanup of old data based on retention policies.
        """
        try:
            logger.info("Starting periodic cleanup")
            
            # Clean old conversations
            conversation_cutoff = datetime.now(timezone.utc) - timedelta(days=self.settings.conversation_retention_days)
            conv_result = await self.conversation_collection.delete_many({
                'ingested_at': {'$lt': conversation_cutoff}
            })
            
            # Clean old feedback
            feedback_cutoff = datetime.now(timezone.utc) - timedelta(days=self.settings.feedback_retention_days)
            feedback_result = await self.feedback_collection.delete_many({
                'ingested_at': {'$lt': feedback_cutoff}
            })
            
            logger.info(f"Cleanup completed: removed {conv_result.deleted_count} conversations, {feedback_result.deleted_count} feedback items")
            
        except Exception as e:
            logger.error(f"Cleanup failed: {e}")

    async def shutdown(self) -> None:
        """
        Gracefully shutdown the worker and close all connections.
        """
        logger.info("Shutting down memory service worker")
        self.running = False
        
        if self.consumer:
            self.consumer.close()

        if self.producer:
            self.producer.close()
        
        if self.mongo:
            self.mongo.close()
        
        if self.redis_client:
            await self.redis_client.close()
        
        logger.info("Memory service worker shutdown complete")

async def main() -> None:
    """
    Main entry point for the memory service worker.
    
    Initializes and starts the worker, handling graceful shutdown on signals.
    """
    worker = MemoryWorker()
    
    try:
        await worker.initialize()
        await worker.start()
    except KeyboardInterrupt:
        logger.info("Received shutdown signal")
    except Exception as e:
        logger.error(f"Worker failed with error: {e}")
    finally:
        await worker.shutdown()


if __name__ == "__main__":
    asyncio.run(main())

