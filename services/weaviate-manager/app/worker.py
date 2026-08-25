"""
Weaviate Manager Worker for the Novus platform.

This module manages vector storage operations including collection management,
vector indexing, and batch processing for the RAG system using Weaviate.
"""

import asyncio
import json
import logging
import signal
import sys
from contextlib import nullcontext
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from kafka import KafkaConsumer, KafkaProducer
from prometheus_client import Counter, Histogram, Gauge

# Import shared utilities for status tracking
try:
    # Try importing as installed package (Docker/production)
    from novus_shared import ProcessingStage, get_status_tracker, publish_to_dlq
except ImportError:
    # Fallback to relative import for development
    import os
    import sys
    sys.path.append(os.path.join(os.path.dirname(__file__), '../../shared'))
    from status_tracker import ProcessingStage, StatusTracker, StatusUpdate, ProcessingStatus
    from kafka_dlq import publish_to_dlq
    
    async def get_status_tracker(service_name: str = "unknown") -> StatusTracker:
        """Get or create a status tracker instance"""
        tracker = StatusTracker()
        await tracker.initialize()
        return tracker

try:
    from novus_shared import setup_otel, get_tracer
except ImportError:
    setup_otel = None  # type: ignore
    get_tracer = None  # type: ignore

from .config import get_settings
from .monitoring import (
    setup_monitoring, 
    update_connection_status,
    record_indexing_batch,
    record_vector_operation,
    record_error,
    ACTIVE_INDEXING_JOBS,
    KAFKA_MESSAGE_PROCESSING_TIME
)
from .services.collection_resolver import CollectionResolver
from .services.vector_indexer import VectorIndexer
from .services.weaviate_client import WeaviateManager

# Configure logging  
logger = logging.getLogger("weaviate-manager.worker")

# Worker-specific metrics
WORKER_HEALTH = Gauge(
    'weaviate_manager_worker_health', 
    'Weaviate manager worker health status (1=healthy, 0=unhealthy)'
)

KAFKA_MESSAGES_PROCESSED = Counter(
    'weaviate_manager_kafka_messages_processed_total',
    'Total Kafka messages processed',
    ['status', 'topic']
)

BATCH_PROCESSING_ERRORS = Counter(
    'weaviate_manager_batch_processing_errors_total',
    'Total batch processing errors',
    ['error_type']
)


class WeaviateWorker:
    """
    Kafka consumer worker for managing Weaviate vector storage.
    
    Processes embedding events from Kafka and manages vector indexing,
    collection resolution, and batch operations in Weaviate.
    """
    
    def __init__(self) -> None:
        """Initialize the Weaviate worker with required services."""
        self.settings = get_settings()
        self.weaviate_manager = WeaviateManager(self.settings)
        self.collection_resolver = CollectionResolver(self.settings)
        self.vector_indexer = VectorIndexer(self.settings)
        self.consumer: Optional[KafkaConsumer] = None
        self.producer: Optional[KafkaProducer] = None
        self.status_tracker: Optional[Any] = None
        self.running = False
        
        logger.info("WeaviateWorker initialized")

    async def initialize(self) -> None:
        """
        Initialize worker components including Weaviate client, services, and Kafka connections.
        
        Raises:
            Exception: If initialization of any component fails.
        """
        try:
            if setup_otel is not None:
                setup_otel(self.settings.service_name)
            
            # Initialize services
            await self.weaviate_manager.initialize()
            await self.collection_resolver.initialize()
            await self.vector_indexer.initialize()
            
            # Initialize status tracking
            self.status_tracker = await get_status_tracker("weaviate-manager")
            
            # Wire manager into indexer
            self.vector_indexer.manager = self.weaviate_manager
            
            # Setup Kafka connections with retry logic
            await self._initialize_kafka_connections()
            
            # Update health status
            WORKER_HEALTH.set(1)
            update_connection_status(self.weaviate_manager.is_healthy())
            
            logger.info("WeaviateWorker initialization completed successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize WeaviateWorker: {e}")
            WORKER_HEALTH.set(0)
            record_error("initialization", "worker")
            raise

    async def _initialize_kafka_connections(self) -> None:
        """Initialize Kafka consumer and producer with retry logic."""
        max_attempts = 5
        backoff_seconds = 2
        
        for attempt in range(max_attempts):
            try:
                # Initialize Kafka consumer
                self.consumer = KafkaConsumer(
                    self.settings.kafka_embedding_topic,
                    bootstrap_servers=self.settings.kafka_bootstrap_servers.split(','),
                    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                    group_id=self.settings.kafka_consumer_group,
                    enable_auto_commit=False,
                    **self.settings.kafka_consumer_config
                )
                
                # Initialize Kafka producer
                self.producer = KafkaProducer(
                    bootstrap_servers=self.settings.kafka_bootstrap_servers.split(','),
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    **self.settings.kafka_producer_config
                )
                
                logger.info("Kafka connections initialized successfully")
                return
                
            except Exception as e:
                logger.warning(f"Kafka connection attempt {attempt + 1} failed: {e}")
                if attempt < max_attempts - 1:
                    await asyncio.sleep(backoff_seconds)
                    backoff_seconds *= 2
                else:
                    logger.error("Failed to initialize Kafka connections after all attempts")
                    raise

    async def start(self) -> None:
        """
        Start the main worker loop to process Kafka messages.
        
        Continuously polls for embedding batches and processes them through
        the vector indexing pipeline.
        """
        self.running = True
        WORKER_HEALTH.set(1)
        logger.info("Weaviate worker started")
        
        try:
            while self.running:
                try:
                    # Poll for messages with timeout
                    message_batch = self.consumer.poll(timeout_ms=1000)
                    
                    if message_batch:
                        await self._process_message_batch(message_batch)
                    
                    # Allow other coroutines to run
                    await asyncio.sleep(0.1)
                    
                except Exception as e:
                    logger.error(f"Error in worker main loop: {e}")
                    record_error("processing", "worker")
                    WORKER_HEALTH.set(0)
                    await asyncio.sleep(5)  # Back off on errors
                    
        except KeyboardInterrupt:
            logger.info("Worker interrupted by user")
        except Exception as e:
            logger.error(f"Critical worker error: {e}")
            WORKER_HEALTH.set(0)
        finally:
            await self.shutdown()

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
                "messaging.kafka.consumer.group": self.settings.kafka_consumer_group,
            },
        )

    async def _process_message_batch(self, message_batch: Dict[Any, List[Any]]) -> None:
        """Process a batch of Kafka messages."""
        for topic_partition, messages in message_batch.items():
            for message in messages:
                try:
                    with self._consume_span(topic_partition.topic), \
                            KAFKA_MESSAGE_PROCESSING_TIME.labels(
                                message_type="embedding_batch"
                            ).time():
                        await self.process_embedding_batch(message.value)
                    
                    KAFKA_MESSAGES_PROCESSED.labels(
                        status="success",
                        topic=topic_partition.topic
                    ).inc()
                    
                    # Commit offset after successful processing
                    self.consumer.commit_async()
                    
                except Exception as e:
                    logger.error(f"Error processing message: {e}")
                    if self.producer:
                        try:
                            publish_to_dlq(
                                self.producer,
                                source_topic=topic_partition.topic,
                                message=message,
                                error=e,
                                service_name=self.settings.service_name,
                            )
                            self.producer.flush()
                        except Exception as dlq_err:
                            logger.error(f"Failed to publish to DLQ: {dlq_err}")
                    KAFKA_MESSAGES_PROCESSED.labels(
                        status="error",
                        topic=topic_partition.topic
                    ).inc()
                    record_error("message_processing", "kafka")

    async def process_embedding_batch(self, batch_data: Dict[str, Any]) -> None:
        """
        Process a batch of embedded chunks by storing them in Weaviate.
        
        Args:
            batch_data: Dictionary containing event_id, tenant_id, embedded_chunks, and metadata
        """
        event_id = batch_data.get('event_id', 'unknown')
        start_time = datetime.now(timezone.utc)
        
        try:
            # Extract batch information
            tenant_id = batch_data.get('tenant_id')
            embedded_chunks = batch_data.get('embedded_chunks', [])
            original_metadata = batch_data.get('original_metadata', {})
            
            logger.info(f"Processing batch {event_id} with {len(embedded_chunks)} chunks")
            ACTIVE_INDEXING_JOBS.inc()
            
            # Mark vector store processing as started
            if self.status_tracker:
                await self.status_tracker.mark_stage_started(
                    event_id,
                    ProcessingStage.VECTOR_STORE_STARTED,
                    "Starting vector indexing to Weaviate",
                    {"chunk_count": len(embedded_chunks), "tenant_id": tenant_id}
                )
            
            # Validate input
            if not embedded_chunks:
                logger.warning(f"Empty embedded chunks batch for event {event_id}")
                BATCH_PROCESSING_ERRORS.labels(error_type="empty_batch").inc()
                
                if self.status_tracker:
                    await self.status_tracker.mark_stage_failed(
                        event_id,
                        ProcessingStage.VECTOR_STORE_STARTED,
                        "Empty embedding batch",
                        "No embedded chunks found for processing"
                    )
                return
            
            # Process the batch
            total_indexed = await self._process_chunks_by_content_type(
                embedded_chunks, tenant_id, original_metadata
            )
            
            # Record success metrics
            duration = (datetime.now(timezone.utc) - start_time).total_seconds()
            record_indexing_batch("success", "mixed", duration, len(embedded_chunks))
            record_vector_operation("batch_store", "success")
            
            # Mark vector store processing as completed
            if self.status_tracker:
                await self.status_tracker.mark_stage_completed(
                    event_id,
                    ProcessingStage.VECTOR_STORE_COMPLETED,
                    "Vector indexing completed successfully",
                    {
                        "vectors_indexed": total_indexed,
                        "processing_duration": duration,
                        "tenant_id": tenant_id
                    }
                )
            
            # Publish completion event
            self._publish_completion_event(event_id, total_indexed, original_metadata)
            
            logger.info(f"Successfully indexed {total_indexed} vectors for event {event_id}")
            
        except Exception as e:
            logger.error(f"Failed to process embedding batch {event_id}: {e}")
            
            # Record error metrics
            duration = (datetime.now(timezone.utc) - start_time).total_seconds()
            record_indexing_batch("error", "mixed", duration, 0)
            record_vector_operation("batch_store", "error")
            BATCH_PROCESSING_ERRORS.labels(error_type="processing_error").inc()
            
            # Mark vector store processing as failed
            if self.status_tracker:
                await self.status_tracker.mark_stage_failed(
                    event_id,
                    ProcessingStage.VECTOR_STORE_STARTED,
                    str(e),
                    f"Vector indexing failed: {str(e)}"
                )
            
            # Publish error event
            self._publish_error_event(event_id, str(e))
            raise
        finally:
            ACTIVE_INDEXING_JOBS.dec()

    async def _process_chunks_by_content_type(
        self,
        embedded_chunks: List[Dict[str, Any]],
        tenant_id: str,
        original_metadata: Dict[str, Any]
    ) -> int:
        """Process chunks grouped by content type for optimized storage."""
        # Resolve collection mapping
        collection_info = await self.collection_resolver.resolve_collection(
            tenant_id=tenant_id,
            metadata=original_metadata
        )
        
        # Group chunks by content type
        content_type_groups = self._group_chunks_by_content_type(embedded_chunks)
        
        total_indexed = 0
        failures = []
        
        # Process each content type group
        for content_type, content_chunks in content_type_groups.items():
            try:
                indexed_count = await self.vector_indexer.index_vectors(
                    chunks=content_chunks,
                    collection_info=collection_info,
                    tenant_id=tenant_id,
                    original_metadata=original_metadata
                )
                total_indexed += indexed_count
                
                logger.info(
                    f"Indexed {indexed_count} chunks of type: {content_type}"
                )
                
            except Exception as e:
                logger.error(f"Failed to index {content_type} chunks: {e}")
                record_error("indexing", "content_type")
                failures.append(f"{content_type}: {e}")
        
        # Every group is still attempted, so a transient failure in one content type
        # does not cost the others. But the batch as a whole must not come back clean:
        # the caller's handler is what marks the event failed and routes the message to
        # the DLQ, and it only runs if this raises.
        if failures:
            raise RuntimeError(
                f"Indexing failed for {len(failures)} of {len(content_type_groups)} "
                f"content groups ({'; '.join(failures)})"
            )
        
        return total_indexed

    def _group_chunks_by_content_type(
        self, 
        embedded_chunks: List[Dict[str, Any]]
    ) -> Dict[str, List[Dict[str, Any]]]:
        """Group chunks by their content type."""
        content_type_groups = {}
        
        for chunk in embedded_chunks:
            content_type = chunk.get('metadata', {}).get('content_type', 'text')
            if content_type not in content_type_groups:
                content_type_groups[content_type] = []
            content_type_groups[content_type].append(chunk)
        
        return content_type_groups

    def _publish_completion_event(
        self,
        event_id: str,
        indexed_count: int,
        metadata: Dict[str, Any]
    ) -> None:
        """Publish indexing completion event."""
        try:
            completion_event = {
                "event_id": event_id,
                "status": "indexing_complete",
                "indexed_count": indexed_count,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "metadata": metadata
            }
            
            if self.producer:
                self.producer.send(
                    self.settings.kafka_status_topic,
                    value=completion_event
                )
                
        except Exception as e:
            logger.error(f"Failed to publish completion event for {event_id}: {e}")

    def _publish_error_event(self, event_id: str, error_message: str) -> None:
        """Publish indexing error event."""
        try:
            error_event = {
                "event_id": event_id,
                "status": "indexing_error",
                "error": error_message,
                "timestamp": datetime.now(timezone.utc).isoformat()
            }
            
            if self.producer:
                self.producer.send(
                    self.settings.kafka_status_topic,
                    value=error_event
                )
                
        except Exception as e:
            logger.error(f"Failed to publish error event for {event_id}: {e}")

    async def shutdown(self) -> None:
        """
        Gracefully shutdown the worker and close all connections.
        """
        logger.info("Shutting down Weaviate worker")
        self.running = False
        
        try:
            if self.consumer:
                self.consumer.close()
            
            if self.producer:
                self.producer.close()
            
            await self.weaviate_manager.close()
            
            if hasattr(self, 'collection_resolver') and self.collection_resolver:
                await self.collection_resolver.close()
                
        except Exception as e:
            logger.error(f"Error during shutdown: {e}")
        finally:
            WORKER_HEALTH.set(0)
            update_connection_status(False)
            logger.info("Weaviate worker shutdown complete")


async def main() -> None:
    """
    Main entry point for the Weaviate worker.
    
    Initializes and starts the worker, handling graceful shutdown on signals.
    """
    # Setup monitoring and logging with configuration
    settings = get_settings()
    setup_monitoring(
        port=settings.metrics_port,
        log_level=settings.log_level
    )
    
    # Setup graceful shutdown handling
    worker = WeaviateWorker()
    shutdown_event = asyncio.Event()
    
    def signal_handler():
        logger.info("Received shutdown signal")
        shutdown_event.set()
    
    # Register signal handlers
    for sig in [signal.SIGTERM, signal.SIGINT]:
        signal.signal(sig, lambda s, f: signal_handler())
    
    try:
        await worker.initialize()
        
        # Start worker and wait for shutdown signal
        worker_task = asyncio.create_task(worker.start())
        shutdown_task = asyncio.create_task(shutdown_event.wait())
        
        # Wait for either worker completion or shutdown signal
        _, pending = await asyncio.wait(
            [worker_task, shutdown_task],
            return_when=asyncio.FIRST_COMPLETED
        )
        
        # Cancel pending tasks
        for task in pending:
            task.cancel()
        
        # Wait for cancellation to complete
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
                
    except Exception as e:
        logger.error(f"Worker failed: {e}")
        record_error("startup", "worker")
    finally:
        await worker.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
