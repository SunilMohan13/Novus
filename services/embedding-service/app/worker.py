"""
Embedding Service Worker for the Novus platform.

Handles text embedding generation, ML pipeline processing,
and vector database integration for the RAG system.
"""

import asyncio
import json
import logging
import time
from contextlib import nullcontext
from typing import Dict, Any, List
from enum import Enum

from kafka import KafkaConsumer, KafkaProducer

from .config import get_settings
from .monitoring import setup_monitoring
from .services.batch_processor import BatchProcessor
from .services.embedding_generator import EmbeddingGenerator
from .services.gcprod_trainer import GCPRODTrainer


class CircuitState(Enum):
    """Circuit breaker states."""
    CLOSED = "closed"      # Normal operation
    OPEN = "open"          # Failing, reject requests
    HALF_OPEN = "half_open"  # Testing if service recovered


class CircuitBreaker:
    """
    Circuit breaker for OpenAI API calls to prevent cascading failures.
    
    States:
    - CLOSED: Normal operation, all requests pass through
    - OPEN: Too many failures, reject requests and use fallback
    - HALF_OPEN: Testing recovery, allow limited requests
    """
    
    def __init__(self, failure_threshold: int = 5, recovery_timeout: float = 60.0, half_open_max_calls: int = 3):
        """
        Initialize circuit breaker.
        
        Args:
            failure_threshold: Number of failures before opening circuit
            recovery_timeout: Seconds to wait before attempting recovery
            half_open_max_calls: Max calls to test in half-open state
        """
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.half_open_max_calls = half_open_max_calls
        
        self.state = CircuitState.CLOSED
        self.failure_count = 0
        self.last_failure_time = None
        self.half_open_calls = 0
        
        self.logger = logging.getLogger(f"{__name__}.CircuitBreaker")
    
    def can_attempt(self) -> bool:
        """Check if request can be attempted."""
        if self.state == CircuitState.CLOSED:
            return True
        
        if self.state == CircuitState.OPEN:
            # Check if recovery timeout has passed
            if self.last_failure_time and (time.time() - self.last_failure_time) >= self.recovery_timeout:
                self.logger.info("Circuit breaker entering HALF_OPEN state for recovery test")
                self.state = CircuitState.HALF_OPEN
                self.half_open_calls = 0
                return True
            return False
        
        if self.state == CircuitState.HALF_OPEN:
            # Allow limited calls in half-open state
            return self.half_open_calls < self.half_open_max_calls
        
        return False
    
    def record_success(self):
        """Record successful call."""
        if self.state == CircuitState.HALF_OPEN:
            self.half_open_calls += 1
            if self.half_open_calls >= self.half_open_max_calls:
                self.logger.info("Circuit breaker CLOSED after successful recovery")
                self.state = CircuitState.CLOSED
                self.failure_count = 0
                self.half_open_calls = 0
        elif self.state == CircuitState.CLOSED:
            self.failure_count = max(0, self.failure_count - 1)  # Decay failures
    
    def record_failure(self):
        """Record failed call."""
        self.failure_count += 1
        self.last_failure_time = time.time()
        
        if self.state == CircuitState.HALF_OPEN:
            self.logger.warning("Circuit breaker OPEN - recovery test failed")
            self.state = CircuitState.OPEN
        elif self.state == CircuitState.CLOSED and self.failure_count >= self.failure_threshold:
            self.logger.error(f"Circuit breaker OPEN - {self.failure_count} failures exceeded threshold")
            self.state = CircuitState.OPEN
    
    def get_state(self) -> CircuitState:
        """Get current circuit breaker state."""
        return self.state

# Import shared utilities
try:
    # Try importing as installed package (Docker/production)
    from novus_shared import (
        BaseServiceException, ExternalServiceException, PrometheusMetrics,
        ProcessingStage, ProcessingStatus, get_status_tracker,
        handle_exception, setup_logging, timed_operation, publish_to_dlq,
    )
except ImportError:
    # Fallback to relative import for development
    import os
    import sys
    sys.path.append(os.path.join(os.path.dirname(__file__), '../../shared'))
    from exceptions import BaseServiceException, handle_exception
    from logging_config import setup_logging
    from prometheus_metrics import PrometheusMetrics, timed_operation
    from status_tracker import ProcessingStage, ProcessingStatus, get_status_tracker
    from kafka_dlq import publish_to_dlq

try:
    from novus_shared import setup_otel, get_tracer
except ImportError:
    setup_otel = None  # type: ignore
    get_tracer = None  # type: ignore

logger = logging.getLogger(__name__)

# Initialize global metrics instance
_global_metrics = None

def get_global_metrics():
    """Get or create global metrics instance for decorators."""
    global _global_metrics
    if _global_metrics is None:
        settings = get_settings()
        _global_metrics = PrometheusMetrics(settings.service_name, settings.service_version)
    return _global_metrics

class EmbeddingWorker:
    """
    Kafka consumer worker for generating embeddings from text chunks.
    
    Processes text chunks from the PDF processing pipeline and generates
    high-quality embeddings using various ML models and techniques.
    """
    
    def __init__(self):
        """Initialize the embedding worker."""
        self.settings = get_settings()
        self.embedding_generator = EmbeddingGenerator(self.settings)
        self.gcprod_trainer = GCPRODTrainer(self.settings)
        self.batch_processor = BatchProcessor(self.settings)
        self.consumer = None
        self.producer = None
        self.running = False
        self.status_tracker = None
        self.metrics = None
        self.circuit_breaker = CircuitBreaker(failure_threshold=5, recovery_timeout=60.0)

    async def initialize(self):
        """
        Initialize worker components.
        
        Sets up logging, metrics, Kafka connections, and ML services.
        
        Raises:
            Exception: If initialization fails
        """
        try:
            # Setup logging
            setup_logging(
                service_name=self.settings.service_name,
                service_version=self.settings.service_version,
                log_level=self.settings.log_level,
                log_format=self.settings.log_format,
                enable_file_logging=self.settings.enable_file_logging,
                log_file_path=self.settings.log_file_path
            )
            
            logger.info(f"Initializing {self.settings.service_name} v{self.settings.service_version}")
            
            if setup_otel is not None:
                setup_otel(self.settings.service_name)
            
            # Initialize metrics (use global instance)
            self.metrics = get_global_metrics()
            
            # Initialize ML services
            await self.embedding_generator.initialize()
            logger.info("Embedding generator initialized")
            
            if self.settings.enable_gcprod:
                await self.gcprod_trainer.initialize()
                logger.info("GC-PROD trainer initialized")
            
            await self.batch_processor.initialize()
            logger.info("Batch processor initialized")
            
            # Initialize status tracker
            self.status_tracker = await get_status_tracker("embedding-service")
            logger.info("Status tracker initialized")
            
            # Setup Kafka consumer
            self.consumer = KafkaConsumer(
                self.settings.kafka_chunk_topic,
                bootstrap_servers=self.settings.kafka_bootstrap_servers.split(','),
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                group_id=self.settings.kafka_consumer_group,
                enable_auto_commit=False,
                **self.settings.kafka_consumer_config
            )
            logger.info(f"Kafka consumer initialized for topic: {self.settings.kafka_chunk_topic}")
            
            # Setup Kafka producer for output events
            self.producer = KafkaProducer(
                bootstrap_servers=self.settings.kafka_bootstrap_servers.split(','),
                value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
                **self.settings.kafka_producer_config
            )
            logger.info("Kafka producer initialized")
            
            logger.info("Embedding worker initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize worker: {e}")
            self.metrics.record_error(type(e).__name__, "worker_initialization") if self.metrics else None
            raise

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

    async def start(self):
        """Start the worker to process messages"""
        self.running = True
        logger.info("Embedding worker started")
        
        try:
            # Start heartbeat task to keep Kafka connection alive during long processing
            heartbeat_task = asyncio.create_task(self._heartbeat_loop())
            
            while self.running:
                # Poll for messages with shorter timeout to allow heartbeats
                message_batch = self.consumer.poll(timeout_ms=1000)
                
                if message_batch:
                    for topic_partition, messages in message_batch.items():
                        for message in messages:
                            try:
                                logger.info(f"Processing message from {topic_partition.topic}, offset: {message.offset}")
                                
                                # Process with heartbeat maintenance
                                with self._consume_span(topic_partition.topic):
                                    await self._process_with_heartbeat(message.value)
                                
                                # Commit offset after successful processing
                                self.consumer.commit()
                                logger.info(f"Successfully processed and committed offset {message.offset}")
                                
                            except Exception as e:
                                logger.error(f"Error processing message at offset {message.offset}: {e}")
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
                
                # Allow other coroutines to run
                await asyncio.sleep(0.1)
                
        except Exception as e:
            logger.error(f"Worker error: {e}")
        finally:
            # Cancel heartbeat task
            if 'heartbeat_task' in locals():
                heartbeat_task.cancel()
                try:
                    await heartbeat_task
                except asyncio.CancelledError:
                    pass
            await self.shutdown()
    
    async def _heartbeat_loop(self):
        """Background task to maintain Kafka consumer heartbeat during long processing"""
        try:
            while self.running:
                try:
                    if self.consumer:
                        # Non-blocking poll to trigger heartbeat
                        self.consumer.poll(timeout_ms=0)
                        
                        # Explicitly send heartbeat if coordinator is available
                        if hasattr(self.consumer, '_coordinator') and self.consumer._coordinator:
                            try:
                                self.consumer._coordinator.heartbeat()
                            except Exception:
                                pass  # Heartbeat may fail if not in group
                                
                except Exception as e:
                    logger.warning(f"Heartbeat poll failed: {e}")
                
                # Send heartbeat every 5 seconds (less than heartbeat_interval_ms)
                await asyncio.sleep(5.0)
                
        except asyncio.CancelledError:
            logger.debug("Heartbeat loop cancelled")
            raise
        except Exception as e:
            logger.error(f"Heartbeat loop error: {e}")
    
    async def _process_with_heartbeat(self, message_value: Dict[str, Any]):
        """Process message while maintaining heartbeats"""
        # Create a task for processing
        process_task = asyncio.create_task(self.process_chunk_batch(message_value))
        
        # Wait for processing with periodic heartbeat checks
        while not process_task.done():
            try:
                # Wait with short timeout
                await asyncio.wait_for(asyncio.shield(process_task), timeout=10.0)
            except asyncio.TimeoutError:
                # Processing still ongoing, send heartbeat
                if self.consumer and hasattr(self.consumer, '_coordinator') and self.consumer._coordinator:
                    try:
                        self.consumer._coordinator.heartbeat()
                        logger.debug("Sent heartbeat during long processing")
                    except Exception:
                        pass
        
        # Get the result (will raise if there was an exception)
        return await process_task

    @timed_operation(get_global_metrics(), "chunk_batch_processing")
    async def process_chunk_batch(self, batch_data: Dict[str, Any]):
        """
        Process a batch of chunks by generating embeddings.
        
        Args:
            batch_data: Batch data containing chunks and metadata
            
        Raises:
            BaseServiceException: If processing fails
        """
        event_id = batch_data.get('event_id')
        start_time = time.time()
        
        try:
            # Skip summary events - they contain summary_text instead of chunks
            if 'summary_text' in batch_data and 'chunks' not in batch_data:
                logger.debug(f"Skipping summary event for {batch_data.get('doc_id', 'unknown')}")
                return
            
            tenant_id = batch_data.get('tenant_id')
            chunks = batch_data.get('chunks', [])
            original_metadata = batch_data.get('original_metadata', {})
            
            logger.info(f"Processing embedding batch: {event_id} with {len(chunks)} chunks")
            
            # Record message consumption start
            self.metrics.record_message_consumed(
                self.settings.kafka_chunk_topic, 
                0,  # Duration will be recorded at the end
                True
            )
            
            # Mark embedding generation as started
            if self.status_tracker:
                await self.status_tracker.mark_stage_started(
                    event_id,
                    ProcessingStage.EMBEDDING_STARTED,
                    f"Starting embedding generation for {len(chunks)} chunks",
                    {"chunks_count": len(chunks), "tenant_id": tenant_id}
                )
            
            if not chunks:
                logger.warning(f"Empty chunk batch for event {event_id}")
                if self.status_tracker:
                    await self.status_tracker.mark_stage_failed(
                        event_id,
                        ProcessingStage.EMBEDDING_STARTED,
                        "No chunks provided for embedding generation"
                    )
                self.metrics.record_error("empty_chunk_batch", "chunk_processing")
                return
            
            # Process chunks in batches for efficiency
            processed_chunks = await self.batch_processor.process_chunks(
                chunks=chunks,
                tenant_id=tenant_id,
                original_metadata=original_metadata
            )
            
            # Check circuit breaker state
            if not self.circuit_breaker.can_attempt():
                logger.warning(f"Circuit breaker is {self.circuit_breaker.get_state().value}, using fallback embeddings")
                # Force fallback generation
                embedded_chunks = await self.embedding_generator.generate_embeddings(processed_chunks)
            else:
                # Generate embeddings with circuit breaker protection
                try:
                    embedded_chunks = await self.embedding_generator.generate_embeddings(processed_chunks)
                    
                    # Record success if embeddings were generated
                    if embedded_chunks:
                        self.circuit_breaker.record_success()
                        logger.debug(f"Circuit breaker state: {self.circuit_breaker.get_state().value}")
                        
                except Exception as embedding_error:
                    logger.error(f"Embedding generation failed: {embedding_error}")
                    self.circuit_breaker.record_failure()
                    logger.warning(f"Circuit breaker state changed to: {self.circuit_breaker.get_state().value}")
                    
                    # Retry with exponential backoff if circuit is still closed/half-open
                    if self.circuit_breaker.can_attempt():
                        retry_count = 0
                        max_retries = 3
                        base_delay = 2.0
                        
                        while retry_count < max_retries:
                            retry_delay = base_delay * (2 ** retry_count)  # Exponential backoff
                            logger.info(f"Retrying embedding generation in {retry_delay}s (attempt {retry_count + 1}/{max_retries})")
                            await asyncio.sleep(retry_delay)
                            
                            try:
                                embedded_chunks = await self.embedding_generator.generate_embeddings(processed_chunks)
                                self.circuit_breaker.record_success()
                                logger.info(f"Retry successful after {retry_count + 1} attempts")
                                break
                            except Exception as retry_error:
                                logger.error(f"Retry {retry_count + 1} failed: {retry_error}")
                                self.circuit_breaker.record_failure()
                                retry_count += 1
                        
                        if retry_count >= max_retries:
                            logger.error("All retry attempts exhausted")
                            raise
                    else:
                        # Circuit is open, raise error
                        raise
            
            # Generate GC-PROD meta embeddings if enabled
            if self.settings.enable_gcprod:
                embedded_chunks = await self.gcprod_trainer.generate_meta_embeddings(
                    embedded_chunks
                )
            
            # Mark embedding generation as completed
            if self.status_tracker:
                await self.status_tracker.mark_stage_completed(
                    event_id,
                    ProcessingStage.EMBEDDING_COMPLETED,
                    f"Embedding generation completed for {len(embedded_chunks)} chunks",
                    {
                        "embedded_chunks": len(embedded_chunks),
                        "embedding_model": self.settings.primary_embedding_model,
                        "gcprod_enabled": self.settings.enable_gcprod
                    }
                )
            
            # Publish embedding events to vector store manager
            await self.publish_embedding_events(embedded_chunks, batch_data)
            
            logger.info(f"Successfully processed {len(embedded_chunks)} embeddings for event {event_id}")
            
        except Exception as e:
            # Mark embedding generation as failed
            if self.status_tracker and event_id:
                await self.status_tracker.mark_stage_failed(
                    event_id,
                    ProcessingStage.EMBEDDING_STARTED,
                    str(e),
                    f"Embedding generation failed: {str(e)}"
                )
            logger.error(f"Failed to process chunk batch {batch_data.get('event_id')}: {e}")
            await self.publish_embedding_error_event(batch_data.get('event_id'), str(e))
            raise

    async def publish_embedding_events(self, embedded_chunks: List[Dict[str, Any]], original_batch: Dict[str, Any]):
        """
        Publish embedding events to vector store manager
        """
        try:
            # Split into batches for vector store
            batch_size = self.settings.vector_store_batch_size
            total_batches = (len(embedded_chunks) + batch_size - 1) // batch_size
            
            logger.info(f"Publishing {total_batches} embedding batches with {len(embedded_chunks)} total chunks")
            
            for i in range(0, len(embedded_chunks), batch_size):
                batch = embedded_chunks[i:i + batch_size]
                batch_index = i // batch_size
                
                embedding_event = {
                    "event_id": original_batch['event_id'],
                    "tenant_id": original_batch['tenant_id'],
                    "batch_id": f"{original_batch['event_id']}_embeddings_{batch_index}",
                    "embedded_chunks": batch,
                    "original_metadata": original_batch.get('original_metadata', {}),
                    "embedding_model": self.settings.primary_embedding_model,
                    "embedding_dimensions": self.settings.embedding_dimensions[self.settings.primary_embedding_model],
                    "batch_index": batch_index,
                    "total_batches": total_batches
                }
                
                # Send to vector store manager with proper error handling in executor
                try:
                    def send_message(event_data):
                        future = self.producer.send(
                            self.settings.kafka_embedding_topic,
                            value=event_data
                        )
                        # Wait for the message to be sent
                        return future.get(timeout=10)
                    
                    record_metadata = await asyncio.get_event_loop().run_in_executor(
                        None, send_message, embedding_event
                    )
                    
                    logger.info(f"Successfully published embedding batch {batch_index}/{total_batches} with {len(batch)} chunks to partition {record_metadata.partition}, offset {record_metadata.offset}")
                    
                except Exception as publish_error:
                    logger.error(f"Failed to publish embedding batch {batch_index}: {publish_error}")
                    raise
            
            logger.info(f"All {total_batches} embedding batches published successfully")
            
        except Exception as e:
            logger.error(f"Failed to publish embedding events: {e}")
            raise

    async def publish_embedding_error_event(self, event_id: str, error_message: str):
        """
        Publish embedding error event
        """
        try:
            error_event = {
                "event_id": event_id,
                "status": "embedding_error",
                "error": error_message,
                "timestamp": asyncio.get_event_loop().time()
            }
            
            await asyncio.get_event_loop().run_in_executor(
                None,
                self.producer.send,
                self.settings.kafka_status_topic,
                error_event
            )
            
        except Exception as e:
            logger.error(f"Failed to publish error event: {e}")

    async def shutdown(self):
        """Shutdown worker gracefully"""
        logger.info("Shutting down embedding worker")
        self.running = False
        
        if self.consumer:
            self.consumer.close()
        
        if self.producer:
            self.producer.close()

async def main():
    """Main entry point for the worker"""
    # Setup monitoring and logging
    setup_monitoring()
    
    # Create and start worker
    worker = EmbeddingWorker()
    
    try:
        await worker.initialize()
        await worker.start()
    except KeyboardInterrupt:
        logger.info("Received shutdown signal")
    except Exception as e:
        logger.error(f"Worker failed: {e}")
    finally:
        await worker.shutdown()

if __name__ == "__main__":
    asyncio.run(main())
