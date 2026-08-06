"""
Optimized PDF processing worker with enhanced performance and monitoring.

This module provides a completely refactored worker with:
- Intelligent processing strategies
- Enhanced error handling and recovery
- Comprehensive monitoring and logging
- Memory-efficient processing
- Graceful shutdown handling
"""

import asyncio
import logging
import json
import uuid
import time
import signal
import warnings
from typing import Dict, Any, Optional, List
from contextlib import asynccontextmanager, nullcontext

from kafka import KafkaConsumer, KafkaProducer
from transformers.utils import logging as hf_logging

# Import shared utilities
try:
    from novus_shared import ProcessingStage, ProcessingStatus, get_status_tracker, publish_to_dlq
except ImportError:
    import os
    import sys
    sys.path.append(os.path.join(os.path.dirname(__file__), '../../shared'))
    from status_tracker import ProcessingStage, ProcessingStatus, get_status_tracker
    from kafka_dlq import publish_to_dlq

try:
    from novus_shared import setup_otel, get_tracer
except ImportError:
    setup_otel = None  # type: ignore
    get_tracer = None  # type: ignore

from .config import get_optimized_settings as get_settings
from .services.pdf_processor import ExtractionCoverageError, PDFProcessor
from .services.object_store_client import ObjectStoreClient
from .monitoring import (
    setup_enhanced_monitoring, processing_session, 
    get_correlation_logger, record_queue_wait_time, update_queue_size,
    mark_worker_ready, record_worker_heartbeat
)

# Suppress noisy warnings
hf_logging.set_verbosity_error()
warnings.filterwarnings("ignore", message=r".*Token indices sequence length is longer.*")

logger = logging.getLogger(__name__)


class PDFProcessingWorker:
    """
    Optimized Kafka consumer worker for PDF processing with enhanced capabilities
    """
    
    def __init__(self):
        self.settings = get_settings()
        self.pdf_processor = PDFProcessor(self.settings)
        self.object_store = ObjectStoreClient(self.settings)
        self.consumer: Optional[KafkaConsumer] = None
        self.producer: Optional[KafkaProducer] = None
        self.status_tracker = None
        self.running = False
        self.shutdown_event = asyncio.Event()
        
        # Setup signal handlers for graceful shutdown
        self._setup_signal_handlers()
    
    def _setup_signal_handlers(self):
        """Setup signal handlers for graceful shutdown with process pool protection"""
        def signal_handler(signum, frame):
            logger.info(f"Received signal {signum}, initiating graceful shutdown")
            self.shutdown_event.set()
            self.running = False
            
            # Give time for current processing to complete
            if hasattr(self, '_current_executor') and self._current_executor:
                logger.info("Waiting for current process pool to complete...")
                try:
                    self._current_executor.shutdown(wait=True, cancel_futures=False)
                except Exception as e:
                    logger.warning(f"Error during executor shutdown: {e}")
        
        signal.signal(signal.SIGTERM, signal_handler)
        signal.signal(signal.SIGINT, signal_handler)
    
    async def initialize(self):
        """Initialize worker components with enhanced error handling"""
        try:
            logger.info("Initializing optimized PDF processing worker")
            
            if setup_otel is not None:
                setup_otel(self.settings.service_name)
            
            # Setup enhanced monitoring
            setup_enhanced_monitoring(
                service_name=self.settings.service_name,
                service_version=self.settings.service_version,
                metrics_port=self.settings.metrics_port
            )
            
            # Initialize core services
            await self.pdf_processor.initialize()
            await self.object_store.initialize()
            
            # Initialize status tracker
            self.status_tracker = await get_status_tracker("pdf-processing-service")
            
            # Setup Kafka consumer with optimized settings
            self.consumer = KafkaConsumer(
                self.settings.kafka_upload_topic,
                bootstrap_servers=self.settings.kafka_bootstrap_servers.split(','),
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                group_id=self.settings.kafka_consumer_group,
                **self.settings.kafka_consumer_config
            )
            
            # Setup Kafka producer with optimized settings
            self.producer = KafkaProducer(
                bootstrap_servers=self.settings.kafka_bootstrap_servers.split(','),
                value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
                **self.settings.kafka_producer_config
            )
            
            # Only now is the worker able to do anything: models are warm and both
            # Kafka clients exist. The healthcheck keys off this, so the container
            # is not called healthy while Docling is still loading.
            record_worker_heartbeat()
            mark_worker_ready(True)
            
            logger.info("Optimized PDF processing worker initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize optimized worker: {e}")
            raise
    
    async def start(self):
        """Start the optimized worker with enhanced processing"""
        self.running = True
        logger.info("Starting optimized PDF processing worker")
        
        try:
            # Start background tasks
            heartbeat_task = asyncio.create_task(self._heartbeat_loop())
            
            # Main processing loop
            while self.running and not self.shutdown_event.is_set():
                try:
                    # Poll for messages with timeout
                    message_batch = self.consumer.poll(timeout_ms=1000)
                    
                    if message_batch:
                        await self._process_message_batch(message_batch)
                    else:
                        # Update queue size when no messages
                        update_queue_size(0)
                    
                    # Check for shutdown signal
                    if self.shutdown_event.is_set():
                        logger.info("Shutdown signal received, stopping worker")
                        break
                    
                    # Brief pause to prevent busy waiting
                    await asyncio.sleep(0.1)
                    
                except Exception as e:
                    logger.error(f"Error in main processing loop: {e}")
                    await asyncio.sleep(1)  # Brief pause before retrying
            
            # Cancel background tasks
            heartbeat_task.cancel()
            try:
                await heartbeat_task
            except asyncio.CancelledError:
                pass
                
        except Exception as e:
            logger.error(f"Worker error: {e}")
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
    
    async def _process_message_batch(self, message_batch: Dict):
        """Process a batch of messages with enhanced monitoring"""
        total_messages = sum(len(messages) for messages in message_batch.values())
        update_queue_size(total_messages)
        
        for topic_partition, messages in message_batch.items():
            for message in messages:
                message_start_time = time.time()
                correlation_id = str(uuid.uuid4())
                
                try:
                    logger.info(f"[{correlation_id}] Processing message from {topic_partition.topic}, "
                              f"offset: {message.offset}")
                    
                    # Process the message
                    with self._consume_span(topic_partition.topic):
                        await self._process_upload_event_optimized(message.value, correlation_id)
                    
                    # Commit offset after successful processing
                    self.consumer.commit()
                    
                    processing_time = time.time() - message_start_time
                    logger.info(f"[{correlation_id}] Successfully processed message in {processing_time:.2f}s, "
                              f"committed offset {message.offset}")
                    
                except ExtractionCoverageError as e:
                    # The document itself is the problem, so retrying will fail
                    # identically. Route it to the DLQ for the Day-2 team and
                    # commit the offset, otherwise the message redelivers forever
                    # and blocks every later document on this partition.
                    processing_time = time.time() - message_start_time
                    logger.error(
                        f"[{correlation_id}] Document rejected by the extraction coverage gate "
                        f"(offset {message.offset}, {processing_time:.2f}s): {e}; "
                        f"diagnostics={e.diagnostics}"
                    )
                    self._send_to_dlq(topic_partition.topic, message, e, correlation_id)
                    self.consumer.commit()
                    logger.warning(
                        f"[{correlation_id}] Offset {message.offset} committed after DLQ routing; "
                        f"this document needs attention and will not be retried automatically"
                    )
                
                except Exception as e:
                    # Unknown or transient failure (object store, Kafka, OOM).
                    # Leave the offset uncommitted so it is retried.
                    processing_time = time.time() - message_start_time
                    logger.error(f"[{correlation_id}] Error processing message from {topic_partition.topic}, "
                               f"offset {message.offset} after {processing_time:.2f}s: {e}")
                    self._send_to_dlq(topic_partition.topic, message, e, correlation_id)
                    logger.warning(f"[{correlation_id}] Message at offset {message.offset} will be retried")
    
    def _send_to_dlq(self, source_topic: str, message: Any, error: Exception, correlation_id: str):
        """Publish a failed message to the DLQ, tolerating a DLQ failure."""
        if not self.producer:
            return
        try:
            publish_to_dlq(
                self.producer,
                source_topic=source_topic,
                message=message,
                error=error,
                service_name=self.settings.service_name,
            )
            self.producer.flush()
        except Exception as dlq_err:
            logger.error(f"[{correlation_id}] Failed to publish to DLQ: {dlq_err}")
    
    async def _process_upload_event_optimized(self, event_data: Dict[str, Any], correlation_id: str):
        """Process upload event with optimized pipeline and comprehensive monitoring"""
        event_id = event_data.get('event_id')
        tenant_id = event_data.get('tenant_id', 'unknown')
        
        # Create correlation logger
        corr_logger = get_correlation_logger(__name__, correlation_id)
        
        # Start processing session with comprehensive monitoring
        with processing_session(tenant_id, event_id, correlation_id) as session:
            try:
                pdf_uri = event_data.get('pdf_uri')
                metadata = event_data.get('meta', {})
                
                corr_logger.info(f"Starting optimized processing for event {event_id}",
                               tenant_id=tenant_id, pdf_uri=pdf_uri)
                
                # Stage 1: Status tracking setup
                if self.status_tracker:
                    await self.status_tracker.mark_stage_started(
                        event_id,
                        ProcessingStage.PDF_PROCESSING_STARTED,
                        f"Starting optimized PDF processing for {pdf_uri}",
                        {"pdf_uri": pdf_uri, "tenant_id": tenant_id, "correlation_id": correlation_id}
                    )
                
                # Stage 2: Download PDF content
                session.start_stage("pdf_download")
                pdf_content = await self.object_store.get_file_content(pdf_uri)
                session.end_stage("pdf_download")
                
                # Set PDF size category for metrics
                session.set_pdf_size_category(0, len(pdf_content) / (1024 * 1024))  # Will be updated with actual page count
                
                corr_logger.info(f"Downloaded PDF content: {len(pdf_content)} bytes")
                
                # Stage 3: Mark chunking as started
                if self.status_tracker:
                    await self.status_tracker.mark_stage_started(
                        event_id,
                        ProcessingStage.CHUNKING_STARTED,
                        "Starting optimized text chunking and extraction"
                    )
                
                # Stage 4: Process PDF with optimized processor
                session.start_stage("pdf_processing")
                chunks = await self.pdf_processor.process_pdf(
                    pdf_content=pdf_content,
                    metadata=metadata,
                    event_id=event_id,
                    tenant_id=tenant_id
                )
                processing_duration = session.end_stage("pdf_processing")
                
                session.set_processing_mode(
                    "single_pass", self.settings.docling_document_concurrency
                )
                
                # Stage 5: Mark chunking as completed.
                #
                # Only reached when the coverage gate passed. Previously an empty
                # chunk list still arrived here, so a document that extracted to
                # nothing was reported as successfully chunked and nobody found out
                # until a Day-2 engineer could not find an answer they knew existed.
                if self.status_tracker:
                    avg_chunk_size = sum(len(c.get('text', '')) for c in chunks) // len(chunks) if chunks else 0
                    coverage = self._coverage_summary(chunks)
                    await self.status_tracker.mark_stage_completed(
                        event_id,
                        ProcessingStage.CHUNKING_COMPLETED,
                        f"Text chunking completed - generated {len(chunks)} chunks",
                        {
                            "chunks_count": len(chunks),
                            "avg_chunk_size": avg_chunk_size,
                            "processing_duration": processing_duration,
                            "correlation_id": correlation_id,
                            **coverage,
                        }
                    )
                
                # Stage 6: Publish results
                session.start_stage("result_publishing")
                await self._publish_results_optimized(chunks, event_data, correlation_id)
                session.end_stage("result_publishing")
                
                # Stage 7: Mark processing as completed
                if self.status_tracker:
                    await self.status_tracker.mark_stage_completed(
                        event_id,
                        ProcessingStage.PDF_PROCESSING_COMPLETED,
                        f"Optimized PDF processing completed successfully - {len(chunks)} chunks created",
                        {
                            "total_chunks": len(chunks),
                            "processing_duration": processing_duration,
                            "correlation_id": correlation_id
                        }
                    )
                
                # Record comprehensive metrics
                total_tokens = sum(chunk.get("token_count", 0) for chunk in chunks)
                chunk_sizes = [chunk.get("token_count", 0) for chunk in chunks]
                
                session.record_processing_results(
                    pages=metadata.get("page_count", 0),  # Will be updated by processor
                    chunks_before=len(chunks),  # No deduplication info available here
                    chunks_after=len(chunks),
                    total_tokens=total_tokens,
                    chunk_sizes=chunk_sizes
                )
                
                corr_logger.info(f"Successfully completed optimized processing: {len(chunks)} chunks, "
                               f"{total_tokens} tokens, {processing_duration:.2f}s processing time")
                
            except ExtractionCoverageError as e:
                corr_logger.error(f"Extraction coverage gate rejected the document: {e}")
                session.record_error("ExtractionCoverageError", "extraction_coverage", str(e))
                
                # Report the diagnostics, not just the message: the point of failing
                # loudly is that somebody can act on it, and "which pages had no
                # text layer" is what makes the document actionable.
                if self.status_tracker and event_id:
                    await self.status_tracker.mark_stage_failed(
                        event_id,
                        ProcessingStage.CHUNKING_STARTED,
                        str(e),
                        f"Document is not searchable: {e}",
                        {"reason": "extraction_coverage", **e.diagnostics},
                    )
                
                await self._publish_error_event_optimized(
                    event_id, str(e), correlation_id, diagnostics=e.diagnostics
                )
                raise
            
            except Exception as e:
                corr_logger.error(f"Optimized processing failed: {e}")
                
                # Record error in session
                session.record_error(type(e).__name__, "processing", str(e))
                
                # Mark processing as failed
                if self.status_tracker and event_id:
                    await self.status_tracker.mark_stage_failed(
                        event_id,
                        ProcessingStage.PDF_PROCESSING_STARTED,
                        str(e),
                        f"Optimized PDF processing failed: {str(e)}"
                    )
                
                # Publish error event
                await self._publish_error_event_optimized(event_id, str(e), correlation_id)
                raise
    
    @staticmethod
    def _coverage_summary(chunks: List[Dict[str, Any]]) -> Dict[str, Any]:
        """
        Structural coverage of the produced chunks, recorded on the status entry.

        Surfacing this per document is what makes a metadata regression visible
        without having to re-run the eval harness: a sudden drop in
        page_number_coverage shows up in the status stream immediately.
        """
        if not chunks:
            return {"page_number_coverage": 0.0, "section_title_coverage": 0.0}
        with_page = sum(1 for c in chunks if c.get("page_number") is not None)
        with_section = sum(1 for c in chunks if (c.get("section_title") or "").strip())
        return {
            "page_number_coverage": round(with_page / len(chunks), 4),
            "section_title_coverage": round(with_section / len(chunks), 4),
            "table_chunks": sum(1 for c in chunks if c.get("chunk_type") == "table"),
        }
    
    async def _publish_results_optimized(self, chunks: List[Dict[str, Any]], 
                                       original_event: Dict[str, Any], 
                                       correlation_id: str):
        """Publish processing results with enhanced monitoring"""
        try:
            batch_size = self.settings.chunk_batch_size
            event_id = original_event['event_id']
            tenant_id = original_event['tenant_id']
            
            corr_logger = get_correlation_logger(__name__, correlation_id)
            corr_logger.info(f"Publishing {len(chunks)} chunks in batches of {batch_size}")
            
            # Publish chunk batches
            total_batches = (len(chunks) + batch_size - 1) // batch_size
            summaries_accumulator = {}
            
            for i in range(0, len(chunks), batch_size):
                batch = chunks[i:i + batch_size]
                batch_num = i // batch_size
                
                # Accumulate summaries
                for chunk in batch:
                    doc_id = chunk.get('metadata', {}).get('doc_id') or 'unknown'
                    summary = chunk.get('summary')
                    if summary:
                        summaries_accumulator.setdefault(doc_id, []).append(summary)
                
                # Create batch event
                chunk_batch_event = {
                    "event_id": event_id,
                    "tenant_id": tenant_id,
                    "batch_id": f"{event_id}_batch_{batch_num}",
                    "chunks": batch,
                    "original_metadata": original_event.get('meta', {}),
                    "batch_index": batch_num,
                    "total_batches": total_batches,
                    "correlation_id": correlation_id,
                    "processing_timestamp": time.time()
                }
                
                # Send batch with timeout
                future = self.producer.send(self.settings.kafka_chunk_topic, chunk_batch_event)
                await asyncio.get_event_loop().run_in_executor(None, future.get, 10)
                
                corr_logger.info(f"Published chunk batch {batch_num + 1}/{total_batches} "
                               f"with {len(batch)} chunks")
            
            # Publish summary events
            for doc_id, summary_parts in summaries_accumulator.items():
                full_summary = '\n'.join(summary_parts)
                summary_event = {
                    "event_id": event_id,
                    "tenant_id": tenant_id,
                    "doc_id": doc_id,
                    "summary_text": full_summary[:8000],  # Limit summary size
                    "source_path": doc_id,
                    "correlation_id": correlation_id,
                    "processing_timestamp": time.time()
                }
                
                future = self.producer.send(self.settings.kafka_chunk_topic, summary_event)
                await asyncio.get_event_loop().run_in_executor(None, future.get, 10)
                
                corr_logger.info(f"Published summary event for {doc_id}")
            
            # Publish completion event
            completion_event = {
                "event_id": event_id,
                "tenant_id": tenant_id,
                "status": "processing_complete",
                "chunk_count": len(chunks),
                "batch_count": total_batches,
                "correlation_id": correlation_id,
                "timestamp": time.time()
            }
            
            future = self.producer.send(self.settings.kafka_status_topic, completion_event)
            await asyncio.get_event_loop().run_in_executor(None, future.get, 10)
            
            # Flush all messages
            await asyncio.get_event_loop().run_in_executor(None, self.producer.flush, 30)
            
            corr_logger.info(f"Successfully published all results: {len(chunks)} chunks, "
                           f"{total_batches} batches, {len(summaries_accumulator)} summaries")
            
        except Exception as e:
            logger.error(f"[{correlation_id}] Failed to publish results: {e}")
            raise
    
    async def _publish_error_event_optimized(
        self,
        event_id: str,
        error_message: str,
        correlation_id: str,
        diagnostics: Optional[Dict[str, Any]] = None,
    ):
        """Publish error event with correlation tracking"""
        try:
            error_event = {
                "event_id": event_id,
                "status": "processing_error",
                "error": error_message,
                "correlation_id": correlation_id,
                "timestamp": time.time()
            }
            if diagnostics:
                error_event["diagnostics"] = diagnostics
            
            future = self.producer.send(self.settings.kafka_status_topic, error_event)
            await asyncio.get_event_loop().run_in_executor(None, future.get, 10)
            await asyncio.get_event_loop().run_in_executor(None, self.producer.flush, 10)
            
            logger.info(f"[{correlation_id}] Published error event for {event_id}")
            
        except Exception as e:
            logger.error(f"[{correlation_id}] Failed to publish error event: {e}")
    
    async def _heartbeat_loop(self):
        """
        Publish a liveness heartbeat while the worker is running.
        
        This deliberately does not poll the consumer. kafka-python already runs a
        background heartbeat thread for group membership, so the extra poll bought
        nothing — and `poll()` returns fetched records, which this loop then threw
        away. An upload event consumed here was never processed and never retried;
        the document simply never appeared in the knowledge base.
        
        Group membership during long documents is handled by
        KAFKA_MAX_POLL_INTERVAL_MS instead, which is what that setting is for.
        """
        try:
            while self.running and not self.shutdown_event.is_set():
                record_worker_heartbeat()
                await asyncio.sleep(10.0)
                
        except asyncio.CancelledError:
            logger.debug("Heartbeat loop cancelled")
            raise
        except Exception as e:
            logger.error(f"Heartbeat loop error: {e}")
    
    async def shutdown(self):
        """Graceful shutdown with cleanup"""
        logger.info("Shutting down optimized PDF processing worker")
        self.running = False
        mark_worker_ready(False)
        
        # Release the warm Docling worker pool before closing Kafka, so its
        # processes cannot outlive the parent and hold the models in memory.
        try:
            await self.pdf_processor.shutdown()
        except Exception as e:
            logger.warning(f"Error shutting down PDF processor: {e}")
        
        # Close Kafka connections
        if self.consumer:
            try:
                self.consumer.close()
            except Exception as e:
                logger.warning(f"Error closing consumer: {e}")
        
        if self.producer:
            try:
                self.producer.close()
            except Exception as e:
                logger.warning(f"Error closing producer: {e}")
        
        logger.info("Optimized PDF processing worker shutdown complete")


async def main():
    """Main entry point for the optimized worker"""
    worker = PDFProcessingWorker()
    
    try:
        await worker.initialize()
        await worker.start()
    except KeyboardInterrupt:
        logger.info("Received keyboard interrupt")
    except Exception as e:
        logger.error(f"Optimized worker failed: {e}")
    finally:
        await worker.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
