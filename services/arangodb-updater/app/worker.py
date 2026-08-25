"""
ArangoDB updater worker for processing embedding events and updating knowledge graph.

This module contains the main worker class for consuming Kafka events and updating
the ArangoDB knowledge graph with entity extraction and relationship processing.
"""

import asyncio
import json
import logging
import time
from contextlib import nullcontext
from typing import Any, Dict, List, Optional

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
from prometheus_client import Counter, Histogram, Gauge

from .config import get_settings
from .services.db import ArangoService
from .services.entity_extractor import EntityExtractor
from .services.kg_updater import KGUpdater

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

# Configure logging
logging.basicConfig(
    level=logging.INFO, 
    format='%(asctime)s %(levelname)s %(name)s %(message)s'
)
logger = logging.getLogger("arangodb-updater")

# Prometheus metrics
PROCESSED_EVENTS = Counter(
    'arangodb_updater_events_processed_total', 
    'Total events processed by ArangoDB updater'
)
PROCESSING_TIME = Histogram(
    'arangodb_updater_processing_seconds', 
    'Time spent processing events'
)
GRAPH_UPSERTS = Counter(
    'arangodb_updater_graph_upserts_total', 
    'Total graph upserts performed'
)
WORKER_HEALTH = Gauge(
    'arangodb_updater_worker_health', 
    'ArangoDB updater worker health status'
)


class ArangoWorker:
    """
    Kafka consumer worker for processing embedding events and updating knowledge graph.
    
    This worker consumes embedding events from Kafka, extracts entities and relationships,
    and updates the ArangoDB knowledge graph with the processed information.
    """
    
    def __init__(self) -> None:
        """Initialize the ArangoDB worker with required services."""
        self.settings = get_settings()
        self.db = ArangoService(self.settings)
        self.extractor = EntityExtractor()
        self.kg: Optional[KGUpdater] = None
        self.consumer: Optional[KafkaConsumer] = None
        self.producer: Optional[KafkaProducer] = None
        self.running = False
        self.status_tracker: Optional[Any] = None
        
        logger.info("ArangoWorker initialized")

    async def initialize(self) -> None:
        """
        Initialize worker components including database, knowledge graph updater, and Kafka consumer.
        
        Raises:
            Exception: If initialization of any component fails.
        """
        try:
            if setup_otel is not None:
                setup_otel(self.settings.service_name)
            
            await self.db.initialize()
            self.kg = KGUpdater(self.db)
            
            # Initialize status tracking
            self.status_tracker = await get_status_tracker("arangodb-updater")
            
            # Retry connecting to Kafka until available
            attempts = 0
            while True:
                try:
                    self.consumer = KafkaConsumer(
                        self.settings.kafka_embedding_topic,
                        bootstrap_servers=self.settings.kafka_bootstrap_servers.split(','),
                        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                        group_id=self.settings.kafka_consumer_group,
                        enable_auto_commit=False,
                        auto_offset_reset='earliest',
                        api_version=(0, 10, 2)
                    )
                    self.producer = KafkaProducer(
                        bootstrap_servers=self.settings.kafka_bootstrap_servers.split(','),
                        value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
                    )
                    break
                except KafkaError:
                    attempts += 1
                    logger.warning("Kafka not available yet, retrying... (%d)", attempts)
                    await asyncio.sleep(2)
            
            WORKER_HEALTH.set(1)
            logger.info("ArangoDB updater initialized successfully")
            
        except Exception as e:
            WORKER_HEALTH.set(0)
            logger.error(f"Failed to initialize ArangoDB worker: {e}")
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

    async def start(self) -> None:
        """
        Start the main worker loop to process Kafka messages.
        
        Continuously polls for Kafka messages and processes embedding events.
        """
        self.running = True
        logger.info("Starting ArangoDB worker message processing loop")
        
        while self.running:
            try:
                message_batch = self.consumer.poll(timeout_ms=1000)
                if message_batch:
                    for topic_partition, messages in message_batch.items():
                        for msg in messages:
                            try:
                                with self._consume_span(topic_partition.topic):
                                    await self.process_embedding_event(msg.value)
                                self.consumer.commit()
                            except Exception as e:
                                logger.error(
                                    "Failed to process embedding event at offset %s: %s",
                                    msg.offset,
                                    e,
                                )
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
                                        logger.error("Failed to publish to DLQ: %s", dlq_err)
                await asyncio.sleep(0.05)
                
            except Exception as e:
                logger.error(f"Error in worker main loop: {e}")
                WORKER_HEALTH.set(0)
                await asyncio.sleep(1)

    async def process_embedding_event(self, data: Dict[str, Any]) -> None:
        """
        Process a single embedding event from Kafka.
        
        Args:
            data: The embedding event data containing chunks and metadata.
        """
        event_id = data.get('event_id')
        
        with PROCESSING_TIME.time():
            try:
                logger.info(f"Processing embedding event: {event_id}")
                
                # Mark graph update as started
                if self.status_tracker:
                    await self.status_tracker.mark_stage_started(
                        event_id,
                        ProcessingStage.GRAPH_UPDATE_STARTED,
                        "Starting comprehensive knowledge graph processing",
                        {"event_data": {k: v for k, v in data.items() if k != 'embedded_chunks'}}
                    )
                
                # Use enhanced knowledge graph processing
                result = await self.kg.process_document_knowledge_graph(data)
                
                if result.get("success"):
                    # Mark graph update as completed
                    if self.status_tracker:
                        await self.status_tracker.mark_stage_completed(
                            event_id,
                            ProcessingStage.GRAPH_UPDATE_COMPLETED,
                            "Knowledge graph update completed successfully",
                            {
                                "document_id": result.get("document_id"),
                                "chunks_processed": result.get("chunks_processed"),
                                "semantic_relationships": result.get("semantic_relationships"),
                                "entity_relationships": result.get("entity_relationships"),
                                "legacy_triples": result.get("legacy_triples")
                            }
                        )
                    
                    GRAPH_UPSERTS.inc(result.get("legacy_triples", 0))
                    logger.info(f"Knowledge graph processing completed for event {event_id}: {result}")
                else:
                    # Mark as failed
                    if self.status_tracker:
                        await self.status_tracker.mark_stage_failed(
                            event_id,
                            ProcessingStage.GRAPH_UPDATE_STARTED,
                            result.get("error", "Unknown error"),
                            f"Knowledge graph processing failed: {result.get('error')}"
                        )
                    
                    logger.error(f"Knowledge graph processing failed for event {event_id}: {result.get('error')}")
                
                # Legacy fallback processing for backward compatibility
                if not result.get("success") or result.get("legacy_triples", 0) == 0:
                    logger.info("Running legacy fallback processing")
                    self._legacy_processing_fallback(data)
                
                PROCESSED_EVENTS.inc()
                
            except Exception as e:
                # Mark graph update as failed
                if self.status_tracker:
                    await self.status_tracker.mark_stage_failed(
                        event_id,
                        ProcessingStage.GRAPH_UPDATE_STARTED,
                        str(e),
                        f"Knowledge graph processing exception: {str(e)}"
                    )
                logger.error(f"Failed to process embedding event {event_id}: {e}")

    def _legacy_processing_fallback(self, data: Dict[str, Any]) -> None:
        """
        Legacy processing fallback for backward compatibility.
        
        Args:
            data: The embedding event data to process using legacy methods.
        """
        try:
            event_id = data.get('event_id')
            chunks = data.get('embedded_chunks', [])
            original_metadata = data.get('original_metadata', {})
            topic = (original_metadata or {}).get('topic', 'Device')
            device = (original_metadata or {}).get('device', 'Generic')
            version = (original_metadata or {}).get('version', 'v1')
            
            logger.info(f"Legacy processing for {len(chunks)} chunks in event {event_id}")
            
            total_upserts = 0
            processed_chunks = 0
            
            for chunk in chunks:
                # Upsert the chunk as a node for graph-based context
                try:
                    self.db.upsert_chunk_node_dynamic(chunk, topic, device, version)
                except Exception as e:
                    logger.warning("Failed to upsert chunk node: %s", str(e))
                    
                entities = self.extractor.extract(chunk)
                triples = self.extractor.triples(chunk, entities)
                provenance = {
                    "event_id": data.get('event_id'),
                    "tenant_id": data.get('tenant_id'),
                    "pdf_name": chunk.get('metadata', {}).get('pdf_name'),
                    "page_number": chunk.get('page_number')
                }
                upserts = self.kg.upsert_from_triples(triples, provenance, topic, device, version)
                if upserts:
                    total_upserts += upserts
                processed_chunks += 1
            
            GRAPH_UPSERTS.inc(total_upserts)
            logger.info(f"Legacy processing completed: {processed_chunks} chunks, {total_upserts} upserts")
            
            # Ensure the dynamic named graph exists for UI
            try:
                self.db.ensure_dynamic_graph(topic, device, version)
            except Exception as e:
                logger.warning(f"Failed to ensure dynamic graph: {e}")
            
        except Exception as e:
            logger.error(f"Legacy processing fallback failed: {e}")

    def shutdown(self) -> None:
        """
        Gracefully shutdown the worker by closing Kafka consumer and database connections.
        """
        self.running = False
        if self.consumer:
            self.consumer.close()
        if self.producer:
            self.producer.close()
        WORKER_HEALTH.set(0)
        logger.info("ArangoDB worker shut down successfully")


async def main() -> None:
    """
    Main entry point for running the ArangoDB worker.
    
    Initializes and starts the worker, handling graceful shutdown on KeyboardInterrupt.
    """
    worker = ArangoWorker()
    try:
        await worker.initialize()
        await worker.start()
    except KeyboardInterrupt:
        logger.info("Received shutdown signal")
    except Exception as e:
        logger.error(f"Worker failed with error: {e}")
    finally:
        worker.shutdown()


if __name__ == "__main__":
    asyncio.run(main())

