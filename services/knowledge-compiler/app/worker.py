"""
Knowledge Compiler Kafka worker.

Consumes embedding_events or chunk_events, extracts entities/relations via LLM,
persists to ArangoDB unified schema, and publishes knowledge_events.
"""

from __future__ import annotations

import asyncio
import json
import logging
import signal
import time
from contextlib import nullcontext
from typing import Any, Optional

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
from prometheus_client import Counter, Gauge, Histogram

from .config import get_settings
from .services.compiler import KnowledgeCompiler
from .services.db import CompilerArangoService

try:
    from novus_shared import ProcessingStage, get_status_tracker, publish_to_dlq
    from novus_shared.knowledge_events import (
        KnowledgeExtracted,
        KnowledgeExtractedPayload,
        publish_knowledge_event,
    )
except ImportError:
    import os
    import sys

    sys.path.append(os.path.join(os.path.dirname(__file__), "../../shared"))
    from kafka_dlq import publish_to_dlq  # type: ignore
    from knowledge_events import (  # type: ignore
        KnowledgeExtracted,
        KnowledgeExtractedPayload,
        publish_knowledge_event,
    )
    from status_tracker import ProcessingStage, get_status_tracker  # type: ignore

try:
    from novus_shared import setup_otel, get_tracer
except ImportError:
    setup_otel = None  # type: ignore
    get_tracer = None  # type: ignore

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("knowledge-compiler")

PROCESSED = Counter("knowledge_compiler_events_total", "Events compiled")
ERRORS = Counter("knowledge_compiler_errors_total", "Compilation errors")
DURATION = Histogram("knowledge_compiler_duration_seconds", "Compilation duration")
HEALTH = Gauge("knowledge_compiler_health", "Worker health")


class KnowledgeCompilerWorker:
    """Kafka worker for LLM knowledge extraction."""

    def __init__(self) -> None:
        self.settings = get_settings()
        self.db = CompilerArangoService(self.settings)
        self.compiler: Optional[KnowledgeCompiler] = None
        self.consumer: Optional[KafkaConsumer] = None
        self.producer: Optional[KafkaProducer] = None
        self.status_tracker: Optional[Any] = None
        self.running = False

    async def initialize(self) -> None:
        if setup_otel is not None:
            setup_otel(self.settings.service_name)

        await self.db.initialize()
        self.compiler = KnowledgeCompiler(
            self.db,
            confidence_threshold=self.settings.entity_confidence_threshold,
            max_chunks_per_event=self.settings.max_chunks_per_event,
        )
        self.status_tracker = await get_status_tracker("knowledge-compiler")

        attempts = 0
        while True:
            try:
                self.consumer = KafkaConsumer(
                    self.settings.kafka_input_topic,
                    bootstrap_servers=self.settings.kafka_bootstrap_servers.split(","),
                    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                    group_id=self.settings.kafka_consumer_group,
                    enable_auto_commit=False,
                    auto_offset_reset="earliest",
                )
                self.producer = KafkaProducer(
                    bootstrap_servers=self.settings.kafka_bootstrap_servers.split(","),
                    value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
                )
                break
            except KafkaError:
                attempts += 1
                logger.warning("Kafka unavailable, retry %d", attempts)
                await asyncio.sleep(2)

        HEALTH.set(1)
        logger.info(
            "Knowledge compiler ready (input=%s, output=%s)",
            self.settings.kafka_input_topic,
            self.settings.kafka_knowledge_topic,
        )

    def _build_extracted_event(self, summary: dict, source_event: dict) -> KnowledgeExtracted:
        """Wrap a compilation summary in the Knowledge Event Bus envelope."""
        chunks = source_event.get("chunks") or []
        chunk_ids = [
            str(chunk.get("chunk_id") or chunk.get("id"))
            for chunk in chunks
            if isinstance(chunk, dict) and (chunk.get("chunk_id") or chunk.get("id"))
        ]
        return KnowledgeExtracted(
            tenant_id=summary.get("tenant_id") or "default",
            source_service=self.settings.service_name,
            correlation_id=str(summary.get("event_id")),
            payload=KnowledgeExtractedPayload(
                document_id=str(summary.get("event_id")),
                entities_extracted=int(summary.get("entities_extracted", 0)),
                relations_extracted=int(summary.get("relations_extracted", 0)),
                entity_keys=list(summary.get("entity_keys") or []),
                chunk_ids=chunk_ids,
            ),
        )

    async def process_event(self, event: dict) -> None:
        event_id = event.get("event_id") or event.get("document_id") or "unknown"
        start = time.time()

        if self.status_tracker:
            await self.status_tracker.mark_stage_started(
                event_id, ProcessingStage.GRAPH_UPDATE_STARTED, "Knowledge compilation started"
            )

        summary = await self.compiler.compile_event(event)
        summary["source_service"] = self.settings.service_name

        publish_knowledge_event(
            self.producer,
            self.settings.kafka_knowledge_topic,
            self._build_extracted_event(summary, event),
        )

        PROCESSED.inc()
        DURATION.observe(time.time() - start)

        if self.status_tracker:
            await self.status_tracker.mark_stage_completed(
                event_id,
                ProcessingStage.GRAPH_UPDATE_COMPLETED,
                f"Compiled {summary.get('entities_extracted', 0)} entities",
                details=summary,
            )

        logger.info(
            "Compiled event %s: %d entities, %d relations",
            event_id,
            summary.get("entities_extracted", 0),
            summary.get("relations_extracted", 0),
        )

    def _consume_span(self, topic: str):
        """Return a span context for one consumed message; no-op without OTel."""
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
        self.running = True
        logger.info("Starting knowledge-compiler poll loop")

        while self.running:
            batch = self.consumer.poll(timeout_ms=1000)
            if not batch:
                continue
            for _tp, messages in batch.items():
                for msg in messages:
                    try:
                        with self._consume_span(self.settings.kafka_input_topic):
                            await self.process_event(msg.value)
                        self.consumer.commit()
                    except Exception as exc:
                        ERRORS.inc()
                        logger.exception("Failed to compile event: %s", exc)
                        if self.producer:
                            publish_to_dlq(
                                self.producer,
                                source_topic=self.settings.kafka_input_topic,
                                message=msg,
                                error=exc,
                                service_name=self.settings.service_name,
                            )
                            self.producer.flush()
                        self.consumer.commit()

    async def shutdown(self) -> None:
        self.running = False
        HEALTH.set(0)
        if self.consumer:
            self.consumer.close()
        if self.producer:
            self.producer.close()
        await self.db.close()
        logger.info("Knowledge compiler shut down")


async def main() -> None:
    worker = KnowledgeCompilerWorker()
    await worker.initialize()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, lambda: asyncio.create_task(worker.shutdown()))

    try:
        await worker.start()
    finally:
        await worker.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
