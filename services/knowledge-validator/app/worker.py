"""
Knowledge Validator Kafka worker.

Consumes knowledge_events, validates consistency against ArangoDB,
and publishes validation_events.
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
from .services.db import ValidatorArangoService
from .services.validator import KnowledgeValidator

try:
    from novus_shared import publish_to_dlq
    from novus_shared.knowledge_events import (
        KnowledgeEventType,
        KnowledgeValidated,
        KnowledgeValidatedPayload,
        is_knowledge_event,
        parse_knowledge_event,
        publish_knowledge_event,
    )
except ImportError:
    import os
    import sys

    sys.path.append(os.path.join(os.path.dirname(__file__), "../../shared"))
    from kafka_dlq import publish_to_dlq  # type: ignore
    from knowledge_events import (  # type: ignore
        KnowledgeEventType,
        KnowledgeValidated,
        KnowledgeValidatedPayload,
        is_knowledge_event,
        parse_knowledge_event,
        publish_knowledge_event,
    )

try:
    from novus_shared import setup_otel, get_tracer
except ImportError:
    setup_otel = None  # type: ignore
    get_tracer = None  # type: ignore

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("knowledge-validator")

VALIDATED = Counter("knowledge_validator_events_total", "Events validated")
FAILED = Counter("knowledge_validator_failures_total", "Validation failures")
DURATION = Histogram("knowledge_validator_duration_seconds", "Validation duration")
HEALTH = Gauge("knowledge_validator_health", "Worker health")


class KnowledgeValidatorWorker:
    def __init__(self) -> None:
        self.settings = get_settings()
        self.db = ValidatorArangoService(self.settings)
        self.validator: Optional[KnowledgeValidator] = None
        self.consumer: Optional[KafkaConsumer] = None
        self.producer: Optional[KafkaProducer] = None
        self.running = False

    async def initialize(self) -> None:
        if setup_otel is not None:
            setup_otel(self.settings.service_name)

        await self.db.initialize()
        self.validator = KnowledgeValidator(
            self.db.db,
            min_entities=self.settings.min_entities_threshold,
            min_confidence=self.settings.min_confidence,
        )

        attempts = 0
        while True:
            try:
                self.consumer = KafkaConsumer(
                    self.settings.kafka_knowledge_topic,
                    self.settings.kafka_staleness_topic,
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
                await asyncio.sleep(2)

        HEALTH.set(1)
        logger.info(
            "Knowledge validator ready (topics=%s, %s)",
            self.settings.kafka_knowledge_topic,
            self.settings.kafka_staleness_topic,
        )

    async def _validate_raw(self, raw: dict) -> Optional[dict]:
        """Validate a bus event or a legacy flat compilation summary."""
        if not is_knowledge_event(raw):
            return await self.validator.validate_event(raw)

        event = parse_knowledge_event(raw)
        if event.event_type == KnowledgeEventType.KNOWLEDGE_STALE:
            return await self.validator.revalidate_stale(
                event.payload.model_dump(mode="json"), event.tenant_id
            )
        if event.event_type == KnowledgeEventType.KNOWLEDGE_EXTRACTED:
            return await self.validator.validate_event(
                {
                    "event_id": event.payload.document_id,
                    "tenant_id": event.tenant_id,
                    "entities_extracted": event.payload.entities_extracted,
                    "source_service": event.source_service,
                }
            )
        return None

    def _build_validated_event(self, result: dict) -> KnowledgeValidated:
        return KnowledgeValidated(
            tenant_id=result.get("tenant_id") or "default",
            source_service=self.settings.service_name,
            correlation_id=str(result.get("event_id")),
            payload=KnowledgeValidatedPayload(
                document_id=str(result.get("event_id")),
                validation_status=str(result.get("validation_status", "unknown")),
                issues=list(result.get("issues") or []),
                warnings=list(result.get("warnings") or []),
                entities_in_db=int(result.get("entities_in_db", 0)),
                entities_reported=int(result.get("entities_reported", 0)),
                trigger=result.get("trigger", "knowledge_extracted"),
            ),
        )

    async def process_event(self, event: dict) -> None:
        start = time.time()
        result = await self._validate_raw(event)
        if result is None:
            return
        result["validator_service"] = self.settings.service_name

        publish_knowledge_event(
            self.producer,
            self.settings.kafka_validation_topic,
            self._build_validated_event(result),
        )

        VALIDATED.inc()
        if result["validation_status"] == "failed":
            FAILED.inc()
        DURATION.observe(time.time() - start)

        logger.info(
            "Validated %s: status=%s issues=%d warnings=%d",
            result["event_id"],
            result["validation_status"],
            len(result["issues"]),
            len(result["warnings"]),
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
        while self.running:
            batch = self.consumer.poll(timeout_ms=1000)
            if not batch:
                continue
            for _tp, messages in batch.items():
                for msg in messages:
                    try:
                        with self._consume_span(self.settings.kafka_knowledge_topic):
                            await self.process_event(msg.value)
                        self.consumer.commit()
                    except Exception as exc:
                        FAILED.inc()
                        logger.exception("Validation failed: %s", exc)
                        if self.producer:
                            publish_to_dlq(
                                self.producer,
                                source_topic=self.settings.kafka_knowledge_topic,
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


async def main() -> None:
    worker = KnowledgeValidatorWorker()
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
