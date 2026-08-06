"""
Knowledge Freshness Kafka worker.

Two responsibilities:
  * consume validation_events and stamp last_verified_at on the knowledge derived
    from each validated document;
  * periodically score freshness for every tenant and publish KnowledgeStale
    events so knowledge-validator can re-verify expired knowledge.
"""

from __future__ import annotations

import asyncio
import json
import logging
import signal
import time
from contextlib import nullcontext
from typing import Any, Dict, List, Optional

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from .config import get_settings
from .services.db import FreshnessArangoService
from .services.freshness import FreshnessEngine

try:
    from novus_shared import publish_to_dlq
    from novus_shared.knowledge_events import (
        KnowledgeEventType,
        parse_knowledge_event,
        publish_knowledge_event,
    )
except ImportError:  # pragma: no cover - local dev import path
    import os
    import sys

    sys.path.append(os.path.join(os.path.dirname(__file__), "../../shared"))
    from kafka_dlq import publish_to_dlq  # type: ignore
    from knowledge_events import (  # type: ignore
        KnowledgeEventType,
        parse_knowledge_event,
        publish_knowledge_event,
    )

try:
    from novus_shared import get_tracer, setup_otel
except ImportError:  # pragma: no cover - local dev import path
    setup_otel = None  # type: ignore
    get_tracer = None  # type: ignore

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("knowledge-freshness")

SCANS = Counter("knowledge_freshness_scans_total", "Freshness scans completed")
STALE = Counter("knowledge_freshness_stale_total", "Stale knowledge items detected")
VERIFIED = Counter("knowledge_freshness_verified_total", "Documents stamped as verified")
ERRORS = Counter("knowledge_freshness_errors_total", "Freshness engine errors")
DURATION = Histogram("knowledge_freshness_scan_duration_seconds", "Scan duration per tenant")
SCORE = Gauge("knowledge_freshness_last_scan_stale_ratio", "Stale ratio of the last scan")
HEALTH = Gauge("knowledge_freshness_health", "Worker health")


class KnowledgeFreshnessWorker:
    """Kafka worker for the Knowledge Freshness Engine."""

    def __init__(self) -> None:
        self.settings = get_settings()
        self.db = FreshnessArangoService(self.settings)
        self.engine: Optional[FreshnessEngine] = None
        self.consumer: Optional[KafkaConsumer] = None
        self.producer: Optional[KafkaProducer] = None
        self.running = False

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

    async def initialize(self) -> None:
        if setup_otel is not None:
            setup_otel(self.settings.service_name)

        await self.db.initialize()
        self.engine = FreshnessEngine(
            self.db.db,
            ttl_seconds=self.settings.freshness_ttl_seconds,
            half_life_seconds=self.settings.freshness_half_life_seconds,
            min_score=self.settings.freshness_min_score,
            scan_limit=self.settings.freshness_scan_limit,
            max_events_per_scan=self.settings.freshness_max_events_per_scan,
            source_service=self.settings.service_name,
        )

        attempts = 0
        while True:
            try:
                self.consumer = KafkaConsumer(
                    self.settings.kafka_validation_topic,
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
            "Knowledge freshness ready (ttl=%ds, interval=%ds, stale topic=%s)",
            self.settings.freshness_ttl_seconds,
            self.settings.freshness_scan_interval_seconds,
            self.settings.kafka_staleness_topic,
        )

    # ------------------------------------------------------------------
    # Validation events -> verification stamps
    # ------------------------------------------------------------------
    def process_validation_event(self, raw: Dict[str, Any]) -> Dict[str, int]:
        """Stamp last_verified_at for knowledge that just passed validation."""
        tenant_id, document_id, status, source_version = self._extract_validation_fields(raw)
        if not tenant_id or not document_id:
            logger.debug("Skipping validation event without tenant/document id")
            return {}
        if status == "failed":
            return {}

        counts = self.engine.mark_verified(
            tenant_id, document_id, source_version=source_version
        )
        VERIFIED.inc()
        logger.info(
            "Stamped verification for tenant=%s document=%s (%s)",
            tenant_id,
            document_id,
            counts,
        )
        return counts

    @staticmethod
    def _extract_validation_fields(raw: Dict[str, Any]):
        """Support both the typed bus envelope and the legacy flat payload."""
        try:
            event = parse_knowledge_event(raw)
        except (ValueError, TypeError):
            return (
                raw.get("tenant_id"),
                raw.get("event_id") or raw.get("document_id"),
                raw.get("validation_status"),
                raw.get("source_version"),
            )

        if event.event_type != KnowledgeEventType.KNOWLEDGE_VALIDATED:
            return (None, None, None, None)

        payload = event.payload
        return (
            event.tenant_id,
            getattr(payload, "document_id", None),
            getattr(payload, "validation_status", None),
            getattr(payload, "source_version", None),
        )

    # ------------------------------------------------------------------
    # Scheduled freshness scan -> staleness events
    # ------------------------------------------------------------------
    def _tenants(self) -> List[str]:
        configured = [t.strip() for t in self.settings.freshness_tenants.split(",") if t.strip()]
        if configured:
            return configured
        return self.engine.list_tenants()

    def run_scan(self) -> List[Dict[str, Any]]:
        results: List[Dict[str, Any]] = []
        for tenant_id in self._tenants():
            try:
                started = time.time()
                stats, events = self.engine.scan_tenant(tenant_id)
                DURATION.observe(time.time() - started)

                for event in events:
                    publish_knowledge_event(
                        self.producer,
                        self.settings.kafka_staleness_topic,
                        event,
                        flush=False,
                    )
                if events and self.producer:
                    self.producer.flush()

                STALE.inc(stats["stale"])
                if stats["scanned"]:
                    SCORE.set(stats["stale"] / stats["scanned"])
                results.append(stats)
                logger.info(
                    "Freshness scan tenant=%s scanned=%d updated=%d stale=%d",
                    tenant_id,
                    stats["scanned"],
                    stats["updated"],
                    stats["stale"],
                )
            except Exception as exc:
                ERRORS.inc()
                logger.exception("Freshness scan failed for tenant %s: %s", tenant_id, exc)
        SCANS.inc()
        return results

    async def _scan_loop(self) -> None:
        while self.running:
            await asyncio.to_thread(self.run_scan)
            await asyncio.sleep(self.settings.freshness_scan_interval_seconds)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    async def start(self) -> None:
        self.running = True
        scan_task = asyncio.create_task(self._scan_loop())
        logger.info("Starting knowledge-freshness poll loop")

        try:
            while self.running:
                batch = await asyncio.to_thread(self.consumer.poll, 1000)
                if not batch:
                    continue
                for _tp, messages in batch.items():
                    for msg in messages:
                        try:
                            with self._consume_span(self.settings.kafka_validation_topic):
                                self.process_validation_event(msg.value)
                            self.consumer.commit()
                        except Exception as exc:
                            ERRORS.inc()
                            logger.exception("Failed to process validation event: %s", exc)
                            if self.producer:
                                publish_to_dlq(
                                    self.producer,
                                    source_topic=self.settings.kafka_validation_topic,
                                    message=msg,
                                    error=exc,
                                    service_name=self.settings.service_name,
                                )
                                self.producer.flush()
                            self.consumer.commit()
        finally:
            scan_task.cancel()

    async def shutdown(self) -> None:
        self.running = False
        HEALTH.set(0)
        if self.consumer:
            self.consumer.close()
        if self.producer:
            self.producer.close()
        await self.db.close()
        logger.info("Knowledge freshness shut down")


async def main() -> None:
    settings = get_settings()
    start_http_server(settings.metrics_port)

    worker = KnowledgeFreshnessWorker()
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
