"""
Hierarchical GraphRAG community detection job.

Runs as a scheduled/triggered job alongside the knowledge-compiler worker:

    python -m app.community_job

Set COMMUNITY_RUN_ONCE=true for a one-shot (cron/manual) execution, otherwise the
job loops every COMMUNITY_DETECTION_INTERVAL_SECONDS. Each cycle detects
communities per tenant, persists them to ArangoDB and publishes CommunityUpdated
events on the Knowledge Event Bus.
"""

from __future__ import annotations

import asyncio
import json
import logging
import signal
from typing import List, Optional

from kafka import KafkaProducer
from kafka.errors import KafkaError
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from .config import get_settings
from .services.community_detection import CommunityDetector, build_community_events
from .services.db import CompilerArangoService

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("community-detector")

CYCLES = Counter("community_detection_cycles_total", "Community detection cycles")
COMMUNITIES = Counter("community_detection_communities_total", "Communities persisted")
ERRORS = Counter("community_detection_errors_total", "Community detection errors")
DURATION = Histogram("community_detection_duration_seconds", "Detection duration per tenant")
HEALTH = Gauge("community_detection_health", "Job health")


class CommunityDetectionJob:
    """Scheduled hierarchical community detection over the tenant knowledge graph."""

    def __init__(self) -> None:
        self.settings = get_settings()
        self.db = CompilerArangoService(self.settings)
        self.detector: Optional[CommunityDetector] = None
        self.producer: Optional[KafkaProducer] = None
        self.running = False

    async def initialize(self) -> None:
        await self.db.initialize()
        self.detector = CommunityDetector(
            self.db.db,
            max_levels=self.settings.community_max_levels,
            min_community_size=self.settings.community_min_size,
            max_summaries_per_level=self.settings.community_max_summaries,
            pregel_algorithm=self.settings.community_algorithm,
            pregel_timeout_seconds=self.settings.community_pregel_timeout_seconds,
            prefer_pregel=self.settings.community_prefer_pregel,
            summary_model=self.settings.graph_llm_model,
        )

        attempts = 0
        while True:
            try:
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
            "Community detection job ready (levels=%d, algorithm=%s, prefer_pregel=%s)",
            self.settings.community_max_levels,
            self.settings.community_algorithm,
            self.settings.community_prefer_pregel,
        )

    def _tenants(self) -> List[str]:
        configured = [t.strip() for t in self.settings.community_tenants.split(",") if t.strip()]
        if configured:
            return configured
        return self.detector.list_tenants()

    async def run_cycle(self) -> List[dict]:
        """Detect communities for every tenant once; returns per-tenant results."""
        results: List[dict] = []
        for tenant_id in self._tenants():
            try:
                with DURATION.time():
                    result = await self.detector.run(tenant_id)
                COMMUNITIES.inc(result.get("communities_created", 0))
                self._publish(result)
                results.append(result)
                logger.info(
                    "Tenant %s: %d communities across %d levels via %s",
                    tenant_id,
                    result.get("communities_created", 0),
                    len(result.get("levels", [])),
                    result.get("algorithm"),
                )
            except Exception as exc:
                ERRORS.inc()
                logger.exception("Community detection failed for tenant %s: %s", tenant_id, exc)
        CYCLES.inc()
        return results

    def _publish(self, result: dict) -> None:
        if not self.producer:
            return
        events = build_community_events(result, source_service=self.settings.service_name)
        for event in events:
            self.producer.send(
                self.settings.kafka_community_topic,
                event,
                key=str(result.get("tenant_id", "default")).encode("utf-8"),
            )
        if events:
            self.producer.flush()

    async def start(self) -> None:
        self.running = True
        while self.running:
            await self.run_cycle()
            if self.settings.community_run_once:
                self.running = False
                break
            await asyncio.sleep(self.settings.community_detection_interval_seconds)

    async def shutdown(self) -> None:
        self.running = False
        HEALTH.set(0)
        if self.producer:
            self.producer.close()
        await self.db.close()
        logger.info("Community detection job shut down")


async def main() -> None:
    settings = get_settings()
    if not settings.community_detection_enabled:
        logger.info("COMMUNITY_DETECTION_ENABLED=false; exiting without work")
        return

    start_http_server(settings.community_metrics_port)
    job = CommunityDetectionJob()
    await job.initialize()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, lambda: asyncio.create_task(job.shutdown()))

    try:
        await job.start()
    finally:
        await job.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
