"""
Knowledge Event Bus schema (Phase 3).

Typed contracts for the knowledge lifecycle events exchanged over Kafka between
knowledge-compiler, knowledge-validator, knowledge-freshness and downstream
consumers. Every event carries ``tenant_id`` so consumers can enforce tenant
isolation without inspecting the payload.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

SCHEMA_VERSION = "1.0"


class KnowledgeEventType(StrEnum):
    """Lifecycle events broadcast on the Knowledge Event Bus."""

    KNOWLEDGE_EXTRACTED = "knowledge.extracted"
    KNOWLEDGE_VALIDATED = "knowledge.validated"
    KNOWLEDGE_STALE = "knowledge.stale"
    COMMUNITY_UPDATED = "community.updated"


class KnowledgeTargetType(StrEnum):
    """Graph object a freshness/staleness signal refers to."""

    ENTITY = "entity"
    RELATION = "relation"
    CHUNK = "chunk"
    DOCUMENT = "document"


def _new_event_id() -> str:
    return str(uuid.uuid4())


def _utcnow() -> datetime:
    return datetime.now(UTC)


class KnowledgeEventPayload(BaseModel):
    """Base payload; subclasses stay forward compatible with extra keys."""

    model_config = ConfigDict(extra="allow")


class KnowledgeExtractedPayload(KnowledgeEventPayload):
    document_id: str
    entities_extracted: int = 0
    relations_extracted: int = 0
    entity_keys: list[str] = Field(default_factory=list)
    chunk_ids: list[str] = Field(default_factory=list)


class KnowledgeValidatedPayload(KnowledgeEventPayload):
    document_id: str
    validation_status: str
    issues: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
    entities_in_db: int = 0
    entities_reported: int = 0
    quality_score: float | None = None


class KnowledgeStalePayload(KnowledgeEventPayload):
    target_type: KnowledgeTargetType
    target_key: str
    freshness_score: float
    age_seconds: float
    ttl_seconds: float
    last_verified_at: datetime | None = None
    source_version: str | None = None
    document_id: str | None = None
    reason: str = "ttl_exceeded"


class CommunityUpdatedPayload(KnowledgeEventPayload):
    community_id: str
    level: int
    size: int
    algorithm: str
    member_entity_ids: list[str] = Field(default_factory=list)
    summary: str | None = None
    summary_model: str | None = None


class KnowledgeEvent(BaseModel):
    """Envelope shared by every Knowledge Event Bus message."""

    event_type: KnowledgeEventType
    event_id: str = Field(default_factory=_new_event_id)
    tenant_id: str = Field(min_length=1)
    timestamp: datetime = Field(default_factory=_utcnow)
    schema_version: str = SCHEMA_VERSION
    source_service: str | None = None
    correlation_id: str | None = None
    payload: KnowledgeEventPayload

    def to_kafka(self) -> dict[str, Any]:
        """JSON-safe dict for Kafka producers using a json value_serializer."""
        return self.model_dump(mode="json")


class KnowledgeExtracted(KnowledgeEvent):
    event_type: Literal[KnowledgeEventType.KNOWLEDGE_EXTRACTED] = (
        KnowledgeEventType.KNOWLEDGE_EXTRACTED
    )
    payload: KnowledgeExtractedPayload


class KnowledgeValidated(KnowledgeEvent):
    event_type: Literal[KnowledgeEventType.KNOWLEDGE_VALIDATED] = (
        KnowledgeEventType.KNOWLEDGE_VALIDATED
    )
    payload: KnowledgeValidatedPayload


class KnowledgeStale(KnowledgeEvent):
    event_type: Literal[KnowledgeEventType.KNOWLEDGE_STALE] = (
        KnowledgeEventType.KNOWLEDGE_STALE
    )
    payload: KnowledgeStalePayload


class CommunityUpdated(KnowledgeEvent):
    event_type: Literal[KnowledgeEventType.COMMUNITY_UPDATED] = (
        KnowledgeEventType.COMMUNITY_UPDATED
    )
    payload: CommunityUpdatedPayload


EVENT_MODELS: dict[KnowledgeEventType, type[KnowledgeEvent]] = {
    KnowledgeEventType.KNOWLEDGE_EXTRACTED: KnowledgeExtracted,
    KnowledgeEventType.KNOWLEDGE_VALIDATED: KnowledgeValidated,
    KnowledgeEventType.KNOWLEDGE_STALE: KnowledgeStale,
    KnowledgeEventType.COMMUNITY_UPDATED: CommunityUpdated,
}


def parse_knowledge_event(raw: dict[str, Any]) -> KnowledgeEvent:
    """Deserialize a bus message into its concrete typed model.

    Raises ValueError for unknown or missing event types so consumers can route
    malformed messages to the DLQ instead of silently mis-handling them.
    """
    raw_type = raw.get("event_type")
    if not isinstance(raw_type, str):
        raise ValueError(f"Unknown knowledge event type: {raw_type!r}")
    try:
        event_type = KnowledgeEventType(raw_type)
    except ValueError as exc:
        raise ValueError(f"Unknown knowledge event type: {raw_type!r}") from exc
    return EVENT_MODELS[event_type].model_validate(raw)


def is_knowledge_event(raw: dict[str, Any]) -> bool:
    """True when a raw Kafka message uses the Knowledge Event Bus envelope."""
    if not isinstance(raw, dict):
        return False
    raw_type = raw.get("event_type")
    if not isinstance(raw_type, str):
        return False
    try:
        KnowledgeEventType(raw_type)
    except ValueError:
        return False
    return True


def publish_knowledge_event(
    producer: Any,
    topic: str,
    event: KnowledgeEvent,
    *,
    flush: bool = True,
) -> dict[str, Any]:
    """Send an event on the bus, partitioned by tenant for per-tenant ordering."""
    message = event.to_kafka()
    producer.send(topic, message, key=event.tenant_id.encode("utf-8"))
    if flush:
        producer.flush()
    return message
