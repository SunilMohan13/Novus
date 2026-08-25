"""Unit tests for the Knowledge Event Bus schema."""

from __future__ import annotations

import json
from unittest.mock import MagicMock

import pytest
from knowledge_events import (
    CommunityUpdated,
    CommunityUpdatedPayload,
    KnowledgeEventType,
    KnowledgeExtracted,
    KnowledgeExtractedPayload,
    KnowledgeStale,
    KnowledgeStalePayload,
    KnowledgeTargetType,
    KnowledgeValidated,
    KnowledgeValidatedPayload,
    is_knowledge_event,
    parse_knowledge_event,
    publish_knowledge_event,
)
from pydantic import ValidationError


def _extracted() -> KnowledgeExtracted:
    return KnowledgeExtracted(
        tenant_id="cisco_com",
        source_service="knowledge-compiler",
        payload=KnowledgeExtractedPayload(
            document_id="doc-1", entities_extracted=3, relations_extracted=2
        ),
    )


def test_event_defaults_include_id_timestamp_and_type() -> None:
    event = _extracted()

    assert event.event_type == KnowledgeEventType.KNOWLEDGE_EXTRACTED
    assert event.event_id
    assert event.timestamp.tzinfo is not None
    assert event.schema_version == "1.0"


def test_tenant_id_is_required_and_non_empty() -> None:
    with pytest.raises(ValidationError):
        KnowledgeExtracted(
            tenant_id="", payload=KnowledgeExtractedPayload(document_id="doc-1")
        )

    with pytest.raises(ValidationError):
        KnowledgeExtracted(payload=KnowledgeExtractedPayload(document_id="doc-1"))


def test_to_kafka_is_json_serializable() -> None:
    message = _extracted().to_kafka()

    encoded = json.loads(json.dumps(message))
    assert encoded["event_type"] == "knowledge.extracted"
    assert encoded["tenant_id"] == "cisco_com"
    assert encoded["payload"]["entities_extracted"] == 3


@pytest.mark.parametrize(
    "event",
    [
        _extracted(),
        KnowledgeValidated(
            tenant_id="cisco_com",
            payload=KnowledgeValidatedPayload(document_id="doc-1", validation_status="passed"),
        ),
        KnowledgeStale(
            tenant_id="cisco_com",
            payload=KnowledgeStalePayload(
                target_type=KnowledgeTargetType.ENTITY,
                target_key="cisco_com_protocol_bgp",
                freshness_score=0.1,
                age_seconds=100.0,
                ttl_seconds=50.0,
            ),
        ),
        CommunityUpdated(
            tenant_id="cisco_com",
            payload=CommunityUpdatedPayload(
                community_id="c0", level=1, size=4, algorithm="python-label-propagation"
            ),
        ),
    ],
)
def test_parse_knowledge_event_round_trip(event) -> None:
    parsed = parse_knowledge_event(event.to_kafka())

    assert type(parsed) is type(event)
    assert parsed.event_type == event.event_type
    assert parsed.tenant_id == event.tenant_id


def test_parse_rejects_unknown_event_type() -> None:
    with pytest.raises(ValueError):
        parse_knowledge_event({"event_type": "knowledge.exploded", "tenant_id": "t"})


def test_is_knowledge_event_distinguishes_legacy_payloads() -> None:
    assert is_knowledge_event(_extracted().to_kafka()) is True
    assert is_knowledge_event({"event_id": "evt-1", "entities_extracted": 2}) is False
    assert is_knowledge_event("not-a-dict") is False


def test_publish_knowledge_event_partitions_by_tenant() -> None:
    producer = MagicMock()
    event = _extracted()

    message = publish_knowledge_event(producer, "knowledge_events", event)

    topic, payload = producer.send.call_args.args
    assert topic == "knowledge_events"
    assert payload == message
    assert producer.send.call_args.kwargs["key"] == b"cisco_com"
    producer.flush.assert_called_once()


def test_publish_knowledge_event_can_defer_flush() -> None:
    producer = MagicMock()

    publish_knowledge_event(producer, "knowledge_events", _extracted(), flush=False)

    producer.flush.assert_not_called()
