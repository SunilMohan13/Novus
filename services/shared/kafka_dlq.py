"""
Kafka dead-letter queue helpers for consumer error handling.
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import Any

logger = logging.getLogger(__name__)

DEFAULT_DLQ_SUFFIX = ".dlq"


def dlq_topic_name(source_topic: str, suffix: str = DEFAULT_DLQ_SUFFIX) -> str:
    return f"{source_topic}{suffix}"


def _serialize_message_field(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, str):
        return value
    return json.dumps(value, default=str)


def build_dlq_payload(
    *,
    source_topic: str,
    partition: int,
    offset: int,
    key: bytes | None,
    value: bytes | None,
    error: str,
    service_name: str,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a structured DLQ message envelope."""
    payload: dict[str, Any] = {
        "dlq_timestamp": datetime.now(UTC).isoformat(),
        "source_topic": source_topic,
        "partition": partition,
        "offset": offset,
        "key": key.decode("utf-8", errors="replace") if isinstance(key, bytes) else key,
        "value": _serialize_message_field(value),
        "error": error,
        "service": service_name,
    }
    if extra:
        payload["extra"] = extra
    return payload


def publish_to_dlq(
    producer: Any,
    *,
    source_topic: str,
    message: Any,
    error: Exception,
    service_name: str,
    suffix: str = DEFAULT_DLQ_SUFFIX,
) -> None:
    """Publish a failed Kafka message to the DLQ topic."""
    topic = dlq_topic_name(source_topic, suffix)
    meta = getattr(message, "metadata", None)
    partition = getattr(meta, "partition", -1) if meta else -1
    offset = getattr(meta, "offset", -1) if meta else -1
    payload = build_dlq_payload(
        source_topic=source_topic,
        partition=partition,
        offset=offset,
        key=getattr(message, "key", None),
        value=getattr(message, "value", None),
        error=str(error),
        service_name=service_name,
    )
    producer.send(topic, json.dumps(payload).encode("utf-8"))
    logger.error("Published message to DLQ topic %s: %s", topic, error)
