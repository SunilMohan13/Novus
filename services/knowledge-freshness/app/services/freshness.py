"""
Knowledge Freshness Engine.

Tracks last_verified_at, source document version and a computed freshness score
for every entity, relation and document in the ArangoDB knowledge graph, and
emits KnowledgeStale events when knowledge exceeds its configured TTL so the
knowledge-validator can re-verify it.

All AQL is tenant scoped and uses bind variables only.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

try:
    from novus_shared.knowledge_events import (
        KnowledgeStale,
        KnowledgeStalePayload,
        KnowledgeTargetType,
    )
except ImportError:  # pragma: no cover - local dev import path
    from knowledge_events import (  # type: ignore
        KnowledgeStale,
        KnowledgeStalePayload,
        KnowledgeTargetType,
    )

logger = logging.getLogger(__name__)

ENTITIES_COLLECTION = "entities"
RELATIONS_COLLECTION = "relations"
DOCUMENT_METADATA_COLLECTION = "document_metadata"

TARGET_TYPES: Dict[str, KnowledgeTargetType] = {
    ENTITIES_COLLECTION: KnowledgeTargetType.ENTITY,
    RELATIONS_COLLECTION: KnowledgeTargetType.RELATION,
    DOCUMENT_METADATA_COLLECTION: KnowledgeTargetType.DOCUMENT,
}

DEPRECATED_STATUSES = {"deprecated", "retired", "obsolete"}
DRAFT_STATUSES = {"draft", "pending"}

# Scan queries are module constants; document data is never concatenated into AQL.
SCAN_QUERIES: Dict[str, str] = {
    ENTITIES_COLLECTION: """
        FOR d IN entities
            FILTER d.tenant_id == @tenant_id
            LIMIT @limit
            RETURN {
                key: d._key,
                last_verified_at: d.last_verified_at,
                fallback_timestamp: d.updated_at,
                source_version: d.source_version != null ? d.source_version : d.version,
                approval_status: d.approval_status,
                superseded: d.superseded,
                document_id: d.document_id
            }
    """,
    RELATIONS_COLLECTION: """
        FOR d IN relations
            LET source = DOCUMENT(d._from)
            FILTER source != null AND source.tenant_id == @tenant_id
            LIMIT @limit
            RETURN {
                key: d._key,
                last_verified_at: d.last_verified_at,
                fallback_timestamp: d.updated_at,
                source_version: d.source_version,
                approval_status: d.approval_status,
                superseded: d.superseded,
                document_id: d.document_id
            }
    """,
    DOCUMENT_METADATA_COLLECTION: """
        FOR d IN document_metadata
            FILTER d.tenant_id == @tenant_id
            LIMIT @limit
            RETURN {
                key: d._key,
                last_verified_at: d.last_verified_at,
                fallback_timestamp: d.processing_timestamp,
                source_version: d.source_version != null ? d.source_version : d.version,
                approval_status: d.approval_status,
                superseded: d.superseded,
                document_id: d.event_id
            }
    """,
}

UPDATE_QUERIES: Dict[str, str] = {
    ENTITIES_COLLECTION: """
        FOR u IN @updates
            UPDATE u.key WITH {
                tenant_id: @tenant_id,
                freshness_score: u.freshness_score,
                freshness_updated_at: @now,
                age_seconds: u.age_seconds,
                stale: u.stale
            } IN entities OPTIONS { ignoreErrors: true }
            RETURN NEW._key
    """,
    RELATIONS_COLLECTION: """
        FOR u IN @updates
            UPDATE u.key WITH {
                tenant_id: @tenant_id,
                freshness_score: u.freshness_score,
                freshness_updated_at: @now,
                age_seconds: u.age_seconds,
                stale: u.stale
            } IN relations OPTIONS { ignoreErrors: true }
            RETURN NEW._key
    """,
    DOCUMENT_METADATA_COLLECTION: """
        FOR u IN @updates
            UPDATE u.key WITH {
                tenant_id: @tenant_id,
                freshness_score: u.freshness_score,
                freshness_updated_at: @now,
                age_seconds: u.age_seconds,
                stale: u.stale
            } IN document_metadata OPTIONS { ignoreErrors: true }
            RETURN NEW._key
    """,
}

VERIFY_QUERIES: Dict[str, str] = {
    ENTITIES_COLLECTION: """
        FOR d IN entities
            FILTER d.tenant_id == @tenant_id AND d.document_id == @document_id
            UPDATE d WITH {
                last_verified_at: @verified_at,
                freshness_score: 1.0,
                age_seconds: 0,
                stale: false,
                source_version: @source_version != null ? @source_version : d.source_version
            } IN entities OPTIONS { ignoreErrors: true }
            RETURN NEW._key
    """,
    RELATIONS_COLLECTION: """
        FOR d IN relations
            LET source = DOCUMENT(d._from)
            FILTER source != null AND source.tenant_id == @tenant_id
            FILTER d.document_id == @document_id
            UPDATE d WITH {
                tenant_id: @tenant_id,
                last_verified_at: @verified_at,
                freshness_score: 1.0,
                age_seconds: 0,
                stale: false,
                source_version: @source_version != null ? @source_version : d.source_version
            } IN relations OPTIONS { ignoreErrors: true }
            RETURN NEW._key
    """,
    DOCUMENT_METADATA_COLLECTION: """
        FOR d IN document_metadata
            FILTER d.tenant_id == @tenant_id AND d.event_id == @document_id
            UPDATE d WITH {
                last_verified_at: @verified_at,
                freshness_score: 1.0,
                age_seconds: 0,
                stale: false,
                source_version: @source_version != null ? @source_version : d.source_version
            } IN document_metadata OPTIONS { ignoreErrors: true }
            RETURN NEW._key
    """,
}

TENANTS_QUERY = """
    FOR d IN entities
        FILTER d.tenant_id != null
        COLLECT tenant = d.tenant_id
        RETURN tenant
"""


def _parse_timestamp(value: Any) -> Optional[datetime]:
    """Parse an ISO-8601 timestamp, tolerating a trailing Z and naive values."""
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def compute_freshness_score(
    age_seconds: float,
    *,
    half_life_seconds: float,
    approval_status: Optional[str] = None,
    superseded: bool = False,
) -> float:
    """Exponential-decay freshness score in [0, 1], penalized by lifecycle status."""
    if half_life_seconds <= 0:
        raise ValueError("half_life_seconds must be positive")

    age = max(0.0, float(age_seconds))
    score = 0.5 ** (age / float(half_life_seconds))

    status = (approval_status or "").strip().lower()
    if superseded:
        score *= 0.25
    if status in DEPRECATED_STATUSES:
        score *= 0.25
    elif status in DRAFT_STATUSES:
        score *= 0.75

    return round(max(0.0, min(1.0, score)), 6)


class FreshnessEngine:
    """Score knowledge staleness and emit re-verification signals."""

    def __init__(
        self,
        db: Any,
        *,
        ttl_seconds: int = 2592000,
        half_life_seconds: int = 1209600,
        min_score: float = 0.25,
        scan_limit: int = 5000,
        max_events_per_scan: int = 500,
        source_service: str = "knowledge-freshness",
    ) -> None:
        self.db = db
        self.ttl_seconds = ttl_seconds
        self.half_life_seconds = half_life_seconds
        self.min_score = min_score
        self.scan_limit = scan_limit
        self.max_events_per_scan = max_events_per_scan
        self.source_service = source_service

    # ------------------------------------------------------------------
    # Reads
    # ------------------------------------------------------------------
    def list_tenants(self) -> List[str]:
        try:
            return [str(tenant) for tenant in self.db.aql.execute(TENANTS_QUERY)]
        except Exception as exc:
            logger.warning("Tenant discovery failed: %s", exc)
            return []

    def scan_collection(self, tenant_id: str, collection: str) -> List[Dict[str, Any]]:
        query = SCAN_QUERIES.get(collection)
        if query is None:
            raise ValueError(f"Unsupported collection for freshness scan: {collection}")
        try:
            cursor = self.db.aql.execute(
                query, bind_vars={"tenant_id": tenant_id, "limit": self.scan_limit}
            )
            return [row for row in cursor if isinstance(row, dict)]
        except Exception as exc:
            logger.warning("Freshness scan of %s failed: %s", collection, exc)
            return []

    # ------------------------------------------------------------------
    # Scoring
    # ------------------------------------------------------------------
    def evaluate_record(
        self, record: Dict[str, Any], *, now: Optional[datetime] = None
    ) -> Dict[str, Any]:
        """Compute freshness for one record without touching the database."""
        now = now or datetime.now(timezone.utc)
        last_verified = _parse_timestamp(record.get("last_verified_at"))
        reference = last_verified or _parse_timestamp(record.get("fallback_timestamp"))

        if reference is None:
            age_seconds = float(self.ttl_seconds) + 1.0
            reason = "never_verified"
        else:
            age_seconds = max(0.0, (now - reference).total_seconds())
            reason = "ttl_exceeded"

        score = compute_freshness_score(
            age_seconds,
            half_life_seconds=self.half_life_seconds,
            approval_status=record.get("approval_status"),
            superseded=bool(record.get("superseded")),
        )

        stale = age_seconds > self.ttl_seconds or score < self.min_score
        if stale and reference is not None and age_seconds <= self.ttl_seconds:
            reason = "below_min_score"

        return {
            "key": record.get("key"),
            "freshness_score": score,
            "age_seconds": round(age_seconds, 3),
            "stale": stale,
            "reason": reason if stale else "fresh",
            "last_verified_at": last_verified,
            "source_version": record.get("source_version"),
            "document_id": record.get("document_id"),
        }

    # ------------------------------------------------------------------
    # Writes
    # ------------------------------------------------------------------
    def persist_scores(
        self, tenant_id: str, collection: str, evaluations: Sequence[Dict[str, Any]]
    ) -> int:
        query = UPDATE_QUERIES.get(collection)
        if query is None:
            raise ValueError(f"Unsupported collection for freshness update: {collection}")
        updates = [
            {
                "key": item["key"],
                "freshness_score": item["freshness_score"],
                "age_seconds": item["age_seconds"],
                "stale": item["stale"],
            }
            for item in evaluations
            if item.get("key")
        ]
        if not updates:
            return 0
        try:
            cursor = self.db.aql.execute(
                query,
                bind_vars={
                    "tenant_id": tenant_id,
                    "updates": updates,
                    "now": datetime.now(timezone.utc).isoformat(),
                },
            )
            return len(list(cursor))
        except Exception as exc:
            logger.warning("Freshness score persistence for %s failed: %s", collection, exc)
            return 0

    def mark_verified(
        self,
        tenant_id: str,
        document_id: str,
        *,
        source_version: Optional[str] = None,
        verified_at: Optional[datetime] = None,
    ) -> Dict[str, int]:
        """Stamp last_verified_at across knowledge derived from one document."""
        timestamp = (verified_at or datetime.now(timezone.utc)).isoformat()
        counts: Dict[str, int] = {}
        for collection, query in VERIFY_QUERIES.items():
            try:
                cursor = self.db.aql.execute(
                    query,
                    bind_vars={
                        "tenant_id": tenant_id,
                        "document_id": document_id,
                        "verified_at": timestamp,
                        "source_version": source_version,
                    },
                )
                counts[collection] = len(list(cursor))
            except Exception as exc:
                logger.warning("Verification stamp for %s failed: %s", collection, exc)
                counts[collection] = 0
        return counts

    # ------------------------------------------------------------------
    # Orchestration
    # ------------------------------------------------------------------
    def build_stale_event(
        self, tenant_id: str, collection: str, evaluation: Dict[str, Any]
    ) -> KnowledgeStale:
        return KnowledgeStale(
            tenant_id=tenant_id,
            source_service=self.source_service,
            payload=KnowledgeStalePayload(
                target_type=TARGET_TYPES[collection],
                target_key=str(evaluation.get("key")),
                freshness_score=float(evaluation.get("freshness_score", 0.0)),
                age_seconds=float(evaluation.get("age_seconds", 0.0)),
                ttl_seconds=float(self.ttl_seconds),
                last_verified_at=evaluation.get("last_verified_at"),
                source_version=evaluation.get("source_version"),
                document_id=evaluation.get("document_id"),
                reason=str(evaluation.get("reason", "ttl_exceeded")),
            ),
        )

    def scan_tenant(
        self, tenant_id: str, *, now: Optional[datetime] = None
    ) -> Tuple[Dict[str, Any], List[KnowledgeStale]]:
        """Score every tracked collection for a tenant and build staleness events."""
        now = now or datetime.now(timezone.utc)
        stats: Dict[str, Any] = {
            "tenant_id": tenant_id,
            "scanned": 0,
            "updated": 0,
            "stale": 0,
            "scanned_at": now.isoformat(),
        }
        events: List[KnowledgeStale] = []

        for collection in SCAN_QUERIES:
            records = self.scan_collection(tenant_id, collection)
            evaluations = [self.evaluate_record(record, now=now) for record in records]
            stats["scanned"] += len(evaluations)
            stats["updated"] += self.persist_scores(tenant_id, collection, evaluations)

            for evaluation in evaluations:
                if not evaluation["stale"]:
                    continue
                stats["stale"] += 1
                if len(events) < self.max_events_per_scan:
                    events.append(self.build_stale_event(tenant_id, collection, evaluation))

        return stats, events


def next_scan_time(interval_seconds: int, *, now: Optional[datetime] = None) -> datetime:
    """Timestamp of the next scan; used for observability and tests."""
    return (now or datetime.now(timezone.utc)) + timedelta(seconds=interval_seconds)


__all__ = [
    "DOCUMENT_METADATA_COLLECTION",
    "ENTITIES_COLLECTION",
    "RELATIONS_COLLECTION",
    "TARGET_TYPES",
    "FreshnessEngine",
    "compute_freshness_score",
    "next_scan_time",
]
