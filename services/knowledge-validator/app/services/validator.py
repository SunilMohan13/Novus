"""
Knowledge consistency validation against ArangoDB unified schema.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)


class KnowledgeValidator:
    """Validate compiled knowledge for consistency and completeness."""

    def __init__(self, db: Any, *, min_entities: int = 0, min_confidence: float = 0.5) -> None:
        self.db = db
        self.min_entities = min_entities
        self.min_confidence = min_confidence

    async def revalidate_stale(self, stale_payload: Dict[str, Any], tenant_id: str) -> Dict[str, Any]:
        """Re-verify knowledge flagged by the Knowledge Freshness Engine."""
        document_id = stale_payload.get("document_id") or stale_payload.get("target_key")
        result = await self.validate_event(
            {
                "event_id": document_id,
                "tenant_id": tenant_id,
                "entities_extracted": 0,
            }
        )
        result["trigger"] = "staleness"
        result["stale_target_type"] = stale_payload.get("target_type")
        result["stale_target_key"] = stale_payload.get("target_key")
        result["freshness_score"] = stale_payload.get("freshness_score")
        return result

    async def validate_event(self, knowledge_event: Dict[str, Any]) -> Dict[str, Any]:
        """
        Validate a knowledge compilation summary against ArangoDB state.

        Returns a validation result suitable for publishing to validation_events.
        """
        event_id = knowledge_event.get("event_id", "unknown")
        tenant_id = knowledge_event.get("tenant_id", "default")
        issues: List[str] = []
        warnings: List[str] = []

        db_entities = self._count_entities_for_document(event_id, tenant_id)
        reported_entities = int(knowledge_event.get("entities_extracted", 0))

        if db_entities == 0 and reported_entities > 0:
            issues.append(
                f"Reported {reported_entities} entities but none found in ArangoDB"
            )
        elif db_entities < reported_entities:
            warnings.append(
                f"Entity count mismatch: reported={reported_entities}, db={db_entities}"
            )

        if reported_entities < self.min_entities:
            warnings.append(
                f"Entity count {reported_entities} below threshold {self.min_entities}"
            )

        low_confidence = self._find_low_confidence_entities(event_id, tenant_id)
        if low_confidence:
            warnings.append(
                f"{len(low_confidence)} entities below confidence {self.min_confidence}"
            )

        orphan_relations = self._count_orphan_relations(event_id)
        if orphan_relations:
            issues.append(f"{orphan_relations} relations reference missing entities")

        doc_exists = self._document_metadata_exists(event_id)
        if not doc_exists:
            issues.append(f"document_metadata missing for event {event_id}")

        status = "failed" if issues else ("warning" if warnings else "passed")

        return {
            "event_id": event_id,
            "tenant_id": tenant_id,
            "validation_status": status,
            "issues": issues,
            "warnings": warnings,
            "entities_in_db": db_entities,
            "entities_reported": reported_entities,
            "validated_at": datetime.now(timezone.utc).isoformat(),
            "source_service": knowledge_event.get("source_service", "knowledge-compiler"),
        }

    def _count_entities_for_document(self, document_id: str, tenant_id: str) -> int:
        aql = """
        FOR e IN entities
            FILTER e.document_id == @document_id AND e.tenant_id == @tenant_id
            COLLECT WITH COUNT INTO cnt
            RETURN cnt
        """
        try:
            cursor = self.db.aql.execute(
                aql, bind_vars={"document_id": document_id, "tenant_id": tenant_id}
            )
            results = list(cursor)
            return int(results[0]) if results else 0
        except Exception as exc:
            logger.warning("Entity count query failed: %s", exc)
            return 0

    def _find_low_confidence_entities(
        self, document_id: str, tenant_id: str
    ) -> List[str]:
        aql = """
        FOR e IN entities
            FILTER e.document_id == @document_id
                AND e.tenant_id == @tenant_id
                AND e.confidence < @min_confidence
            RETURN e._key
        """
        try:
            cursor = self.db.aql.execute(
                aql,
                bind_vars={
                    "document_id": document_id,
                    "tenant_id": tenant_id,
                    "min_confidence": self.min_confidence,
                },
            )
            return list(cursor)
        except Exception:
            return []

    def _count_orphan_relations(self, document_id: str) -> int:
        aql = """
        FOR r IN relations
            FILTER r.document_id == @document_id
            LET from_exists = DOCUMENT(r._from) != null
            LET to_exists = DOCUMENT(r._to) != null
            FILTER !from_exists OR !to_exists
            COLLECT WITH COUNT INTO cnt
            RETURN cnt
        """
        try:
            cursor = self.db.aql.execute(aql, bind_vars={"document_id": document_id})
            results = list(cursor)
            return int(results[0]) if results else 0
        except Exception:
            return 0

    def _document_metadata_exists(self, event_id: str) -> bool:
        try:
            col = self.db.collection("document_metadata")
            return col.has(event_id)
        except Exception:
            return False
