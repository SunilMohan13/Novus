"""
Unified ArangoDB graph schema for Phase 3.

Fixed collections: entities, relations, document_metadata.
Replaces dynamic nodes_{topic}_{device}_{version} pattern when enabled.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime, timezone
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)

ENTITIES_COLLECTION = "entities"
RELATIONS_COLLECTION = "relations"
DOCUMENT_METADATA_COLLECTION = "document_metadata"
UNIFIED_GRAPH_NAME = "novus_unified_graph"


def _normalize_key(value: str) -> str:
    normalized = re.sub(r"[^a-zA-Z0-9_\-]", "_", value.strip().lower())
    return normalized[:120] or "unknown"


class UnifiedGraphSchema:
    """Manage unified graph collections and upsert operations."""

    def __init__(self, db: Any, settings: Any = None) -> None:
        self.db = db
        self.settings = settings

    @property
    def enabled(self) -> bool:
        if self.settings is None:
            return True
        return getattr(self.settings, "use_unified_graph_schema", True)

    def ensure_unified_schema(self) -> None:
        """Create entities, relations (edge), document_metadata collections and graph."""
        if self.db is None:
            raise RuntimeError("ArangoDB database not initialized")

        if not self.db.has_collection(ENTITIES_COLLECTION):
            self.db.create_collection(ENTITIES_COLLECTION)
            logger.info("Created collection: %s", ENTITIES_COLLECTION)

        if not self.db.has_collection(RELATIONS_COLLECTION):
            self.db.create_collection(RELATIONS_COLLECTION, edge=True)
            logger.info("Created collection: %s", RELATIONS_COLLECTION)

        if not self.db.has_collection(DOCUMENT_METADATA_COLLECTION):
            self.db.create_collection(DOCUMENT_METADATA_COLLECTION)
            logger.info("Created collection: %s", DOCUMENT_METADATA_COLLECTION)

        self._ensure_indexes()
        self._ensure_graph()

    def _ensure_indexes(self) -> None:
        index_specs = [
            (ENTITIES_COLLECTION, ["tenant_id", "entity_type"]),
            (ENTITIES_COLLECTION, ["document_id"]),
            (RELATIONS_COLLECTION, ["relation_type"]),
            (DOCUMENT_METADATA_COLLECTION, ["tenant_id", "event_id"]),
        ]
        for collection_name, fields in index_specs:
            try:
                col = self.db.collection(collection_name)
                col.add_hash_index(fields=fields, unique=False)
            except Exception:
                pass

    def _ensure_graph(self) -> None:
        if not self.db.has_graph(UNIFIED_GRAPH_NAME):
            graph = self.db.create_graph(UNIFIED_GRAPH_NAME)
            graph.create_edge_definition(
                edge_collection=RELATIONS_COLLECTION,
                from_vertex_collections=[ENTITIES_COLLECTION],
                to_vertex_collections=[ENTITIES_COLLECTION],
            )
            logger.info("Created unified graph: %s", UNIFIED_GRAPH_NAME)
        else:
            graph = self.db.graph(UNIFIED_GRAPH_NAME)
            try:
                graph.create_edge_definition(
                    edge_collection=RELATIONS_COLLECTION,
                    from_vertex_collections=[ENTITIES_COLLECTION],
                    to_vertex_collections=[ENTITIES_COLLECTION],
                )
            except Exception:
                pass

    def upsert_document_metadata(
        self,
        *,
        event_id: str,
        tenant_id: str,
        document_info: Dict[str, Any],
        processing_metadata: Dict[str, Any],
    ) -> str:
        self.ensure_unified_schema()
        col = self.db.collection(DOCUMENT_METADATA_COLLECTION)
        record = {
            "_key": event_id,
            "event_id": event_id,
            "tenant_id": tenant_id,
            "processing_timestamp": datetime.now(timezone.utc).isoformat(),
            "processing_status": processing_metadata.get("processing_status", "compiled"),
            **document_info,
            **processing_metadata,
        }
        col.insert(record, overwrite=True)
        return event_id

    def upsert_entity(
        self,
        *,
        tenant_id: str,
        name: str,
        entity_type: str,
        source_chunk_id: Optional[str] = None,
        document_id: Optional[str] = None,
        confidence: float = 0.7,
        properties: Optional[Dict[str, Any]] = None,
    ) -> str:
        self.ensure_unified_schema()
        if not name:
            return ""

        key = f"{_normalize_key(tenant_id)}_{_normalize_key(entity_type)}_{_normalize_key(name)}"
        col = self.db.collection(ENTITIES_COLLECTION)
        doc = {
            "_key": key[:254],
            "name": name,
            "entity_type": entity_type,
            "tenant_id": tenant_id,
            "source_chunk_id": source_chunk_id,
            "document_id": document_id,
            "confidence": confidence,
            "updated_at": datetime.now(timezone.utc).isoformat(),
            **(properties or {}),
        }
        col.insert(doc, overwrite=True)
        return doc["_key"]

    def upsert_relation(
        self,
        *,
        from_key: str,
        to_key: str,
        relation_type: str,
        confidence: float = 0.7,
        source_chunk_id: Optional[str] = None,
        document_id: Optional[str] = None,
        properties: Optional[Dict[str, Any]] = None,
    ) -> str:
        self.ensure_unified_schema()
        edge_key = f"{_normalize_key(relation_type)}_{from_key}_{to_key}"[:254]
        col = self.db.collection(RELATIONS_COLLECTION)
        edge_doc = {
            "_key": edge_key,
            "_from": f"{ENTITIES_COLLECTION}/{from_key}",
            "_to": f"{ENTITIES_COLLECTION}/{to_key}",
            "relation_type": relation_type,
            "confidence": confidence,
            "source_chunk_id": source_chunk_id,
            "document_id": document_id,
            "updated_at": datetime.now(timezone.utc).isoformat(),
            **(properties or {}),
        }
        col.insert(edge_doc, overwrite=True)
        return edge_key
