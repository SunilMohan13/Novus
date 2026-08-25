"""
LLM-based knowledge extraction and persistence to ArangoDB unified schema.
"""

from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

EXTRACTION_SYSTEM_PROMPT = """You are a knowledge extraction engine for enterprise technical documentation.
Extract structured entities and relations from the provided text chunk.

Return ONLY valid JSON with this schema:
{
  "entities": [
    {"name": "string", "type": "Device|Protocol|ErrorCode|Version|Concept|Procedure|Config", "confidence": 0.0-1.0}
  ],
  "relations": [
    {"subject": "entity name", "predicate": "relation type", "object": "entity name", "confidence": 0.0-1.0}
  ]
}

Rules:
- Use canonical names (e.g., BGP not bgp).
- Only extract facts explicitly stated or strongly implied in the text.
- confidence must reflect certainty (0.6 minimum for inclusion).
- predicate examples: uses, configures, depends_on, resolves, mentioned_in, version_of.
"""


def _normalize_key(value: str) -> str:
    """Produce a safe ArangoDB document key fragment."""
    normalized = re.sub(r"[^a-zA-Z0-9_\-]", "_", value.strip().lower())
    return normalized[:120] or "unknown"


class KnowledgeCompiler:
    """Extract entities/relations via LLM and write to unified ArangoDB collections."""

    def __init__(
        self,
        db: Any,
        *,
        confidence_threshold: float = 0.6,
        max_chunks_per_event: int = 50,
    ) -> None:
        self.db = db
        self.confidence_threshold = confidence_threshold
        self.max_chunks_per_event = max_chunks_per_event
        self._llm = None

    def _get_llm(self) -> Any:
        if self._llm is None:
            from llm_service.exports import get_llm

            self._llm = get_llm()
        return self._llm

    async def extract_from_text(self, text: str) -> Dict[str, List[Dict[str, Any]]]:
        """Use LLM to extract entities and relations from chunk text."""
        if not text or not text.strip():
            return {"entities": [], "relations": []}

        try:
            from langchain_core.messages import HumanMessage, SystemMessage

            llm = self._get_llm()
            messages = [
                SystemMessage(content=EXTRACTION_SYSTEM_PROMPT),
                HumanMessage(content=text[:8000]),
            ]
            response = await llm.ainvoke(messages)
            content = getattr(response, "content", str(response))
            return self._parse_extraction_response(content)
        except Exception as exc:
            logger.warning("LLM extraction failed, using heuristic fallback: %s", exc)
            return self._heuristic_extract(text)

    def _parse_extraction_response(self, content: str) -> Dict[str, List[Dict[str, Any]]]:
        """Parse JSON from LLM response, tolerating markdown fences."""
        text = content.strip()
        fence_match = re.search(r"```(?:json)?\s*([\s\S]*?)```", text)
        if fence_match:
            text = fence_match.group(1).strip()
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            start = text.find("{")
            end = text.rfind("}")
            if start >= 0 and end > start:
                parsed = json.loads(text[start : end + 1])
            else:
                return {"entities": [], "relations": []}

        entities = parsed.get("entities") or []
        relations = parsed.get("relations") or []
        return {
            "entities": [
                e for e in entities
                if isinstance(e, dict) and e.get("confidence", 0) >= self.confidence_threshold
            ],
            "relations": [
                r for r in relations
                if isinstance(r, dict) and r.get("confidence", 0) >= self.confidence_threshold
            ],
        }

    def _heuristic_extract(self, text: str) -> Dict[str, List[Dict[str, Any]]]:
        """Regex fallback when LLM is unavailable."""
        entities: List[Dict[str, Any]] = []
        relations: List[Dict[str, Any]] = []

        for match in re.finditer(r"%[A-Z_]+-\d+-[A-Z_]+", text):
            entities.append(
                {"name": match.group(), "type": "ErrorCode", "confidence": 0.85}
            )

        lower = text.lower()
        for protocol in ("bgp", "ospf", "isis", "mpls", "vpn", "qos"):
            if protocol in lower:
                name = protocol.upper()
                entities.append({"name": name, "type": "Protocol", "confidence": 0.7})
                relations.append(
                    {
                        "subject": name,
                        "predicate": "mentioned_in",
                        "object": "chunk",
                        "confidence": 0.7,
                    }
                )

        return {"entities": entities, "relations": relations}

    async def compile_event(self, event: Dict[str, Any]) -> Dict[str, Any]:
        """
        Process a Kafka embedding/chunk event and persist extracted knowledge.

        Returns summary dict for downstream validation publishing.
        """
        event_id = event.get("event_id") or event.get("document_id") or "unknown"
        tenant_id = event.get("tenant_id", "default")
        chunks = event.get("chunks") or []
        if not chunks and event.get("chunk"):
            chunks = [event["chunk"]]

        total_entities = 0
        total_relations = 0
        entity_keys: List[str] = []

        self.db.ensure_unified_schema()

        document_info = {
            "title": event.get("filename") or event.get("pdf_name") or event_id,
            "topic": event.get("topic") or (event.get("metadata") or {}).get("topic"),
            "device": event.get("device") or (event.get("metadata") or {}).get("device"),
            "version": event.get("version") or (event.get("metadata") or {}).get("version"),
        }
        self.db.upsert_document_metadata(
            event_id=event_id,
            tenant_id=tenant_id,
            document_info=document_info,
            processing_metadata={
                "source": "knowledge-compiler",
                "total_chunks": len(chunks),
                "compiled_at": datetime.now(timezone.utc).isoformat(),
            },
        )

        for chunk in chunks[: self.max_chunks_per_event]:
            chunk_id = chunk.get("chunk_id") or chunk.get("id")
            text = chunk.get("text") or chunk.get("content") or ""
            extracted = await self.extract_from_text(text)

            name_to_key: Dict[str, str] = {}
            for entity in extracted.get("entities", []):
                key = self.db.upsert_entity(
                    tenant_id=tenant_id,
                    name=entity.get("name", ""),
                    entity_type=entity.get("type", "Concept"),
                    source_chunk_id=str(chunk_id) if chunk_id else None,
                    document_id=event_id,
                    confidence=float(entity.get("confidence", 0.7)),
                    properties={"text_excerpt": text[:500]},
                )
                if key:
                    name_to_key[entity.get("name", "").lower()] = key
                    entity_keys.append(key)
                    total_entities += 1

            for relation in extracted.get("relations", []):
                subj = (relation.get("subject") or "").lower()
                obj = (relation.get("object") or "").lower()
                from_key = name_to_key.get(subj)
                to_key = name_to_key.get(obj)
                if from_key and to_key:
                    self.db.upsert_relation(
                        from_key=from_key,
                        to_key=to_key,
                        relation_type=relation.get("predicate", "related_to"),
                        confidence=float(relation.get("confidence", 0.7)),
                        source_chunk_id=str(chunk_id) if chunk_id else None,
                        document_id=event_id,
                    )
                    total_relations += 1

        return {
            "event_id": event_id,
            "tenant_id": tenant_id,
            "entities_extracted": total_entities,
            "relations_extracted": total_relations,
            "entity_keys": entity_keys,
            "compiled_at": datetime.now(timezone.utc).isoformat(),
        }
