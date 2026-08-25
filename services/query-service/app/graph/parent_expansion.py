"""
Small-to-big context expansion.

Retrieval works best on tight chunks: a 500-token chunk containing one symptom
matches a query about that symptom strongly, whereas the same symptom inside a
5000-token section is a small fraction of the embedding and competes poorly against
near-identical tickets. Answering, however, works best on whole sections, because
the fix usually sits a few paragraphs away from the symptom.

So we retrieve small and answer big: after reranking, each surviving chunk is
widened to its sibling chunks (those sharing a ``parent_chunk_id``, written by the
PDF pipeline for each document section).

This runs after reranking on purpose. Expanding first would hand the cross-encoder
whole sections to score, which is both slower and worse: it reintroduces exactly
the dilution that tight chunks avoid.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from typing import Any

logger = logging.getLogger(__name__)

DEFAULT_COLLECTION = "DocChunk"

# Cap on sibling chunks stitched into one parent. A pathologically long section
# would otherwise crowd every other result out of the synthesis prompt.
MAX_SIBLINGS_PER_PARENT = 12


def _sibling_sort_key(chunk: dict[str, Any]) -> tuple[int, int]:
    """
    Restore reading order within a section.

    ``source_chunk_index`` is the document-wide ordinal the PDF pipeline assigns, so
    it orders siblings correctly even when several share a page.
    """
    metadata = chunk.get("metadata") or {}
    page = chunk.get("page_number") or metadata.get("page_number") or 0
    index = metadata.get("source_chunk_index")
    if index is None:
        index = chunk.get("chunk_index") or 0
    try:
        return (int(page), int(index))
    except (TypeError, ValueError):
        return (0, 0)


def _parent_id_of(result: dict[str, Any]) -> str | None:
    """
    Read the parent id from wherever it survived.

    Vector hits nest all Weaviate properties under ``metadata``; graph-expanded and
    sparse hits carry a flatter shape.
    """
    direct = result.get("parent_chunk_id")
    if direct:
        return str(direct)
    metadata = result.get("metadata") or {}
    nested = metadata.get("parent_chunk_id")
    return str(nested) if nested else None


def _text_of(chunk: dict[str, Any]) -> str:
    """Prefer the clean body; the contextual prefix would repeat per sibling."""
    metadata = chunk.get("metadata") or {}
    for key in ("text_raw", "content", "text"):
        value = chunk.get(key) or metadata.get(key)
        if value:
            return str(value)
    return ""


def build_expanded_text(child: dict[str, Any], siblings: Sequence[dict[str, Any]]) -> str:
    """
    Stitch a section back together, marking the chunk that actually matched.

    The marker matters for attribution: without it the LLM cites the section rather
    than the passage, and a Day-2 engineer following the citation lands on a page of
    prose instead of the line that answered them.
    """
    child_id = child.get("chunk_id")
    ordered = sorted(siblings, key=_sibling_sort_key)[:MAX_SIBLINGS_PER_PARENT]

    pieces: list[str] = []
    seen: set[str] = set()
    matched_included = False
    for sibling in ordered:
        text = _text_of(sibling).strip()
        if not text or text in seen:
            continue
        seen.add(text)
        if sibling.get("chunk_id") == child_id:
            matched_included = True
            pieces.append(f">>> {text}")
        else:
            pieces.append(text)

    if not matched_included:
        # The sibling fetch missed the matched chunk (filtered out, or its id
        # differs between stores). Its text must still lead the context, since it
        # is the only part we know is relevant.
        child_text = _text_of(child).strip()
        if child_text:
            pieces.insert(0, f">>> {child_text}")

    return "\n\n".join(pieces)


class ParentExpander:
    """Expands reranked chunks to their parent sections."""

    def __init__(self, orchestrator: Any, settings: Any) -> None:
        self.orchestrator = orchestrator
        self.settings = settings

    @property
    def enabled(self) -> bool:
        return bool(getattr(self.settings, "enable_parent_expansion", True))

    @property
    def max_parents(self) -> int:
        """How many top results to expand; the rest are left as retrieved."""
        return int(getattr(self.settings, "parent_expansion_top_k", 5))

    async def expand(self, state: dict[str, Any]) -> dict[str, Any]:
        results = list(state.get("retrieval_results") or [])
        if not self.enabled or not results:
            return state

        tenant_id = state.get("tenant_id") or ""
        collection = self._collection_for(state)

        # Fetch each distinct parent once: several top results routinely come from
        # the same section, and fetching per result would multiply the round trips
        # while producing identical text.
        parent_ids: list[str] = []
        for result in results[: self.max_parents]:
            parent_id = _parent_id_of(result)
            if parent_id and parent_id not in parent_ids:
                parent_ids.append(parent_id)

        if not parent_ids:
            logger.debug("No parent_chunk_id on any top result; skipping expansion")
            return state

        siblings_by_parent = await self._fetch_siblings(collection, tenant_id, parent_ids)
        if not siblings_by_parent:
            return state

        expanded_count = 0
        for index, result in enumerate(results):
            if index >= self.max_parents:
                break
            parent_id = _parent_id_of(result)
            siblings = siblings_by_parent.get(parent_id or "")
            if not siblings or len(siblings) < 2:
                continue

            expanded_text = build_expanded_text(result, siblings)
            if not expanded_text:
                continue

            # The retrieval identity is preserved: chunk_id, score and page stay as
            # they were so citations still point at the matched passage. Only the
            # text handed to the LLM grows.
            result["text"] = expanded_text
            result["content"] = expanded_text
            result["parent_expanded"] = True
            result["parent_sibling_count"] = len(siblings)
            expanded_count += 1

        if not expanded_count:
            return state

        logger.info(
            "Parent expansion widened %s/%s results across %s sections",
            expanded_count,
            len(results),
            len(siblings_by_parent),
        )
        return {**state, "retrieval_results": results, "parent_expanded_count": expanded_count}

    def _collection_for(self, state: dict[str, Any]) -> str:
        plan = state.get("execution_plan") or {}
        collections = plan.get("collections") or []
        return collections[0] if collections else DEFAULT_COLLECTION

    async def _fetch_siblings(
        self, collection_name: str, tenant_id: str, parent_ids: Sequence[str]
    ) -> dict[str, list[dict[str, Any]]]:
        """
        Fetch every chunk sharing one of ``parent_ids``, in a single query.

        Failure is not fatal: expansion is an enhancement, and losing it should
        degrade answer context rather than the whole query.
        """
        client = getattr(self.orchestrator, "weaviate", None)
        if client is None:
            return {}

        def _fetch() -> dict[str, list[dict[str, Any]]]:
            from weaviate.classes.query import Filter

            collection = client.collections.get(collection_name)
            parent_filter = Filter.by_property("parent_chunk_id").contains_any(list(parent_ids))
            if tenant_id:
                parent_filter = parent_filter & Filter.by_property("tenant_id").equal(tenant_id)

            response = collection.query.fetch_objects(
                filters=parent_filter,
                limit=len(parent_ids) * MAX_SIBLINGS_PER_PARENT,
            )

            grouped: dict[str, list[dict[str, Any]]] = {}
            for obj in response.objects:
                props = dict(obj.properties or {})
                parent_id = props.get("parent_chunk_id")
                if not parent_id:
                    continue
                grouped.setdefault(str(parent_id), []).append(
                    {
                        "chunk_id": props.get("chunk_id") or str(obj.uuid),
                        "text": props.get("text", ""),
                        "content": props.get("content", ""),
                        "page_number": props.get("page_number"),
                        "metadata": props,
                    }
                )
            return grouped

        try:
            return await asyncio.to_thread(_fetch)
        except Exception as exc:
            logger.warning("Parent expansion fetch failed, using unexpanded chunks: %s", exc)
            return {}
