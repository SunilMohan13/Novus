"""
Hybrid Intelligence Engine — parallel dense, sparse, and graph retrieval with RRF fusion.
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

try:
    from novus_shared.fusion import reciprocal_rank_fusion
    from novus_shared.sparse_retriever import create_sparse_retriever
except ImportError:
    from fusion import reciprocal_rank_fusion  # type: ignore
    from sparse_retriever import create_sparse_retriever  # type: ignore

from .state import ExecutionPlan

logger = logging.getLogger(__name__)


class HybridIntelligenceEngine:
    """Run dense, sparse, and graph retrieval in parallel and fuse with RRF."""

    def __init__(self, orchestrator: Any, settings: Any) -> None:
        self.orchestrator = orchestrator
        self.settings = settings
        self._sparse_retriever = None

    async def retrieve(self, state: Dict[str, Any]) -> Dict[str, Any]:
        """Execute hybrid retrieval according to the ExecutionPlan."""
        start = time.time()
        plan = ExecutionPlan.model_validate(state.get("execution_plan") or {})
        query = state.get("query") or state.get("plan", {}).get("query", "")
        tenant_id = state.get("tenant_id") or state.get("plan", {}).get("tenant_id", "default")
        router_plan = state.get("plan") or {}
        filters = router_plan.get("filters")

        if plan.use_vector and not self.orchestrator.weaviate:
            logger.warning(
                "Vector retrieval requested but the Weaviate client is unavailable; "
                "dense results will be empty (tenant=%s)",
                tenant_id,
            )

        tasks: List[tuple[str, Any]] = []
        if plan.use_vector:
            tasks.append(("vector", self._vector_search(query, tenant_id, plan, filters)))
        if plan.use_sparse:
            tasks.append(("sparse", self._sparse_search(query, tenant_id, plan, filters)))
        if plan.use_graph:
            tasks.append(("graph", self._graph_search(query, tenant_id, plan, state)))

        ranked_lists: List[List[Dict[str, Any]]] = []
        source_counts: Dict[str, int] = {}

        if tasks:
            results = await asyncio.gather(
                *[coro for _, coro in tasks], return_exceptions=True
            )
            for (name, _), result in zip(tasks, results):
                # BaseException, not Exception: a cancelled retrieval raises
                # CancelledError, which would otherwise be treated as results.
                if isinstance(result, BaseException):
                    logger.warning("Hybrid retrieval %s failed: %s", name, result)
                    source_counts[name] = 0
                    continue
                if result:
                    ranked_lists.append(result)
                    source_counts[name] = len(result)

        fused = reciprocal_rank_fusion(ranked_lists, top_n=max(plan.top_k * 3, 30)) if ranked_lists else []

        # Log the per-source counts on every retrieval, not just in the debug trace,
        # so an empty answer can be diagnosed from the service logs alone.
        logger.info(
            "Hybrid retrieval complete: source_counts=%s fused=%d (tenant=%s)",
            source_counts,
            len(fused),
            tenant_id,
        )

        no_results_reason: Optional[str] = None
        if not fused:
            if not any(source_counts.values()):
                if plan.use_vector and not self.orchestrator.weaviate:
                    no_results_reason = "weaviate_unavailable"
                else:
                    no_results_reason = "no_matches_in_store"
            else:
                no_results_reason = "fusion_empty"
            logger.warning(
                "Hybrid retrieval produced no results (reason=%s, tenant=%s, query=%r)",
                no_results_reason,
                tenant_id,
                query[:100],
            )

        trace = list(state.get("trace") or [])
        trace.append(
            {
                "step": "hybrid_retrieval",
                "status": "completed",
                "duration": time.time() - start,
                "source_counts": source_counts,
                "fused_count": len(fused),
                "no_results_reason": no_results_reason,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
        )

        new_state = {**state, "retrieval_results": fused, "trace": trace}
        if no_results_reason:
            new_state["no_results_reason"] = no_results_reason
        return new_state

    def _get_sparse_retriever(self, collection_name: str = "DocChunk", tenant_id: str = "default") -> Any:
        backend = getattr(self.settings, "sparse_retriever_backend", "weaviate").lower()
        cache_key = (backend, collection_name)
        if getattr(self, "_sparse_cache_key", None) != cache_key:
            self._sparse_retriever = None
            self._sparse_cache_key = cache_key

        if self._sparse_retriever is None:
            if not self.orchestrator.weaviate:
                logger.warning("Weaviate client unavailable for sparse retrieval")
                return None
            collection = self.orchestrator.weaviate.collections.get(collection_name)
            self._sparse_retriever = create_sparse_retriever(
                backend="weaviate",
                collection=collection,
            )
        return self._sparse_retriever

    async def _vector_search(
        self,
        query: str,
        tenant_id: str,
        plan: ExecutionPlan,
        filters: Optional[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        if not self.orchestrator.weaviate:
            logger.warning("Vector search skipped: Weaviate client is unavailable")
            return []

        embedding = await self._get_query_embedding(query)
        if not embedding:
            logger.warning(
                "Vector search skipped: query embedding is empty (see embedding log above)"
            )
            return []

        collection_name = plan.collections[0] if plan.collections else "DocChunk"

        def _search() -> List[Dict[str, Any]]:
            from weaviate.classes.query import Filter

            collection = self.orchestrator.weaviate.collections.get(collection_name)
            where_filter = Filter.by_property("tenant_id").equal(tenant_id)
            if filters:
                for key, value in filters.items():
                    where_filter = where_filter & Filter.by_property(key).equal(value)

            response = collection.query.near_vector(
                near_vector=embedding,
                limit=plan.dense_k,
                return_metadata=["distance", "score"],
                filters=where_filter,
            )

            results: List[Dict[str, Any]] = []
            for obj in response.objects:
                props = obj.properties or {}
                results.append(
                    {
                        "chunk_id": props.get("chunk_id") or str(obj.uuid),
                        "content": props.get("text") or props.get("content", ""),
                        "text": props.get("text") or props.get("content", ""),
                        "score": getattr(obj.metadata, "score", 0.0) or 0.0,
                        "source": "vector",
                        "tenant_id": props.get("tenant_id", tenant_id),
                        "metadata": props,
                    }
                )
            return results

        return await asyncio.to_thread(_search)

    async def _sparse_search(
        self,
        query: str,
        tenant_id: str,
        plan: ExecutionPlan,
        filters: Optional[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        collection_name = plan.collections[0] if plan.collections else "DocChunk"
        retriever = self._get_sparse_retriever(collection_name, tenant_id)
        if retriever is None:
            return []
        results = await retriever.search(
            query,
            tenant_id=tenant_id,
            top_k=plan.sparse_k,
            filters=filters,
        )
        for item in results:
            if "text" not in item and "content" in item:
                item["text"] = item["content"]
        return results

    async def _graph_search(
        self,
        query: str,
        tenant_id: str,
        plan: ExecutionPlan,
        state: Dict[str, Any],
    ) -> List[Dict[str, Any]]:
        if not self.orchestrator.arango:
            return []

        parsed = state.get("parsed") or {}
        device = parsed.get("device")
        topic = parsed.get("topic")
        inferred = (state.get("plan") or {}).get("inferred_context") or {}
        entities = inferred.get("entities") or []

        entity_texts = [
            e.get("text", "").lower()
            for e in entities
            if isinstance(e, dict) and e.get("text")
        ]

        def _search() -> List[Dict[str, Any]]:
            aql = """
            LET entity_terms = @entity_terms
            FOR doc IN document_metadata
                FILTER @tenant_id == null OR doc.tenant_id == @tenant_id OR NOT HAS(doc, 'tenant_id')
                LET doc_device = LOWER(TO_STRING(doc.device))
                LET doc_topic = LOWER(TO_STRING(doc.topic))
                LET entity_match = LENGTH(
                    FOR term IN entity_terms
                        FILTER CONTAINS(doc_device, term) OR CONTAINS(doc_topic, term)
                        RETURN 1
                ) > 0
                FILTER entity_match
                    OR (@device != null AND doc.device == @device)
                    OR (@topic != null AND doc.topic == @topic)
                FOR chunk IN chunk_metadata
                    FILTER chunk.document_id == doc.event_id
                    SORT chunk.chunk_quality_score DESC
                    LIMIT @limit
                    RETURN {
                        chunk_id: chunk.chunk_id,
                        text: chunk.text,
                        content: chunk.text,
                        device: doc.device,
                        topic: doc.topic,
                        score: chunk.chunk_quality_score,
                        source: "graph"
                    }
            """
            bind_vars = {
                "tenant_id": tenant_id,
                "device": device,
                "topic": topic,
                "entity_terms": entity_texts or [query.lower()[:64]],
                "limit": plan.graph_k,
            }
            return list(self.orchestrator.arango.aql.execute(aql, bind_vars=bind_vars))

        try:
            return await asyncio.to_thread(_search)
        except Exception as exc:
            logger.warning("Graph search failed: %s", exc)
            return []

    async def _get_query_embedding(self, query: str) -> List[float]:
        try:
            from llm_service.exports import get_embeddings_function
            from llm_service.core.cache_manager import get_cache_manager

            embeddings_func = get_embeddings_function()
            if not embeddings_func:
                # Config error, not "no data": the provider could not be built
                # (e.g. EMBEDDING_PROVIDER=openai with no key, or a local model that
                # failed to load). Distinct from an empty vector so it is actionable.
                logger.error(
                    "Query embedding unavailable: embeddings function is None; check "
                    "EMBEDDING_PROVIDER and that the selected model/key is usable."
                )
                return []

            import xxhash

            cache_manager = get_cache_manager()
            query_hash = xxhash.xxh64(query.lower().strip().encode()).hexdigest()
            cached = cache_manager.get_cached_embedding(query_hash)
            if cached:
                return cached

            vector = await embeddings_func.aembed_query(query)
            if not vector:
                logger.warning(
                    "Query embedding function returned an empty vector for query %r",
                    query[:100],
                )
                return []
            cache_manager.cache_embedding(query_hash, vector)
            return vector
        except Exception as exc:
            logger.error("Embedding generation failed: %s", exc)
            return []
