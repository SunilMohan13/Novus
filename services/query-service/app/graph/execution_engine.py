"""
LangGraph Dynamic Execution Engine — wires planner, hybrid retrieval, rerank,
synthesis, verification, and critic loop.
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any, Dict, Literal, cast

from langgraph.graph import END, StateGraph

try:
    from novus_shared.prompt_registry import PROMPT_QUERY_SYNTHESIS, get_prompt
    from novus_shared.reranker import rerank_with_cross_encoder
except ImportError:
    from prompt_registry import PROMPT_QUERY_SYNTHESIS, get_prompt  # type: ignore
    from reranker import rerank_with_cross_encoder  # type: ignore

from ..agents.query_analyzer import QueryUnderstandingAgent
from .budget import budget_exhausted
from .critic import CriticAgent
from .hybrid_engine import HybridIntelligenceEngine
from .parent_expansion import ParentExpander
from .planner import IntelligentRetrievalPlanner
from .query_augmentation import augment_query
from .semantic_cache import MultiLevelSemanticCache
from .state import ExecutionPlan, QueryState
from .verifier import VerificationEngine

logger = logging.getLogger(__name__)

ERROR_MESSAGE = (
    "I apologize, but I encountered an error while processing your query."
)


class DynamicExecutionEngine:
    """LangGraph-based intelligent query execution engine."""

    def __init__(self, orchestrator: Any, settings: Any) -> None:
        self.orchestrator = orchestrator
        self.settings = settings
        self.planner = IntelligentRetrievalPlanner(settings)
        self.hybrid = HybridIntelligenceEngine(orchestrator, settings)
        self.verifier = VerificationEngine(settings)
        self.critic = CriticAgent(settings)
        self.parent_expander = ParentExpander(orchestrator, settings)
        self.query_analyzer = QueryUnderstandingAgent()
        self.semantic_cache = MultiLevelSemanticCache(
            getattr(orchestrator, "redis_cache", None)
        )
        self._graph = self._build_graph()

    def _build_graph(self) -> Any:
        graph: StateGraph = StateGraph(QueryState)

        graph.add_node("analyze", self._timed("analyze", self._node_analyze))
        graph.add_node("plan", self._timed("plan", self._node_plan))
        graph.add_node("retrieve", self._timed("retrieve", self._node_retrieve))
        graph.add_node("rerank", self._timed("rerank", self._node_rerank))
        graph.add_node("expand", self._timed("expand", self._node_expand))
        graph.add_node("synthesize", self._timed("synthesize", self._node_synthesize))
        graph.add_node("verify", self._timed("verify", self._node_verify))
        graph.add_node("critic", self._timed("critic", self._node_critic))

        graph.set_entry_point("analyze")
        graph.add_edge("analyze", "plan")
        graph.add_edge("plan", "retrieve")
        graph.add_edge("retrieve", "rerank")
        # Expansion sits after rerank so the cross-encoder scores tight chunks and
        # only the survivors are widened for the answer.
        graph.add_edge("rerank", "expand")
        graph.add_edge("expand", "synthesize")
        graph.add_edge("synthesize", "verify")
        graph.add_conditional_edges(
            "verify",
            self._route_after_verify,
            {"critic": "critic", "end": END},
        )
        graph.add_conditional_edges(
            "critic",
            self._route_after_critic,
            {"replan": "plan", "end": END},
        )

        return graph.compile()

    def _timed(self, name: str, node: Any) -> Any:
        """
        Wrap a graph node so its wall-clock cost lands in the state.

        Timings accumulate rather than overwrite: the critic loop can run retrieve,
        rerank, expand and synthesize several times for one query, and the total per
        stage is what explains a slow query.
        """

        async def wrapper(state: QueryState) -> QueryState:
            started = time.perf_counter()
            updated = await node(state)
            elapsed_ms = (time.perf_counter() - started) * 1000

            merged: Dict[str, Any] = dict(updated or state)
            timings = dict(merged.get("stage_timings") or {})
            previous = timings.get(name) or {"calls": 0, "ms": 0.0}
            timings[name] = {
                "calls": float(previous["calls"]) + 1,
                "ms": round(float(previous["ms"]) + elapsed_ms, 1),
            }
            merged["stage_timings"] = timings
            return cast(QueryState, merged)

        return wrapper

    async def execute(self, plan: Dict[str, Any]) -> Dict[str, Any]:
        """Run the LangGraph pipeline for a router plan."""
        debug = bool(plan.get("debug"))
        tenant_id = plan.get("tenant_id", "unknown")
        query = plan.get("query", "")

        if not debug:
            cached = await self.semantic_cache.get_exact(tenant_id, query)
            if cached:
                cached = dict(cached)
                cached["cache_hit"] = "exact"
                return cached

        start = time.time()
        budget = float(getattr(self.settings, "query_budget_seconds", 0) or 0)
        initial: QueryState = {
            "deadline": (time.perf_counter() + budget) if budget > 0 else None,
            "budget_exhausted": False,
            "query": plan.get("query", ""),
            "tenant_id": plan.get("tenant_id", "unknown"),
            "plan": plan,
            "parsed": {},
            "execution_plan": {},
            "retrieval_results": [],
            "synthesis": "",
            "verification": {},
            "iteration_count": 0,
            "trace": [],
            "error": None,
        }

        final_state = await self._graph.ainvoke(initial)
        duration = time.time() - start
        self._log_stage_timings(final_state, duration, query)

        synthesis = final_state.get("synthesis") or ""
        if not synthesis and final_state.get("retrieval_results"):
            synthesis = (
                "I couldn't find relevant information to answer your query. "
                "Please verify documents are indexed for your tenant."
            )

        result = {
            "results": final_state.get("retrieval_results", []),
            "synthesis": synthesis,
            "answer": synthesis,
            "pipeline_type": "langgraph",
            "retrieval_count": len(final_state.get("retrieval_results", [])),
            "verification": final_state.get("verification"),
            "iteration_count": final_state.get("iteration_count", 0),
            "duration": duration,
            "trace": final_state.get("trace", []) if debug else [],
            "execution_plan": final_state.get("execution_plan"),
            "stage_timings": final_state.get("stage_timings", {}),
            "budget_exhausted": bool(final_state.get("budget_exhausted")),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        if debug and final_state.get("no_results_reason"):
            result["no_results_reason"] = final_state.get("no_results_reason")
        if not debug:
            await self._store_cache(tenant_id, query, result)
        return result

    def _log_stage_timings(
        self, state: Dict[str, Any], duration: float, query: str
    ) -> None:
        """Emit the per-stage breakdown so a slow query is attributable from the log."""
        timings = state.get("stage_timings") or {}
        if not timings:
            return

        ranked = sorted(
            timings.items(), key=lambda item: item[1].get("ms", 0), reverse=True
        )
        breakdown = " ".join(
            f"{name}={entry['ms']:.0f}ms/{int(entry['calls'])}x" for name, entry in ranked
        )
        message = (
            "Stage timings (total=%.0fms iterations=%s): %s"
        )
        args = (duration * 1000, state.get("iteration_count", 0), breakdown)

        slow_after = float(getattr(self.settings, "slow_query_seconds", 10) or 10)
        if duration >= slow_after:
            logger.warning(
                "Slow query %r. " + message, query[:80], *args
            )
        else:
            logger.info(message, *args)

    async def _store_cache(self, tenant_id: str, query: str, result: Dict[str, Any]) -> None:
        # Never cache an empty or errored answer: it would be served for the whole
        # TTL and mask recovery once documents are indexed for the tenant.
        if not result or result.get("error") or int(result.get("retrieval_count", 0)) == 0:
            return
        try:
            await self.semantic_cache.set_exact(tenant_id, query, result)
        except Exception as exc:
            logger.debug("Semantic cache store skipped: %s", exc)

    async def _node_analyze(self, state: QueryState) -> QueryState:
        context = {
            "query": state.get("query", ""),
            "plan": state.get("plan", {}),
            "trace": state.get("trace", []),
        }
        updated = await self.query_analyzer.run(context)
        parsed = updated.get("parsed", {})
        inferred = (state.get("plan") or {}).get("inferred_context")
        if inferred:
            parsed["inferred_context"] = inferred
        try:
            augmented = await augment_query(
                state.get("query", ""),
                enable_hyde=False,
                enable_decomposition=True,
            )
            parsed["sub_queries"] = augmented.get("sub_queries", [])
        except Exception as exc:
            logger.debug("Query augmentation skipped: %s", exc)
        return {**state, "parsed": parsed}

    async def _node_plan(self, state: QueryState) -> QueryState:
        # Collaborators exchange plain dicts; QueryState is total=False so the
        # shapes are compatible, but the cast is needed to keep mypy honest.
        return cast(QueryState, self.planner.plan(dict(state)))

    async def _node_retrieve(self, state: QueryState) -> QueryState:
        return cast(QueryState, await self.hybrid.retrieve(dict(state)))

    async def _node_rerank(self, state: QueryState) -> QueryState:
        plan = ExecutionPlan.model_validate(state.get("execution_plan") or {})
        results = list(state.get("retrieval_results") or [])
        query = state.get("query", "")

        if not plan.need_rerank or not results:
            return state

        reranked = await rerank_with_cross_encoder(
            query,
            results,
            content_key="text",
            top_k=max(plan.top_k * 2, plan.top_k),
        )

        trace = list(state.get("trace") or [])
        trace.append(
            {
                "step": "rerank",
                "status": "completed",
                "input_count": len(results),
                "output_count": len(reranked),
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
        )
        return {**state, "retrieval_results": reranked, "trace": trace}

    async def _node_expand(self, state: QueryState) -> QueryState:
        """Widen the top reranked chunks to their parent sections."""
        expanded = dict(await self.parent_expander.expand(dict(state)))
        count = expanded.get("parent_expanded_count", 0)
        if count:
            trace = list(expanded.get("trace") or [])
            trace.append(
                {
                    "step": "expand",
                    "status": "completed",
                    "expanded_count": count,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
            )
            expanded["trace"] = trace
        return cast(QueryState, expanded)

    async def _node_synthesize(self, state: QueryState) -> QueryState:
        plan = ExecutionPlan.model_validate(state.get("execution_plan") or {})
        query = state.get("query", "")
        results = state.get("retrieval_results") or []

        if not plan.synthesize:
            return {**state, "synthesis": ""}

        if not results:
            return {**state, "synthesis": ""}

        synthesis = await self._generate_synthesis(query, results)

        trace = list(state.get("trace") or [])
        trace.append(
            {
                "step": "synthesize",
                "status": "completed",
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
        )
        return {**state, "synthesis": synthesis, "trace": trace}

    async def _node_verify(self, state: QueryState) -> QueryState:
        verified = dict(await self.verifier.verify(dict(state)))
        # Decided here rather than in the routers, because LangGraph routers choose an
        # edge and cannot write back to the state.
        verified["budget_exhausted"] = budget_exhausted(
            state.get("deadline"), state.get("stage_timings")
        )
        return cast(QueryState, verified)

    async def _node_critic(self, state: QueryState) -> QueryState:
        updated = dict(await self.critic.critique(dict(state)))
        updated["iteration_count"] = int(updated.get("iteration_count", 0)) + 1
        return cast(QueryState, updated)

    def _route_after_verify(self, state: QueryState) -> Literal["critic", "end"]:
        verification = state.get("verification") or {}
        plan = state.get("execution_plan") or {}
        if not plan.get("need_verification", True):
            return "end"
        if verification.get("passed"):
            return "end"
        max_iters = getattr(self.settings, "max_critic_iterations", 2)
        if int(state.get("iteration_count", 0)) >= max_iters:
            logger.warning("Max critic iterations reached; ending pipeline")
            return "end"
        if state.get("budget_exhausted"):
            logger.warning(
                "Query time budget nearly spent; returning the best answer so far "
                "instead of replanning"
            )
            return "end"
        return "critic"

    def _route_after_critic(self, state: QueryState) -> Literal["replan", "end"]:
        verification = state.get("verification") or {}
        feedback = verification.get("critic_feedback") or {}
        max_iters = getattr(self.settings, "max_critic_iterations", 2)
        if int(state.get("iteration_count", 0)) >= max_iters:
            return "end"
        if state.get("budget_exhausted"):
            return "end"
        if feedback.get("should_replan"):
            return "replan"
        return "end"

    async def _generate_synthesis(
        self, query: str, results: list[Dict[str, Any]]
    ) -> str:
        from llm_service.exports import get_llm

        llm = get_llm()
        if not llm:
            return self._fallback_synthesis(query, results)

        context_parts: list[str] = []
        for idx, item in enumerate(results[:8], start=1):
            text = item.get("text") or item.get("content") or ""
            if not text:
                continue
            # A parent-expanded item is a whole section, so an 800-character budget
            # would truncate away the very context the expansion was for — usually
            # the resolution, which sits after the symptom.
            budget = 3200 if item.get("parent_expanded") else 800
            context_parts.append(f"[{idx}] {text[:budget]}")

        context_text = "\n\n".join(context_parts)
        prompt = get_prompt(
            PROMPT_QUERY_SYNTHESIS,
            variables={"context": context_text, "query": query},
        )

        def _invoke() -> str:
            response = llm.invoke(prompt)
            if hasattr(response, "content"):
                return str(response.content).strip()
            return str(response).strip()

        try:
            return await asyncio.to_thread(_invoke)
        except Exception as exc:
            logger.error("LLM synthesis failed: %s", exc)
            return self._fallback_synthesis(query, results)

    def _fallback_synthesis(self, query: str, results: list[Dict[str, Any]]) -> str:
        if not results:
            return ERROR_MESSAGE
        top = results[0]
        text = top.get("text") or top.get("content") or ""
        if text:
            return text[:1500]
        return ERROR_MESSAGE
