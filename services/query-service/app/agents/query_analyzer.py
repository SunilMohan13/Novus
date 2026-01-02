"""
Query understanding and intent classification agents for the Novus platform.

This module provides intelligent query analysis, entity extraction, intent classification,
and query rewriting capabilities for enhanced retrieval and response generation.
"""

from __future__ import annotations
import logging
import re
from typing import Any, Dict, Optional

from .base import AsyncAgent, Agent

# Import get_llm from llm-service (mounted at /app/llm_service)
from llm_service.exports import get_llm

# Import shared utilities
from ..utils.shared_imports import PrometheusMetrics

logger = logging.getLogger(__name__)


DEVICE_PAT = re.compile(r"(8000\s?series|ncs\s?5k|ncs\s?55\d+|router|switch|device)", re.IGNORECASE)
VERSION_PAT = re.compile(r"(?:version|release)\s*(\d+\.\d+(?:\.\d+)*)", re.IGNORECASE)
ERROR_CODE_PAT = re.compile(r"(ERR-\d{3,5}|BUG\d{4,6}|CSC[a-zA-Z0-9]{8})")

INTENT_KEYWORDS = {
    "troubleshooting": ["error", "issue", "fail", "failed", "troubleshoot", "debug"],
    "procedural": ["configure", "setup", "install", "how to", "enable", "steps"],
    "overview": ["overview", "summary", "explain", "what is"],
}


class QueryUnderstandingAgent(AsyncAgent):
    """
    Intelligent query understanding and entity extraction agent.
    
    Provides comprehensive query analysis including device detection,
    version extraction, error code identification, intent classification,
    and query rewriting for enhanced retrieval performance.
    
    Attributes:
        name: Agent identifier for the query understanding system
        metrics: Optional Prometheus metrics for performance tracking
    """
    
    name = "query_understanding"

    def __init__(self, metrics: Optional[PrometheusMetrics] = None):
        """
        Initialize the query understanding agent.
        
        Args:
            metrics: Optional Prometheus metrics instance for instrumentation
        """
        super().__init__(metrics)
        self.extraction_stats = {
            "devices_extracted": 0,
            "versions_extracted": 0,
            "error_codes_extracted": 0,
            "intents_classified": 0,
            "queries_rewritten": 0
        }

    async def run(self, context: Dict[str, Any]) -> Dict[str, Any]:
        query: str = context["query"]
        # Extract entities
        device = self._match_group(DEVICE_PAT, query)
        version = self._match_group(VERSION_PAT, query)
        error_code = self._match_group(ERROR_CODE_PAT, query)

        intent = self._classify_intent(query)
        topic = self._guess_topic(query)

        context.setdefault("parsed", {})
        context["parsed"].update({
            "device": device,
            "version": version,
            "error_code": error_code,
            "intent": intent,
            "topic": topic,
        })
        # Conditional query rewriting - only for complex queries that need it
        # This optimization saves ~2.2s for simple queries by avoiding LLM calls
        if not context.get("query_for_retrieval"):
            query_length = len(query.split())
            
            # Determine if query needs rewriting
            needs_rewriting = (
                query_length > 20 or  # Long, complex queries
                intent in ("troubleshooting", "complex") or  # Complex intents
                "?" in query and query_length > 10 or  # Detailed questions
                bool(error_code)  # Queries with error codes may need clarification
            )
            
            if needs_rewriting:
                logger.info(f"Query rewriting enabled (length={query_length}, intent={intent})")
                try:
                    llm = get_llm()
                    if llm:
                        prompt = (
                            "Rewrite the following user query into a concise search-oriented form. "
                            "Do not add new facts. Query: " + query
                        )
                        # langchain interface - handle both sync and async invoke
                        try:
                            rewritten = llm.invoke(prompt)  # type: ignore[attr-defined]
                            
                            # Check if the result is awaitable
                            import asyncio
                            if asyncio.iscoroutine(rewritten):
                                rewritten = await rewritten
                            
                            if hasattr(rewritten, "content"):
                                context["query_for_retrieval"] = rewritten.content.strip()
                            elif isinstance(rewritten, dict) and "content" in rewritten:
                                context["query_for_retrieval"] = rewritten["content"].strip()
                            else:
                                context["query_for_retrieval"] = str(rewritten)
                            logger.info(f"Query rewritten: '{context['query_for_retrieval'][:100]}...'")
                        except Exception as llm_error:
                            logging.warning(f"LLM query rewrite failed: {llm_error}")
                            context["query_for_retrieval"] = query
                    else:
                        context["query_for_retrieval"] = query
                except Exception:
                    context.setdefault("query_for_retrieval", query)
            else:
                # Skip rewriting for simple queries (saves ~2.2s)
                logger.info(f"Query rewriting skipped (length={query_length}, intent={intent}) - using original query")
                context["query_for_retrieval"] = query
        return context

    def _match_group(self, pattern, text: str) -> Optional[str]:
        m = pattern.search(text)
        return m.group(1) if m else None

    def _classify_intent(self, q: str) -> str:
        ql = q.lower()
        for intent, kws in INTENT_KEYWORDS.items():
            if any(k in ql for k in kws):
                return intent
        if len(ql.split()) > 18:
            return "complex"
        return "factual"

    def _guess_topic(self, q: str) -> Optional[str]:
        for t in ["bgp", "mpls", "qos", "routing", "interfaces", "multicast", "segment routing", "vpn"]:
            if t in q.lower():
                return t
        return None


class RouterAgent(Agent):
    name = "router"

    def run(self, context: Dict[str, Any]) -> Dict[str, Any]:
        parsed = context.get("parsed", {})
        intent = parsed.get("intent")
        resolution = context.get("plan", {}).get("resolution", {}) if context.get("plan") else {}
        physical = resolution.get("physical_collection") or "DocChunk"
        recipe = {
            "use_vector": True,
            "use_sparse": bool(parsed.get("error_code")),
            "use_graph": bool(parsed.get("device")) or intent in ("troubleshooting", "complex"),
            "collections": self._decide_collections(parsed, physical),
            "graph_hops": 2 if intent in ("troubleshooting", "complex") else 1,
            "need_rerank": True,
        }
        context["retrieval_recipe"] = recipe
        return context

    def _decide_collections(self, parsed: Dict[str, Any], physical: str):
        # Always include resolved physical collection first (e.g., DocChunk)
        base = [physical]
        intent = parsed.get("intent")
        # Optionally add semantic variants if they differ from physical
        if intent in ("overview",) and physical.lower() != "devicesummary":
            base.append("DeviceSummary")
        if intent in ("procedural", "troubleshooting") and physical.lower() != "devicedocument":
            base.append("DeviceDocument")
        # Deduplicate preserving order
        seen = set()
        ordered = []
        for c in base:
            if c not in seen:
                ordered.append(c)
                seen.add(c)
        return ordered
