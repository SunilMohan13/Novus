"""
Intelligent Retrieval Planner — analyzes queries and produces ExecutionPlans.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from .state import ExecutionPlan

logger = logging.getLogger(__name__)

ERROR_CODE_PAT = re.compile(r"(ERR-\d{3,5}|BUG\d{4,6}|CSC[a-zA-Z0-9]{8}|%[A-Z]+-\d+-[A-Z_]+|error \d+)", re.IGNORECASE)
TECHNICAL_KEYWORDS = [
    "configure", "protocol", "interface", "command", "error", "procedure",
    "setup", "bgp", "ospf", "mpls", "acl", "nat", "qos", "vlan", "troubleshoot",
    "debug", "netconf", "snmp", "routing", "switching",
]
TROUBLESHOOTING_KEYWORDS = ["error", "issue", "fail", "failed", "troubleshoot", "debug", "fix"]
VENDOR_DEVICE_PAT = re.compile(
    r"\b(juniper|arista|nokia|huawei|cisco|router|switch|firewall|ncs\s?\d+|asr\s?\d+)\b",
    re.IGNORECASE,
)


class IntelligentRetrievalPlanner:
    """Analyze query context and produce a dynamic ExecutionPlan."""

    def __init__(self, settings: Any) -> None:
        self.settings = settings

    def plan(self, state: Dict[str, Any]) -> Dict[str, Any]:
        """Build or refine an ExecutionPlan from router plan + parsed context."""
        router_plan = state.get("plan") or {}
        parsed = state.get("parsed") or {}
        query = state.get("query") or router_plan.get("query", "")
        iteration = state.get("iteration_count", 0)

        if iteration > 0 and state.get("execution_plan"):
            existing = ExecutionPlan.model_validate(state["execution_plan"])
            refined = self._refine_on_replan(existing, state)
            return self._apply_plan(state, refined)

        use_sparse = bool(router_plan.get("use_sparse"))
        if not use_sparse:
            use_sparse = self._has_error_codes(query) or self._has_technical_keywords(query)

        use_graph = bool(router_plan.get("use_graph"))
        if not use_graph:
            use_graph = self._has_device_vendor_entities(query, parsed) or self._is_troubleshooting(
                query, parsed
            )

        execution = ExecutionPlan(
            use_vector=True,
            use_sparse=use_sparse,
            use_graph=use_graph,
            need_rerank=bool(router_plan.get("need_rerank", True)),
            need_verification=True,
            synthesize=bool(router_plan.get("synthesize", True)),
            debug=bool(router_plan.get("debug", False)),
            top_k=int(router_plan.get("top_k", self.settings.top_k)),
            dense_k=int(router_plan.get("dense_k", self.settings.dense_k)),
            sparse_k=int(router_plan.get("sparse_k", self.settings.sparse_k)),
            graph_k=20,
            collections=self._resolve_collections(router_plan, parsed),
            graph_hops=2 if use_graph and self._is_troubleshooting(query, parsed) else 1,
        )

        return self._apply_plan(state, execution)

    def _refine_on_replan(self, plan: ExecutionPlan, state: Dict[str, Any]) -> ExecutionPlan:
        critic = (state.get("verification") or {}).get("critic_feedback", {})
        suggestions = critic.get("suggestions", [])

        updated = plan.model_copy(deep=True)
        updated.replan_reason = critic.get("reason", "verification_failed")

        if "enable_sparse" in suggestions and not updated.use_sparse:
            updated.use_sparse = True
        if "enable_graph" in suggestions and not updated.use_graph:
            updated.use_graph = True
        if "increase_retrieval" in suggestions:
            updated.dense_k = min(updated.dense_k + 20, 100)
            updated.sparse_k = min(updated.sparse_k + 20, 100)
            updated.top_k = min(updated.top_k + 4, 20)

        return updated

    def _apply_plan(self, state: Dict[str, Any], execution: ExecutionPlan) -> Dict[str, Any]:
        trace = list(state.get("trace") or [])
        trace.append(
            {
                "step": "planner",
                "status": "completed",
                "execution_plan": execution.model_dump(),
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
        )
        logger.info(
            "ExecutionPlan: vector=%s sparse=%s graph=%s rerank=%s",
            execution.use_vector,
            execution.use_sparse,
            execution.use_graph,
            execution.need_rerank,
        )
        return {
            **state,
            "execution_plan": execution.model_dump(),
            "trace": trace,
        }

    def _has_error_codes(self, query: str) -> bool:
        return bool(ERROR_CODE_PAT.search(query))

    def _has_technical_keywords(self, query: str) -> bool:
        normalized = query.lower()
        return any(kw in normalized for kw in TECHNICAL_KEYWORDS)

    def _has_device_vendor_entities(
        self, query: str, parsed: Dict[str, Any]
    ) -> bool:
        if parsed.get("device"):
            return True
        inferred = (parsed.get("inferred_context") or {}).get("entities", [])
        entity_types = {e.get("type") for e in inferred if isinstance(e, dict)}
        if entity_types & {"DEVICE", "VENDOR", "MODEL"}:
            return True
        return bool(VENDOR_DEVICE_PAT.search(query))

    def _is_troubleshooting(self, query: str, parsed: Dict[str, Any]) -> bool:
        intent = parsed.get("intent", "")
        if intent == "troubleshooting":
            return True
        normalized = query.lower()
        return any(kw in normalized for kw in TROUBLESHOOTING_KEYWORDS)

    def _resolve_collections(
        self, router_plan: Dict[str, Any], parsed: Dict[str, Any]
    ) -> List[str]:
        resolution = router_plan.get("resolution") or {}
        physical = resolution.get("physical_collection") or "DocChunk"
        collections = [physical]
        intent = parsed.get("intent")
        if intent in ("overview",) and physical.lower() != "devicesummary":
            collections.append("DeviceSummary")
        if intent in ("procedural", "troubleshooting") and physical.lower() != "devicedocument":
            collections.append("DeviceDocument")
        seen: set[str] = set()
        ordered: List[str] = []
        for name in collections:
            if name not in seen:
                ordered.append(name)
                seen.add(name)
        return ordered
