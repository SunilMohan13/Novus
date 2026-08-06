"""
LangGraph state schema for the Intelligent Query Engine.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional, TypedDict

from pydantic import BaseModel, Field


class ExecutionPlan(BaseModel):
    """Per-query retrieval and synthesis strategy."""

    use_vector: bool = True
    use_sparse: bool = False
    use_graph: bool = False
    need_rerank: bool = True
    need_verification: bool = True
    synthesize: bool = True
    debug: bool = False
    top_k: int = 6
    dense_k: int = 50
    sparse_k: int = 50
    graph_k: int = 20
    collections: List[str] = Field(default_factory=lambda: ["DocChunk"])
    graph_hops: int = 2
    replan_reason: Optional[str] = None


class QueryState(TypedDict, total=False):
    """LangGraph state passed between nodes."""

    query: str
    tenant_id: str
    plan: Dict[str, Any]
    parsed: Dict[str, Any]
    execution_plan: Dict[str, Any]
    retrieval_results: List[Dict[str, Any]]
    synthesis: str
    verification: Dict[str, Any]
    iteration_count: int
    trace: List[Dict[str, Any]]
    error: Optional[str]
    no_results_reason: Optional[str]
    # Cumulative wall-clock per graph node, keyed by node name. Nodes can run more
    # than once because the critic loop replans, so each entry counts calls too.
    stage_timings: Dict[str, Dict[str, float]]
    # perf_counter deadline for the whole pipeline; the critic loop stops replanning
    # once there is no time left to spend on another retrieval pass.
    deadline: Optional[float]
    budget_exhausted: bool
