"""
Wall-clock budget policy for the critic replan loop.

Kept free of service dependencies so the policy can be tested directly: the rest of
the graph package pulls in Weaviate, LangGraph and the LLM clients, which makes the
decision logic effectively untestable if it lives there.

Why a time budget at all: `max_critic_iterations` bounds how many times the loop can
replan, but not how long that takes. Each replan re-runs retrieval, reranking, parent
expansion and synthesis, and a replan typically *enables* sparse and graph retrieval,
so later passes cost more than earlier ones. A query that would have answered in 11s
can therefore reach 35s+ and blow past the client's timeout -- at which point the user
gets nothing at all, which is strictly worse than the good-enough answer already in hand.
"""

from __future__ import annotations

import time
from typing import Any, Dict, Mapping, Optional

# Stages that a single replan pass re-executes. `analyze` is excluded: it runs once,
# before the loop, and is never repeated.
REPLAN_STAGES = ("plan", "retrieve", "rerank", "expand", "synthesize", "verify")

# A replan usually turns on sparse and graph retrieval, so the next pass tends to be
# dearer than the average of those already measured. Require headroom over the estimate.
NEXT_PASS_SAFETY_FACTOR = 1.3


def estimate_pass_ms(stage_timings: Optional[Mapping[str, Any]]) -> float:
    """
    Estimate what one more replan pass will cost, in milliseconds.

    Uses the mean cost per call of each repeated stage rather than its total, because
    totals accumulate across iterations and would inflate with every loop.
    """
    if not stage_timings:
        return 0.0

    total = 0.0
    for stage in REPLAN_STAGES:
        entry: Dict[str, Any] = dict(stage_timings.get(stage) or {})
        calls = float(entry.get("calls") or 0)
        if calls > 0:
            total += float(entry.get("ms") or 0.0) / calls
    return total


def budget_exhausted(
    deadline: Optional[float],
    stage_timings: Optional[Mapping[str, Any]] = None,
    now: Optional[float] = None,
) -> bool:
    """
    True when another replan pass would not finish inside the remaining budget.

    Args:
        deadline: ``time.perf_counter()`` value at which the budget expires, or None
            to disable the budget entirely.
        stage_timings: Cumulative per-stage timings gathered so far.
        now: Current ``perf_counter`` reading; injected by tests.

    Returns:
        False whenever the budget is disabled, so switching the budget off can never
        change behaviour beyond removing the cap.
    """
    if not deadline:
        return False

    current = time.perf_counter() if now is None else now
    remaining_ms = (deadline - current) * 1000
    if remaining_ms <= 0:
        return True

    estimate_ms = estimate_pass_ms(stage_timings)
    if estimate_ms <= 0:
        # No pass has been measured yet, so there is nothing to extrapolate from.
        # Allow the replan: refusing on no evidence would disable the loop entirely.
        return False

    return remaining_ms < estimate_ms * NEXT_PASS_SAFETY_FACTOR
