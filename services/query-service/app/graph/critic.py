"""
Critic Agent — suggests replan when verification fails (max iterations enforced upstream).
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Dict, List

logger = logging.getLogger(__name__)


class CriticAgent:
    """Analyze verification failures and recommend replan adjustments."""

    def __init__(self, settings: Any) -> None:
        self.settings = settings

    async def critique(self, state: Dict[str, Any]) -> Dict[str, Any]:
        """Produce critic feedback attached to verification state."""
        verification = state.get("verification") or {}
        execution_plan = state.get("execution_plan") or {}
        suggestions: List[str] = []
        reason = verification.get("reason", "unknown")

        if verification.get("passed"):
            critic_feedback = {"suggestions": [], "reason": "verification_passed", "should_replan": False}
        else:
            if reason == "no_retrieval_context":
                suggestions.extend(["enable_sparse", "enable_graph", "increase_retrieval"])
            elif reason == "insufficient_grounding":
                if not execution_plan.get("use_sparse"):
                    suggestions.append("enable_sparse")
                if not execution_plan.get("use_graph"):
                    suggestions.append("enable_graph")
                suggestions.append("increase_retrieval")
            elif reason == "empty_synthesis":
                suggestions.append("increase_retrieval")

            critic_feedback = {
                "suggestions": suggestions,
                "reason": reason,
                "should_replan": bool(suggestions),
                "unsupported_claims": verification.get("unsupported_claims", []),
            }

        trace = list(state.get("trace") or [])
        trace.append(
            {
                "step": "critic",
                "status": "completed",
                "critic_feedback": critic_feedback,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
        )

        updated_verification = {**verification, "critic_feedback": critic_feedback}
        logger.info(
            "Critic feedback: should_replan=%s suggestions=%s",
            critic_feedback.get("should_replan"),
            suggestions,
        )
        return {**state, "verification": updated_verification, "trace": trace}
