"""
Verification Engine — checks synthesis grounding against retrieval results.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Set

logger = logging.getLogger(__name__)

UNGROUNDED_PATTERNS = [
    re.compile(r"\b(I think|probably|maybe|might be)\b", re.IGNORECASE),
    re.compile(r"\b(as an AI|language model)\b", re.IGNORECASE),
]


class VerificationEngine:
    """Verify that synthesis is grounded in retrieved context."""

    def __init__(self, settings: Any) -> None:
        self.settings = settings

    async def verify(self, state: Dict[str, Any]) -> Dict[str, Any]:
        """Check synthesis against retrieval_results."""
        synthesis = (state.get("synthesis") or "").strip()
        results = state.get("retrieval_results") or []
        plan = state.get("execution_plan") or {}

        if not plan.get("need_verification", True):
            verification = {"passed": True, "score": 1.0, "reason": "verification_disabled"}
            return self._finalize(state, verification)

        if not synthesis:
            verification = {"passed": False, "score": 0.0, "reason": "empty_synthesis"}
            return self._finalize(state, verification)

        if not results:
            verification = {"passed": False, "score": 0.0, "reason": "no_retrieval_context"}
            return self._finalize(state, verification)

        context_text = self._build_context_corpus(results)
        score = self._grounding_score(synthesis, context_text)
        passed = score >= 0.35 and not self._has_hallucination_markers(synthesis)

        unsupported = self._find_unsupported_claims(synthesis, context_text)

        verification = {
            "passed": passed,
            "score": round(score, 3),
            "reason": "grounded" if passed else "insufficient_grounding",
            "unsupported_claims": unsupported[:5],
            "context_chunks_used": min(len(results), 10),
        }

        return self._finalize(state, verification)

    def _finalize(self, state: Dict[str, Any], verification: Dict[str, Any]) -> Dict[str, Any]:
        trace = list(state.get("trace") or [])
        trace.append(
            {
                "step": "verification",
                "status": "completed" if verification.get("passed") else "failed",
                "verification": verification,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
        )
        return {**state, "verification": verification, "trace": trace}

    def _build_context_corpus(self, results: List[Dict[str, Any]]) -> str:
        parts: List[str] = []
        for item in results[:15]:
            text = item.get("text") or item.get("content") or ""
            if text:
                parts.append(text.lower())
        return "\n".join(parts)

    def _grounding_score(self, synthesis: str, context: str) -> float:
        if not context:
            return 0.0

        synthesis_tokens = self._significant_tokens(synthesis)
        if not synthesis_tokens:
            return 0.0

        context_tokens = self._significant_tokens(context)
        if not context_tokens:
            return 0.0

        overlap = synthesis_tokens & context_tokens
        return len(overlap) / max(len(synthesis_tokens), 1)

    def _significant_tokens(self, text: str) -> Set[str]:
        tokens = re.findall(r"[a-z0-9]{4,}", text.lower())
        stop = {
            "this", "that", "with", "from", "have", "been", "will", "your",
            "their", "about", "which", "when", "where", "there", "these",
            "those", "would", "could", "should", "also", "into", "such",
        }
        return {t for t in tokens if t not in stop}

    def _has_hallucination_markers(self, synthesis: str) -> bool:
        return any(pat.search(synthesis) for pat in UNGROUNDED_PATTERNS)

    def _find_unsupported_claims(self, synthesis: str, context: str) -> List[str]:
        sentences = re.split(r"(?<=[.!?])\s+", synthesis)
        unsupported: List[str] = []
        for sentence in sentences:
            sentence = sentence.strip()
            if len(sentence) < 20:
                continue
            tokens = self._significant_tokens(sentence)
            if not tokens:
                continue
            context_tokens = self._significant_tokens(context)
            overlap_ratio = len(tokens & context_tokens) / len(tokens)
            if overlap_ratio < 0.2:
                unsupported.append(sentence[:200])
        return unsupported
