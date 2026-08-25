"""
Reciprocal Rank Fusion (RRF) for hybrid retrieval result merging.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any


def reciprocal_rank_fusion(
    ranked_lists: Iterable[list[dict[str, Any]]],
    *,
    k: int = 60,
    id_key: str = "chunk_id",
    score_key: str = "rrf_score",
    top_n: int | None = None,
) -> list[dict[str, Any]]:
    """
    Merge multiple ranked result lists using Reciprocal Rank Fusion.

    Each result dict must contain ``id_key`` for deduplication.
    """
    scores: dict[str, float] = {}
    items: dict[str, dict[str, Any]] = {}

    for result_list in ranked_lists:
        for rank, item in enumerate(result_list, start=1):
            item_id = item.get(id_key) or item.get("id") or item.get("_id")
            if not item_id:
                continue
            item_id = str(item_id)
            scores[item_id] = scores.get(item_id, 0.0) + 1.0 / (k + rank)
            if item_id not in items:
                items[item_id] = dict(item)

    fused: list[dict[str, Any]] = []
    for item_id, rrf_score in sorted(scores.items(), key=lambda x: x[1], reverse=True):
        merged = dict(items[item_id])
        merged[score_key] = rrf_score
        merged["final_score"] = rrf_score
        fused.append(merged)

    if top_n is not None:
        return fused[:top_n]
    return fused
