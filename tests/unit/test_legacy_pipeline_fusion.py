"""
Tests for the legacy (non-LangGraph) retrieval path.

The legacy pipeline still runs whenever ENABLE_LANGGRAPH is off, so its
fusion and reranking must match the LangGraph path: Reciprocal Rank Fusion
rather than hand-tuned score weights, and a cross-encoder rather than
heuristic score boosting.
"""

from __future__ import annotations

import sys
import types
from typing import Any
from unittest.mock import patch

import pytest


def _install_shared_stubs() -> None:
    """Expose services/shared modules under the novus_shared namespace."""
    if "novus_shared.fusion" in sys.modules:
        return

    import fusion as fusion_mod
    import reranker as reranker_mod

    pkg = types.ModuleType("novus_shared")
    pkg.__path__ = []  # type: ignore[attr-defined]
    sys.modules.setdefault("novus_shared", pkg)
    sys.modules["novus_shared.fusion"] = fusion_mod
    sys.modules["novus_shared.reranker"] = reranker_mod


_install_shared_stubs()

from fusion import reciprocal_rank_fusion  # noqa: E402


def _chunk(chunk_id: str, score: float = 0.5, **extra: Any) -> dict[str, Any]:
    item = {"chunk_id": chunk_id, "text": f"text-{chunk_id}", "score": score}
    item.update(extra)
    return item


def _combine(
    vector: list[dict[str, Any]],
    expanded: list[dict[str, Any]],
    contexts: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Mirror of GraphAugmentedRetrieval._combine_and_rank_results."""
    for r in vector:
        r["result_type"] = "primary_vector"
    for r in expanded:
        r["result_type"] = "graph_expanded"
    for r in contexts:
        r["result_type"] = "document_context"

    ordered_expanded = sorted(expanded, key=lambda r: r.get("path_distance", 1))
    ranked_lists = [lst for lst in (vector, ordered_expanded, contexts) if lst]
    if not ranked_lists:
        return []
    return reciprocal_rank_fusion(ranked_lists, top_n=20)


class TestCombineAndRank:
    def test_item_in_multiple_lists_outranks_single_list_item(self) -> None:
        # A chunk found by both vector and graph retrieval is more likely
        # relevant than a chunk found by only one, regardless of raw score.
        vector = [_chunk("shared", 0.6), _chunk("vector_only", 0.99)]
        expanded = [_chunk("shared", 0.4, path_distance=1)]

        fused = _combine(vector, expanded, [])

        assert fused[0]["chunk_id"] == "shared"

    def test_closer_graph_hops_rank_above_distant_ones(self) -> None:
        expanded = [
            _chunk("far", 0.9, path_distance=3),
            _chunk("near", 0.9, path_distance=1),
        ]

        fused = _combine([], expanded, [])

        assert [r["chunk_id"] for r in fused] == ["near", "far"]

    def test_empty_inputs_return_empty(self) -> None:
        assert _combine([], [], []) == []

    def test_results_are_tagged_with_origin(self) -> None:
        fused = _combine([_chunk("v")], [_chunk("g")], [_chunk("d")])
        assert {r["result_type"] for r in fused} == {
            "primary_vector",
            "graph_expanded",
            "document_context",
        }

    def test_output_is_capped(self) -> None:
        many = [_chunk(f"c{i}") for i in range(50)]
        assert len(_combine(many, [], [])) == 20


def _merge(
    vector: list[dict[str, Any]],
    graph: list[dict[str, Any]],
    fulltext: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Mirror of ParallelRetrievalOptimizer._merge_parallel_results."""
    for r in vector:
        r["merge_source"] = "vector_primary"
    for r in graph:
        r["merge_source"] = "graph_secondary"
    for r in fulltext:
        r["merge_source"] = "fulltext_tertiary"

    ranked_lists = [lst for lst in (vector, graph, fulltext) if lst]
    if not ranked_lists:
        return []
    return reciprocal_rank_fusion(ranked_lists, top_n=20)


class TestMergeParallelResults:
    def test_no_score_normalization_needed_across_backends(self) -> None:
        # BM25 scores are unbounded while cosine scores are 0..1. RRF ranks
        # by position, so the two never need to be put on a common scale.
        vector = [_chunk("v1", 0.95)]
        fulltext = [_chunk("f1", 42.0)]

        fused = _merge(vector, [], fulltext)

        assert {r["chunk_id"] for r in fused} == {"v1", "f1"}
        assert fused[0]["rrf_score"] == fused[1]["rrf_score"]

    def test_consensus_across_all_three_backends_wins(self) -> None:
        vector = [_chunk("z", 0.1), _chunk("a", 0.9)]
        graph = [_chunk("z", 0.1)]
        fulltext = [_chunk("z", 0.1)]

        fused = _merge(vector, graph, fulltext)

        assert fused[0]["chunk_id"] == "z"

    def test_deduplicates_by_chunk_id(self) -> None:
        fused = _merge([_chunk("dup")], [_chunk("dup")], [_chunk("dup")])
        assert len(fused) == 1


class TestCrossEncoderRerank:
    """SemanticReranker must prefer the cross-encoder over heuristics."""

    @pytest.mark.asyncio
    async def test_cross_encoder_result_is_used_when_available(self) -> None:
        from reranker import rerank_with_cross_encoder

        docs = [_chunk("low"), _chunk("high")]

        with patch("reranker._load_cross_encoder") as load:
            load.return_value.predict.return_value = [0.1, 0.9]
            out = await rerank_with_cross_encoder("query", docs, content_key="text")

        assert out[0]["chunk_id"] == "high"
        assert out[0]["cross_encoder_score"] == pytest.approx(0.9)

    @pytest.mark.asyncio
    async def test_falls_back_to_base_order_when_model_missing(self) -> None:
        from reranker import rerank_with_cross_encoder

        docs = [_chunk("a"), _chunk("b")]

        with patch("reranker._load_cross_encoder", side_effect=RuntimeError("no model")):
            out = await rerank_with_cross_encoder("q", docs, content_key="text")

        # Order preserved and no cross-encoder score attached, which is the
        # signal the caller uses to fall back to heuristic reranking.
        assert [d["chunk_id"] for d in out] == ["a", "b"]
        assert "cross_encoder_score" not in out[0]

    @pytest.mark.asyncio
    async def test_empty_input_short_circuits(self) -> None:
        from reranker import rerank_with_cross_encoder

        assert await rerank_with_cross_encoder("q", []) == []
