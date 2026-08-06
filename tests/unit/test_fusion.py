"""Unit tests for Reciprocal Rank Fusion (RRF)."""

from __future__ import annotations

from fusion import reciprocal_rank_fusion


def _item(chunk_id: str, score: float = 0.0) -> dict:
    return {"chunk_id": chunk_id, "content": f"content-{chunk_id}", "score": score}


def test_rrf_merges_two_lists_with_shared_top_item() -> None:
    dense = [_item("a", 0.9), _item("b", 0.8), _item("c", 0.7)]
    sparse = [_item("b", 5.0), _item("a", 4.0), _item("d", 3.0)]

    fused = reciprocal_rank_fusion([dense, sparse], k=60, top_n=4)

    top_ids = {r["chunk_id"] for r in fused[:2]}
    assert top_ids == {"a", "b"}
    assert [r["chunk_id"] for r in fused] == ["a", "b", "c", "d"]
    assert fused[0]["rrf_score"] == fused[1]["rrf_score"]


def test_rrf_respects_top_n() -> None:
    lists = [[_item("x"), _item("y"), _item("z")]]
    fused = reciprocal_rank_fusion(lists, top_n=2)
    assert len(fused) == 2


def test_rrf_skips_items_without_id() -> None:
    lists = [[{"content": "no id"}], [_item("valid")]]
    fused = reciprocal_rank_fusion(lists)
    assert len(fused) == 1
    assert fused[0]["chunk_id"] == "valid"


def test_rrf_uses_id_fallback_keys() -> None:
    lists = [[{"id": "fallback-id", "content": "x"}]]
    fused = reciprocal_rank_fusion(lists, id_key="chunk_id")
    assert fused[0]["id"] == "fallback-id"
    assert fused[0]["rrf_score"] > 0


def test_rrf_smaller_k_increases_rank_gap() -> None:
    lists = [[_item("a"), _item("b")], [_item("b"), _item("a")]]
    fused_k60 = reciprocal_rank_fusion(lists, k=60)
    fused_k1 = reciprocal_rank_fusion(lists, k=1)
    assert fused_k1[0]["rrf_score"] > fused_k60[0]["rrf_score"]
