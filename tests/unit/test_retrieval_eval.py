"""
Tests for the retrieval-quality harness (Recall@k, MRR).

Also pins the behaviour that an unpopulated golden set reports zero usable cases
rather than a perfect score, because a silently-passing eval is worse than none.
"""

from __future__ import annotations

import json

import pytest

from evals.retrieval_eval import (
    GOLDEN_PATH,
    GoldenCase,
    GoldenSetError,
    aggregate,
    hit_at_k,
    load_golden_set,
    recall_at_k,
    reciprocal_rank,
    run_offline,
    score_case,
)


def _case(relevant: list[str]) -> GoldenCase:
    return GoldenCase(
        case_id="t1",
        query="interface flapping after upgrade",
        relevant_ids=frozenset(relevant),
        tenant_id="day2",
    )


class TestMetrics:
    def test_recall_at_k_partial(self):
        ranked = ["a", "x", "b", "y"]
        assert recall_at_k(ranked, frozenset({"a", "b", "c"}), 2) == pytest.approx(1 / 3)
        assert recall_at_k(ranked, frozenset({"a", "b", "c"}), 4) == pytest.approx(2 / 3)

    def test_recall_at_k_no_relevant_is_zero(self):
        assert recall_at_k(["a"], frozenset(), 5) == 0.0

    def test_hit_at_k(self):
        assert hit_at_k(["x", "y", "a"], frozenset({"a"}), 3) == 1.0
        assert hit_at_k(["x", "y", "a"], frozenset({"a"}), 2) == 0.0

    def test_reciprocal_rank_uses_first_hit(self):
        assert reciprocal_rank(["x", "a", "b"], frozenset({"a", "b"})) == pytest.approx(0.5)

    def test_reciprocal_rank_zero_when_missing(self):
        assert reciprocal_rank(["x", "y"], frozenset({"a"})) == 0.0

    def test_perfect_ranking_scores_one(self):
        case = _case(["a"])
        result = score_case(case, ["a", "b", "c"], k_values=(1, 5))
        assert result.reciprocal_rank == 1.0
        assert result.recall[1] == 1.0

    def test_empty_ranking_scores_zero(self):
        result = score_case(_case(["a"]), [], k_values=(1, 5))
        assert result.reciprocal_rank == 0.0
        assert result.recall[5] == 0.0


class TestAggregate:
    def test_aggregate_means_across_cases(self):
        good = score_case(_case(["a"]), ["a"], k_values=(1, 5), results_with_page=1)
        bad = score_case(_case(["b"]), ["z"], k_values=(1, 5), results_with_page=0)
        summary = aggregate([good, bad], k_values=(1, 5))
        assert summary["cases"] == 2
        assert summary["mrr"] == pytest.approx(0.5)
        assert summary["recall"]["@5"] == pytest.approx(0.5)
        assert summary["citation_readiness"] == pytest.approx(0.5)

    def test_aggregate_of_nothing_is_marked_unusable(self):
        assert aggregate([])["usable"] is False


class TestGoldenSet:
    def test_shipped_template_yields_no_usable_cases(self):
        # The shipped file is a schema template. It must not silently score.
        assert load_golden_set(GOLDEN_PATH) == []

    def test_case_requires_labels(self):
        with pytest.raises(GoldenSetError, match="relevant_chunk_ids"):
            GoldenCase.from_dict({"id": "x", "query": "q"}, default_tenant="t")

    def test_case_requires_query(self):
        with pytest.raises(GoldenSetError, match="query"):
            GoldenCase.from_dict({"id": "x", "relevant_chunk_ids": ["c"]}, default_tenant="t")

    def test_case_requires_id(self):
        with pytest.raises(GoldenSetError, match="id"):
            GoldenCase.from_dict({"query": "q", "relevant_chunk_ids": ["c"]}, default_tenant="t")

    def test_valid_case_parses(self, tmp_path):
        path = tmp_path / "golden.json"
        path.write_text(
            json.dumps(
                {
                    "cases": [
                        {
                            "id": "R-1",
                            "query": "0x80070005 on registration",
                            "relevant_chunk_ids": ["c1", "c2"],
                            "tenant_id": "day2",
                        }
                    ]
                }
            ),
            encoding="utf-8",
        )
        cases = load_golden_set(path)
        assert len(cases) == 1
        assert cases[0].relevant_ids == frozenset({"c1", "c2"})
        assert cases[0].tenant_id == "day2"


class TestOfflineScoring:
    def test_scores_precomputed_rankings(self, tmp_path):
        golden = tmp_path / "golden.json"
        golden.write_text(
            json.dumps(
                {
                    "cases": [
                        {"id": "A", "query": "q1", "relevant_chunk_ids": ["c1"]},
                        {"id": "B", "query": "q2", "relevant_chunk_ids": ["c9"]},
                    ]
                }
            ),
            encoding="utf-8",
        )
        results = tmp_path / "results.json"
        results.write_text(
            json.dumps(
                {
                    "A": [{"chunk_id": "c1", "page_number": 4}],
                    "B": [{"chunk_id": "c2"}, {"chunk_id": "c3"}],
                }
            ),
            encoding="utf-8",
        )
        cases = load_golden_set(golden)
        scored = run_offline(cases, results, (1, 5))
        summary = aggregate(scored, k_values=(1, 5))
        assert summary["mrr"] == pytest.approx(0.5)
        # Only one of the three returned results carried a page number.
        assert summary["citation_readiness"] == pytest.approx(1 / 3, abs=1e-4)

    def test_missing_case_in_results_scores_zero(self, tmp_path):
        golden = tmp_path / "golden.json"
        golden.write_text(
            json.dumps({"cases": [{"id": "A", "query": "q", "relevant_chunk_ids": ["c1"]}]}),
            encoding="utf-8",
        )
        results = tmp_path / "results.json"
        results.write_text("{}", encoding="utf-8")
        scored = run_offline(load_golden_set(golden), results, (1, 5))
        assert scored[0].reciprocal_rank == 0.0
