#!/usr/bin/env python3
"""
Retrieval-quality harness: Recall@k and MRR against a labelled golden set.

This complements ``evals/ragas_eval.py``, which scores *answer* quality. Answer
quality cannot isolate a chunking regression, because a weaker chunk set often
still yields a plausible-sounding synthesis. Recall@k and MRR score the
retrieval step directly, which is what the PDF pipeline actually controls.

Two modes:

* ``--results``  score a pre-computed ranking file (no services required, used
  by unit tests and for replaying an earlier run);
* ``--endpoint`` query a running query-service ``POST /query`` and score live.

The golden set format is documented in ``evals/retrieval_golden_set.json``.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

GOLDEN_PATH = Path(__file__).resolve().parent / "retrieval_golden_set.json"
DEFAULT_K_VALUES = (1, 3, 5, 10)


class GoldenSetError(ValueError):
    """Raised when the golden set is structurally unusable."""


@dataclass(frozen=True)
class GoldenCase:
    """One labelled query and the chunk/document ids that should be retrieved."""

    case_id: str
    query: str
    relevant_ids: frozenset[str]
    tenant_id: str
    filters: dict[str, Any] | None = None
    notes: str | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any], *, default_tenant: str) -> GoldenCase:
        case_id = str(raw.get("id") or "").strip()
        query = str(raw.get("query") or "").strip()
        if not case_id:
            raise GoldenSetError("every case needs a non-empty 'id'")
        if not query:
            raise GoldenSetError(f"case {case_id}: 'query' must be non-empty")

        relevant = raw.get("relevant_chunk_ids") or raw.get("relevant_ids") or []
        if isinstance(relevant, str):
            relevant = [relevant]
        if not isinstance(relevant, list) or not relevant:
            raise GoldenSetError(
                f"case {case_id}: needs a non-empty 'relevant_chunk_ids' list; "
                "an unlabelled case cannot measure recall"
            )

        filters = raw.get("filters")
        if filters is not None and not isinstance(filters, dict):
            raise GoldenSetError(f"case {case_id}: 'filters' must be an object")

        return cls(
            case_id=case_id,
            query=query,
            relevant_ids=frozenset(str(item) for item in relevant),
            tenant_id=str(raw.get("tenant_id") or default_tenant),
            filters=filters,
            notes=raw.get("notes"),
        )


def load_golden_set(path: Path = GOLDEN_PATH, *, default_tenant: str = "default") -> list[GoldenCase]:
    """Load and validate the golden set, skipping template placeholder entries."""
    with path.open(encoding="utf-8") as handle:
        data = json.load(handle)

    if isinstance(data, dict):
        cases_raw = data.get("cases", [])
    elif isinstance(data, list):
        cases_raw = data
    else:
        raise GoldenSetError(f"{path}: expected a list or an object with 'cases'")

    cases: list[GoldenCase] = []
    for raw in cases_raw:
        if not isinstance(raw, dict):
            continue
        # The shipped file is a template; entries flagged as such are skipped so
        # the harness reports "0 usable cases" rather than a fake perfect score.
        if raw.get("template") is True:
            continue
        cases.append(GoldenCase.from_dict(raw, default_tenant=default_tenant))
    return cases


def recall_at_k(ranked_ids: Sequence[str], relevant: frozenset[str], k: int) -> float:
    """Fraction of the relevant set that appears in the top k results."""
    if not relevant:
        return 0.0
    hits = sum(1 for item in ranked_ids[:k] if item in relevant)
    return hits / len(relevant)


def hit_at_k(ranked_ids: Sequence[str], relevant: frozenset[str], k: int) -> float:
    """1.0 when at least one relevant item is in the top k."""
    return 1.0 if any(item in relevant for item in ranked_ids[:k]) else 0.0


def reciprocal_rank(ranked_ids: Sequence[str], relevant: frozenset[str]) -> float:
    """1/rank of the first relevant result, or 0.0 when none is retrieved."""
    for index, item in enumerate(ranked_ids, start=1):
        if item in relevant:
            return 1.0 / index
    return 0.0


@dataclass
class CaseResult:
    case_id: str
    query: str
    reciprocal_rank: float
    recall: dict[int, float]
    hit: dict[int, float]
    retrieved_count: int
    results_with_page: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "case_id": self.case_id,
            "query": self.query,
            "reciprocal_rank": round(self.reciprocal_rank, 4),
            "recall": {f"@{k}": round(v, 4) for k, v in sorted(self.recall.items())},
            "hit": {f"@{k}": v for k, v in sorted(self.hit.items())},
            "retrieved_count": self.retrieved_count,
            "results_with_page_number": self.results_with_page,
        }


def score_case(
    case: GoldenCase,
    ranked_ids: Sequence[str],
    *,
    k_values: Sequence[int] = DEFAULT_K_VALUES,
    results_with_page: int = 0,
) -> CaseResult:
    return CaseResult(
        case_id=case.case_id,
        query=case.query,
        reciprocal_rank=reciprocal_rank(ranked_ids, case.relevant_ids),
        recall={k: recall_at_k(ranked_ids, case.relevant_ids, k) for k in k_values},
        hit={k: hit_at_k(ranked_ids, case.relevant_ids, k) for k in k_values},
        retrieved_count=len(ranked_ids),
        results_with_page=results_with_page,
    )


def aggregate(results: Sequence[CaseResult], *, k_values: Sequence[int] = DEFAULT_K_VALUES) -> dict[str, Any]:
    """Mean metrics across cases, plus citation readiness."""
    if not results:
        return {"cases": 0, "usable": False}

    total_retrieved = sum(r.retrieved_count for r in results)
    total_with_page = sum(r.results_with_page for r in results)
    return {
        "cases": len(results),
        "usable": True,
        "mrr": round(statistics.fmean(r.reciprocal_rank for r in results), 4),
        "recall": {
            f"@{k}": round(statistics.fmean(r.recall[k] for r in results), 4) for k in k_values
        },
        "hit_rate": {
            f"@{k}": round(statistics.fmean(r.hit[k] for r in results), 4) for k in k_values
        },
        "citation_readiness": round(total_with_page / total_retrieved, 4) if total_retrieved else 0.0,
    }


def _extract_ids(results: Iterable[Any]) -> tuple[list[str], int]:
    """
    Pull chunk ids and count page-attributed results from a /query response.

    Returns (ranked_ids, results_with_page_number). The page count is how we
    detect the metadata defect end-to-end: if the pipeline is dropping
    page_number, this stays at zero even when recall looks acceptable.
    """
    ranked: list[str] = []
    with_page = 0
    for item in results:
        if isinstance(item, dict):
            identifier = item.get("chunk_id") or item.get("id") or item.get("_id")
            if identifier is not None:
                ranked.append(str(identifier))
            page = item.get("page_number")
            if page is None and isinstance(item.get("metadata"), dict):
                page = item["metadata"].get("page_number")
            if page is not None:
                with_page += 1
        elif item is not None:
            ranked.append(str(item))
    return ranked, with_page


def run_offline(cases: Sequence[GoldenCase], results_path: Path, k_values: Sequence[int]) -> list[CaseResult]:
    """Score a pre-computed {case_id: [chunk_id, ...]} ranking file."""
    with results_path.open(encoding="utf-8") as handle:
        payload = json.load(handle)
    if not isinstance(payload, dict):
        raise ValueError(f"{results_path}: expected an object keyed by case id")

    scored: list[CaseResult] = []
    for case in cases:
        entry = payload.get(case.case_id, [])
        if isinstance(entry, dict):
            entry = entry.get("results", [])
        ranked, with_page = _extract_ids(entry if isinstance(entry, list) else [])
        scored.append(score_case(case, ranked, k_values=k_values, results_with_page=with_page))
    return scored


def run_live(
    cases: Sequence[GoldenCase],
    endpoint: str,
    *,
    k_values: Sequence[int],
    top_k: int,
    token: str | None,
    timeout: float,
) -> list[CaseResult]:
    """Score against a running query-service."""
    import httpx

    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"

    scored: list[CaseResult] = []
    with httpx.Client(timeout=timeout, headers=headers) as client:
        for case in cases:
            body: dict[str, Any] = {
                "query": case.query,
                "tenant_id": case.tenant_id,
                "top_k": top_k,
                # Synthesis is skipped: it costs an LLM call and cannot change
                # the ranking we are measuring.
                "synthesize": False,
            }
            if case.filters:
                body["filters"] = case.filters

            try:
                response = client.post(endpoint, json=body)
                response.raise_for_status()
                ranked, with_page = _extract_ids(response.json().get("results", []))
            except Exception as exc:
                print(f"case {case.case_id}: query failed ({exc})", file=sys.stderr)
                ranked, with_page = [], 0
            scored.append(score_case(case, ranked, k_values=k_values, results_with_page=with_page))
    return scored


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Score retrieval quality (Recall@k, MRR)")
    parser.add_argument("--dataset", type=Path, default=GOLDEN_PATH)
    parser.add_argument("--results", type=Path, default=None, help="Pre-computed rankings JSON")
    parser.add_argument(
        "--endpoint",
        default=None,
        help="query-service /query URL, e.g. http://localhost:8002/query",
    )
    parser.add_argument("--tenant-id", default="default", help="Fallback tenant for cases without one")
    parser.add_argument("--top-k", type=int, default=10)
    parser.add_argument("--timeout", type=float, default=60.0)
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument("--baseline", type=Path, default=None, help="Earlier report to compare against")
    parser.add_argument(
        "--min-mrr",
        type=float,
        default=None,
        help="Exit non-zero if MRR falls below this (regression gate)",
    )
    parser.add_argument(
        "--min-recall-at-5",
        type=float,
        default=None,
        help="Exit non-zero if Recall@5 falls below this (regression gate)",
    )
    parser.add_argument("--per-case", action="store_true", help="Include per-case detail in output")
    args = parser.parse_args(list(argv) if argv is not None else None)

    if bool(args.results) == bool(args.endpoint):
        parser.error("provide exactly one of --results or --endpoint")

    cases = load_golden_set(args.dataset, default_tenant=args.tenant_id)
    if not cases:
        print(
            f"No usable cases in {args.dataset}. The shipped file is a template: replace the "
            "placeholder entries with real labelled queries before trusting any score.",
            file=sys.stderr,
        )
        return 2

    k_values = tuple(sorted({1, 3, 5, 10, args.top_k}))
    if args.results:
        scored = run_offline(cases, args.results, k_values)
    else:
        token = os.getenv("NOVUS_EVAL_TOKEN")
        scored = run_live(
            cases,
            args.endpoint,
            k_values=k_values,
            top_k=args.top_k,
            token=token,
            timeout=args.timeout,
        )

    summary = aggregate(scored, k_values=k_values)
    payload: dict[str, Any] = {"summary": summary}
    if args.per_case:
        payload["cases"] = [result.to_dict() for result in scored]
    print(json.dumps(payload, indent=2))

    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    if args.baseline and args.baseline.exists():
        baseline = json.loads(args.baseline.read_text(encoding="utf-8")).get("summary", {})
        print("\nchange vs baseline:", file=sys.stderr)
        print(f"  mrr: {baseline.get('mrr')} -> {summary.get('mrr')}", file=sys.stderr)
        for key, value in summary.get("recall", {}).items():
            print(
                f"  recall{key}: {baseline.get('recall', {}).get(key)} -> {value}",
                file=sys.stderr,
            )

    exit_code = 0
    if args.min_mrr is not None and summary.get("mrr", 0.0) < args.min_mrr:
        print(
            f"FAIL: MRR {summary.get('mrr')} below floor {args.min_mrr}",
            file=sys.stderr,
        )
        exit_code = 1
    if args.min_recall_at_5 is not None:
        recall5 = summary.get("recall", {}).get("@5", 0.0)
        if recall5 < args.min_recall_at_5:
            print(
                f"FAIL: Recall@5 {recall5} below floor {args.min_recall_at_5}",
                file=sys.stderr,
            )
            exit_code = 1
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
