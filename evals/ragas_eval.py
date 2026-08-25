#!/usr/bin/env python3
"""
RAGAS evaluation harness for Novus golden dataset.

Uses ragas faithfulness and answer_relevancy metrics when OPENAI_API_KEY is set.
Falls back to offline heuristic scoring when no API key is available.

Scope warning: this scores *answer* quality against ``golden_dataset.json``, whose
reference answers are synthetic placeholders. It is a smoke test, not a quality
gate, and it cannot detect a chunking or retrieval regression — a weaker chunk set
usually still yields a plausible-sounding synthesis. Use
``evals/retrieval_eval.py`` (Recall@k, MRR) and ``evals/extraction_integrity.py``
for that.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
GOLDEN_PATH = Path(__file__).resolve().parent / "golden_dataset.json"


def load_golden_dataset(path: Path = GOLDEN_PATH) -> list[dict[str, Any]]:
    with path.open(encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, list):
        raise ValueError("golden_dataset.json must contain a JSON array")
    return data


def offline_eval(samples: list[dict[str, Any]]) -> dict[str, float]:
    """
    Offline heuristic evaluation when no LLM API key is configured.

    Scores based on domain/intent keyword overlap between query and mock answer.
    """
    faithfulness_scores: list[float] = []
    relevancy_scores: list[float] = []

    for sample in samples:
        query = sample["query"].lower()
        domain = sample["expected_domain"].lower()
        intent = sample["expected_intent"].lower()
        answer = sample.get("reference_answer", "").lower()

        domain_hit = 1.0 if domain in query or domain in answer else 0.5
        intent_tokens = intent.replace("_", " ").split()
        intent_hits = sum(1 for token in intent_tokens if token in query or token in answer)
        intent_score = min(1.0, intent_hits / max(len(intent_tokens), 1))

        faithfulness_scores.append(min(1.0, 0.6 * domain_hit + 0.4 * intent_score))
        relevancy_scores.append(min(1.0, 0.5 * domain_hit + 0.5 * intent_score))

    n = len(samples)
    return {
        "faithfulness": sum(faithfulness_scores) / n,
        "answer_relevancy": sum(relevancy_scores) / n,
        "mode": "offline",
        "samples": n,
    }


def ragas_eval(samples: list[dict[str, Any]]) -> dict[str, Any]:
    """Run ragas metrics using configured LLM."""
    from datasets import Dataset
    from ragas import evaluate
    from ragas.metrics import answer_relevancy, faithfulness

    rows = []
    for sample in samples:
        rows.append(
            {
                "question": sample["query"],
                "answer": sample.get("reference_answer", ""),
                "contexts": sample.get("contexts", [sample.get("reference_answer", "")]),
                "ground_truth": sample.get("ground_truth", sample.get("reference_answer", "")),
            }
        )

    dataset = Dataset.from_list(rows)
    result = evaluate(
        dataset,
        metrics=[faithfulness, answer_relevancy],
    )
    scores = result.to_pandas()
    return {
        "faithfulness": float(scores["faithfulness"].mean()),
        "answer_relevancy": float(scores["answer_relevancy"].mean()),
        "mode": "ragas",
        "samples": len(samples),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Evaluate Novus RAG quality against golden dataset")
    parser.add_argument(
        "--dataset",
        type=Path,
        default=GOLDEN_PATH,
        help="Path to golden dataset JSON",
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Force offline heuristic evaluation",
    )
    args = parser.parse_args()

    samples = load_golden_dataset(args.dataset)
    use_ragas = bool(os.getenv("OPENAI_API_KEY")) and not args.offline

    if use_ragas:
        try:
            results = ragas_eval(samples)
        except ImportError as exc:
            print(f"ragas not installed, falling back to offline mode: {exc}", file=sys.stderr)
            results = offline_eval(samples)
    else:
        print("OPENAI_API_KEY not set — running offline heuristic evaluation", file=sys.stderr)
        results = offline_eval(samples)

    print(json.dumps(results, indent=2))

    # SLO gate: warn if below thresholds (documented targets)
    if results["faithfulness"] < 0.7 or results["answer_relevancy"] < 0.7:
        print(
            "WARNING: scores below SLO targets (faithfulness >= 0.7, answer_relevancy >= 0.7)",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
