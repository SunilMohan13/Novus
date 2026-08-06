#!/usr/bin/env python3
"""
Blue-green reindex planner for Weaviate.

Two reasons to reindex, with different consequences:

* An embedding-model change. Vectors are incomparable across models, so every
  object must be re-embedded. ``--target-dimension`` plans that.
* A schema change that adds properties. Weaviate can add the columns to a live
  collection, but it cannot populate them: the values were never sent, so they do
  not exist anywhere in Weaviate. Documents have to be re-processed from their
  source PDFs. ``--schema-migration`` plans and, importantly, *verifies* that.

The verification matters because a partially migrated collection fails quietly.
Chunks without ``parent_chunk_id`` skip small-to-big expansion, and chunks without
``page_number`` produce citations a Day-2 engineer cannot follow — in both cases
search still returns results, so nothing looks broken.

Usage:
  python scripts/blue_green_reindex.py --target-dimension 3072 --dry-run
  python scripts/blue_green_reindex.py --activate-build-id <build_id>
  python scripts/blue_green_reindex.py --schema-migration
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import urllib.error
import urllib.request
from typing import Any

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
logger = logging.getLogger("blue_green_reindex")

DEFAULT_WEAVIATE_URL = os.getenv("WEAVIATE_URL", "http://localhost:8080")
DEFAULT_CLASS = os.getenv("DEFAULT_CLASS_NAME", "DocChunk")

# Properties the redesigned PDF pipeline emits. Anything missing here means the
# collection predates the change and structural metadata is being discarded on
# insert, which is the failure mode this script exists to catch.
REQUIRED_PROPERTIES = (
    "section_title",
    "heading_path",
    "heading_level",
    "parent_chunk_id",
    "page_range",
    "page_number",
    "text_raw",
)

# Properties whose absence on an object degrades a specific feature. Used to report
# how much of the collection still needs re-ingesting.
COVERAGE_PROPERTIES = ("parent_chunk_id", "page_number", "section_title")

SAMPLE_SIZE = 500


def _auth_headers() -> dict[str, str]:
    """
    Attach the API key when the cluster has authentication enabled.

    Without this the script reports "schema unreachable" against a secured cluster,
    which reads as a connectivity problem rather than a missing credential.
    """
    api_key = os.getenv("WEAVIATE_API_KEY")
    return {"Authorization": f"Bearer {api_key}"} if api_key else {}


def _get_json(url: str) -> dict[str, Any]:
    request = urllib.request.Request(url, headers=_auth_headers())
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode())


def _post_graphql(weaviate_url: str, query: str) -> dict[str, Any]:
    request = urllib.request.Request(
        f"{weaviate_url.rstrip('/')}/v1/graphql",
        data=json.dumps({"query": query}).encode(),
        headers={"Content-Type": "application/json", **_auth_headers()},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.loads(response.read().decode())


def plan_reindex(target_dimension: int, dry_run: bool = True) -> dict[str, Any]:
    current = int(os.getenv("EMBEDDING_DIMENSION", "1536"))
    plan = {
        "current_dimension": current,
        "target_dimension": target_dimension,
        "steps": [
            "Create new collection version via collection-registry",
            "Set PRIMARY_EMBEDDING_MODEL=text-embedding-3-large",
            f"Set EMBEDDING_DIMENSION={target_dimension}",
            "Set DOCLING_TOKENIZER_MODEL to the same model, or chunk sizing will be "
            "budgeted against the wrong tokenizer",
            "Replay embedding_events from Kafka or re-upload corpus",
            "Run evals/retrieval_eval.py and evals/extraction_integrity.py against "
            "the new build, comparing to the baseline in evals/baseline/",
            "Activate new build via POST /collections/{logical}/activate/{build_id}",
            "Retire old collection version after validation window",
        ],
        "dry_run": dry_run,
    }
    return plan


def inspect_schema(weaviate_url: str, class_name: str) -> dict[str, Any]:
    """Report which of the pipeline's properties the live collection is missing."""
    schema = _get_json(f"{weaviate_url.rstrip('/')}/v1/schema/{class_name}")
    present = {prop.get("name") for prop in schema.get("properties") or []}
    return {
        "class": schema.get("class", class_name),
        "present_properties": sorted(p for p in REQUIRED_PROPERTIES if p in present),
        "missing_properties": sorted(p for p in REQUIRED_PROPERTIES if p not in present),
    }


def sample_property_coverage(
    weaviate_url: str, class_name: str, limit: int = SAMPLE_SIZE
) -> dict[str, Any]:
    """
    Estimate how many objects actually carry the structural fields.

    A present column with empty values is the state that looks migrated and is not,
    so schema inspection alone is not enough.
    """
    fields = "\n              ".join(COVERAGE_PROPERTIES)
    query = f"""
    {{
      Get {{
        {class_name}(limit: {limit}) {{
          {fields}
        }}
      }}
    }}
    """
    payload = _post_graphql(weaviate_url, query)
    if payload.get("errors"):
        # Most often because a column does not exist yet, in which case
        # inspect_schema already reported the real problem.
        return {"sampled": 0, "errors": payload["errors"]}

    objects = (payload.get("data", {}).get("Get", {}) or {}).get(class_name) or []
    coverage = {}
    for prop in COVERAGE_PROPERTIES:
        populated = sum(1 for obj in objects if obj.get(prop) not in (None, "", []))
        coverage[prop] = {
            "populated": populated,
            "ratio": round(populated / len(objects), 3) if objects else 0.0,
        }
    return {"sampled": len(objects), "coverage": coverage}


def plan_schema_migration(
    schema_report: dict[str, Any], coverage_report: dict[str, Any]
) -> dict[str, Any]:
    """Turn the two reports into the ordered work that remains."""
    steps: list[str] = []
    missing = schema_report.get("missing_properties") or []

    if missing:
        steps.append(
            "Restart weaviate-manager: it adds missing properties to an existing "
            f"collection on startup ({', '.join(missing)})"
        )

    coverage = coverage_report.get("coverage") or {}
    stale = [prop for prop, stats in coverage.items() if stats["ratio"] < 0.95]
    if stale or coverage_report.get("sampled", 0) == 0:
        steps.append(
            "Re-upload the source PDFs. The new fields cannot be backfilled in place: "
            "they were dropped before insert, so Weaviate never received the values"
        )
        steps.append(
            "Run evals/extraction_integrity.py on the re-ingested chunks and confirm "
            "metadata counters are at zero"
        )
    if not steps:
        steps.append("No action required: schema and object coverage are both current")

    return {
        "schema": schema_report,
        "object_coverage": coverage_report,
        "under_populated_properties": stale,
        "steps": steps,
        "migration_complete": not missing and not stale and coverage_report.get("sampled", 0) > 0,
    }


def _run_schema_migration(weaviate_url: str, class_name: str) -> int:
    try:
        schema_report = inspect_schema(weaviate_url, class_name)
    except (urllib.error.URLError, OSError, json.JSONDecodeError) as exc:
        logger.error("Could not read schema for %s from %s: %s", class_name, weaviate_url, exc)
        return 1

    try:
        coverage_report = sample_property_coverage(weaviate_url, class_name)
    except (urllib.error.URLError, OSError, json.JSONDecodeError) as exc:
        logger.warning("Could not sample objects, reporting schema only: %s", exc)
        coverage_report = {"sampled": 0, "error": str(exc)}

    plan = plan_schema_migration(schema_report, coverage_report)
    print(json.dumps(plan, indent=2))
    # Non-zero on an incomplete migration so this is usable as a deployment gate.
    return 0 if plan["migration_complete"] else 2


def main() -> int:
    parser = argparse.ArgumentParser(description="Blue-green reindex planner")
    parser.add_argument("--target-dimension", type=int, default=3072)
    parser.add_argument("--dry-run", action="store_true", default=True)
    parser.add_argument("--activate-build-id", default=None)
    parser.add_argument(
        "--schema-migration",
        action="store_true",
        help="Check the live collection for the PDF pipeline's structural properties",
    )
    parser.add_argument("--weaviate-url", default=DEFAULT_WEAVIATE_URL)
    parser.add_argument("--class-name", default=DEFAULT_CLASS)
    args = parser.parse_args()

    if args.schema_migration:
        return _run_schema_migration(args.weaviate_url, args.class_name)

    if args.activate_build_id:
        print(
            json.dumps(
                {
                    "action": "activate",
                    "build_id": args.activate_build_id,
                    "registry_url": os.getenv(
                        "COLLECTION_REGISTRY_URL", "http://collection-registry:8003"
                    ),
                },
                indent=2,
            )
        )
        return 0

    print(json.dumps(plan_reindex(args.target_dimension, args.dry_run), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
