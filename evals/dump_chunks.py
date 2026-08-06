#!/usr/bin/env python3
"""
Run the real PDF pipeline over local PDFs and dump chunks plus per-stage timings.

This is the baseline-capture tool. It calls ``PDFProcessor.process_pdf`` directly,
bypassing Kafka and MinIO, so a before/after comparison measures the pipeline and
nothing else. Stage timings are read out of the Prometheus registry the service
already populates via ``monitoring.record_docling_stage_duration``, rather than
being re-timed here, so the numbers match what production reports.

Must run where the service dependencies are installed:

    docker compose run --rm --entrypoint python pdf-processing-service \
        /app/evals/dump_chunks.py /app/evals/fixtures/corpus \
        --out /app/evals/baseline

Outputs, per input PDF:
  <name>.chunks.json   the chunk list as published to chunk_events
  <name>.timing.json   per-stage durations, page counts, text-coverage triage
and one combined ``summary.json``.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from pathlib import Path
from typing import Any

# The service package is importable as `app` from within its own directory.
SERVICE_ROOT = Path(__file__).resolve().parents[1] / "services" / "pdf-processing-service"
if SERVICE_ROOT.exists() and str(SERVICE_ROOT) not in sys.path:
    sys.path.insert(0, str(SERVICE_ROOT))

STAGE_METRIC_SUM = "pdf_processing_stage_duration_seconds_sum"
STAGE_METRIC_COUNT = "pdf_processing_stage_duration_seconds_count"


def read_stage_durations() -> dict[str, dict[str, float]]:
    """
    Snapshot cumulative per-stage timings from the Prometheus default registry.

    Returns {stage: {"sum": seconds, "count": observations}}. Cumulative values
    are differenced by the caller to isolate a single document.
    """
    from prometheus_client import REGISTRY

    stages: dict[str, dict[str, float]] = {}
    for metric in REGISTRY.collect():
        for sample in metric.samples:
            if sample.name not in (STAGE_METRIC_SUM, STAGE_METRIC_COUNT):
                continue
            stage = sample.labels.get("stage", "unknown")
            entry = stages.setdefault(stage, {"sum": 0.0, "count": 0.0})
            key = "sum" if sample.name == STAGE_METRIC_SUM else "count"
            entry[key] += sample.value
    return stages


def diff_stage_durations(
    before: dict[str, dict[str, float]],
    after: dict[str, dict[str, float]],
) -> dict[str, float]:
    """Seconds attributable to one document, per stage."""
    result: dict[str, float] = {}
    for stage, values in after.items():
        prior = before.get(stage, {"sum": 0.0})
        delta = values["sum"] - prior["sum"]
        if delta > 0:
            result[stage] = round(delta, 3)
    return result


def triage_pdf(path: Path) -> dict[str, Any]:
    """
    Cheap PyMuPDF ground truth about the source document.

    ``pages_with_zero_text`` is the number that makes silent OCR failures
    visible: a scanned document reports its full page count here and would
    otherwise be indistinguishable from a successfully processed one.
    """
    try:
        import fitz
    except ImportError:
        return {"error": "PyMuPDF unavailable"}

    with fitz.open(path) as doc:
        page_count = doc.page_count
        zero_text_pages = 0
        image_only_pages = 0
        total_chars = 0
        for page in doc:
            text = page.get_text().strip()
            total_chars += len(text)
            if not text:
                zero_text_pages += 1
                if page.get_images():
                    image_only_pages += 1
    return {
        "page_count": page_count,
        "pages_with_zero_text": zero_text_pages,
        "image_only_pages": image_only_pages,
        "extracted_chars": total_chars,
        "text_coverage": round((page_count - zero_text_pages) / page_count, 4) if page_count else 0.0,
    }


async def process_one(
    processor: Any,
    path: Path,
    *,
    tenant_id: str,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Process one PDF and return (chunks, timing record)."""
    pdf_bytes = path.read_bytes()
    metadata = {
        "pdf_name": path.name,
        "filename": path.name,
        "source": str(path),
        "tenant_id": tenant_id,
    }
    event_id = f"eval-{path.stem}"

    before = read_stage_durations()
    started = time.perf_counter()
    error: str | None = None
    chunks: list[dict[str, Any]] = []
    try:
        chunks = await processor.process_pdf(
            pdf_content=pdf_bytes,
            metadata=metadata,
            event_id=event_id,
            tenant_id=tenant_id,
        )
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
    wall_seconds = time.perf_counter() - started
    after = read_stage_durations()

    source = triage_pdf(path)
    page_count = source.get("page_count") or 0
    timing = {
        "fixture": path.name,
        "bytes": len(pdf_bytes),
        "wall_seconds": round(wall_seconds, 3),
        "stage_seconds": diff_stage_durations(before, after),
        "chunks": len(chunks),
        "seconds_per_page": round(wall_seconds / page_count, 4) if page_count else None,
        "source": source,
        "error": error,
    }
    # Stamp the event id so the integrity harness can group chunks per document
    # when measuring boundary overlap.
    for chunk in chunks:
        chunk.setdefault("event_id", event_id)
    return chunks, timing


async def run(paths: list[Path], out_dir: Path, tenant_id: str) -> int:
    from app.config import OptimizedSettings
    from app.services.pdf_processor import PDFProcessor

    settings = OptimizedSettings()
    processor = PDFProcessor(settings)
    await processor.initialize()

    out_dir.mkdir(parents=True, exist_ok=True)
    all_chunks: list[dict[str, Any]] = []
    timings: list[dict[str, Any]] = []

    for path in paths:
        print(f"processing {path.name} ...", flush=True)
        chunks, timing = await process_one(processor, path, tenant_id=tenant_id)
        timings.append(timing)
        all_chunks.extend(chunks)

        (out_dir / f"{path.stem}.chunks.json").write_text(
            json.dumps(chunks, indent=2, default=str), encoding="utf-8"
        )
        (out_dir / f"{path.stem}.timing.json").write_text(
            json.dumps(timing, indent=2), encoding="utf-8"
        )
        status = timing["error"] or f"{timing['chunks']} chunks"
        print(f"  {timing['wall_seconds']}s -> {status}", flush=True)

    (out_dir / "all_chunks.json").write_text(
        json.dumps(all_chunks, indent=2, default=str), encoding="utf-8"
    )
    total_pages = sum((t["source"].get("page_count") or 0) for t in timings)
    total_wall = sum(t["wall_seconds"] for t in timings)
    summary = {
        "documents": len(timings),
        "total_pages": total_pages,
        "total_wall_seconds": round(total_wall, 2),
        "mean_seconds_per_page": round(total_wall / total_pages, 4) if total_pages else None,
        "total_chunks": len(all_chunks),
        "documents_with_zero_chunks": [t["fixture"] for t in timings if t["chunks"] == 0],
        "documents_with_errors": [t["fixture"] for t in timings if t["error"]],
        "per_document": timings,
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    print(json.dumps({k: v for k, v in summary.items() if k != "per_document"}, indent=2))
    print(f"\nwrote {out_dir}/summary.json and per-document files")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Dump pipeline chunks and timings for local PDFs")
    parser.add_argument("input", type=Path, help="A PDF file or a directory of PDFs")
    parser.add_argument("--out", type=Path, required=True, help="Output directory")
    parser.add_argument("--tenant-id", default="eval", help="Tenant id to stamp on chunks")
    args = parser.parse_args(argv)

    if args.input.is_dir():
        paths = sorted(args.input.glob("*.pdf"))
    elif args.input.is_file():
        paths = [args.input]
    else:
        print(f"no such path: {args.input}", file=sys.stderr)
        return 2

    if not paths:
        print(f"no PDFs found in {args.input}", file=sys.stderr)
        return 2

    return asyncio.run(run(paths, args.out, args.tenant_id))


if __name__ == "__main__":
    raise SystemExit(main())
