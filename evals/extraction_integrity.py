#!/usr/bin/env python3
"""
Extraction-integrity checks for pdf-processing-service chunk output.

These checks are deliberately independent of Docling and of the service code so
that the same harness can score a "before" and an "after" run and be trusted by
both. Input is the chunk list the service publishes to ``chunk_events`` (see
``evals/dump_chunks.py`` to produce it).

The counters exist to make three specific regressions impossible to ship
unnoticed:

* structural metadata silently becoming ``None`` (page_number, section_title,
  heading_level), which breaks citations and the ArangoDB section/page edges;
* chunk overlap silently being zero, which strands context at chunk boundaries;
* markdown tables being split away from their header row, which leaves
  retrieved numbers with no column names.

Run as ``python -m evals.extraction_integrity <chunks.json> [--baseline b.json]``.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

# A markdown table body row: at least two pipe-delimited cells.
_TABLE_ROW_RE = re.compile(r"^\s*\|.*\|.*$", re.MULTILINE)
# A markdown header separator: |---|:--:| etc.
_TABLE_SEPARATOR_RE = re.compile(r"^\s*\|[\s:|-]*-[\s:|-]*\|\s*$", re.MULTILINE)

# Patterns that mark short text as high-signal for a Day-2 troubleshooting
# corpus. A bare error code is one of the most valuable retrieval keys we have,
# so dropping it as "too short" is a correctness bug, not a tuning choice.
_HIGH_SIGNAL_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\b0x[0-9A-Fa-f]{4,}\b"),                     # 0x80070005
    re.compile(r"%[A-Z][A-Z0-9_]+-\d+-[A-Z0-9_]+"),           # %LINK-3-UPDOWN
    re.compile(r"\b[A-Z]{2,}[a-z]{0,4}-?\d{2,}\b"),            # CSCvz12345 / INC-4471
    re.compile(r"\b(?:ERR|ERROR|FAULT|ALARM)[-_ ]?\d+\b", re.I),
    re.compile(r"^\s*(?:#|\$|>)\s*\S+", re.MULTILINE),         # CLI prompt lines
)

DEFAULT_MIN_OVERLAP_TOKENS = 8


def _is_missing(value: Any) -> bool:
    """Treat None, empty string and empty collections as absent."""
    if value is None:
        return True
    if isinstance(value, str):
        return not value.strip()
    if isinstance(value, (list, tuple, dict, set)):
        return len(value) == 0
    return False


def _words(text: str) -> list[str]:
    return text.split()


def looks_high_signal(text: str) -> bool:
    """Whether a short chunk carries an identifier worth retrieving on."""
    return any(pattern.search(text) for pattern in _HIGH_SIGNAL_PATTERNS)


def table_row_count(text: str) -> int:
    """Number of markdown table rows, excluding the header separator."""
    rows = _TABLE_ROW_RE.findall(text)
    return sum(1 for row in rows if not _TABLE_SEPARATOR_RE.match(row))


def has_table_header(text: str) -> bool:
    return bool(_TABLE_SEPARATOR_RE.search(text))


def shared_boundary_tokens(previous: str, current: str, max_window: int = 200) -> int:
    """
    Length, in whitespace tokens, of the longest suffix of ``previous`` that is
    also a prefix of ``current``.

    This measures overlap as actually realised in the output rather than as
    configured, which is the point: the configured value has been ignored.
    """
    prev_words = _words(previous)[-max_window:]
    curr_words = _words(current)[:max_window]
    if not prev_words or not curr_words:
        return 0

    limit = min(len(prev_words), len(curr_words))
    for size in range(limit, 0, -1):
        if prev_words[-size:] == curr_words[:size]:
            return size
    return 0


@dataclass
class IntegrityReport:
    """Aggregated integrity counters for one chunk set."""

    total_chunks: int = 0
    empty_text: int = 0
    duplicate_text: int = 0

    # Structural metadata presence, tracked separately at the top level and
    # inside `metadata` because weaviate-manager reads the former while
    # arangodb-updater reads the latter.
    top_level_present: dict[str, int] = field(default_factory=dict)
    nested_present: dict[str, int] = field(default_factory=dict)

    # Overlap between consecutive chunks of the same document.
    adjacent_pairs: int = 0
    overlapping_pairs: int = 0
    overlap_token_total: int = 0

    # Table integrity.
    chunks_with_table_rows: int = 0
    tables_missing_header: int = 0

    # Short-chunk handling.
    short_chunks: int = 0
    short_high_signal_chunks: int = 0

    token_count_present: int = 0
    page_numbers_seen: set[int] = field(default_factory=set)

    # Optional, supplied by the extraction driver rather than derived here.
    source_page_count: int | None = None
    pages_with_zero_text: int | None = None

    def _ratio(self, numerator: int, denominator: int | None = None) -> float:
        denom = self.total_chunks if denominator is None else denominator
        return round(numerator / denom, 4) if denom else 0.0

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "total_chunks": self.total_chunks,
            "empty_text_ratio": self._ratio(self.empty_text),
            "duplicate_text_ratio": self._ratio(self.duplicate_text),
            "token_count_coverage": self._ratio(self.token_count_present),
            "top_level_coverage": {
                key: self._ratio(count) for key, count in sorted(self.top_level_present.items())
            },
            "nested_metadata_coverage": {
                key: self._ratio(count) for key, count in sorted(self.nested_present.items())
            },
            "overlap": {
                "adjacent_pairs": self.adjacent_pairs,
                "pairs_with_overlap_ratio": self._ratio(self.overlapping_pairs, self.adjacent_pairs),
                "mean_overlap_tokens": (
                    round(self.overlap_token_total / self.adjacent_pairs, 2)
                    if self.adjacent_pairs
                    else 0.0
                ),
            },
            "tables": {
                "chunks_with_table_rows": self.chunks_with_table_rows,
                "missing_header_ratio": self._ratio(
                    self.tables_missing_header, self.chunks_with_table_rows
                ),
            },
            "short_chunks": {
                "count": self.short_chunks,
                "high_signal_count": self.short_high_signal_chunks,
            },
            "distinct_pages_attributed": len(self.page_numbers_seen),
        }
        if self.source_page_count is not None:
            payload["source_page_count"] = self.source_page_count
            payload["page_attribution_ratio"] = self._ratio(
                len(self.page_numbers_seen), self.source_page_count
            )
        if self.pages_with_zero_text is not None:
            payload["pages_with_zero_text"] = self.pages_with_zero_text
        return payload


# Fields we require, and where each consumer reads them from.
TOP_LEVEL_FIELDS = ("chunk_id", "text", "page_number", "section_title", "heading_level", "chunk_type")
NESTED_FIELDS = ("page_number", "section_title", "heading_level", "heading_path", "parent_chunk_id")


def analyse_chunks(
    chunks: Sequence[dict[str, Any]],
    *,
    min_text_length: int = 50,
    min_overlap_tokens: int = DEFAULT_MIN_OVERLAP_TOKENS,
    source_page_count: int | None = None,
    pages_with_zero_text: int | None = None,
) -> IntegrityReport:
    """Score a chunk list against the integrity expectations above."""
    report = IntegrityReport(
        total_chunks=len(chunks),
        source_page_count=source_page_count,
        pages_with_zero_text=pages_with_zero_text,
    )
    report.top_level_present = {key: 0 for key in TOP_LEVEL_FIELDS}
    report.nested_present = {key: 0 for key in NESTED_FIELDS}

    seen_text: set[str] = set()
    previous_text_by_doc: dict[str, str] = {}

    for chunk in chunks:
        text = chunk.get("text") or ""
        metadata = chunk.get("metadata") or {}
        if not isinstance(metadata, dict):
            metadata = {}

        if not text.strip():
            report.empty_text += 1

        normalised = text.strip().lower()
        if normalised and normalised in seen_text:
            report.duplicate_text += 1
        seen_text.add(normalised)

        for key in TOP_LEVEL_FIELDS:
            if not _is_missing(chunk.get(key)):
                report.top_level_present[key] += 1
        for key in NESTED_FIELDS:
            if not _is_missing(metadata.get(key)):
                report.nested_present[key] += 1

        if not _is_missing(chunk.get("token_count")):
            report.token_count_present += 1

        page = chunk.get("page_number")
        if isinstance(page, int):
            report.page_numbers_seen.add(page)

        rows = table_row_count(text)
        if rows:
            report.chunks_with_table_rows += 1
            if not has_table_header(text):
                report.tables_missing_header += 1

        if len(text.strip()) < min_text_length:
            report.short_chunks += 1
            if looks_high_signal(text):
                report.short_high_signal_chunks += 1

        # Overlap is only meaningful between consecutive chunks of one document.
        doc_key = str(chunk.get("event_id") or metadata.get("doc_id") or "unknown")
        previous = previous_text_by_doc.get(doc_key)
        if previous:
            report.adjacent_pairs += 1
            shared = shared_boundary_tokens(previous, text)
            report.overlap_token_total += shared
            if shared >= min_overlap_tokens:
                report.overlapping_pairs += 1
        previous_text_by_doc[doc_key] = text

    return report


def load_chunks(path: Path) -> list[dict[str, Any]]:
    """
    Load chunks from a JSON array, a ``{"chunks": [...]}`` object, or JSONL.

    Accepting all three keeps the harness usable against both a raw Kafka
    payload capture and the dump script's output.
    """
    raw = path.read_text(encoding="utf-8").strip()
    if not raw:
        return []

    if raw.startswith("["):
        data = json.loads(raw)
    elif raw.startswith("{"):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return [json.loads(line) for line in raw.splitlines() if line.strip()]
        if isinstance(parsed, dict):
            data = parsed.get("chunks", parsed.get("embedded_chunks", []))
        else:
            data = parsed
    else:
        data = [json.loads(line) for line in raw.splitlines() if line.strip()]

    if not isinstance(data, list):
        raise ValueError(f"{path}: expected a list of chunks")
    return [item for item in data if isinstance(item, dict)]


# Minimum acceptable coverage once Phase 1 lands. Before Phase 1 these fail,
# which is the intended signal.
COVERAGE_GATES: dict[str, float] = {
    "page_number": 0.95,
    "section_title": 0.80,
    "heading_level": 0.80,
}


def evaluate_gates(report: IntegrityReport) -> list[str]:
    """Return human-readable gate failures; empty means the run passes."""
    failures: list[str] = []
    if report.total_chunks == 0:
        return ["no chunks produced at all"]

    payload = report.to_dict()
    for field_name, threshold in COVERAGE_GATES.items():
        top = payload["top_level_coverage"].get(field_name, 0.0)
        if top < threshold:
            failures.append(
                f"top-level {field_name} coverage {top:.2%} below required {threshold:.0%}"
            )
        nested = payload["nested_metadata_coverage"].get(field_name, 0.0)
        if nested < threshold:
            failures.append(
                f"metadata.{field_name} coverage {nested:.2%} below required {threshold:.0%}"
            )

    if payload["tables"]["chunks_with_table_rows"] and payload["tables"]["missing_header_ratio"] > 0.05:
        failures.append(
            f"{payload['tables']['missing_header_ratio']:.2%} of table chunks lost their header row"
        )
    if payload["empty_text_ratio"] > 0.0:
        failures.append(f"{payload['empty_text_ratio']:.2%} of chunks have empty text")
    return failures


def _diff(current: dict[str, Any], baseline: dict[str, Any], prefix: str = "") -> list[str]:
    """Flatten a numeric comparison between two reports for readable output."""
    lines: list[str] = []
    for key, value in current.items():
        label = f"{prefix}{key}"
        base = baseline.get(key) if isinstance(baseline, dict) else None
        if isinstance(value, dict):
            lines.extend(_diff(value, base or {}, prefix=f"{label}."))
        elif isinstance(value, (int, float)) and isinstance(base, (int, float)):
            delta = value - base
            marker = "" if abs(delta) < 1e-9 else (" +" if delta > 0 else " ")
            lines.append(f"  {label}: {base} -> {value}{marker}{'' if not marker.strip() else f'{delta:+.4f}'}")
    return lines


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Score pdf-processing-service chunk output for extraction integrity",
    )
    parser.add_argument("chunks", type=Path, help="JSON/JSONL file of produced chunks")
    parser.add_argument(
        "--baseline",
        type=Path,
        default=None,
        help="Optional earlier report JSON to compare against",
    )
    parser.add_argument("--min-text-length", type=int, default=50)
    parser.add_argument("--min-overlap-tokens", type=int, default=DEFAULT_MIN_OVERLAP_TOKENS)
    parser.add_argument("--source-page-count", type=int, default=None)
    parser.add_argument("--pages-with-zero-text", type=int, default=None)
    parser.add_argument(
        "--enforce-gates",
        action="store_true",
        help="Exit non-zero when coverage gates fail (use in CI after Phase 1)",
    )
    parser.add_argument("--out", type=Path, default=None, help="Write the report JSON here")
    args = parser.parse_args(list(argv) if argv is not None else None)

    chunks = load_chunks(args.chunks)
    report = analyse_chunks(
        chunks,
        min_text_length=args.min_text_length,
        min_overlap_tokens=args.min_overlap_tokens,
        source_page_count=args.source_page_count,
        pages_with_zero_text=args.pages_with_zero_text,
    )
    payload = report.to_dict()
    print(json.dumps(payload, indent=2))

    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    if args.baseline and args.baseline.exists():
        baseline = json.loads(args.baseline.read_text(encoding="utf-8"))
        print("\nchange vs baseline:", file=sys.stderr)
        for line in _diff(payload, baseline):
            print(line, file=sys.stderr)

    failures = evaluate_gates(report)
    if failures:
        print("\nintegrity gate failures:", file=sys.stderr)
        for failure in failures:
            print(f"  - {failure}", file=sys.stderr)
        if args.enforce_gates:
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
