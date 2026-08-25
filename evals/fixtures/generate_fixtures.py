#!/usr/bin/env python3
"""
Generate a deterministic PDF fixture corpus for the PDF pipeline.

The real Day-2 corpus is tenant data and cannot live in the repository, so this
builds synthetic-but-structurally-realistic PDFs that exercise the specific
failure modes the redesign targets. Every fixture is paired with ground truth in
``manifest.json``, which lets the integrity harness assert against known values
instead of only reporting coverage ratios.

Fixtures and what each one is for:

``simple_text.pdf``          baseline: headings and paragraphs, nothing exotic.
``section_spans_pages.pdf``  a section deliberately straddling page 20, which is
                             exactly where the old 20-page slicing tore headings
                             off their content.
``tables_heavy.pdf``         ruled tables, including one continuing across a page
                             break, to catch header-row decapitation.
``cli_output.pdf``           logs, CLI transcripts and bare error codes: the
                             short high-signal text that min_text_length drops.
``multi_column.pdf``         two-column layout, where naive reading order fails.
``scanned.pdf``              rasterised pages with no text layer, so extraction
                             returns nothing at all unless OCR runs.
``long_document.pdf``        200+ pages for the timing baseline.

Requires PyMuPDF, which ships in the pdf-processing-service image:

    docker compose run --rm --entrypoint python pdf-processing-service \
        /app/evals/fixtures/generate_fixtures.py --out /app/evals/fixtures/corpus
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

try:
    import fitz  # PyMuPDF
except ImportError:  # pragma: no cover - exercised only without PyMuPDF
    fitz = None  # type: ignore[assignment]

PAGE_WIDTH, PAGE_HEIGHT = 595.0, 842.0  # A4 in points
MARGIN = 56.0
BODY_FONT = "helv"
HEADING_FONT = "hebo"  # Helvetica-Bold; the weight is what makes Docling see a heading

# Fixed metadata so byte output is reproducible across runs.
FIXED_METADATA = {
    "title": "Novus PDF pipeline fixture",
    "author": "novus-evals",
    "subject": "deterministic test corpus",
    "keywords": "fixture",
    "creator": "generate_fixtures.py",
    "producer": "PyMuPDF",
    "creationDate": "D:20260101000000Z",
    "modDate": "D:20260101000000Z",
}

LOREM = (
    "The reporting engineer observed the fault during a scheduled maintenance window and captured "
    "the supporting diagnostics before restarting the affected process. Subsequent analysis "
    "correlated the failure with a configuration drift introduced two releases earlier. The "
    "remediation below was validated in the lab against the same software train."
)


def _new_document() -> fitz.Document:
    doc = fitz.open()
    doc.set_metadata(FIXED_METADATA)
    return doc


def _add_page(doc: fitz.Document) -> fitz.Page:
    return doc.new_page(width=PAGE_WIDTH, height=PAGE_HEIGHT)


def _write_heading(page: fitz.Page, y: float, text: str, level: int = 1) -> float:
    """Write a heading and return the next free y offset."""
    size = {1: 18.0, 2: 14.0, 3: 12.0}.get(level, 11.0)
    page.insert_text((MARGIN, y), text, fontsize=size, fontname=HEADING_FONT)
    return y + size + 10.0


def _write_paragraph(page: fitz.Page, y: float, text: str, *, width: float | None = None) -> float:
    """Write wrapped body text and return the next free y offset."""
    box_width = width if width is not None else PAGE_WIDTH - 2 * MARGIN
    # Height is estimated generously; insert_textbox reports what it could not fit.
    rect = fitz.Rect(MARGIN, y, MARGIN + box_width, PAGE_HEIGHT - MARGIN)
    leftover = page.insert_textbox(rect, text, fontsize=10.0, fontname=BODY_FONT, align=0)
    # A negative return means the text overflowed; approximate consumed height.
    consumed = rect.height if leftover < 0 else rect.height - leftover
    return y + max(consumed, 14.0) + 8.0


def _draw_table(
    page: fitz.Page,
    y: float,
    header: list[str],
    rows: list[list[str]],
) -> float:
    """
    Draw a ruled table. Real rules matter: PyMuPDF's find_tables and Docling's
    TableFormer both key off drawn lines, so a table made only of spaces would
    not be a valid fixture.
    """
    col_count = len(header)
    table_width = PAGE_WIDTH - 2 * MARGIN
    col_width = table_width / col_count
    row_height = 20.0
    total_rows = len(rows) + 1

    top = y
    bottom = y + total_rows * row_height

    for index in range(total_rows + 1):
        line_y = top + index * row_height
        page.draw_line((MARGIN, line_y), (MARGIN + table_width, line_y), width=0.6)
    for index in range(col_count + 1):
        line_x = MARGIN + index * col_width
        page.draw_line((line_x, top), (line_x, bottom), width=0.6)

    for col, label in enumerate(header):
        page.insert_text(
            (MARGIN + col * col_width + 4.0, top + 14.0),
            label,
            fontsize=9.0,
            fontname=HEADING_FONT,
        )
    for row_index, row in enumerate(rows, start=1):
        for col, value in enumerate(row):
            page.insert_text(
                (MARGIN + col * col_width + 4.0, top + row_index * row_height + 14.0),
                value,
                fontsize=9.0,
                fontname=BODY_FONT,
            )
    return bottom + 16.0


def build_simple_text(path: Path) -> dict[str, Any]:
    doc = _new_document()
    headings = ["Overview", "Symptom", "Root Cause", "Resolution"]
    for index, heading in enumerate(headings):
        page = _add_page(doc)
        y = _write_heading(page, MARGIN + 20.0, heading, level=1)
        y = _write_heading(page, y, f"{heading} detail", level=2)
        _write_paragraph(page, y, f"{LOREM} Section {index + 1} of the report.")
    doc.save(path, deflate=True)
    page_count = doc.page_count
    doc.close()
    return {
        "pages": page_count,
        "expected_headings": headings,
        "has_text_layer": True,
        "expects_ocr": False,
        "expected_table_count": 0,
        "purpose": "baseline extraction and heading attribution",
    }


def build_section_spans_pages(path: Path) -> dict[str, Any]:
    """
    A 26-page document whose central section runs from page 18 to page 24.

    Under the old 20-page slicing this section was cut in two and the second
    half lost its heading ancestry entirely, so this fixture is the direct
    regression test for defect 3.
    """
    doc = _new_document()
    heading = "Recovery Procedure For Cluster Split Brain"
    for page_index in range(26):
        page = _add_page(doc)
        y = MARGIN + 20.0
        if page_index == 0:
            y = _write_heading(page, y, "Incident Report 4471", level=1)
        elif page_index == 17:
            y = _write_heading(page, y, heading, level=1)
        elif page_index == 24:
            y = _write_heading(page, y, "Appendix A: Command Reference", level=1)
        marker = f"Continuation marker page {page_index + 1} of the recovery procedure."
        _write_paragraph(page, y, f"{marker} {LOREM}")
    doc.save(path, deflate=True)
    page_count = doc.page_count
    doc.close()
    return {
        "pages": page_count,
        "expected_headings": [
            "Incident Report 4471",
            heading,
            "Appendix A: Command Reference",
        ],
        "section_spanning_pages": [18, 24],
        "has_text_layer": True,
        "expects_ocr": False,
        "expected_table_count": 0,
        "purpose": "section crossing the old 20-page slice boundary must keep its heading",
    }


def build_tables_heavy(path: Path) -> dict[str, Any]:
    doc = _new_document()
    header = ["Interface", "Errors", "Drops", "State"]
    rows_page_one = [
        [f"Gi1/0/{index}", str(index * 37), str(index * 3), "up" if index % 2 else "down"]
        for index in range(1, 13)
    ]
    rows_page_two = [
        [f"Gi1/0/{index}", str(index * 41), str(index * 5), "up" if index % 3 else "down"]
        for index in range(13, 25)
    ]

    page = _add_page(doc)
    y = _write_heading(page, MARGIN + 20.0, "Interface Error Counters", level=1)
    y = _write_paragraph(page, y, "Counters collected across the affected switch stack.")
    _draw_table(page, y, header, rows_page_one)

    # Same logical table continued on the next page: the continuation must not
    # be emitted as a headerless fragment.
    page = _add_page(doc)
    y = _write_heading(page, MARGIN + 20.0, "Interface Error Counters (continued)", level=2)
    _draw_table(page, y, header, rows_page_two)

    page = _add_page(doc)
    y = _write_heading(page, MARGIN + 20.0, "Threshold Reference", level=1)
    _draw_table(
        page,
        y,
        ["Metric", "Warning", "Critical"],
        [["CRC errors", "100/min", "500/min"], ["Input drops", "50/min", "250/min"]],
    )
    doc.save(path, deflate=True)
    page_count = doc.page_count
    doc.close()
    return {
        "pages": page_count,
        "expected_headings": [
            "Interface Error Counters",
            "Interface Error Counters (continued)",
            "Threshold Reference",
        ],
        "has_text_layer": True,
        "expects_ocr": False,
        "expected_table_count": 3,
        "expected_table_rows": len(rows_page_one) + len(rows_page_two) + 2,
        "purpose": "table structure and header retention across a page break",
    }


def build_cli_output(path: Path) -> dict[str, Any]:
    """Short high-signal strings: the content min_text_length currently drops."""
    doc = _new_document()
    error_codes = ["0x80070005", "%LINK-3-UPDOWN", "ERR-4471", "0xC0000225"]
    page = _add_page(doc)
    y = _write_heading(page, MARGIN + 20.0, "Captured Diagnostics", level=1)
    y = _write_paragraph(
        page,
        y,
        "The following transcript was captured during the outage window.",
    )
    transcript = "\n".join(
        [
            "# show logging | include LINK",
            "Aug  4 02:11:07: %LINK-3-UPDOWN: Interface Gi1/0/7, changed state to down",
            "Aug  4 02:11:09: %LINK-3-UPDOWN: Interface Gi1/0/7, changed state to up",
            "# show tech-support | redirect flash:tac.txt",
            "$ journalctl -u novus-agent --since '-15min'",
            "agent[2211]: fatal: registration rejected (0x80070005)",
            "agent[2211]: retry scheduled in 30s",
        ]
    )
    y = _write_paragraph(page, y, transcript)

    for code in error_codes:
        page = _add_page(doc)
        heading_y = _write_heading(page, MARGIN + 20.0, f"Error {code}", level=2)
        # Deliberately terse: under 50 characters, so it is dropped today.
        page.insert_text((MARGIN, heading_y), code, fontsize=10.0, fontname=BODY_FONT)
    doc.save(path, deflate=True)
    page_count = doc.page_count
    doc.close()
    return {
        "pages": page_count,
        "expected_headings": ["Captured Diagnostics"] + [f"Error {code}" for code in error_codes],
        "expected_error_codes": error_codes,
        "has_text_layer": True,
        "expects_ocr": False,
        "expected_table_count": 0,
        "purpose": "short high-signal chunks (error codes, CLI commands) must survive",
    }


def build_multi_column(path: Path) -> dict[str, Any]:
    doc = _new_document()
    column_width = (PAGE_WIDTH - 2 * MARGIN - 24.0) / 2
    for page_index in range(4):
        page = _add_page(doc)
        y = _write_heading(page, MARGIN + 20.0, f"Field Notes {page_index + 1}", level=1)
        left = fitz.Rect(MARGIN, y, MARGIN + column_width, PAGE_HEIGHT - MARGIN)
        right = fitz.Rect(
            MARGIN + column_width + 24.0, y, PAGE_WIDTH - MARGIN, PAGE_HEIGHT - MARGIN
        )
        page.insert_textbox(left, f"Left column. {LOREM}", fontsize=9.5, fontname=BODY_FONT)
        page.insert_textbox(right, f"Right column. {LOREM}", fontsize=9.5, fontname=BODY_FONT)
    doc.save(path, deflate=True)
    page_count = doc.page_count
    doc.close()
    return {
        "pages": page_count,
        "expected_headings": [f"Field Notes {index + 1}" for index in range(4)],
        "has_text_layer": True,
        "expects_ocr": False,
        "expected_table_count": 0,
        "purpose": "reading order across a two-column layout",
    }


def build_scanned(path: Path, dpi: int = 150) -> dict[str, Any]:
    """
    Rasterise a text document so no text layer remains.

    Extraction returns literally nothing for this fixture unless OCR runs, and
    today that failure is silent, which is what the Phase 2 coverage gate is for.
    """
    source = _new_document()
    headings = ["Scanned Ticket 8812", "Observed Behaviour", "Applied Fix"]
    for heading in headings:
        page = _add_page(source)
        y = _write_heading(page, MARGIN + 20.0, heading, level=1)
        _write_paragraph(page, y, f"{LOREM} Reference code 0x80070005.")

    scanned = _new_document()
    for page in source:
        pixmap = page.get_pixmap(dpi=dpi)
        target = scanned.new_page(width=page.rect.width, height=page.rect.height)
        target.insert_image(target.rect, pixmap=pixmap)
    scanned.save(path, deflate=True)
    page_count = scanned.page_count
    scanned.close()
    source.close()
    return {
        "pages": page_count,
        "expected_headings": headings,
        "has_text_layer": False,
        "expects_ocr": True,
        "expected_table_count": 0,
        "purpose": "image-only pages yield zero text without OCR; must not pass silently",
    }


def build_long_document(path: Path, pages: int = 210) -> dict[str, Any]:
    """Timing baseline. Sections every 15 pages, one table every 30."""
    doc = _new_document()
    headings: list[str] = []
    table_count = 0
    for page_index in range(pages):
        page = _add_page(doc)
        y = MARGIN + 20.0
        if page_index % 15 == 0:
            heading = f"Chapter {page_index // 15 + 1}: Sustained Fault Analysis"
            headings.append(heading)
            y = _write_heading(page, y, heading, level=1)
        y = _write_paragraph(page, y, f"Page {page_index + 1}. {LOREM}")
        if page_index % 30 == 29:
            _draw_table(
                page,
                y,
                ["Node", "Uptime", "Faults"],
                [[f"node-{page_index}", "41d", str(page_index % 7)]],
            )
            table_count += 1
    doc.save(path, deflate=True)
    page_count = doc.page_count
    doc.close()
    return {
        "pages": page_count,
        "expected_headings": headings,
        "has_text_layer": True,
        "expects_ocr": False,
        "expected_table_count": table_count,
        "purpose": "per-page timing baseline on a realistically long document",
    }


BUILDERS = {
    "simple_text.pdf": build_simple_text,
    "section_spans_pages.pdf": build_section_spans_pages,
    "tables_heavy.pdf": build_tables_heavy,
    "cli_output.pdf": build_cli_output,
    "multi_column.pdf": build_multi_column,
    "scanned.pdf": build_scanned,
    "long_document.pdf": build_long_document,
}


def generate(out_dir: Path, *, only: str | None = None) -> dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest: dict[str, Any] = {"fixtures": {}}
    for filename, builder in BUILDERS.items():
        if only and only != filename:
            continue
        target = out_dir / filename
        info = builder(target)
        info["bytes"] = target.stat().st_size
        manifest["fixtures"][filename] = info
        print(f"wrote {target} ({info['pages']} pages, {info['bytes']} bytes)")
    return manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate the PDF fixture corpus")
    parser.add_argument(
        "--out",
        type=Path,
        default=Path(__file__).resolve().parent / "corpus",
        help="Output directory for the generated PDFs",
    )
    parser.add_argument("--only", default=None, help="Generate a single fixture by filename")
    args = parser.parse_args(argv)

    if fitz is None:
        print(
            "PyMuPDF is required to generate fixtures. Run this inside the "
            "pdf-processing-service image, which already has it installed.",
            file=sys.stderr,
        )
        return 2

    manifest = generate(args.out, only=args.only)
    manifest_path = args.out / "manifest.json"
    existing: dict[str, Any] = {"fixtures": {}}
    if args.only and manifest_path.exists():
        existing = json.loads(manifest_path.read_text(encoding="utf-8"))
        existing.setdefault("fixtures", {}).update(manifest["fixtures"])
        manifest = existing
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True), encoding="utf-8")
    print(f"wrote {manifest_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
