"""
Cheap PyMuPDF triage, run before Docling touches the document.

Three decisions come out of this, and each one used to be either hard-coded or
guessed:

* how much of the document has a text layer at all, which is what makes a
  silently-unsearchable scanned document detectable;
* whether OCR is needed, per document rather than globally;
* whether TableFormer needs to run, since ACCURATE-mode table structure
  dominates runtime and is pure waste on a document with no tables.

Cost is roughly two orders of magnitude below Docling's per-page cost, so every
page is inspected. Sampling is deliberately avoided for table detection: a single
missed table means TableFormer is skipped and a whole results grid is silently
flattened into prose, which is exactly the kind of quiet accuracy loss this
redesign exists to remove.
"""

from __future__ import annotations

import logging
from collections import Counter
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pragma: no cover
    import fitz

# PyMuPDF is imported lazily so the decision policy below (should_use_ocr,
# should_detect_tables) stays importable and unit-testable without it. Those
# functions carry the asymmetric-risk logic that most needs test coverage, and
# gating them behind a heavyweight native dependency would leave it untested.
try:
    import fitz  # type: ignore[no-redef]  # noqa: F811

    PYMUPDF_AVAILABLE = True
except ImportError:  # pragma: no cover - only in environments without PyMuPDF
    fitz = None  # type: ignore[assignment]
    PYMUPDF_AVAILABLE = False

logger = logging.getLogger(__name__)

# A page is treated as having no usable text layer below this many characters.
# Scanned pages routinely yield a handful of stray characters from artefacts, so
# the floor is not zero.
MIN_CHARS_FOR_TEXT_PAGE = 32

# Ruled-table signal: axis-aligned line segments on one page.
MIN_RULED_LINES_FOR_TABLE = 6

# Borderless-table signal: distinct left-edge x positions that recur on several
# text lines, i.e. visually aligned columns with no drawn rules.
MIN_ALIGNED_COLUMNS = 3
MIN_ROWS_PER_COLUMN = 3
X_POSITION_TOLERANCE = 2.0  # points; PDF text placement jitters slightly


@dataclass
class PageTriage:
    """Per-page findings."""

    index: int
    char_count: int
    image_count: int
    has_text: bool
    is_image_only: bool
    table_signal: bool
    # True when the page could not be fully inspected, so `table_signal=False`
    # means "unknown" rather than "no tables here".
    inspection_failed: bool = False


@dataclass
class DocumentTriage:
    """
    Whole-document findings plus the derived processing decisions.

    ``text_coverage`` is the field the Phase 2 coverage gate compares against:
    it is the fraction of pages that carry any extractable text before Docling
    runs, so it separates "this document has no text layer" from "extraction
    failed".
    """

    page_count: int = 0
    pages: list[PageTriage] = field(default_factory=list)
    pages_with_text: int = 0
    pages_with_zero_text: int = 0
    image_only_pages: int = 0
    total_chars: int = 0
    table_pages: list[int] = field(default_factory=list)
    uninspectable_pages: int = 0
    encrypted: bool = False
    error: str | None = None

    @property
    def text_coverage(self) -> float:
        if not self.page_count:
            return 0.0
        return self.pages_with_text / self.page_count

    @property
    def image_only_ratio(self) -> float:
        if not self.page_count:
            return 0.0
        return self.image_only_pages / self.page_count

    @property
    def has_tables(self) -> bool:
        return bool(self.table_pages)

    @property
    def chars_per_page(self) -> float:
        if not self.page_count:
            return 0.0
        return self.total_chars / self.page_count

    def to_dict(self) -> dict[str, Any]:
        """Compact summary for logs, status payloads and the eval harness."""
        return {
            "page_count": self.page_count,
            "pages_with_text": self.pages_with_text,
            "pages_with_zero_text": self.pages_with_zero_text,
            "image_only_pages": self.image_only_pages,
            "text_coverage": round(self.text_coverage, 4),
            "image_only_ratio": round(self.image_only_ratio, 4),
            "chars_per_page": round(self.chars_per_page, 1),
            "table_pages": len(self.table_pages),
            "has_tables": self.has_tables,
            "uninspectable_pages": self.uninspectable_pages,
            "encrypted": self.encrypted,
            "error": self.error,
        }


def _count_ruled_lines(page: fitz.Page) -> int | None:
    """
    Count axis-aligned line segments, the drawn-rule signal for a table.

    Only horizontal and vertical segments count; diagonal strokes belong to
    charts and logos, not tables.

    Returns ``None`` when the content stream could not be parsed. That is
    deliberately not ``0``: a page we failed to inspect must not be reported as a
    page with no tables, or TableFormer could be skipped for a document that
    genuinely has them.
    """
    aligned = 0
    try:
        drawings = page.get_drawings()
    except Exception:
        return None

    for drawing in drawings:
        for item in drawing.get("items", []):
            if not item:
                continue
            kind = item[0]
            if kind == "l" and len(item) >= 3:
                start, end = item[1], item[2]
                if abs(start.y - end.y) < 1.0 or abs(start.x - end.x) < 1.0:
                    aligned += 1
            elif kind == "re":
                # A rectangle contributes four axis-aligned edges; grids are
                # frequently drawn as a stack of thin rectangles.
                aligned += 4
    return aligned


def _has_aligned_columns(page: fitz.Page) -> bool | None:
    """
    Detect a borderless table from repeated left-edge alignment.

    Ruled-line detection alone would miss whitespace-aligned tables, and a false
    negative is expensive: it would let TableFormer be skipped on a document that
    genuinely has tables. ``None`` signals an inspection failure, as above.
    """
    try:
        raw = page.get_text("dict")
    except Exception:
        return None

    positions: Counter[int] = Counter()
    for block in raw.get("blocks", []):
        for line in block.get("lines", []):
            spans = line.get("spans", [])
            if len(spans) < MIN_ALIGNED_COLUMNS:
                continue
            for span in spans:
                bbox = span.get("bbox")
                if not bbox:
                    continue
                # Quantise to the tolerance so minor jitter still groups.
                positions[int(bbox[0] / X_POSITION_TOLERANCE)] += 1

    recurring = sum(1 for count in positions.values() if count >= MIN_ROWS_PER_COLUMN)
    return recurring >= MIN_ALIGNED_COLUMNS


def triage_page(page: fitz.Page, index: int) -> PageTriage:
    text, text_failed = _safe_page_text(page)
    image_count = _safe_image_count(page)

    char_count = len(text)
    has_text = char_count >= MIN_CHARS_FOR_TEXT_PAGE

    ruled = _count_ruled_lines(page)
    aligned = _has_aligned_columns(page) if has_text else False
    inspection_failed = text_failed or ruled is None or aligned is None

    table_signal = bool(
        (ruled is not None and ruled >= MIN_RULED_LINES_FOR_TABLE) or aligned is True
    )

    return PageTriage(
        index=index,
        char_count=char_count,
        image_count=image_count,
        has_text=has_text,
        is_image_only=not has_text and image_count > 0,
        table_signal=table_signal,
        inspection_failed=inspection_failed,
    )


def _safe_page_text(page: fitz.Page) -> tuple[str, bool]:
    """Page text, plus whether extraction failed rather than finding nothing."""
    try:
        return page.get_text().strip(), False
    except Exception:
        return "", True


def _safe_image_count(page: fitz.Page) -> int:
    try:
        return len(page.get_images())
    except Exception:
        return 0


def triage_pdf_bytes(pdf_content: bytes, *, detect_tables: bool = True) -> DocumentTriage:
    """
    Inspect a PDF held in memory.

    Never raises: a document we cannot even open is a result worth recording, and
    the caller's coverage gate turns it into an explicit failure rather than a
    silent empty chunk list.
    """
    result = DocumentTriage()
    if not PYMUPDF_AVAILABLE:
        result.error = "PyMuPDF is not installed; cannot triage"
        logger.error(result.error)
        return result

    try:
        with fitz.open(stream=pdf_content, filetype="pdf") as doc:
            result.encrypted = bool(doc.is_encrypted)
            result.page_count = doc.page_count
            for index, page in enumerate(doc):
                if detect_tables:
                    findings = triage_page(page, index)
                else:
                    text, text_failed = _safe_page_text(page)
                    image_count = _safe_image_count(page)
                    has_text = len(text) >= MIN_CHARS_FOR_TEXT_PAGE
                    findings = PageTriage(
                        index=index,
                        char_count=len(text),
                        image_count=image_count,
                        has_text=has_text,
                        is_image_only=not has_text and image_count > 0,
                        table_signal=False,
                        inspection_failed=text_failed,
                    )

                result.pages.append(findings)
                result.total_chars += findings.char_count
                if findings.has_text:
                    result.pages_with_text += 1
                else:
                    result.pages_with_zero_text += 1
                if findings.is_image_only:
                    result.image_only_pages += 1
                if findings.table_signal:
                    result.table_pages.append(index)
                if findings.inspection_failed:
                    result.uninspectable_pages += 1
    except Exception as exc:
        result.error = f"{type(exc).__name__}: {exc}"
        logger.warning("PDF triage failed: %s", result.error)

    return result


def should_use_ocr(triage: DocumentTriage, *, image_only_ratio_threshold: float) -> bool:
    """
    Whether this document needs OCR.

    Decided per document, not globally: OCR on a born-digital PDF is wasted time,
    while skipping it on a scanned one yields zero text with no warning.
    """
    if triage.page_count == 0:
        return False
    return triage.image_only_ratio >= image_only_ratio_threshold


def should_detect_tables(triage: DocumentTriage) -> bool:
    """
    Whether TableFormer should run.

    Deliberately biased towards running it, because the two errors are not
    symmetric: running TableFormer on a table-free document wastes time, while
    skipping it on a document that has tables silently flattens a results grid
    into prose and nobody finds out.

    Skipping is therefore only permitted when triage completed cleanly across
    every page and found no table signal anywhere. An error, an empty document, or
    even a single page we failed to inspect all mean "unknown", not "no tables".
    """
    if triage.error or triage.page_count == 0 or triage.uninspectable_pages:
        return True
    return triage.has_tables
