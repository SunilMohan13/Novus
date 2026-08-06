"""
Turn Docling ``DocChunk`` objects into the chunk records published to Kafka.

This module replaces the ``langchain-docling`` indirection. That wrapper's
``MetaExtractor`` collapses all chunk metadata into two keys::

    {"source": file_path, "dl_meta": chunk.meta.export_json_dict()}

so the flat lookups the old code performed (``metadata.get("page_number")``,
``metadata.get("heading_level")``, ``metadata.get("title")``) could never match.
Every structural field was therefore ``None`` or ``""`` on every chunk, which:

* left ``page_number`` null, so citations could not resolve to a page;
* left ``section_title`` empty, so ``arangodb-updater`` never built its
  same-section or adjacent-page similarity edges;
* left ``doc_title`` falsy, so the contextual prefix was always empty and the
  enrichment step never actually ran.

Working with typed ``DocChunk`` objects directly gives access to
``chunk.meta.headings`` and ``chunk.meta.doc_items[].prov[].page_no``, which is
where the structure really lives.

Records carry each structural field at **both** the top level and inside
``metadata``. That is not redundancy: ``weaviate-manager`` reads the top-level
``page_number`` while ``arangodb-updater`` reads ``metadata.section_title`` and
``metadata.page_number``.
"""

from __future__ import annotations

import hashlib
import logging
import re
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

logger = logging.getLogger(__name__)

# Labels Docling assigns to tabular content. Overlap injection and short-chunk
# merging both skip these, because prepending prose to a markdown table separates
# its header row from its body and leaves retrieved numbers with no column names.
TABLE_LABELS = {"table", "otsl", "document_index"}

# Short text worth keeping despite a length filter. In a troubleshooting corpus a
# bare error code is the single highest-value retrieval key, and at 16 characters
# `Error 0x80070005` was being discarded by a 50-character floor.
HIGH_SIGNAL_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\b0x[0-9A-Fa-f]{4,}\b"),
    re.compile(r"%[A-Z][A-Z0-9_]+-\d+-[A-Z0-9_]+"),
    # Defect and ticket ids: CSCvz12345, CSCvz-12345, INC-4471, ABC-123.
    re.compile(r"\b[A-Z]{2,}[a-z]{0,4}-?\d{2,}\b"),
    re.compile(r"\b(?:ERR|ERROR|FAULT|ALARM|SEV)[-_ ]?\d+\b", re.IGNORECASE),
    re.compile(r"^\s*(?:#|\$|>|C:\\)\s*\S+", re.MULTILINE),
    re.compile(r"\b(?:show|debug|systemctl|journalctl|kubectl)\s+\S+", re.IGNORECASE),
)

_SENTENCE_BOUNDARY = re.compile(r"(?<=[.!?])\s+")


def is_high_signal(text: str) -> bool:
    """Whether short text carries an identifier worth retrieving on."""
    return any(pattern.search(text) for pattern in HIGH_SIGNAL_PATTERNS)


def _label_of(doc_item: Any) -> str:
    """Docling labels are enums in most builds and plain strings in some."""
    label = getattr(doc_item, "label", None)
    if label is None:
        return "text"
    return str(getattr(label, "value", label))


def _bbox_to_dict(page_no: int, bbox: Any) -> dict[str, Any] | None:
    """Serialise a Docling bounding box for click-to-source citations."""
    if bbox is None:
        return None
    try:
        return {
            "page": int(page_no),
            "l": round(float(bbox.l), 2),
            "t": round(float(bbox.t), 2),
            "r": round(float(bbox.r), 2),
            "b": round(float(bbox.b), 2),
            "coord_origin": str(getattr(bbox, "coord_origin", "") or ""),
        }
    except (AttributeError, TypeError, ValueError):
        return None


@dataclass
class ChunkStructure:
    """Structural facts extracted from one ``DocChunk``'s ``dl_meta``."""

    pages: list[int] = field(default_factory=list)
    headings: list[str] = field(default_factory=list)
    labels: list[str] = field(default_factory=list)
    bboxes: list[dict[str, Any]] = field(default_factory=list)
    captions: list[str] = field(default_factory=list)

    @property
    def page_number(self) -> int | None:
        return self.pages[0] if self.pages else None

    @property
    def page_range(self) -> list[int] | None:
        return [self.pages[0], self.pages[-1]] if self.pages else None

    @property
    def section_title(self) -> str | None:
        """The nearest enclosing heading, which is the last of the path."""
        return self.headings[-1] if self.headings else None

    @property
    def heading_path(self) -> str | None:
        return " > ".join(self.headings) if self.headings else None

    @property
    def heading_level(self) -> int | None:
        """Depth in the heading hierarchy, i.e. the length of the path."""
        return len(self.headings) or None

    @property
    def chunk_type(self) -> str:
        """
        The chunk's dominant content type.

        Table wins over prose when both are present, because downstream table
        handling matters more than the surrounding sentence.
        """
        for label in self.labels:
            if label in TABLE_LABELS:
                return "table"
        return self.labels[0] if self.labels else "text"

    @property
    def is_table(self) -> bool:
        return self.chunk_type == "table"


def extract_structure(chunk: Any) -> ChunkStructure:
    """
    Read structure out of a ``DocChunk``.

    Defensive throughout: a chunk missing provenance should lose its page number,
    not abort the document.
    """
    structure = ChunkStructure()
    meta = getattr(chunk, "meta", None)
    if meta is None:
        return structure

    headings = getattr(meta, "headings", None) or []
    structure.headings = [str(h).strip() for h in headings if str(h).strip()]

    captions = getattr(meta, "captions", None) or []
    structure.captions = [str(c).strip() for c in captions if str(c).strip()]

    pages: set[int] = set()
    for doc_item in getattr(meta, "doc_items", None) or []:
        structure.labels.append(_label_of(doc_item))
        for prov in getattr(doc_item, "prov", None) or []:
            page_no = getattr(prov, "page_no", None)
            if page_no is None:
                continue
            pages.add(int(page_no))
            bbox = _bbox_to_dict(page_no, getattr(prov, "bbox", None))
            if bbox:
                structure.bboxes.append(bbox)

    structure.pages = sorted(pages)
    return structure


def contextualize(
    chunk: Any,
    structure: ChunkStructure,
    *,
    doc_title: str | None,
    chunker: Any = None,
) -> str:
    """
    Build the text that gets embedded.

    Prefers Docling's own ``chunker.contextualize``, which re-attaches headings
    and captions using the same serialiser that produced the chunk. Falls back to
    an explicit prefix so the behaviour still holds if that call is unavailable.
    """
    body = getattr(chunk, "text", "") or ""

    if chunker is not None:
        try:
            contextualized = chunker.contextualize(chunk=chunk)
            if contextualized and contextualized.strip():
                body = contextualized
        except Exception as exc:
            logger.debug("chunker.contextualize failed, using manual prefix: %s", exc)
            body = _manual_prefix(body, structure)
    else:
        body = _manual_prefix(body, structure)

    # The document title is not part of dl_meta, so it is prepended separately.
    if doc_title and not body.startswith(f"Document: {doc_title}"):
        body = f"Document: {doc_title}\n{body}"
    return body


def _manual_prefix(body: str, structure: ChunkStructure) -> str:
    prefix_parts: list[str] = []
    if structure.heading_path:
        prefix_parts.append(f"Section: {structure.heading_path}")
    if structure.captions:
        prefix_parts.append(f"Caption: {'; '.join(structure.captions)}")
    if not prefix_parts:
        return body
    return "\n".join(prefix_parts) + "\n" + body


def make_chunk_id(event_id: str, index: int, text: str) -> str:
    """Stable id: same document and same text yield the same id across runs."""
    digest = hashlib.sha256(f"{event_id}|{index}|{text[:160]}".encode()).hexdigest()
    return digest[:16]


def make_parent_id(event_id: str, structure: ChunkStructure) -> str:
    """
    Group chunks by enclosing section so small-to-big expansion has a unit.

    Chunks sharing a heading path share a parent, which lets the query service
    retrieve a tight chunk and then widen to the whole section for context.
    """
    key = structure.heading_path or f"page-{structure.page_number}"
    digest = hashlib.sha256(f"{event_id}|parent|{key}".encode()).hexdigest()
    return digest[:16]


def _tail_for_overlap(text: str, overlap_tokens: int, count_tokens: Callable[[str], int]) -> str:
    """
    Take the last ``overlap_tokens`` worth of text, preferring a sentence start.

    Walking sentences first keeps the bridge readable; word-level truncation is
    only used when one sentence already exceeds the budget.
    """
    if overlap_tokens <= 0 or not text.strip():
        return ""

    sentences = _SENTENCE_BOUNDARY.split(text.strip())
    collected: list[str] = []
    for sentence in reversed(sentences):
        candidate = [sentence, *collected]
        if count_tokens(" ".join(candidate)) > overlap_tokens and collected:
            break
        collected = candidate
        if count_tokens(" ".join(collected)) >= overlap_tokens:
            break

    tail = " ".join(collected).strip()
    if not tail:
        return ""

    if count_tokens(tail) > overlap_tokens * 2:
        words = tail.split()
        while words and count_tokens(" ".join(words)) > overlap_tokens:
            words.pop(0)
        tail = " ".join(words)
    return tail


def apply_overlap(
    records: list[dict[str, Any]],
    *,
    overlap_tokens: int,
    count_tokens: Callable[[str], int],
) -> int:
    """
    Prepend a tail of the preceding chunk to each chunk, in place.

    Overlap has been zero in practice: ``HybridChunker`` never had an
    ``overlap_tokens`` field, so the configured value was silently discarded and a
    symptom described across a chunk boundary was cut in half with nothing
    bridging it. This implements it explicitly instead.

    Table chunks are skipped in both directions. Returns the number of chunks
    that received an overlap prefix.
    """
    if overlap_tokens <= 0 or len(records) < 2:
        return 0

    applied = 0
    for index in range(1, len(records)):
        current, previous = records[index], records[index - 1]
        if current.get("chunk_type") == "table" or previous.get("chunk_type") == "table":
            continue
        if current.get("event_id") != previous.get("event_id"):
            continue

        tail = _tail_for_overlap(
            previous.get("text_raw") or previous.get("text") or "",
            overlap_tokens,
            count_tokens,
        )
        if not tail:
            continue

        current["text"] = f"{tail}\n{current['text']}"
        current["overlap_tokens"] = count_tokens(tail)
        current["metadata"]["overlap_tokens"] = current["overlap_tokens"]
        applied += 1
    return applied


def merge_short_chunks(
    records: list[dict[str, Any]],
    *,
    min_text_length: int,
    count_tokens: Callable[[str], int],
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """
    Keep short chunks instead of discarding them.

    The previous behaviour dropped anything under ``min_text_length`` characters,
    which silently deleted bare error codes — the highest-value retrieval keys in
    this corpus. Now a short chunk is kept when it looks high-signal, and merged
    into its predecessor otherwise, so nothing is lost outright.

    Returns the surviving records and counts of what happened.
    """
    kept: list[dict[str, Any]] = []
    stats = {"preserved_high_signal": 0, "merged": 0, "dropped_empty": 0}

    for record in records:
        raw = (record.get("text_raw") or "").strip()
        if not raw:
            stats["dropped_empty"] += 1
            continue

        if len(raw) >= min_text_length:
            kept.append(record)
            continue

        if is_high_signal(raw):
            record["metadata"]["short_high_signal"] = True
            stats["preserved_high_signal"] += 1
            kept.append(record)
            continue

        # Merge into the previous chunk when they belong to the same document and
        # neither is a table.
        previous = kept[-1] if kept else None
        can_merge = (
            previous is not None
            and previous.get("event_id") == record.get("event_id")
            and previous.get("chunk_type") != "table"
            and record.get("chunk_type") != "table"
        )
        if can_merge:
            previous["text"] = f"{previous['text']}\n{raw}"
            previous["text_raw"] = f"{previous['text_raw']}\n{raw}"
            previous["token_count"] = count_tokens(previous["text"])
            previous["metadata"]["merged_short_fragments"] = (
                previous["metadata"].get("merged_short_fragments", 0) + 1
            )
            stats["merged"] += 1
        else:
            kept.append(record)

    return kept, stats


def build_records(
    chunks: Iterable[Any],
    *,
    event_id: str,
    tenant_id: str,
    correlation_id: str,
    document_metadata: dict[str, Any],
    count_tokens: Callable[[str], int],
    chunker: Any = None,
    doc_title: str | None = None,
) -> list[dict[str, Any]]:
    """
    Build chunk records from Docling chunks.

    ``text`` is the contextualized form that gets embedded; ``text_raw`` is the
    clean chunk body. Keeping both matters because ``weaviate-manager`` aliases
    ``text`` into ``content`` for BM25, so embedding a repeated document/section
    prefix into that field would turn the prefix into keyword noise present in
    every chunk of the document.
    """
    title = doc_title or document_metadata.get("pdf_name") or document_metadata.get("filename")
    timestamp = datetime.now(UTC).isoformat()
    records: list[dict[str, Any]] = []

    for index, chunk in enumerate(chunks):
        raw_text = (getattr(chunk, "text", "") or "").strip()
        if not raw_text:
            continue

        structure = extract_structure(chunk)
        embedded_text = contextualize(chunk, structure, doc_title=title, chunker=chunker)

        structural: dict[str, Any] = {
            "page_number": structure.page_number,
            "page_range": structure.page_range,
            "section_title": structure.section_title,
            "heading_path": structure.heading_path,
            "heading_level": structure.heading_level,
            "chunk_type": structure.chunk_type,
        }

        chunk_id = make_chunk_id(event_id, index, raw_text)
        parent_chunk_id = make_parent_id(event_id, structure)

        record: dict[str, Any] = {
            "chunk_id": chunk_id,
            "text": embedded_text,
            "text_raw": raw_text,
            "token_count": count_tokens(embedded_text),
            "parent_chunk_id": parent_chunk_id,
            "bboxes": structure.bboxes,
            "event_id": event_id,
            "tenant_id": tenant_id,
            "correlation_id": correlation_id,
            "processing_timestamp": timestamp,
            **structural,
            "metadata": {
                **document_metadata,
                **structural,
                "parent_chunk_id": parent_chunk_id,
                "source_chunk_index": index,
                "bboxes": structure.bboxes,
                "captions": structure.captions,
                "contextual_enrichment": embedded_text != raw_text,
                "processing_timestamp": timestamp,
            },
        }
        records.append(record)

    return records


def summarise_records(records: Sequence[dict[str, Any]]) -> dict[str, Any]:
    """Coverage counters for logging and the status payload."""
    total = len(records)
    if total == 0:
        return {"chunks": 0}

    with_page = sum(1 for r in records if r.get("page_number") is not None)
    with_section = sum(1 for r in records if (r.get("section_title") or "").strip())
    tables = sum(1 for r in records if r.get("chunk_type") == "table")
    pages = {r["page_number"] for r in records if r.get("page_number") is not None}
    tokens = [r.get("token_count", 0) for r in records]

    return {
        "chunks": total,
        "page_number_coverage": round(with_page / total, 4),
        "section_title_coverage": round(with_section / total, 4),
        "table_chunks": tables,
        "distinct_pages": len(pages),
        "mean_tokens": round(sum(tokens) / total, 1),
        "max_tokens": max(tokens) if tokens else 0,
    }
