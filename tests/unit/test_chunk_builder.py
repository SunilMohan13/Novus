"""
Tests for chunk record construction from Docling metadata.

These use fake ``DocChunk``-shaped objects rather than real Docling output. That
is intentional: the defect being fixed was a *shape mismatch* between what Docling
provides and what the code read, so the tests pin the shape contract explicitly
and stay runnable without Torch installed.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import pytest

from tests.conftest import load_service_module

chunk_builder = load_service_module("pdf-processing-service", "services.chunk_builder")


# --- Docling-shaped fakes -------------------------------------------------- #


@dataclass
class FakeBBox:
    l: float = 10.0  # noqa: E741 - matches Docling's field name
    t: float = 20.0
    r: float = 100.0
    b: float = 40.0
    coord_origin: str = "BOTTOMLEFT"


@dataclass
class FakeProv:
    page_no: int
    bbox: FakeBBox | None = field(default_factory=FakeBBox)


@dataclass
class FakeLabel:
    value: str


@dataclass
class FakeDocItem:
    label: FakeLabel
    prov: list[FakeProv] = field(default_factory=list)


@dataclass
class FakeMeta:
    headings: list[str] | None = None
    doc_items: list[FakeDocItem] = field(default_factory=list)
    captions: list[str] = field(default_factory=list)


@dataclass
class FakeChunk:
    text: str
    meta: FakeMeta


def _chunk(
    text: str,
    *,
    headings: list[str] | None = None,
    pages: list[int] | None = None,
    label: str = "text",
) -> FakeChunk:
    prov = [FakeProv(page_no=page) for page in (pages or [])]
    return FakeChunk(
        text=text,
        meta=FakeMeta(headings=headings, doc_items=[FakeDocItem(FakeLabel(label), prov)]),
    )


def _count_tokens(text: str) -> int:
    """Word count stands in for a tokenizer; the ratio does not matter here."""
    return len(text.split())


# --- structure extraction -------------------------------------------------- #


class TestExtractStructure:
    def test_reads_pages_headings_and_labels(self):
        chunk = _chunk(
            "body",
            headings=["Incident 4471", "Symptom", "Detail"],
            pages=[7, 8],
            label="text",
        )
        structure = chunk_builder.extract_structure(chunk)

        assert structure.page_number == 7
        assert structure.page_range == [7, 8]
        assert structure.section_title == "Detail"
        assert structure.heading_path == "Incident 4471 > Symptom > Detail"
        assert structure.heading_level == 3
        assert structure.chunk_type == "text"

    def test_pages_are_sorted_and_deduplicated(self):
        chunk = FakeChunk(
            text="body",
            meta=FakeMeta(
                doc_items=[
                    FakeDocItem(FakeLabel("text"), [FakeProv(9), FakeProv(4), FakeProv(9)])
                ]
            ),
        )
        structure = chunk_builder.extract_structure(chunk)
        assert structure.pages == [4, 9]
        assert structure.page_range == [4, 9]

    def test_table_label_wins_over_prose(self):
        chunk = FakeChunk(
            text="| a | b |",
            meta=FakeMeta(
                doc_items=[
                    FakeDocItem(FakeLabel("text"), [FakeProv(1)]),
                    FakeDocItem(FakeLabel("table"), [FakeProv(1)]),
                ]
            ),
        )
        structure = chunk_builder.extract_structure(chunk)
        assert structure.chunk_type == "table"
        assert structure.is_table is True

    def test_missing_provenance_loses_page_not_the_chunk(self):
        structure = chunk_builder.extract_structure(_chunk("body", headings=["H"], pages=[]))
        assert structure.page_number is None
        assert structure.page_range is None
        assert structure.section_title == "H"

    def test_missing_meta_is_tolerated(self):
        structure = chunk_builder.extract_structure(object())
        assert structure.page_number is None
        assert structure.heading_level is None
        assert structure.chunk_type == "text"

    def test_blank_headings_are_discarded(self):
        structure = chunk_builder.extract_structure(
            _chunk("body", headings=["  ", "Real", ""], pages=[1])
        )
        assert structure.headings == ["Real"]
        assert structure.heading_level == 1

    def test_bboxes_are_captured_with_page(self):
        structure = chunk_builder.extract_structure(_chunk("body", pages=[3]))
        assert len(structure.bboxes) == 1
        assert structure.bboxes[0]["page"] == 3
        assert structure.bboxes[0]["l"] == 10.0


# --- record building ------------------------------------------------------- #


class TestBuildRecords:
    def _records(self, chunks):
        return chunk_builder.build_records(
            chunks,
            event_id="evt-1",
            tenant_id="day2",
            correlation_id="corr-1",
            document_metadata={"pdf_name": "ticket.pdf"},
            count_tokens=_count_tokens,
        )

    def test_structure_written_to_both_levels(self):
        # weaviate-manager reads the top level; arangodb-updater reads `metadata`.
        records = self._records([_chunk("body text here", headings=["A", "B"], pages=[5])])
        record = records[0]

        for container in (record, record["metadata"]):
            assert container["page_number"] == 5
            assert container["section_title"] == "B"
            assert container["heading_level"] == 2
            assert container["heading_path"] == "A > B"
            assert container["chunk_type"] == "text"
        assert record["metadata"]["page_range"] == [5, 5]

    def test_document_metadata_is_preserved(self):
        records = self._records([_chunk("body text", pages=[1])])
        assert records[0]["metadata"]["pdf_name"] == "ticket.pdf"

    def test_raw_and_contextualized_text_both_present(self):
        records = self._records([_chunk("the body", headings=["Symptom"], pages=[2])])
        record = records[0]
        assert record["text_raw"] == "the body"
        # The embedded form carries document and section context.
        assert "Symptom" in record["text"]
        assert record["text"] != record["text_raw"]
        assert record["metadata"]["contextual_enrichment"] is True

    def test_empty_chunks_are_skipped(self):
        assert self._records([_chunk("   ", pages=[1])]) == []

    def test_chunk_ids_are_stable_and_distinct(self):
        chunks = [_chunk("first body", pages=[1]), _chunk("second body", pages=[2])]
        first = self._records(chunks)
        second = self._records(chunks)
        assert [r["chunk_id"] for r in first] == [r["chunk_id"] for r in second]
        assert first[0]["chunk_id"] != first[1]["chunk_id"]

    def test_same_section_shares_parent_id(self):
        records = self._records(
            [
                _chunk("part one", headings=["Ch1", "Recovery"], pages=[3]),
                _chunk("part two", headings=["Ch1", "Recovery"], pages=[4]),
                _chunk("elsewhere", headings=["Ch1", "Appendix"], pages=[5]),
            ]
        )
        assert records[0]["parent_chunk_id"] == records[1]["parent_chunk_id"]
        assert records[0]["parent_chunk_id"] != records[2]["parent_chunk_id"]

    def test_token_count_uses_the_supplied_counter(self):
        records = self._records([_chunk("one two three four five", pages=[1])])
        assert records[0]["token_count"] == _count_tokens(records[0]["text"])


# --- overlap --------------------------------------------------------------- #


class TestApplyOverlap:
    def _two_records(self, *, second_type: str = "text", first_type: str = "text"):
        return [
            {
                "chunk_id": "a",
                "event_id": "e1",
                "chunk_type": first_type,
                "text": "Alpha one. Beta two. Gamma three. Delta four.",
                "text_raw": "Alpha one. Beta two. Gamma three. Delta four.",
                "metadata": {},
            },
            {
                "chunk_id": "b",
                "event_id": "e1",
                "chunk_type": second_type,
                "text": "Epsilon five. Zeta six.",
                "text_raw": "Epsilon five. Zeta six.",
                "metadata": {},
            },
        ]

    def test_overlap_is_actually_applied(self):
        records = self._two_records()
        applied = chunk_builder.apply_overlap(
            records, overlap_tokens=4, count_tokens=_count_tokens
        )
        assert applied == 1
        assert records[1]["text"].endswith("Epsilon five. Zeta six.")
        assert records[1]["text"] != records[1]["text_raw"]
        assert records[1]["metadata"]["overlap_tokens"] > 0

    def test_first_chunk_is_untouched(self):
        records = self._two_records()
        original = records[0]["text"]
        chunk_builder.apply_overlap(records, overlap_tokens=4, count_tokens=_count_tokens)
        assert records[0]["text"] == original

    def test_zero_overlap_is_a_no_op(self):
        records = self._two_records()
        assert (
            chunk_builder.apply_overlap(records, overlap_tokens=0, count_tokens=_count_tokens) == 0
        )
        assert records[1]["text"] == records[1]["text_raw"]

    def test_tables_are_never_given_a_prose_prefix(self):
        # Prepending prose would separate a table's header row from its body.
        records = self._two_records(second_type="table")
        assert (
            chunk_builder.apply_overlap(records, overlap_tokens=4, count_tokens=_count_tokens) == 0
        )

    def test_overlap_does_not_cross_documents(self):
        records = self._two_records()
        records[1]["event_id"] = "e2"
        assert (
            chunk_builder.apply_overlap(records, overlap_tokens=4, count_tokens=_count_tokens) == 0
        )

    def test_overlap_respects_the_budget(self):
        records = self._two_records()
        chunk_builder.apply_overlap(records, overlap_tokens=3, count_tokens=_count_tokens)
        added = records[1]["metadata"]["overlap_tokens"]
        assert 0 < added <= 6


# --- short chunks ---------------------------------------------------------- #


class TestMergeShortChunks:
    def _record(self, text: str, *, chunk_type: str = "text", event_id: str = "e1"):
        return {
            "chunk_id": text[:6],
            "event_id": event_id,
            "chunk_type": chunk_type,
            "text": text,
            "text_raw": text,
            "token_count": _count_tokens(text),
            "metadata": {},
        }

    def test_error_code_survives_the_length_filter(self):
        records = [self._record("0x80070005")]
        kept, stats = chunk_builder.merge_short_chunks(
            records, min_text_length=50, count_tokens=_count_tokens
        )
        assert len(kept) == 1
        assert stats["preserved_high_signal"] == 1
        assert kept[0]["metadata"]["short_high_signal"] is True

    def test_low_signal_fragment_is_merged_not_dropped(self):
        long_text = "This chunk is comfortably longer than the fifty character minimum."
        records = [self._record(long_text), self._record("see above")]
        kept, stats = chunk_builder.merge_short_chunks(
            records, min_text_length=50, count_tokens=_count_tokens
        )
        assert len(kept) == 1
        assert stats["merged"] == 1
        assert "see above" in kept[0]["text_raw"]
        assert kept[0]["metadata"]["merged_short_fragments"] == 1

    def test_nothing_is_silently_lost(self):
        long_text = "This chunk is comfortably longer than the fifty character minimum."
        records = [self._record(long_text), self._record("tail fragment")]
        kept, _ = chunk_builder.merge_short_chunks(
            records, min_text_length=50, count_tokens=_count_tokens
        )
        combined = " ".join(r["text_raw"] for r in kept)
        assert "tail fragment" in combined

    def test_short_fragment_is_not_merged_into_a_table(self):
        records = [self._record("| a | b |", chunk_type="table"), self._record("note")]
        kept, stats = chunk_builder.merge_short_chunks(
            records, min_text_length=50, count_tokens=_count_tokens
        )
        assert len(kept) == 2
        assert stats["merged"] == 0

    def test_empty_text_is_dropped(self):
        kept, stats = chunk_builder.merge_short_chunks(
            [self._record("   ")], min_text_length=50, count_tokens=_count_tokens
        )
        assert kept == []
        assert stats["dropped_empty"] == 1

    def test_leading_short_fragment_is_kept_when_there_is_no_predecessor(self):
        kept, _ = chunk_builder.merge_short_chunks(
            [self._record("orphan")], min_text_length=50, count_tokens=_count_tokens
        )
        assert len(kept) == 1


class TestHighSignalDetection:
    @pytest.mark.parametrize(
        "text",
        [
            "0x80070005",
            "%LINK-3-UPDOWN",
            "CSCvz-12345",
            "ERROR 42",
            "# show running-config",
            "$ journalctl -u novus",
            "show interface status",
        ],
    )
    def test_positive_cases(self, text: str):
        assert chunk_builder.is_high_signal(text)

    @pytest.mark.parametrize("text", ["see above", "continued", "the fix worked"])
    def test_negative_cases(self, text: str):
        assert not chunk_builder.is_high_signal(text)


class TestSummarise:
    def test_reports_coverage(self):
        records = [
            {"page_number": 1, "section_title": "A", "chunk_type": "text", "token_count": 100},
            {"page_number": None, "section_title": "", "chunk_type": "table", "token_count": 50},
        ]
        summary = chunk_builder.summarise_records(records)
        assert summary["chunks"] == 2
        assert summary["page_number_coverage"] == 0.5
        assert summary["section_title_coverage"] == 0.5
        assert summary["table_chunks"] == 1
        assert summary["distinct_pages"] == 1

    def test_empty_input(self):
        assert chunk_builder.summarise_records([]) == {"chunks": 0}
