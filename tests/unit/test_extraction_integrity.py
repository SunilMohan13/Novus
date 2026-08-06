"""
Tests for the extraction-integrity harness.

The important cases here are the two synthetic chunk sets: ``_defective_chunks``
reproduces what the pipeline emits today (null structural metadata, no boundary
overlap, a table split away from its header) and ``_healthy_chunks`` reproduces
the Phase 1 target. If the harness cannot tell these apart it cannot gate the
redesign, so these tests are what make the gate trustworthy.
"""

from __future__ import annotations

import json
from typing import Any

from evals.extraction_integrity import (
    analyse_chunks,
    evaluate_gates,
    has_table_header,
    load_chunks,
    looks_high_signal,
    shared_boundary_tokens,
    table_row_count,
)


def _defective_chunks() -> list[dict[str, Any]]:
    """Today's output: flat metadata lookups miss, so structure is absent."""
    return [
        {
            "chunk_id": "c1",
            "event_id": "doc-1",
            "text": "The interface began flapping shortly after the upgrade completed.",
            "page_number": None,
            "section_title": "",
            "heading_level": None,
            "chunk_type": "text",
            "metadata": {"pdf_name": "ticket.pdf"},
        },
        {
            "chunk_id": "c2",
            "event_id": "doc-1",
            # No shared tokens with c1: overlap is zero, as configured-but-ignored.
            "text": "Replacing the optic resolved the condition permanently.",
            "page_number": None,
            "section_title": "",
            "heading_level": None,
            "chunk_type": "text",
            "metadata": {"pdf_name": "ticket.pdf"},
        },
        {
            "chunk_id": "c3",
            "event_id": "doc-1",
            # Table body rows with no header separator: decapitated by re-splitting.
            "text": "| Gi1/0/7 | 412 | 19 | down |\n| Gi1/0/8 | 0 | 0 | up |",
            "page_number": None,
            "section_title": "",
            "heading_level": None,
            "chunk_type": "table",
            "metadata": {"pdf_name": "ticket.pdf"},
        },
    ]


def _healthy_chunks() -> list[dict[str, Any]]:
    """Phase 1 target: structure present at both levels, real overlap, intact table."""
    shared_tail = "the optic was replaced during the maintenance window and the link stabilised"
    return [
        {
            "chunk_id": "c1",
            "event_id": "doc-1",
            "text": f"The interface began flapping after the upgrade. Eventually {shared_tail}",
            "page_number": 3,
            "section_title": "Symptom",
            "heading_level": 2,
            "chunk_type": "text",
            "token_count": 42,
            "metadata": {
                "page_number": 3,
                "section_title": "Symptom",
                "heading_level": 2,
                "heading_path": "Incident 4471 > Symptom",
                "parent_chunk_id": "p1",
            },
        },
        {
            "chunk_id": "c2",
            "event_id": "doc-1",
            "text": f"{shared_tail} for the remainder of the observation period.",
            "page_number": 4,
            "section_title": "Resolution",
            "heading_level": 2,
            "chunk_type": "text",
            "token_count": 38,
            "metadata": {
                "page_number": 4,
                "section_title": "Resolution",
                "heading_level": 2,
                "heading_path": "Incident 4471 > Resolution",
                "parent_chunk_id": "p1",
            },
        },
        {
            "chunk_id": "c3",
            "event_id": "doc-1",
            "text": (
                "| Interface | Errors | Drops | State |\n"
                "| --- | --- | --- | --- |\n"
                "| Gi1/0/7 | 412 | 19 | down |"
            ),
            "page_number": 5,
            "section_title": "Interface Error Counters",
            "heading_level": 2,
            "chunk_type": "table",
            "token_count": 30,
            "metadata": {
                "page_number": 5,
                "section_title": "Interface Error Counters",
                "heading_level": 2,
                "heading_path": "Incident 4471 > Interface Error Counters",
                "parent_chunk_id": "p2",
            },
        },
    ]


class TestPrimitives:
    def test_shared_boundary_tokens_finds_overlap(self):
        assert shared_boundary_tokens("alpha beta gamma delta", "gamma delta epsilon") == 2

    def test_shared_boundary_tokens_zero_when_disjoint(self):
        assert shared_boundary_tokens("alpha beta", "gamma delta") == 0

    def test_shared_boundary_tokens_handles_empty(self):
        assert shared_boundary_tokens("", "anything") == 0
        assert shared_boundary_tokens("anything", "") == 0

    def test_table_row_count_excludes_separator(self):
        text = "| A | B |\n| --- | --- |\n| 1 | 2 |\n| 3 | 4 |"
        assert table_row_count(text) == 3
        assert has_table_header(text) is True

    def test_headerless_table_detected(self):
        assert has_table_header("| 1 | 2 |\n| 3 | 4 |") is False

    def test_high_signal_patterns(self):
        assert looks_high_signal("0x80070005")
        assert looks_high_signal("%LINK-3-UPDOWN")
        assert looks_high_signal("# show logging")
        assert not looks_high_signal("see the section above")


class TestDefectDetection:
    def test_metadata_absence_is_reported(self):
        report = analyse_chunks(_defective_chunks()).to_dict()
        assert report["top_level_coverage"]["page_number"] == 0.0
        assert report["top_level_coverage"]["section_title"] == 0.0
        assert report["top_level_coverage"]["heading_level"] == 0.0
        assert report["nested_metadata_coverage"]["section_title"] == 0.0
        assert report["distinct_pages_attributed"] == 0

    def test_zero_overlap_is_reported(self):
        report = analyse_chunks(_defective_chunks()).to_dict()
        assert report["overlap"]["adjacent_pairs"] == 2
        assert report["overlap"]["pairs_with_overlap_ratio"] == 0.0
        assert report["overlap"]["mean_overlap_tokens"] == 0.0

    def test_decapitated_table_is_reported(self):
        report = analyse_chunks(_defective_chunks()).to_dict()
        assert report["tables"]["chunks_with_table_rows"] == 1
        assert report["tables"]["missing_header_ratio"] == 1.0

    def test_gates_fail_on_defective_output(self):
        failures = evaluate_gates(analyse_chunks(_defective_chunks()))
        assert failures, "defective chunk set must fail the gates"
        joined = " ".join(failures)
        assert "page_number" in joined
        assert "header row" in joined

    def test_gates_pass_on_healthy_output(self):
        assert evaluate_gates(analyse_chunks(_healthy_chunks())) == []

    def test_healthy_output_reports_real_overlap(self):
        report = analyse_chunks(_healthy_chunks()).to_dict()
        assert report["top_level_coverage"]["page_number"] == 1.0
        assert report["nested_metadata_coverage"]["heading_path"] == 1.0
        assert report["overlap"]["pairs_with_overlap_ratio"] > 0.0
        assert report["overlap"]["mean_overlap_tokens"] >= 4.0
        assert report["tables"]["missing_header_ratio"] == 0.0
        assert report["distinct_pages_attributed"] == 3

    def test_empty_chunk_set_fails_loudly(self):
        assert evaluate_gates(analyse_chunks([])) == ["no chunks produced at all"]


class TestShortChunks:
    def test_short_high_signal_chunk_is_counted(self):
        chunks = [
            {"chunk_id": "a", "event_id": "d", "text": "0x80070005", "metadata": {}},
            {"chunk_id": "b", "event_id": "d", "text": "ok", "metadata": {}},
        ]
        report = analyse_chunks(chunks, min_text_length=50).to_dict()
        assert report["short_chunks"]["count"] == 2
        assert report["short_chunks"]["high_signal_count"] == 1


class TestPageAttribution:
    def test_page_attribution_ratio_uses_source_page_count(self):
        report = analyse_chunks(_healthy_chunks(), source_page_count=6).to_dict()
        assert report["source_page_count"] == 6
        assert report["page_attribution_ratio"] == round(3 / 6, 4)

    def test_pages_with_zero_text_passed_through(self):
        report = analyse_chunks(_healthy_chunks(), pages_with_zero_text=2).to_dict()
        assert report["pages_with_zero_text"] == 2


class TestLoading:
    def test_loads_json_array(self, tmp_path):
        path = tmp_path / "chunks.json"
        path.write_text(json.dumps(_healthy_chunks()), encoding="utf-8")
        assert len(load_chunks(path)) == 3

    def test_loads_wrapped_object(self, tmp_path):
        path = tmp_path / "chunks.json"
        path.write_text(json.dumps({"chunks": _healthy_chunks()}), encoding="utf-8")
        assert len(load_chunks(path)) == 3

    def test_loads_jsonl(self, tmp_path):
        path = tmp_path / "chunks.jsonl"
        path.write_text(
            "\n".join(json.dumps(chunk) for chunk in _healthy_chunks()), encoding="utf-8"
        )
        assert len(load_chunks(path)) == 3

    def test_empty_file_yields_no_chunks(self, tmp_path):
        path = tmp_path / "empty.json"
        path.write_text("", encoding="utf-8")
        assert load_chunks(path) == []
