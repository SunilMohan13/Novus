"""
Tests for the extraction-coverage gate.

The behaviour under test is the one that used to be broken: a document that
extracted to nothing (or to a fraction of its pages) was reported as
CHUNKING_COMPLETED, so it looked ingested while being unsearchable. These tests
pin down that such a document now raises, and equally that a healthy document
and a legitimately OCR'd scan are not rejected.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from tests.conftest import load_service_module

pdf_processor = load_service_module("pdf-processing-service", "services.pdf_processor")
pdf_triage = load_service_module("pdf-processing-service", "services.pdf_triage")

ExtractionCoverageError = pdf_processor.ExtractionCoverageError
PDFProcessor = pdf_processor.PDFProcessor
ConversionPlan = pdf_processor.ConversionPlan
ProcessingContext = pdf_processor.ProcessingContext


def _settings(**overrides):
    base = {
        "min_page_attribution_ratio": 0.6,
        "min_text_coverage_ratio": 0.1,
    }
    base.update(overrides)
    return SimpleNamespace(**base)


def _triage(
    page_count: int = 10,
    pages_with_text: int = 10,
    image_only_pages: int = 0,
    uninspectable_pages: int = 0,
):
    return pdf_triage.DocumentTriage(
        page_count=page_count,
        pages_with_text=pages_with_text,
        pages_with_zero_text=page_count - pages_with_text,
        image_only_pages=image_only_pages,
        uninspectable_pages=uninspectable_pages,
        pages=[],
    )


def _plan(triage, *, do_ocr: bool = False):
    variant = pdf_processor.ConverterVariant(
        do_ocr=do_ocr,
        do_table_structure=True,
        num_threads=2,
        document_timeout=None,
        ocr_languages=("eng",),
    )
    return ConversionPlan(triage=triage, variant=variant)


def _context():
    return ProcessingContext(event_id="evt-1", tenant_id="tenant-1")


def _chunks(pages):
    return [{"text": f"chunk for page {p}", "page_number": p} for p in pages]


def _gate(settings, chunks, plan, conversion=None):
    processor = PDFProcessor.__new__(PDFProcessor)
    processor.settings = settings
    processor._enforce_coverage_gate(
        chunks, plan, conversion or {"status": "success", "errors": []}, _context()
    )


class TestZeroChunks:
    def test_a_document_that_produced_nothing_is_rejected(self):
        with pytest.raises(ExtractionCoverageError) as excinfo:
            _gate(_settings(), [], _plan(_triage()))
        assert excinfo.value.diagnostics["reason"] == "zero_chunks"

    def test_an_image_only_document_says_ocr_may_be_needed(self):
        """The diagnostic has to tell an operator what to do next."""
        triage = _triage(page_count=8, pages_with_text=0, image_only_pages=8)
        with pytest.raises(ExtractionCoverageError) as excinfo:
            _gate(_settings(), [], _plan(triage))
        assert "OCR" in str(excinfo.value)


class TestPageAttribution:
    def test_a_document_where_most_pages_vanished_is_rejected(self):
        # 3 of 10 extractable pages represented: the old slicing bug looked
        # exactly like this and reported success.
        with pytest.raises(ExtractionCoverageError) as excinfo:
            _gate(_settings(), _chunks([1, 2, 3]), _plan(_triage()))
        assert excinfo.value.diagnostics["reason"] == "under_extracted"
        assert excinfo.value.diagnostics["page_attribution_ratio"] == pytest.approx(0.3)

    def test_a_fully_extracted_document_passes(self):
        _gate(_settings(), _chunks(range(1, 11)), _plan(_triage()))

    def test_attribution_is_measured_against_pages_that_had_text(self):
        """
        A document that is half scanned images should not be failed for the
        pages that never had a text layer to begin with; that is what the OCR
        decision is for, and double-penalising it would reject valid documents.
        """
        triage = _triage(page_count=10, pages_with_text=4, image_only_pages=6)
        _gate(_settings(), _chunks([1, 2, 3, 4]), _plan(triage))

    def test_ocr_runs_are_judged_against_every_page(self):
        triage = _triage(page_count=10, pages_with_text=2, image_only_pages=8)
        with pytest.raises(ExtractionCoverageError):
            _gate(_settings(), _chunks([1, 2]), _plan(triage, do_ocr=True))


class TestTextLayer:
    def test_a_scan_that_ocr_did_not_run_on_is_rejected(self):
        triage = _triage(page_count=10, pages_with_text=0, image_only_pages=10)
        with pytest.raises(ExtractionCoverageError) as excinfo:
            _gate(_settings(), _chunks(range(1, 11)), _plan(triage))
        assert excinfo.value.diagnostics["reason"] == "no_text_layer"

    def test_a_scan_that_ocr_rescued_is_accepted(self):
        triage = _triage(page_count=10, pages_with_text=0, image_only_pages=10)
        _gate(_settings(), _chunks(range(1, 11)), _plan(triage, do_ocr=True))


class TestDiagnostics:
    def test_diagnostics_carry_the_docling_status_and_triage_facts(self):
        conversion = {"status": "partial_success", "errors": ["page 4 failed"]}
        with pytest.raises(ExtractionCoverageError) as excinfo:
            _gate(_settings(), _chunks([1]), _plan(_triage()), conversion)
        diagnostics = excinfo.value.diagnostics
        assert diagnostics["docling_status"] == "partial_success"
        assert diagnostics["docling_errors"] == ["page 4 failed"]
        assert diagnostics["triage"]["page_count"] == 10
        assert diagnostics["do_ocr"] is False
