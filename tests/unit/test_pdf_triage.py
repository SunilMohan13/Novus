"""
Tests for the OCR and TableFormer decisions derived from PyMuPDF triage.

Both decisions are asymmetric: doing unnecessary work costs time, while skipping
necessary work silently loses content. These tests pin that bias, especially the
"unknown means run it" cases, which is where a naive implementation would happily
skip TableFormer on a document it simply failed to inspect.
"""

from __future__ import annotations

import pytest

from tests.conftest import load_service_module

# No PyMuPDF needed: the module imports it lazily precisely so this policy can be
# tested outside the service image.
_triage_module = load_service_module("pdf-processing-service", "services.pdf_triage")

PYMUPDF_AVAILABLE = _triage_module.PYMUPDF_AVAILABLE
DocumentTriage = _triage_module.DocumentTriage
PageTriage = _triage_module.PageTriage
should_detect_tables = _triage_module.should_detect_tables
should_use_ocr = _triage_module.should_use_ocr
triage_pdf_bytes = _triage_module.triage_pdf_bytes


def _triage(
    *,
    page_count: int,
    pages_with_text: int = 0,
    image_only: int = 0,
    table_pages: list[int] | None = None,
    uninspectable: int = 0,
    error: str | None = None,
) -> DocumentTriage:
    triage = DocumentTriage(
        page_count=page_count,
        pages_with_text=pages_with_text,
        pages_with_zero_text=page_count - pages_with_text,
        image_only_pages=image_only,
        table_pages=table_pages or [],
        uninspectable_pages=uninspectable,
        error=error,
    )
    return triage


class TestRatios:
    def test_text_coverage(self):
        assert _triage(page_count=10, pages_with_text=7).text_coverage == pytest.approx(0.7)

    def test_ratios_of_empty_document_are_zero(self):
        empty = _triage(page_count=0)
        assert empty.text_coverage == 0.0
        assert empty.image_only_ratio == 0.0
        assert empty.chars_per_page == 0.0

    def test_has_tables_follows_table_pages(self):
        assert _triage(page_count=3, table_pages=[1]).has_tables is True
        assert _triage(page_count=3).has_tables is False


class TestOcrDecision:
    def test_born_digital_document_skips_ocr(self):
        triage = _triage(page_count=20, pages_with_text=20, image_only=0)
        assert should_use_ocr(triage, image_only_ratio_threshold=0.2) is False

    def test_fully_scanned_document_gets_ocr(self):
        triage = _triage(page_count=10, pages_with_text=0, image_only=10)
        assert should_use_ocr(triage, image_only_ratio_threshold=0.2) is True

    def test_partly_scanned_document_over_threshold_gets_ocr(self):
        triage = _triage(page_count=10, pages_with_text=7, image_only=3)
        assert should_use_ocr(triage, image_only_ratio_threshold=0.2) is True

    def test_a_single_scanned_page_in_a_long_document_does_not_trigger_ocr(self):
        # One incidental image page should not cost a full OCR pass.
        triage = _triage(page_count=100, pages_with_text=99, image_only=1)
        assert should_use_ocr(triage, image_only_ratio_threshold=0.2) is False

    def test_threshold_is_inclusive(self):
        triage = _triage(page_count=10, pages_with_text=8, image_only=2)
        assert should_use_ocr(triage, image_only_ratio_threshold=0.2) is True

    def test_empty_document_does_not_request_ocr(self):
        assert should_use_ocr(_triage(page_count=0), image_only_ratio_threshold=0.2) is False


class TestTableDecision:
    def test_tables_detected_means_run_tableformer(self):
        assert should_detect_tables(_triage(page_count=5, table_pages=[2])) is True

    def test_no_table_signal_allows_skipping(self):
        assert should_detect_tables(_triage(page_count=5, pages_with_text=5)) is False

    def test_triage_error_forces_tableformer(self):
        triage = _triage(page_count=5, error="RuntimeError: broken xref")
        assert should_detect_tables(triage) is True

    def test_empty_document_forces_tableformer(self):
        assert should_detect_tables(_triage(page_count=0)) is True

    def test_a_single_uninspectable_page_forces_tableformer(self):
        # "We could not look" must never be read as "there are no tables".
        triage = _triage(page_count=50, pages_with_text=50, uninspectable=1)
        assert should_detect_tables(triage) is True


class TestSerialisation:
    def test_to_dict_reports_the_gate_inputs(self):
        triage = _triage(
            page_count=10, pages_with_text=6, image_only=4, table_pages=[1, 2], uninspectable=1
        )
        payload = triage.to_dict()
        assert payload["page_count"] == 10
        assert payload["pages_with_zero_text"] == 4
        assert payload["text_coverage"] == 0.6
        assert payload["image_only_ratio"] == 0.4
        assert payload["table_pages"] == 2
        assert payload["uninspectable_pages"] == 1


class TestMissingPyMuPDF:
    @pytest.mark.skipif(PYMUPDF_AVAILABLE, reason="PyMuPDF is installed here")
    def test_absent_pymupdf_reports_an_error_rather_than_a_clean_empty_result(self):
        # An empty-but-successful triage would read as "document has no tables and
        # no text", which the gate must not accept.
        triage = triage_pdf_bytes(b"%PDF-1.7 not really a pdf")
        assert triage.error is not None
        assert should_detect_tables(triage) is True


class TestPageTriage:
    def test_image_only_page_is_flagged(self):
        page = PageTriage(
            index=0, char_count=0, image_count=1, has_text=False, is_image_only=True, table_signal=False
        )
        assert page.is_image_only is True

    def test_inspection_failure_defaults_to_false(self):
        page = PageTriage(
            index=0, char_count=10, image_count=0, has_text=False, is_image_only=False, table_signal=False
        )
        assert page.inspection_failed is False
