"""
Tests for the per-document conversion plan.

The decisions under test are the ones that trade time against accuracy: whether
to run OCR and whether to run TableFormer. Both are deliberately biased towards
doing the work, so these tests care most about the cases where the pipeline
declines to do it.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import patch

import pytest

from tests.conftest import load_service_module

pdf_processor = load_service_module("pdf-processing-service", "services.pdf_processor")
pdf_triage = load_service_module("pdf-processing-service", "services.pdf_triage")

PDFProcessor = pdf_processor.PDFProcessor
ProcessingContext = pdf_processor.ProcessingContext


def _settings(**overrides):
    base = {
        "enable_ocr": False,
        "enable_selective_ocr": True,
        "ocr_image_only_ratio_threshold": 0.3,
        "tesseract_languages": ["eng"],
        "enable_table_structure_skip": True,
        "effective_docling_threads": 4,
        "docling_document_timeout": 900,
    }
    base.update(overrides)
    return SimpleNamespace(**base)


def _triage(
    page_count: int = 10,
    pages_with_text: int = 10,
    image_only_pages: int = 0,
    table_pages: list[int] | None = None,
    uninspectable_pages: int = 0,
    error: str | None = None,
):
    return pdf_triage.DocumentTriage(
        page_count=page_count,
        pages_with_text=pages_with_text,
        pages_with_zero_text=page_count - pages_with_text,
        image_only_pages=image_only_pages,
        table_pages=table_pages or [],
        uninspectable_pages=uninspectable_pages,
        error=error,
        pages=[],
    )


def _plan(settings, triage):
    processor = PDFProcessor.__new__(PDFProcessor)
    processor.settings = settings
    with patch.object(pdf_processor, "triage_pdf_bytes", return_value=triage):
        return processor.plan_conversion(
            b"%PDF-1.7 fake", ProcessingContext(event_id="e", tenant_id="t")
        )


class TestOcrDecision:
    def test_a_born_digital_document_does_not_pay_for_ocr(self):
        plan = _plan(_settings(), _triage())
        assert plan.variant.do_ocr is False
        assert plan.ocr_reason is None

    def test_a_scanned_document_opts_into_ocr(self):
        plan = _plan(_settings(), _triage(pages_with_text=0, image_only_pages=10))
        assert plan.variant.do_ocr is True
        assert "image-only" in plan.ocr_reason

    def test_a_partly_scanned_document_over_the_threshold_gets_ocr(self):
        # 4/10 image-only, threshold 0.3: a document with an inserted scanned
        # appendix still needs OCR for that appendix to be searchable.
        plan = _plan(_settings(), _triage(pages_with_text=6, image_only_pages=4))
        assert plan.variant.do_ocr is True

    def test_a_document_below_the_threshold_does_not(self):
        plan = _plan(_settings(), _triage(pages_with_text=9, image_only_pages=1))
        assert plan.variant.do_ocr is False

    def test_the_global_switch_still_forces_ocr_everywhere(self):
        plan = _plan(_settings(enable_ocr=True), _triage())
        assert plan.variant.do_ocr is True
        assert "forces" in plan.ocr_reason

    def test_disabling_selective_ocr_leaves_a_scan_unocred(self):
        """
        With selective OCR off, a scan gets no OCR. That is the coverage gate's
        problem to catch, and it will: the point is that it is not silent.
        """
        plan = _plan(
            _settings(enable_selective_ocr=False),
            _triage(pages_with_text=0, image_only_pages=10),
        )
        assert plan.variant.do_ocr is False

    def test_configured_languages_reach_the_converter_variant(self):
        plan = _plan(_settings(tesseract_languages=["eng", "deu"]), _triage())
        assert plan.variant.ocr_languages == ("eng", "deu")


class TestTableDecision:
    def test_tableformer_is_skipped_only_when_no_page_shows_table_signal(self):
        plan = _plan(_settings(), _triage())
        assert plan.variant.do_table_structure is False
        assert plan.table_skip_reason

    def test_a_document_with_table_signal_keeps_tableformer(self):
        plan = _plan(_settings(), _triage(table_pages=[3, 4]))
        assert plan.variant.do_table_structure is True

    def test_an_uninspectable_page_keeps_tableformer(self):
        """"Failed to look" must not be read as "found no tables"."""
        plan = _plan(_settings(), _triage(uninspectable_pages=1))
        assert plan.variant.do_table_structure is True

    def test_a_failed_triage_keeps_tableformer(self):
        plan = _plan(_settings(), _triage(error="cannot open"))
        assert plan.variant.do_table_structure is True

    def test_the_skip_can_be_disabled_entirely(self):
        plan = _plan(_settings(enable_table_structure_skip=False), _triage())
        assert plan.variant.do_table_structure is True


class TestVariantStability:
    def test_two_documents_with_the_same_needs_share_one_converter(self):
        """
        The variant keys the warm-converter cache, so equal needs must produce an
        equal variant. If they did not, every document would build its own
        converter and reload the models, which is the cost this redesign removes.
        """
        settings = _settings()
        first = _plan(settings, _triage(table_pages=[1]))
        second = _plan(settings, _triage(page_count=40, pages_with_text=40, table_pages=[7]))
        assert first.variant == second.variant
        assert hash(first.variant) == hash(second.variant)
