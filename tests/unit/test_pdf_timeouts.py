"""
Tests for the two nested per-document timeouts.

Docling has its own ``document_timeout`` that returns partial results; the service
wraps the worker future in an ``asyncio.wait_for``. The ordering matters: if the
outer guard fires first, the partial result is thrown away and the worker is
orphaned still converting.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from tests.conftest import load_service_module

pdf_processor = load_service_module("pdf-processing-service", "services.pdf_processor")
pdf_triage = load_service_module("pdf-processing-service", "services.pdf_triage")


def _plan(document_timeout: float | None):
    variant = pdf_processor.ConverterVariant(
        do_ocr=False,
        do_table_structure=True,
        num_threads=4,
        document_timeout=document_timeout,
        ocr_languages=("eng",),
    )
    return pdf_processor.ConversionPlan(variant=variant, triage=pdf_triage.DocumentTriage())


def _outer(processing_timeout: int, document_timeout: float | None) -> float:
    processor = pdf_processor.PDFProcessor.__new__(pdf_processor.PDFProcessor)
    processor.settings = SimpleNamespace(docling_processing_timeout=processing_timeout)
    return processor._outer_timeout(_plan(document_timeout))


class TestOuterTimeout:
    def test_the_outer_guard_always_leaves_docling_room_to_finish(self):
        """
        The shipped defaults used to be inverted (1200s outer vs 1800s inside), so
        the outer guard always won and no document ever produced partial results.
        """
        assert _outer(processing_timeout=1200, document_timeout=1800) == pytest.approx(1920)

    def test_a_larger_configured_timeout_is_respected(self):
        assert _outer(processing_timeout=7200, document_timeout=1800) == pytest.approx(7200)

    def test_a_document_timeout_of_zero_falls_back_to_the_configured_value(self):
        assert _outer(processing_timeout=900, document_timeout=None) == pytest.approx(900)

    def test_the_outer_guard_is_never_below_the_docling_timeout(self):
        for processing, document in ((60, 1800), (1800, 1800), (3600, 5400)):
            assert _outer(processing, document) > document
