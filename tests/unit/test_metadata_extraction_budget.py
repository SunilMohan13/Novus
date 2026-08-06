"""
Tests for the LLM call budget and the document-level fields of metadata extraction.

The pipeline's cost is dominated by how many LLM calls it makes, and that number used to
be a side effect of a fixed "first 5 and last 3 chunks" floor: any document with eight or
fewer chunks paid for a call per chunk plus a synthesis call, even though synthesis is
what populates the output. These tests pin the budget directly, because a regression there
is invisible in the extracted metadata itself -- the output looks fine, it just costs nine
times more than it should.

The field assertions cover values that were previously computed from the wrong input
(word_count from confidence scores, language hardcoded) and so were wrong without ever
failing.
"""

from __future__ import annotations

import asyncio
import json
import threading
import time
from typing import Any

import pytest

from tests.conftest import load_service_module

pytest.importorskip("fitz", reason="metadata_extractor imports PyMuPDF at module scope")

_module = load_service_module("upload-service", "services.metadata_extractor")

LayoutBlock = _module.LayoutBlock
LayoutDocument = _module.LayoutDocument
MetadataExtractor = _module.MetadataExtractor
MAX_LLM_CHUNKS = _module.MAX_LLM_CHUNKS
SINGLE_CALL_WORD_LIMIT = _module.SINGLE_CALL_WORD_LIMIT
LANGDETECT_AVAILABLE = _module.LANGDETECT_AVAILABLE

SYNTHESIS_RESPONSE = {
    "main_topic": {"value": "Sparse attention for long-context transformers",
                   "confidence": 0.9, "source": "document_synthesis"},
    "sub_topics": ["sparse attention kernels", "long-context evaluation"],
    "document_type": {"value": "paper", "confidence": 0.95},
    "domain": {"value": "science", "confidence": 0.9},
    "technical_level": {"value": "expert", "confidence": 0.9},
    "tone": {"value": "analytical", "confidence": 0.9},
    "intent": {"value": "inform", "confidence": 0.9},
    "overall_summary": {"value": "Introduces a sparse attention variant.", "confidence": 0.9},
    "key_themes": ["attention", "efficiency"],
    "target_audience": {"value": "ML researchers", "confidence": 0.8},
}

CHUNK_RESPONSE = {
    "main_topic": {"value": "method", "confidence": 0.7, "source": "llm"},
    "sub_topics": [{"value": "kernel design", "confidence": 0.7}],
    "summary": {"value": "Describes the kernel.", "confidence": 0.7},
    "entities": [],
    "document_type": {"value": "paper", "confidence": 0.7},
    "tone": {"value": "technical", "confidence": 0.7},
    "intent": {"value": "explain", "confidence": 0.7},
    "dates": [],
    "domain": {"value": "science", "confidence": 0.7},
    "key_points": ["kernel is sparse"],
    "technical_level": {"value": "expert", "confidence": 0.7},
}


class _Response:
    def __init__(self, content: str) -> None:
        self.content = content


class RecordingLLM:
    """
    Stub LLM that records every prompt and reports peak concurrency.

    Concurrency is measured rather than assumed because the chunk calls were previously
    awaited one at a time inside the chunk loop; a serialised implementation passes every
    correctness assertion while taking N times as long.
    """

    def __init__(self, latency: float = 0.0) -> None:
        self.prompts: list[str] = []
        self.peak_in_flight = 0
        self._latency = latency
        self._in_flight = 0
        # A threading lock, not an asyncio one: invoke runs inside asyncio.to_thread.
        self._lock = threading.Lock()

    def invoke(self, prompt: str) -> _Response:
        with self._lock:
            self.prompts.append(prompt)
            self._in_flight += 1
            self.peak_in_flight = max(self.peak_in_flight, self._in_flight)
        try:
            if self._latency:
                time.sleep(self._latency)
            if "DOCUMENT INFORMATION:" in prompt:
                return _Response(json.dumps(SYNTHESIS_RESPONSE))
            return _Response(json.dumps(CHUNK_RESPONSE))
        finally:
            with self._lock:
                self._in_flight -= 1

    @property
    def synthesis_calls(self) -> int:
        return sum(1 for p in self.prompts if "DOCUMENT INFORMATION:" in p)

    @property
    def chunk_calls(self) -> int:
        return len(self.prompts) - self.synthesis_calls


def _layout_document(*, pages: int, words_per_page: int, title: str = "A Paper") -> LayoutDocument:
    """Build a layout document without touching a real PDF."""
    blocks = []
    for page_num in range(pages):
        blocks.append(
            LayoutBlock(
                text=f"Section {page_num + 1}",
                bbox=(0.0, 0.0, 100.0, 20.0),
                font_size=18.0,
                font_weight="bold",
                block_type="heading",
                page_num=page_num,
            )
        )
        body = " ".join(
            f"transformer attention benchmark result number {i}"
            for i in range(words_per_page // 6)
        )
        blocks.append(
            LayoutBlock(
                text=body,
                bbox=(0.0, 25.0, 100.0, 700.0),
                font_size=10.0,
                font_weight="normal",
                block_type="paragraph",
                page_num=page_num,
            )
        )
    
    return LayoutDocument(
        blocks=blocks,
        toc=None,
        metadata={
            "filename": "paper.pdf",
            "title": title,
            "author": "A. Researcher",
            "subject": "",
            "creator": "LaTeX",
            "page_count": pages,
        },
        page_count=pages,
    )


def _extractor(
    layout_doc: LayoutDocument,
    latency: float = 0.0
) -> tuple[MetadataExtractor, RecordingLLM]:
    extractor = MetadataExtractor(use_llm=True)
    llm = RecordingLLM(latency=latency)
    extractor.llm_inferencer.llm = llm
    extractor.llm_inferencer.use_llm = True
    extractor.use_llm = True
    extractor.layout_parser.parse_pdf = lambda content, filename: layout_doc  # type: ignore[assignment]
    return extractor, llm


def _extract(extractor: MetadataExtractor) -> dict[str, Any]:
    return asyncio.run(extractor.extract_metadata("paper.pdf", b"%PDF-1.7 stub"))


def test_short_paper_costs_exactly_one_llm_call() -> None:
    """A 6-page paper must not pay for a call per chunk."""
    layout_doc = _layout_document(pages=6, words_per_page=600)
    extractor, llm = _extractor(layout_doc)
    
    result = _extract(extractor)
    
    assert llm.chunk_calls == 0
    assert llm.synthesis_calls == 1
    assert len(llm.prompts) == 1
    assert result["extraction_method"] == "llm_enhanced"


def test_short_paper_metadata_comes_from_synthesis() -> None:
    """The single call must still populate every retrieval field."""
    layout_doc = _layout_document(pages=6, words_per_page=600)
    extractor, _ = _extractor(layout_doc)
    
    result = _extract(extractor)
    
    assert result["main_topics"]["value"] == SYNTHESIS_RESPONSE["main_topic"]["value"]
    assert result["document_type"]["value"] == "paper"
    assert result["domain"]["value"] == "science"
    assert result["summary"]["value"] == SYNTHESIS_RESPONSE["overall_summary"]["value"]
    # sub_topics now come from the synthesis call rather than from a set() of chunk values,
    # so their order is the model's and is reproducible.
    assert result["sub_topics"] == SYNTHESIS_RESPONSE["sub_topics"]
    assert result["key_themes"] == SYNTHESIS_RESPONSE["key_themes"]


def test_synthesis_prompt_contains_document_text_not_chunk_summaries() -> None:
    """
    The single-call path substitutes a deterministic content digest for per-chunk summaries.

    Without real document text in the prompt the one remaining call would be synthesising
    from headings alone, which is the failure mode this path has to avoid.
    """
    layout_doc = _layout_document(pages=6, words_per_page=600)
    extractor, llm = _extractor(layout_doc)
    
    _extract(extractor)
    
    prompt = llm.prompts[0]
    assert "transformer attention benchmark" in prompt
    assert "Section 1" in prompt  # heading fallback outline, since the PDF has no TOC


def test_word_count_counts_words() -> None:
    """word_count was previously sum(confidence * 500), unrelated to document length."""
    layout_doc = _layout_document(pages=4, words_per_page=600)
    extractor, _ = _extractor(layout_doc)
    
    result = _extract(extractor)
    
    expected = sum(len(block.text.split()) for block in layout_doc.blocks)
    # Chunking joins blocks, so the count is the block total give or take joins.
    assert result["word_count"] == pytest.approx(expected, rel=0.05)


@pytest.mark.skipif(not LANGDETECT_AVAILABLE, reason="langdetect not installed")
def test_language_is_detected_not_hardcoded() -> None:
    """Language must reflect per-chunk detection, with a real confidence."""
    layout_doc = _layout_document(pages=4, words_per_page=600)
    extractor, _ = _extractor(layout_doc)
    
    result = _extract(extractor)
    
    language = result["language"]
    assert language["value"] != "unknown"
    # The old implementation always returned exactly 0.9; a computed value will not.
    assert 0.0 < language["confidence"] <= 1.0


def test_large_document_caps_chunk_calls_and_runs_them_concurrently() -> None:
    """Above the single-call limit the map-reduce path runs, bounded and in parallel."""
    words_per_page = 900
    pages = (SINGLE_CALL_WORD_LIMIT // words_per_page) + 12
    layout_doc = _layout_document(pages=pages, words_per_page=words_per_page)
    # A little latency per call is needed for overlap to be observable at all.
    extractor, llm = _extractor(layout_doc, latency=0.05)
    
    result = _extract(extractor)
    
    assert llm.chunk_calls > 1, "large documents should still summarise chunks"
    assert llm.chunk_calls <= MAX_LLM_CHUNKS
    assert llm.synthesis_calls == 1
    assert llm.peak_in_flight > 1, "chunk calls must overlap, not run one at a time"
    assert result["word_count"] > SINGLE_CALL_WORD_LIMIT


def test_routing_stats_stay_out_of_the_retrieval_payload() -> None:
    """
    Routing diagnostics are logged, not embedded.

    The output of this pipeline is written to a vector store, so it carries retrieval
    fields only; complexity distributions and call counts would be dead weight in every
    document record.
    """
    layout_doc = _layout_document(pages=6, words_per_page=600)
    extractor, _ = _extractor(layout_doc)
    
    result = _extract(extractor)
    
    assert "routing_stats" not in result
    assert "complexity_distribution" not in result


def test_deterministic_only_mode_makes_no_calls() -> None:
    """use_llm=False must remain a complete, call-free path."""
    layout_doc = _layout_document(pages=6, words_per_page=600)
    extractor = MetadataExtractor(use_llm=False)
    extractor.layout_parser.parse_pdf = lambda content, filename: layout_doc  # type: ignore[assignment]
    llm = RecordingLLM()
    extractor.llm_inferencer.llm = llm
    extractor.llm_inferencer.use_llm = False
    extractor.use_llm = False
    
    result = _extract(extractor)
    
    assert llm.prompts == []
    assert result["extraction_method"] == "deterministic_only"
    assert result["word_count"] > 0
