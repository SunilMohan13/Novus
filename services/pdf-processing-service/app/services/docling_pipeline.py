"""
Warm, process-wide Docling converter and chunker.

The previous implementation built a fresh ``DocumentConverter`` for every 20-page
slice of every document. Docling caches its pipeline (layout model, TableFormer
weights) per converter instance, so a new instance always means a cold load, and a
200-page PDF paid for ten of them. Here converters are built once per
configuration variant and reused for the lifetime of the process.

Variants exist because OCR and table structure are now per-document decisions
(see ``pdf_triage``). There are at most four combinations, and in practice one or
two are ever used, so the cache stays small while still letting a scanned document
opt into OCR without forcing it on everything else.

Docling is imported lazily. It pulls in Torch, and importing that at module scope
would slow every consumer of this package, including the unit tests.
"""

from __future__ import annotations

import logging
import os
import threading
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)

# Where `docling-tools models download` puts weights in the image. When present,
# Docling loads from disk and performs no network access at runtime, which is what
# removes the download lock and its backoff sleeps.
ARTIFACTS_PATH_ENV = "DOCLING_ARTIFACTS_PATH"

_CACHE: dict[ConverterVariant, Any] = {}
_CACHE_LOCK = threading.Lock()
_CHUNKER_CACHE: dict[tuple[int, str], Any] = {}
_CHUNKER_LOCK = threading.Lock()


@dataclass(frozen=True)
class ConverterVariant:
    """
    The axes along which a converter's pipeline actually differs.

    Frozen and hashable so it can key the cache. Only options that change model
    loading or inference behaviour belong here; anything else would fragment the
    cache and reintroduce cold starts.
    """

    do_ocr: bool = False
    do_table_structure: bool = True
    num_threads: int = 4
    document_timeout: float | None = None
    ocr_languages: tuple[str, ...] = ("eng",)

    def describe(self) -> str:
        return (
            f"ocr={self.do_ocr} tables={self.do_table_structure} "
            f"threads={self.num_threads} timeout={self.document_timeout}"
        )


def _import_docling() -> dict[str, Any]:
    """
    Resolve Docling symbols, tolerating their movement across 2.x releases.

    ``AcceleratorOptions`` lives in ``docling.datamodel.accelerator_options`` in
    newer builds and is only re-exported from ``pipeline_options`` for
    compatibility, so both locations are tried rather than pinning one.
    """
    from docling.datamodel.base_models import InputFormat
    from docling.datamodel.pipeline_options import PdfPipelineOptions
    from docling.document_converter import DocumentConverter, PdfFormatOption

    try:
        from docling.datamodel.accelerator_options import (
            AcceleratorDevice,
            AcceleratorOptions,
        )
    except ImportError:  # pragma: no cover - depends on the installed docling build
        from docling.datamodel.pipeline_options import (  # type: ignore[no-redef]
            AcceleratorDevice,
            AcceleratorOptions,
        )

    symbols: dict[str, Any] = {
        "InputFormat": InputFormat,
        "PdfPipelineOptions": PdfPipelineOptions,
        "DocumentConverter": DocumentConverter,
        "PdfFormatOption": PdfFormatOption,
        "AcceleratorDevice": AcceleratorDevice,
        "AcceleratorOptions": AcceleratorOptions,
    }

    # The image installs the `tesseract-ocr` apt package, i.e. the CLI binary, not
    # the `tesserocr` Python bindings. TesseractOcrOptions would require the
    # latter, so the CLI variant is the one that matches what is actually present.
    try:
        from docling.datamodel.pipeline_options import TesseractCliOcrOptions

        symbols["TesseractCliOcrOptions"] = TesseractCliOcrOptions
    except ImportError:  # pragma: no cover
        symbols["TesseractCliOcrOptions"] = None

    try:
        from docling.datamodel.pipeline_options import TableFormerMode

        symbols["TableFormerMode"] = TableFormerMode
    except ImportError:  # pragma: no cover
        symbols["TableFormerMode"] = None

    return symbols


def build_pipeline_options(variant: ConverterVariant, symbols: dict[str, Any]) -> Any:
    """Translate a variant into ``PdfPipelineOptions``."""
    accelerator = symbols["AcceleratorOptions"](
        # Set explicitly. Left unset, Docling falls back to OMP_NUM_THREADS, which
        # the service sets from TORCH_NUM_THREADS — so a PyTorch tuning knob ended
        # up governing layout and TableFormer inference parallelism.
        num_threads=max(1, variant.num_threads),
        device=symbols["AcceleratorDevice"].CPU,
    )

    options = symbols["PdfPipelineOptions"](
        do_ocr=variant.do_ocr,
        do_table_structure=variant.do_table_structure,
        accelerator_options=accelerator,
    )

    if variant.document_timeout:
        # Without this there is no per-document limit at all. On timeout Docling
        # returns PARTIAL_SUCCESS with whatever it finished, which the coverage
        # gate can then judge, instead of a future timing out and orphaning work.
        options.document_timeout = float(variant.document_timeout)

    artifacts_path = os.getenv(ARTIFACTS_PATH_ENV)
    if artifacts_path and os.path.isdir(artifacts_path):
        options.artifacts_path = artifacts_path
    elif artifacts_path:
        logger.warning(
            "%s=%s does not exist; Docling will fall back to downloading models at runtime",
            ARTIFACTS_PATH_ENV,
            artifacts_path,
        )

    if variant.do_table_structure and symbols.get("TableFormerMode") is not None:
        # ACCURATE is Docling's own default and is kept deliberately: it is the
        # single largest cost but it is also what makes table cell boundaries
        # trustworthy, and this corpus answers a lot of questions from tables.
        options.table_structure_options.mode = symbols["TableFormerMode"].ACCURATE
        options.table_structure_options.do_cell_matching = True

    if variant.do_ocr:
        ocr_cls = symbols.get("TesseractCliOcrOptions")
        if ocr_cls is None:
            # Docling's default engine is EasyOCR, which is no longer installed.
            # Falling through would leave OCR silently doing nothing, and a scanned
            # document would come back empty with no indication why.
            raise RuntimeError(
                "OCR was requested but docling's TesseractCliOcrOptions is unavailable. "
                "The image must provide the tesseract-ocr CLI and a docling build that "
                "exposes TesseractCliOcrOptions."
            )
        options.ocr_options = ocr_cls(
            lang=list(variant.ocr_languages),
            # Only OCR the regions Docling identifies as needing it. Full-page OCR
            # on a document that already has a text layer both costs more and
            # produces worse text than the embedded one.
            force_full_page_ocr=False,
        )

    return options


def get_converter(variant: ConverterVariant) -> Any:
    """
    Return the warm converter for this variant, building it at most once.

    The models are loaded eagerly on first build so the cost lands during
    warm-up rather than inside the first document's processing time.
    """
    cached = _CACHE.get(variant)
    if cached is not None:
        return cached

    with _CACHE_LOCK:
        cached = _CACHE.get(variant)
        if cached is not None:
            return cached

        symbols = _import_docling()
        options = build_pipeline_options(variant, symbols)
        converter = symbols["DocumentConverter"](
            format_options={
                symbols["InputFormat"].PDF: symbols["PdfFormatOption"](pipeline_options=options)
            }
        )

        # Force model load now. Without this the first convert() call absorbs it,
        # which is how per-slice cold starts hid inside "docling is slow".
        initialize = getattr(converter, "initialize_pipeline", None)
        if callable(initialize):
            try:
                initialize(symbols["InputFormat"].PDF)
            except Exception as exc:
                logger.warning("Docling pipeline warm-up failed (%s); continuing lazily", exc)

        _CACHE[variant] = converter
        logger.info("Built warm Docling converter: %s", variant.describe())
        return converter


def get_chunker(*, max_tokens: int, tokenizer_model: str) -> Any:
    """
    Return a cached ``HybridChunker``.

    Only ``tokenizer`` and ``max_tokens`` are passed. The previous code also
    passed ``overlap_tokens``, ``split_by_title`` and ``split_by_page``, none of
    which are fields on HybridChunker: it is a Pydantic model without an ``extra``
    policy, so Pydantic v2's default ``extra='ignore'`` silently discarded them.
    ``repeat_table_header`` is left at its default of True, which is what re-emits
    a table's header row onto every segment when a large table has to be split.
    """
    key = (max_tokens, tokenizer_model)
    cached = _CHUNKER_CACHE.get(key)
    if cached is not None:
        return cached

    with _CHUNKER_LOCK:
        cached = _CHUNKER_CACHE.get(key)
        if cached is not None:
            return cached

        from docling.chunking import HybridChunker

        from .tokenization import build_docling_tokenizer

        tokenizer = build_docling_tokenizer(max_tokens=max_tokens, model=tokenizer_model)
        chunker = HybridChunker(tokenizer=tokenizer, merge_peers=True)

        _CHUNKER_CACHE[key] = chunker
        logger.info(
            "Built HybridChunker (max_tokens=%s, tokenizer=%s)", max_tokens, tokenizer_model
        )
        return chunker


def warm_up(variant: ConverterVariant, *, max_tokens: int, tokenizer_model: str) -> None:
    """Build the default converter and chunker during service startup."""
    get_converter(variant)
    get_chunker(max_tokens=max_tokens, tokenizer_model=tokenizer_model)


def reset_caches() -> None:
    """Drop cached converters and chunkers. Used by tests."""
    with _CACHE_LOCK:
        _CACHE.clear()
    with _CHUNKER_LOCK:
        _CHUNKER_CACHE.clear()


def cached_variants() -> list[ConverterVariant]:
    """Variants currently held warm, for logging and health reporting."""
    return list(_CACHE.keys())
