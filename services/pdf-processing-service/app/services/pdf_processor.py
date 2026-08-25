"""
Single-pass PDF processor built on a warm Docling converter.

What changed and why, since the previous design's costs were not obvious:

* **One pass per document.** The PDF is no longer cut into 20-page temp files.
  Each slice used to become a separate document to Docling, so a section spanning
  pages 19-25 was torn in two and the second half lost its heading ancestry
  entirely, leaving ``HierarchicalChunker`` nothing to attribute it to. A table
  crossing the boundary became two unrelated fragments. That slicing existed only
  to enable parallelism, and compose had parallelism switched off, so the accuracy
  cost bought nothing.

* **Warm models.** Converters are cached per configuration variant in
  ``docling_pipeline`` and reused for the process lifetime, instead of a fresh
  ``DocumentConverter`` (and a re-resolved tokenizer) per slice. A 200-page PDF
  used to perform ten full model initialisations.

* **Structure read from ``dl_meta``.** See ``chunk_builder``; the flat metadata
  lookups this replaces could never match.

* **Off the event loop.** Conversion runs in a warmed worker process, so the
  Kafka heartbeat loop keeps running for the whole document.

* **Loud failure.** Under-extraction raises ``ExtractionCoverageError`` instead of
  returning an empty list that the caller marks ``CHUNKING_COMPLETED``.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import multiprocessing as mp
import os
import re
import shutil
import tempfile
import time
import uuid
import warnings
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from typing import Any

from ..config import OptimizedSettings as Settings
from ..monitoring import (
    record_chunk_generation_speed,
    record_deduplication_metrics,
    record_docling_stage_duration,
    record_processing_speed,
    record_token_processing_rate,
    set_worker_utilization,
    update_memory_usage,
)
from . import chunk_builder
from .docling_pipeline import ConverterVariant, get_chunker, get_converter, warm_up
from .pdf_triage import (
    DocumentTriage,
    should_detect_tables,
    should_use_ocr,
    triage_pdf_bytes,
)
from .tokenization import get_token_counter

warnings.filterwarnings("ignore", message=r".*Token indices sequence length is longer.*")


def _quiet_transformers() -> None:
    """
    Silence HuggingFace's per-chunk token-length warnings.

    Called from ``initialize`` rather than at import: transformers pulls in Torch,
    and importing it here made this module — which is mostly pure decision logic —
    unimportable without the full inference stack.
    """
    try:
        from transformers.utils import logging as hf_logging

        hf_logging.set_verbosity_error()
    except ImportError:
        pass

logger = logging.getLogger(__name__)


class ExtractionCoverageError(RuntimeError):
    """
    Raised when a document was not extracted well enough to be searchable.

    Carries the diagnostics needed to decide what to do about the document, since
    the point of failing is that a human can act on it.
    """

    def __init__(self, message: str, *, diagnostics: dict[str, Any]):
        super().__init__(message)
        self.diagnostics = diagnostics


@dataclass
class ProcessingContext:
    """Per-document correlation context."""

    event_id: str
    tenant_id: str
    correlation_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    start_time: float = field(default_factory=time.time)
    metadata: dict[str, Any] = field(default_factory=dict)

    def log_info(self, message: str, **kwargs: Any) -> None:
        logger.info(f"[{self.correlation_id}] {message}", extra=kwargs)

    def log_error(self, message: str, **kwargs: Any) -> None:
        logger.error(f"[{self.correlation_id}] {message}", extra=kwargs)

    def log_warning(self, message: str, **kwargs: Any) -> None:
        logger.warning(f"[{self.correlation_id}] {message}", extra=kwargs)

    def log_debug(self, message: str, **kwargs: Any) -> None:
        logger.debug(f"[{self.correlation_id}] {message}", extra=kwargs)


@dataclass
class ConversionPlan:
    """What triage decided to do with this document."""

    variant: ConverterVariant
    triage: DocumentTriage
    ocr_reason: str | None = None
    table_skip_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "do_ocr": self.variant.do_ocr,
            "do_table_structure": self.variant.do_table_structure,
            "num_threads": self.variant.num_threads,
            "document_timeout": self.variant.document_timeout,
            "ocr_reason": self.ocr_reason,
            "table_skip_reason": self.table_skip_reason,
            "triage": self.triage.to_dict(),
        }


# --------------------------------------------------------------------------- #
# Worker-process entry points
#
# These run inside the ProcessPoolExecutor, so they must be module-level and
# picklable, and must not touch PDFProcessor state.
# --------------------------------------------------------------------------- #

_WORKER_WARMED = False


def _worker_initializer(warm_variant: dict[str, Any], max_tokens: int, tokenizer_model: str) -> None:
    """
    Warm a worker process at creation time.

    Model loading therefore lands during pool construction rather than inside the
    first document's measured processing time.
    """
    global _WORKER_WARMED

    # Keep intra-process thread pools from oversubscribing the container. Docling's
    # own inference parallelism is set explicitly via AcceleratorOptions, so this
    # only constrains incidental BLAS work.
    os.environ.setdefault("TOKENIZERS_PARALLELISM", "false")

    try:
        warm_up(
            ConverterVariant(**warm_variant),
            max_tokens=max_tokens,
            tokenizer_model=tokenizer_model,
        )
        _WORKER_WARMED = True
    except Exception as exc:
        logging.getLogger(__name__).warning("Worker warm-up failed: %s", exc)


def _convert_and_chunk(job: dict[str, Any]) -> dict[str, Any]:
    """
    Convert one whole PDF and chunk it. Runs in a worker process.

    Returns a plain dict so the result pickles cheaply, and reports the Docling
    conversion status so the caller can distinguish "no text in this document"
    from "conversion failed".
    """
    pdf_path: str = job["pdf_path"]
    variant = ConverterVariant(**job["variant"])
    correlation_id: str = job["correlation_id"]
    worker_logger = logging.getLogger(f"{__name__}.worker")

    result: dict[str, Any] = {
        "records": [],
        "status": "unknown",
        "errors": [],
        "conversion_seconds": 0.0,
        "chunking_seconds": 0.0,
        "docling_pages": 0,
    }

    try:
        converter = get_converter(variant)
        chunker = get_chunker(
            max_tokens=job["max_tokens"],
            tokenizer_model=job["tokenizer_model"],
        )

        started = time.perf_counter()
        conversion = converter.convert(pdf_path)
        result["conversion_seconds"] = round(time.perf_counter() - started, 3)

        status = getattr(conversion, "status", None)
        result["status"] = str(getattr(status, "value", status) or "unknown")
        for error in getattr(conversion, "errors", None) or []:
            result["errors"].append(str(error))

        document = getattr(conversion, "document", None)
        if document is None:
            worker_logger.error("[%s] Docling returned no document", correlation_id)
            return result

        result["docling_pages"] = len(getattr(document, "pages", None) or [])

        started = time.perf_counter()
        doc_chunks = list(chunker.chunk(dl_doc=document))
        count_tokens = get_token_counter(job["tokenizer_model"])
        records = chunk_builder.build_records(
            doc_chunks,
            event_id=job["event_id"],
            tenant_id=job["tenant_id"],
            correlation_id=correlation_id,
            document_metadata=job["document_metadata"],
            count_tokens=count_tokens,
            chunker=chunker,
        )
        result["chunking_seconds"] = round(time.perf_counter() - started, 3)
        result["records"] = records

        worker_logger.info(
            "[%s] Converted %s pages in %.2fs, chunked into %d chunks in %.2fs",
            correlation_id,
            result["docling_pages"],
            result["conversion_seconds"],
            len(records),
            result["chunking_seconds"],
        )
        return result

    except Exception as exc:
        worker_logger.exception("[%s] Conversion failed", correlation_id)
        result["status"] = "failure"
        result["errors"].append(f"{type(exc).__name__}: {exc}")
        return result


# --------------------------------------------------------------------------- #


class PDFProcessor:
    """Orchestrates triage, single-pass conversion, chunking and the coverage gate."""

    def __init__(self, settings: Settings):
        self.settings = settings
        self._executor: ProcessPoolExecutor | None = None
        self._executor_lock = asyncio.Lock()
        self._document_semaphore: asyncio.Semaphore | None = None
        self._setup_environment()

    # -- lifecycle ---------------------------------------------------------- #

    def _setup_environment(self) -> None:
        """
        Set thread limits for incidental native work.

        Docling's inference parallelism is no longer governed from here: it is set
        explicitly through ``AcceleratorOptions(num_threads=...)``. Previously
        ``OMP_NUM_THREADS`` was seeded from ``TORCH_NUM_THREADS``, and Docling read
        it as a fallback, so a PyTorch knob quietly limited layout and TableFormer
        inference to 2 threads inside a 4-CPU container.
        """
        torch_threads = max(1, self.settings.effective_torch_threads)
        os.environ.setdefault("OMP_NUM_THREADS", str(torch_threads))
        os.environ.setdefault("MKL_NUM_THREADS", str(torch_threads))
        os.environ.setdefault("TOKENIZERS_PARALLELISM", str(self.settings.tokenizers_parallelism).lower())

        try:
            import torch

            torch.set_num_threads(torch_threads)
        except ImportError:
            pass

    @property
    def default_variant(self) -> ConverterVariant:
        """The variant used for a born-digital document with tables."""
        return ConverterVariant(
            do_ocr=False,
            do_table_structure=True,
            num_threads=self.settings.effective_docling_threads,
            document_timeout=float(self.settings.docling_document_timeout),
            ocr_languages=tuple(self.settings.tesseract_languages),
        )

    async def initialize(self) -> None:
        """Validate dependencies and build the warm worker pool."""
        logger.info("Initializing PDF processor (single-pass, warm converter)")
        _quiet_transformers()
        await self._validate_dependencies()
        await self._ensure_executor()
        logger.info(
            "PDF processor ready: docling_threads=%s document_concurrency=%s max_tokens=%s tokenizer=%s",
            self.settings.effective_docling_threads,
            self.settings.docling_document_concurrency,
            self.settings.docling_max_tokens,
            self.settings.docling_tokenizer_model,
        )

    async def _ensure_executor(self) -> ProcessPoolExecutor:
        """
        Create the warm process pool once.

        Workers are warmed by ``initializer``, so concurrency across documents
        does not reintroduce the per-document cold start that slicing had.
        """
        if self._executor is not None:
            return self._executor

        async with self._executor_lock:
            if self._executor is not None:
                return self._executor

            concurrency = max(1, self.settings.docling_document_concurrency)
            variant = self.default_variant
            self._executor = ProcessPoolExecutor(
                max_workers=concurrency,
                mp_context=mp.get_context("spawn"),
                initializer=_worker_initializer,
                initargs=(
                    {
                        "do_ocr": variant.do_ocr,
                        "do_table_structure": variant.do_table_structure,
                        "num_threads": variant.num_threads,
                        "document_timeout": variant.document_timeout,
                        "ocr_languages": variant.ocr_languages,
                    },
                    self.settings.docling_max_tokens,
                    self.settings.docling_tokenizer_model,
                ),
            )
            self._document_semaphore = asyncio.Semaphore(concurrency)
            set_worker_utilization(self.settings.service_name, concurrency)
            logger.info("Docling worker pool started with %d warm worker(s)", concurrency)
            return self._executor

    async def shutdown(self) -> None:
        """Tear the worker pool down on service shutdown."""
        if self._executor is not None:
            logger.info("Shutting down Docling worker pool")
            self._executor.shutdown(wait=True, cancel_futures=True)
            self._executor = None

    async def _recycle_executor(self) -> None:
        """
        Replace the worker pool after a hard timeout.

        The abandoned worker is still converting, so it is not waited for; doing so
        would block the service for exactly as long as the document that already
        overran. A fresh pool is built lazily on the next document and re-warmed by
        its initializer.
        """
        async with self._executor_lock:
            stale, self._executor = self._executor, None
        if stale is not None:
            logger.warning("Recycling the Docling worker pool after a hard timeout")
            stale.shutdown(wait=False, cancel_futures=True)

    def _outer_timeout(self, plan: ConversionPlan) -> float:
        """
        Hard ceiling for one document, kept above Docling's internal timeout.

        ``docling_processing_timeout`` is honoured only as a floor, because it used
        to default below ``docling_document_timeout``: the outer guard fired first,
        so Docling's partial-result path could never run.
        """
        grace = 120.0
        docling_timeout = plan.variant.document_timeout or 0.0
        return max(float(self.settings.docling_processing_timeout), docling_timeout + grace)

    # -- planning ----------------------------------------------------------- #

    def plan_conversion(self, pdf_content: bytes, context: ProcessingContext) -> ConversionPlan:
        """
        Inspect the document with PyMuPDF and decide how Docling should run.

        Both decisions are made per document and both are biased towards doing
        more work rather than less, because the failure modes are asymmetric: an
        unnecessary OCR pass costs time, while a skipped one yields no text at all.
        """
        detect_tables = self.settings.enable_table_structure_skip
        triage = triage_pdf_bytes(pdf_content, detect_tables=detect_tables)

        do_ocr = False
        ocr_reason: str | None = None
        if self.settings.enable_ocr:
            do_ocr = True
            ocr_reason = "ENABLE_OCR forces OCR for all documents"
        elif self.settings.enable_selective_ocr and should_use_ocr(
            triage, image_only_ratio_threshold=self.settings.ocr_image_only_ratio_threshold
        ):
            do_ocr = True
            ocr_reason = (
                f"{triage.image_only_pages}/{triage.page_count} pages are image-only "
                f"({triage.image_only_ratio:.0%} >= {self.settings.ocr_image_only_ratio_threshold:.0%})"
            )

        do_tables = True
        table_skip_reason: str | None = None
        if detect_tables and not should_detect_tables(triage):
            do_tables = False
            table_skip_reason = "no ruled or aligned-column table signal on any page"

        variant = ConverterVariant(
            do_ocr=do_ocr,
            do_table_structure=do_tables,
            num_threads=self.settings.effective_docling_threads,
            document_timeout=float(self.settings.docling_document_timeout),
            ocr_languages=tuple(self.settings.tesseract_languages),
        )
        plan = ConversionPlan(
            variant=variant,
            triage=triage,
            ocr_reason=ocr_reason,
            table_skip_reason=table_skip_reason,
        )
        context.log_info(
            f"Conversion plan: {triage.page_count} pages, text coverage "
            f"{triage.text_coverage:.0%}, ocr={do_ocr}, tables={do_tables}"
            + (f" ({ocr_reason})" if ocr_reason else "")
            + (f" ({table_skip_reason})" if table_skip_reason else "")
        )
        return plan

    # -- main entry point --------------------------------------------------- #

    async def process_pdf(
        self,
        pdf_content: bytes,
        metadata: dict[str, Any],
        event_id: str,
        tenant_id: str,
    ) -> list[dict[str, Any]]:
        """
        Convert and chunk one PDF.

        Raises ``ExtractionCoverageError`` when the result is not searchable, so
        the caller can route the document to the DLQ rather than reporting it as
        successfully ingested.
        """
        context = ProcessingContext(event_id=event_id, tenant_id=tenant_id, metadata=metadata)
        from ..monitoring import get_metrics

        metrics = get_metrics()
        session_start = time.time()

        context.log_info(f"Starting PDF processing ({len(pdf_content)} bytes)")
        update_memory_usage("start")

        try:
            metrics.start_stage("pdf_triage")
            plan = self.plan_conversion(pdf_content, context)
            triage_duration = metrics.end_stage("pdf_triage")
            record_docling_stage_duration(tenant_id, "pdf_triage", triage_duration, 1)

            if plan.triage.encrypted:
                raise ExtractionCoverageError(
                    "PDF is encrypted and cannot be read",
                    diagnostics={"reason": "encrypted", **plan.to_dict()},
                )

            metrics.start_stage("docling_processing")
            conversion = await self._convert_document(pdf_content, plan, context)
            docling_duration = metrics.end_stage("docling_processing")
            record_docling_stage_duration(
                tenant_id,
                "docling_processing",
                docling_duration,
                self.settings.docling_document_concurrency,
            )

            metrics.start_stage("post_processing")
            chunks = self._post_process(conversion["records"], metadata, context)
            post_duration = metrics.end_stage("post_processing")
            record_docling_stage_duration(tenant_id, "post_processing", post_duration, 1)

            self._enforce_coverage_gate(chunks, plan, conversion, context)

            page_count = plan.triage.page_count or conversion.get("docling_pages", 0)
            self._record_metrics(
                metrics=metrics,
                context=context,
                chunks=chunks,
                raw_count=len(conversion["records"]),
                page_count=page_count,
                docling_duration=docling_duration,
            )

            coverage = chunk_builder.summarise_records(chunks)
            context.log_info(
                f"Processing completed: {page_count} pages -> {len(chunks)} chunks "
                f"(triage {triage_duration:.2f}s, docling {docling_duration:.2f}s, "
                f"post {post_duration:.2f}s); page coverage "
                f"{coverage.get('page_number_coverage', 0):.0%}, section coverage "
                f"{coverage.get('section_title_coverage', 0):.0%}"
            )
            return chunks

        except ExtractionCoverageError as exc:
            context.log_error(f"Extraction coverage gate failed: {exc}")
            metrics.errors_total.labels(
                tenant_id=tenant_id, error_type="coverage_gate", stage="validation"
            ).inc()
            raise
        except Exception as exc:
            context.log_error(f"PDF processing failed: {exc}")
            metrics.requests_total.labels(
                tenant_id=tenant_id, status="error", processing_mode="single_pass"
            ).inc()
            raise
        finally:
            metrics.processing_duration.labels(
                tenant_id=tenant_id,
                processing_mode="single_pass",
                pdf_size_category=_size_category(len(pdf_content)),
            ).observe(time.time() - session_start)
            update_memory_usage("complete")

    # -- conversion --------------------------------------------------------- #

    async def _convert_document(
        self,
        pdf_content: bytes,
        plan: ConversionPlan,
        context: ProcessingContext,
    ) -> dict[str, Any]:
        """
        Run the whole document through Docling in a warm worker process.

        The bytes are staged to a temp file rather than pickled to the worker: a
        large PDF would otherwise be copied through the pipe, and Docling wants a
        path anyway.
        """
        executor = await self._ensure_executor()
        semaphore = self._document_semaphore or asyncio.Semaphore(1)

        with tempfile.NamedTemporaryFile(delete=False, suffix=".pdf") as handle:
            handle.write(pdf_content)
            pdf_path = handle.name

        variant = plan.variant
        job = {
            "pdf_path": pdf_path,
            "event_id": context.event_id,
            "tenant_id": context.tenant_id,
            "correlation_id": context.correlation_id,
            "document_metadata": dict(context.metadata),
            "max_tokens": self.settings.docling_max_tokens,
            "tokenizer_model": self.settings.docling_tokenizer_model,
            "variant": {
                "do_ocr": variant.do_ocr,
                "do_table_structure": variant.do_table_structure,
                "num_threads": variant.num_threads,
                "document_timeout": variant.document_timeout,
                "ocr_languages": variant.ocr_languages,
            },
        }

        # Outer guard, deliberately looser than Docling's own document_timeout so
        # that Docling wins the race and returns PARTIAL_SUCCESS with whatever it
        # finished. If this one fired first the future would be abandoned while its
        # worker process kept running, and the partial result would be lost.
        outer_timeout = self._outer_timeout(plan)

        try:
            async with semaphore:
                loop = asyncio.get_running_loop()
                # run_in_executor is what keeps the Kafka heartbeat loop alive:
                # the previous code called the blocking converter directly inside
                # an async def, so nothing else on the loop ran for the duration
                # of the document.
                result = await asyncio.wait_for(
                    loop.run_in_executor(executor, _convert_and_chunk, job),
                    timeout=outer_timeout,
                )
        except TimeoutError as exc:
            # A worker that blew past Docling's own timeout is not in a state we
            # can reason about, so the pool is replaced rather than reused.
            await self._recycle_executor()
            raise ExtractionCoverageError(
                f"Docling exceeded the {outer_timeout:.0f}s hard processing timeout",
                diagnostics={"reason": "timeout", "outer_timeout": outer_timeout, **plan.to_dict()},
            ) from exc
        finally:
            try:
                os.unlink(pdf_path)
            except OSError as exc:
                context.log_warning(f"Failed to remove temp file {pdf_path}: {exc}")

        if result["errors"]:
            context.log_warning(f"Docling reported {len(result['errors'])} error(s): {result['errors'][:3]}")
        if result["status"] == "failure":
            raise ExtractionCoverageError(
                f"Docling conversion failed: {'; '.join(result['errors'][:3]) or 'no detail reported'}",
                diagnostics={"reason": "conversion_failure", **plan.to_dict()},
            )
        return result

    # -- post-processing ---------------------------------------------------- #

    def _post_process(
        self,
        records: list[dict[str, Any]],
        metadata: dict[str, Any],
        context: ProcessingContext,
    ) -> list[dict[str, Any]]:
        """Merge short fragments, add overlap, deduplicate, optionally summarise."""
        if not records:
            return []

        count_tokens = get_token_counter(self.settings.docling_tokenizer_model)
        before = len(records)

        if self.settings.preserve_high_signal_short_chunks:
            records, short_stats = chunk_builder.merge_short_chunks(
                records,
                min_text_length=self.settings.min_text_length,
                count_tokens=count_tokens,
            )
            if any(short_stats.values()):
                context.log_info(
                    f"Short-chunk handling: {short_stats['preserved_high_signal']} preserved as "
                    f"high-signal, {short_stats['merged']} merged into neighbours, "
                    f"{short_stats['dropped_empty']} empty dropped"
                )
        else:
            records = [
                record
                for record in records
                if len((record.get("text_raw") or "").strip()) >= self.settings.min_text_length
            ]

        overlapped = chunk_builder.apply_overlap(
            records,
            overlap_tokens=self.settings.docling_overlap_tokens,
            count_tokens=count_tokens,
        )
        if overlapped:
            context.log_info(
                f"Applied {self.settings.docling_overlap_tokens}-token overlap to "
                f"{overlapped}/{len(records)} chunks"
            )

        if self.settings.enable_chunk_deduplication:
            records = self._deduplicate(records, context)

        if self.settings.enable_async_summary_generation:
            for record in records:
                record["summary"] = _extractive_summary(record.get("text_raw") or record["text"])

        # Keep the document-level metadata on every chunk, without letting it
        # shadow the structural fields resolved from dl_meta.
        for record in records:
            merged = {**metadata, **record["metadata"]}
            record["metadata"] = merged

        record_deduplication_metrics(context.tenant_id, before, len(records))
        return records

    def _deduplicate(
        self, records: list[dict[str, Any]], context: ProcessingContext
    ) -> list[dict[str, Any]]:
        """
        Drop exact duplicate bodies.

        Hashing ``text_raw`` rather than ``text`` matters now that overlap and a
        contextual prefix are applied: those make otherwise-identical bodies look
        distinct, which would defeat deduplication entirely.
        """
        seen: set[str] = set()
        unique: list[dict[str, Any]] = []
        for record in records:
            body = (record.get("text_raw") or record.get("text") or "").strip().lower()
            digest = hashlib.sha256(body.encode()).hexdigest()[:16]
            if digest in seen:
                continue
            seen.add(digest)
            unique.append(record)

        removed = len(records) - len(unique)
        if removed:
            context.log_info(f"Deduplication removed {removed} chunk(s)")
        return unique

    # -- coverage gate ------------------------------------------------------ #

    def _enforce_coverage_gate(
        self,
        chunks: list[dict[str, Any]],
        plan: ConversionPlan,
        conversion: dict[str, Any],
        context: ProcessingContext,
    ) -> None:
        """
        Fail loudly when a document did not really get ingested.

        Previously every exception was swallowed and an empty chunk list returned;
        the caller logged it and still marked the event ``CHUNKING_COMPLETED``. A
        document could be reported as ingested while being completely
        unsearchable, which for a knowledge base is the worst available failure
        mode: nobody finds out until someone cannot find an answer they know exists.
        """
        page_count = plan.triage.page_count or conversion.get("docling_pages", 0)
        diagnostics = {
            "chunks": len(chunks),
            "docling_status": conversion.get("status"),
            "docling_errors": conversion.get("errors", [])[:5],
            **plan.to_dict(),
        }

        if not chunks:
            raise ExtractionCoverageError(
                "No chunks were produced; the document is not searchable"
                + (
                    " (pages appear to be image-only; OCR may be required)"
                    if plan.triage.image_only_pages
                    else ""
                ),
                diagnostics={"reason": "zero_chunks", **diagnostics},
            )

        # Page attribution: how much of the document ended up represented. Judged
        # against the pages that actually had a text layer, so a legitimately
        # image-only document is not penalised twice.
        attributable = plan.triage.pages_with_text if not plan.variant.do_ocr else page_count
        pages_seen = {c["page_number"] for c in chunks if c.get("page_number") is not None}
        if attributable > 0:
            ratio = len(pages_seen) / attributable
            diagnostics["page_attribution_ratio"] = round(ratio, 4)
            if ratio < self.settings.min_page_attribution_ratio:
                raise ExtractionCoverageError(
                    f"Only {len(pages_seen)}/{attributable} extractable pages produced chunks "
                    f"({ratio:.0%} < {self.settings.min_page_attribution_ratio:.0%})",
                    diagnostics={"reason": "under_extracted", **diagnostics},
                )

        # A document with no text layer at all, that OCR did not rescue.
        if page_count and plan.triage.text_coverage < self.settings.min_text_coverage_ratio:
            if not plan.variant.do_ocr:
                raise ExtractionCoverageError(
                    f"Only {plan.triage.text_coverage:.0%} of pages have a text layer "
                    f"(< {self.settings.min_text_coverage_ratio:.0%}) and OCR did not run",
                    diagnostics={"reason": "no_text_layer", **diagnostics},
                )
            context.log_warning(
                f"Low source text coverage ({plan.triage.text_coverage:.0%}) but OCR ran; "
                f"produced {len(chunks)} chunks"
            )

        if conversion.get("status") == "partial_success":
            context.log_warning(
                "Docling reported partial success; the document may be incompletely extracted"
            )

    # -- metrics ------------------------------------------------------------ #

    def _record_metrics(
        self,
        *,
        metrics: Any,
        context: ProcessingContext,
        chunks: list[dict[str, Any]],
        raw_count: int,
        page_count: int,
        docling_duration: float,
    ) -> None:
        total_tokens = sum(chunk.get("token_count", 0) for chunk in chunks)
        metrics.record_processing_results(
            pages=page_count,
            chunks_before=raw_count,
            chunks_after=len(chunks),
            workers_used=self.settings.docling_document_concurrency,
            total_tokens=total_tokens,
        )
        if docling_duration > 0:
            record_processing_speed(context.tenant_id, page_count, docling_duration, "single_pass")
            record_chunk_generation_speed(context.tenant_id, len(chunks), docling_duration)
        record_token_processing_rate(context.tenant_id, total_tokens, docling_duration)

        for chunk in chunks:
            metrics.chunk_size_distribution.labels(
                tenant_id=context.tenant_id,
                chunk_type=chunk.get("chunk_type", "text"),
            ).observe(chunk.get("token_count", 0))

    # -- validation --------------------------------------------------------- #

    async def _validate_dependencies(self) -> None:
        """Fail fast at startup rather than on the first document."""
        try:
            import fitz  # noqa: F401
            from docling.chunking import HybridChunker  # noqa: F401
            from docling.document_converter import DocumentConverter  # noqa: F401

            get_token_counter(self.settings.docling_tokenizer_model)("dependency probe")
            logger.info("All dependencies validated successfully")
        except Exception as exc:
            logger.error(f"Dependency validation failed: {exc}")
            raise

        self._validate_ocr_availability()

    def _validate_ocr_availability(self) -> None:
        """
        Check the Tesseract CLI at startup when selective OCR is enabled.

        A missing binary must not be discovered on the first scanned document: at
        that point the failure is one document deep in a bulk upload, and the
        obvious reading of the error is "this PDF is bad" rather than "the image
        is missing a package".
        """
        if not self.settings.enable_selective_ocr:
            logger.info("Selective OCR disabled; scanned documents will fail the coverage gate")
            return

        binary = shutil.which("tesseract")
        if binary:
            logger.info("Selective OCR enabled using tesseract at %s", binary)
            return

        raise RuntimeError(
            "PDF_ENABLE_SELECTIVE_OCR is enabled but the 'tesseract' binary was not found "
            "on PATH. Install the tesseract-ocr package in the image, or set "
            "PDF_ENABLE_SELECTIVE_OCR=false to accept that scanned documents will be "
            "rejected by the coverage gate instead of silently ingested as empty."
        )


def _size_category(byte_length: int) -> str:
    megabytes = byte_length / (1024 * 1024)
    if megabytes < 1:
        return "small"
    if megabytes < 10:
        return "medium"
    if megabytes < 50:
        return "large"
    return "xlarge"


def _extractive_summary(text: str, *, max_length: int = 400) -> str:
    """Cheap extractive summary: first sentence, longest middle sentence, last."""
    sentences = [s.strip() for s in re.split(r"[.!?]+", text) if s.strip()]
    if len(sentences) <= 2:
        return text[:200] + "..." if len(text) > 200 else text

    picked = [sentences[0]]
    longest = max(sentences[1:-1], key=len, default="")
    if longest and longest not in picked:
        picked.append(longest)
    if sentences[-1] not in picked:
        picked.append(sentences[-1])

    summary = ". ".join(picked)
    return summary[:max_length] + "..." if len(summary) > max_length else summary
