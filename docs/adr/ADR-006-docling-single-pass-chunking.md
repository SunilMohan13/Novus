# ADR-006: Single-Pass Docling Conversion with Structure-Preserving Chunking

## Status

Accepted

## Context

The PDF pipeline took more than ten minutes per document and, more seriously, was losing information without reporting it. Three defects compounded:

1. **PDF slicing.** Documents were split into fixed page ranges (`DOCLING_PAGES_PER_CHUNK=20`) and each range converted separately. Sections spanning a boundary were torn in half, and a table continuing across it became two unrelated fragments. The slicing existed only to enable a parallelism that compose had switched off (`MAX_WORKERS=1`), so it bought nothing.
2. **Metadata loss.** Chunks were read through `langchain-docling`, which flattens Docling's structural metadata into one opaque `dl_meta` blob. Page number, section title and heading level never reached Weaviate, so a citation could not name where it came from.
3. **Zero overlap.** `overlap_tokens` was passed to `HybridChunker`, which has no such field. Being a Pydantic model with no `extra` policy, it discarded the argument silently. Adjacent chunks shared nothing, so a symptom and its resolution could land in different chunks with no bridge between them.

On top of that, models were reloaded per slice; a document that extracted to nothing was still marked `CHUNKING_COMPLETED`; and Docling ran directly inside `async def`, blocking the event loop for the duration of the document.

The consumers are a Day-2 support team searching historical issue/resolution PDFs. For them a plausible-but-wrong answer costs more than a slow one, so accuracy is the constraint and speed is the thing to gain where it does not trade against accuracy.

## Decision

**Convert each document once, in a warm worker process, and preserve structure end to end.**

- **One pass per document.** `DocumentConverter.convert` sees the whole PDF. No slicing.
- **Warm process-wide converter.** Models load once per worker via the `ProcessPoolExecutor` initializer. Parallelism is across documents (`DOCLING_DOCUMENT_CONCURRENCY`), bounded by memory since each worker holds its own weights.
- **Native `dl_meta` parsing.** `chunk_builder` reads `DocChunk.meta` directly for page number, page range, section title, heading path, heading level and bounding boxes. `langchain-docling` is removed.
- **Real overlap, applied by us.** Since `HybridChunker` cannot do it, overlap is prepended explicitly (`DOCLING_OVERLAP_TOKENS`, default 80 of 512).
- **Tokens counted with the embedder's tokenizer.** `cl100k_base` for `text-embedding-3-small`, so `max_tokens` describes the limit that actually truncates.
- **Small-to-big at query time.** Chunks carry `parent_chunk_id`; after reranking, the top hits are widened to their whole section for synthesis. Retrieval stays tight, answering gets context.
- **Loud failure.** An under-extracted document raises `ExtractionCoverageError` and is routed to the DLQ rather than reported as ingested.
- **Selective OCR.** PyMuPDF triage decides per document, using the tesseract CLI already in the image. EasyOCR is removed.
- **Off the event loop.** Conversion runs via `run_in_executor`, so the Kafka heartbeat keeps ticking.

## Consequences

- Section-spanning content survives, and citations can name a page and a section.
- Documents that fail to extract are visible instead of silently absent. Some previously "successful" uploads now land in the DLQ; that is the point, and it needs a triage process.
- Existing collections must be re-ingested: the new fields were dropped before insert, so there is nothing in Weaviate to backfill from. `scripts/blue_green_reindex.py --schema-migration` reports what remains and exits non-zero while incomplete.
- Concurrency is memory-bound. Raising `DOCLING_DOCUMENT_CONCURRENCY` without raising the memory limit trades a slow pipeline for OOM kills.
- Removed configuration is genuinely gone rather than deprecated. Because `Settings` allows extra keys, a knob left in place would keep looking like tuning while doing nothing — which is how this class of bug recurred. `tests/unit/test_pdf_compose_contract.py` fails if compose sets a variable the service does not read.

## Alternatives considered

- **Replace Docling with `opendataloader-pdf` (PDF to Markdown).** Faster, but Markdown discards the bounding boxes and heading hierarchy that page-and-section citations depend on, and table structure degrades to pipe tables. Rejected: it trades the accuracy this system exists for against a speed gain also available from fixing the warm-model and single-pass problems.
- **Keep slicing and parallelise across slices.** Would help throughput, but the boundary damage is precisely what harms retrieval on long troubleshooting guides.
- **Larger chunks (2000+ tokens) instead of parent expansion.** Simpler, but dilutes the match signal: near-identical tickets become harder to tell apart, which is the dominant query shape here.

## References

- `services/pdf-processing-service/app/services/pdf_processor.py` — orchestration, coverage gate, executor
- `services/pdf-processing-service/app/services/docling_pipeline.py` — warm converter and per-document variants
- `services/pdf-processing-service/app/services/chunk_builder.py` — `dl_meta` parsing, overlap, short-chunk handling
- `services/pdf-processing-service/app/services/pdf_triage.py` — OCR and TableFormer decisions
- `services/query-service/app/graph/parent_expansion.py` — small-to-big expansion
- `docs/design/PDF_PROCESSING_REDESIGN.md` — full design and operational notes
- `evals/README.md` — how the change is measured
