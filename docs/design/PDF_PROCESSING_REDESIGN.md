# PDF Processing Redesign

How the ingestion pipeline works after the Docling redesign, why each part is shaped
the way it is, and what to do when it complains.

Audience: whoever is on call for ingestion, and whoever changes this code next.

## Why this was rebuilt

The pipeline served a Day-2 support team searching historical issue-and-resolution
PDFs. It took over ten minutes per document, which was the complaint. Investigating
that turned up a bigger problem: it was losing information and reporting success.

Three defects, all silent:

**Documents were sliced before conversion.** Pages were cut into fixed 20-page
ranges and each range converted independently. A troubleshooting section spanning
page 20 became two fragments, neither of which contained a whole procedure. A table
continuing across the boundary became two tables with one set of headers. The
slicing existed to enable parallel conversion of slices — which compose had disabled
by setting `MAX_WORKERS=1`. So it caused the damage and delivered none of the benefit.

**Structural metadata was thrown away.** Chunks were loaded through
`langchain-docling`, whose loader flattens Docling's rich per-chunk metadata into one
opaque `dl_meta` string. Page number, section title, and heading level never made it
to Weaviate. A citation could therefore name a document but not a page or section,
which for a 400-page guide is close to useless.

**Chunks had no overlap.** The code passed `overlap_tokens` to Docling's
`HybridChunker`. `HybridChunker` has no such field, and being a Pydantic model with no
`extra` policy, it dropped the argument without a word. Every chunk boundary was a
hard cut. A symptom at the end of one chunk and its resolution at the start of the
next had nothing linking them, so a query matching the symptom retrieved a passage
that did not contain the fix.

Alongside those: models reloaded on every slice; a document that extracted to zero
chunks was still marked `CHUNKING_COMPLETED`; and Docling ran directly inside an
`async def`, so the Kafka heartbeat stopped for the length of each document.

The ordering principle for the redesign was that accuracy comes first and speed is
taken where it does not cost accuracy. For this team, a fast wrong answer is worse
than a slow right one — they are trying to avoid rediscovering a fix that already
exists.

## Pipeline shape

```
upload_events (Kafka)
    │
    ▼
worker.py ── object store fetch ── PyMuPDF triage
    │                                    │
    │                     per-document decisions: OCR? TableFormer?
    ▼                                    │
ProcessPoolExecutor (warm workers) ◄─────┘
    │  one pass over the whole document
    │  DocumentConverter → HybridChunker
    ▼
chunk_builder ── dl_meta → page/section/heading, overlap, short-chunk merge
    │
    ▼
extraction coverage gate ──── fails ───► DLQ (ExtractionCoverageError)
    │ passes
    ▼
chunk_events (Kafka) → embedding-service → weaviate-manager / arangodb-updater
```

At query time:

```
retrieve (tight chunks) → rerank → parent expansion (whole section) → synthesise
```

## Design decisions

### One pass per document, warm models per worker

`DocumentConverter` sees the whole PDF. Models load once per worker process, in the
`ProcessPoolExecutor` initializer, so a document does not pay for loading them.

Parallelism moved from *within* a document to *across* documents
(`DOCLING_DOCUMENT_CONCURRENCY`). This is bounded by memory rather than CPU: each
warm worker holds its own copy of the layout and TableFormer weights. Raising
concurrency without raising the container memory limit converts a slow pipeline into
OOM kills mid-upload, which is worse.

Conversion runs through `run_in_executor`. This is not a micro-optimisation — it is
what keeps the heartbeat task alive while a document is converting.

### Structure is parsed natively

`services/pdf-processing-service/app/services/chunk_builder.py` reads `DocChunk.meta`
directly and writes, both at the top level
and in nested metadata:

| Field | Purpose |
| --- | --- |
| `page_number`, `page_range` | Citations an engineer can follow; `page_range` covers chunks crossing a page break |
| `section_title`, `heading_path` | Names the section a passage came from |
| `heading_level` | Hierarchy, used for ArangoDB same-section edges |
| `parent_chunk_id` | Enables small-to-big expansion at query time |
| `text_raw` | The clean chunk body, without the contextual prefix |

Both copies are written because downstream services read from different places:
`weaviate-manager` promotes from either, `arangodb-updater` reads the nested form.

`text_raw` deserves a note. `text` carries a contextual prefix (`Document: … /
Section: …`) which helps the embedding. Copying that into the BM25 field would repeat
the same tokens in every chunk of a document, inflating keyword scores for whichever
document has the longest title rather than the best match. So `content` (BM25) gets
`text_raw` and `text` keeps the prefix.

### Chunk sizing, and why 512 tokens

Chunks are budgeted at 512 tokens with 80 tokens of overlap, counted with
`cl100k_base` — the tokenizer `text-embedding-3-small` actually uses. Counting with a
different tokenizer means `max_tokens` describes a limit nobody enforces, and the
embedder silently truncates whatever exceeds the real one.

512 is a deliberate middle: small enough that a symptom dominates its chunk's
embedding, large enough not to split a procedure mid-step. `docling_max_tokens` is
validated to stay between 128 and 2048 for that reason.

Overlap is applied by `chunk_builder`, not by Docling, because `HybridChunker` cannot
do it. It is capped at half the chunk budget — beyond that, consecutive chunks are
mostly copies of each other, which bloats the index and makes near-identical tickets
even harder to distinguish.

Short chunks are **merged into a neighbour, not discarded**. The old behaviour
dropped anything under `MIN_TEXT_LENGTH`, which is exactly how a chunk containing
only `%OSPF-5-ADJCHG` or a single CLI command disappeared. Short chunks matching
error-code or command patterns are kept verbatim when
`PRESERVE_HIGH_SIGNAL_SHORT_CHUNKS` is on.

### Small-to-big retrieval

Tight chunks retrieve well and answer badly; whole sections do the opposite. So we do
both: match on chunks, then widen.

After reranking, `services/query-service/app/graph/parent_expansion.py` fetches the
siblings of each top hit (those sharing its `parent_chunk_id`) and stitches the
section back together, marking the passage that actually matched with `>>>`.

Three properties matter here:

- **It runs after reranking**, not before. Expanding first would hand the
  cross-encoder whole sections to score, reintroducing the dilution tight chunks
  avoid.
- **Retrieval identity is preserved.** `chunk_id`, `score` and `page_number` stay as
  retrieved, so citations still point at the matched passage rather than the section.
- **Failure is survivable.** A Weaviate error leaves the unexpanded chunks in place;
  expansion is an enhancement, and losing it should cost context, not the answer.

The synthesis context budget is raised for expanded items (3200 characters versus
800), since an 800-character window would truncate away the resolution that
expansion was fetched for.

### Failing loudly

`ExtractionCoverageError` is raised when a document was not extracted well enough to
be searchable — too few pages with a text layer, too little page attribution across
chunks, or zero chunks. The document goes to the DLQ with diagnostics, and the offset
is **committed**, because the document itself is the problem and retrying produces the
same result while blocking every later document on that partition.

This deliberately converts silent data loss into visible failure. Expect some
previously "successful" uploads to start landing in the DLQ; that is the fix working,
and it needs someone to triage them.

Nested timeouts follow the same principle. Docling's own `document_timeout` fires
first and returns partial results, which the coverage gate then judges. The outer
guard is deliberately looser; if it won the race, the future would be abandoned while
its worker kept running, and the partial result would be lost. A worker that blows
past both is not in a state worth reasoning about, so the pool is recycled.

### Triage: OCR and TableFormer

A cheap PyMuPDF pass inspects each page before Docling runs, and decides:

- **OCR** only for documents that are largely image-only
  (`OCR_IMAGE_ONLY_RATIO_THRESHOLD`), via the tesseract CLI already in the image.
  EasyOCR was removed: it was never imported, and shipping a second deep-learning OCR
  stack with runtime model downloads bought nothing. If OCR is enabled but the
  binary is absent, the service fails at **startup** rather than on the first scanned
  document — at that point the obvious reading of the error is "this PDF is bad"
  rather than "the image is missing a package".
- **TableFormer** is skipped only when no page shows any table signal. The bias is
  towards running it, including when a page could not be inspected at all: a
  flattened table is a silent accuracy loss, whereas a wasted pass is just slow.
  When it does run, it runs in `ACCURATE` mode — for issue-and-resolution documents,
  a mis-parsed table of interface states is worse than the extra time.

### Configuration

Removed knobs are deleted, not deprecated. `Settings` uses `extra="allow"` so it can
share the project `.env`, which means a stale variable is accepted in silence — that
is how the compose block ended up carefully tuning `DOCLING_PROCESS_WORKERS` and
`DOCLING_PAGES_PER_CHUNK` long after both were gone, with the defaults quietly in
force. `tests/unit/test_pdf_compose_contract.py` fails if compose sets a variable the
service does not read.

The settings that matter:

| Variable | Default | Notes |
| --- | --- | --- |
| `DOCLING_DOCUMENT_CONCURRENCY` | 2 | Memory-bound; needs ~2 GB per concurrent document |
| `DOCLING_NUM_THREADS` | 4 | Layout/TableFormer inference. Set explicitly: unset, Docling inherits `OMP_NUM_THREADS`, which the service seeds from `TORCH_NUM_THREADS` |
| `DOCLING_MAX_TOKENS` | 512 | Counted with the embedder's tokenizer |
| `DOCLING_OVERLAP_TOKENS` | 80 | Must be under half of max |
| `DOCLING_TOKENIZER_MODEL` | `text-embedding-3-small` | Must match the embedding model |
| `DOCLING_DOCUMENT_TIMEOUT` | 1800 | Docling returns partial results on expiry |
| `MIN_TEXT_COVERAGE_RATIO` | 0.5 | Coverage gate |
| `MIN_PAGE_ATTRIBUTION_RATIO` | 0.6 | Coverage gate |
| `ENABLE_SELECTIVE_OCR` | true | Per-document, from triage |
| `ENABLE_TABLE_STRUCTURE_SKIP` | true | Only for documents with no table signal anywhere |
| `PRESERVE_HIGH_SIGNAL_SHORT_CHUNKS` | true | Keeps error codes and CLI snippets |

`KAFKA_MAX_POLL_INTERVAL_MS` must stay above `DOCLING_DOCUMENT_TIMEOUT` plus
conversion overhead. If it does not, the consumer is evicted mid-document and the work
is redone by another member, forever.

### Image and healthcheck

Docling weights and the tiktoken vocabulary are baked in at build time
(`DOCLING_ARTIFACTS_PATH`, `TIKTOKEN_CACHE_DIR`) and the build fails if either
directory is empty. This is because the runtime fallbacks are quiet: a missing
tiktoken vocabulary downgrades token counting to a character estimate, and chunks are
then sized against a number that is not the embedder's.

The healthcheck runs `python -m app.healthcheck`, which scrapes the metrics endpoint
and checks two things a live-but-wedged worker cannot fake: that initialisation
finished (`pdf_processing_worker_ready`) and that the poll loop ran recently
(`pdf_processing_worker_heartbeat_timestamp_seconds`). It previously curled `/health`
on the metrics port, which `prometheus_client` does not serve, so the container was
permanently unhealthy. Before that it checked for a process whose command line
contained the worker module, which reports healthy for a worker that has lost its consumer
group.

Relatedly, the heartbeat loop no longer calls `consumer.poll()`. `kafka-python`
already runs a background heartbeat thread for group membership, and `poll()` returns
fetched records — which the loop then discarded. An upload event consumed there was
never processed and never retried; the document simply never appeared.

Only the models the pipeline actually enables are fetched: `layout`, `tableformer` and
`tableformerv2`, named explicitly rather than taking the CLI's default set. The default
set also pulls RapidOCR, an OCR engine this service does not use, whose import needs a
graphics library a headless image has no reason to carry.

For the same reason the build leaves exactly one OpenCV distribution installed.
`requirements.txt` pins the headless one, but RapidOCR depends on the full
`opencv-python`, and both ship the same `cv2` module, so the second install silently
wins. The full build needs `libGL.so.1`, which is absent here, and the resulting
`ImportError` comes from inside TableFormer's predictor — meaning every document
containing a table fails.

### Building behind TLS inspection

If your network terminates and re-signs TLS, the model download fails with
`CERTIFICATE_VERIFY_FAILED`. Put your root CA in `certs/` and rebuild; see
`certs/README.md` for how to export and verify it. Two details make this confusing:

- Inspection is usually selective. `pypi.org` often passes through untouched while
  `huggingface.co` does not, so `pip install` succeeds and only the model step fails,
  which reads as a broken download rather than a trust problem.
- Installing the CA into the system trust store is not sufficient on its own. `httpx`,
  and therefore `huggingface_hub`, pass certifi's bundle to OpenSSL explicitly instead
  of using the default verify paths, so the build appends the certificate to certifi as
  well.

The download also runs with `HF_HUB_DISABLE_XET=1`. Xet reassembles each file from
parallel byte ranges, and a proxy that coalesces or reorders them fails with
`Byte range not sequential`. The classic per-file path is slower but survives
inspection, and it only runs at build time.

Verification is never disabled to work around any of this. The weights are executable
content, so a build that succeeds while trusting anything is worse than one that fails.

To confirm an image is genuinely self-contained, run the pipeline in it with no network:

```bash
docker run --rm --network none -e HF_HUB_OFFLINE=1 \
  -v "$PWD/services/pdf-processing-service/verify_offline.py:/app/verify_offline.py:ro" \
  novus-pdf-processing-service python /app/verify_offline.py
```

It builds a PDF containing a heading, body text and a ruled table, converts and chunks
it, and checks that token counting uses the real vocabulary, that table contents survive
and that chunks carry page numbers. Anything missed at build time fails here instead of
on a Day-2 upload, where it would look like a slow document or a quiet degradation.

## Measuring it

Answer-quality scores alone cannot detect these defects: a chunk with no page number
still produces a fluent answer. So there are two harnesses that look at the pipeline
directly.

- `evals/extraction_integrity.py` — counts missing metadata, zero-overlap boundaries
  and malformed tables. This is the one that would have caught all three original
  defects.
- `evals/retrieval_eval.py` — Recall@5/@10 and MRR against a hand-labelled golden set.
- `evals/ragas_eval.py` — a smoke test on synthetic data. Useful for wiring, not a
  quality gate.

Order of operations for a change: generate fixtures, capture a baseline with
`evals/dump_chunks.py`, change the pipeline, re-run, compare. See `evals/README.md`.

## Operating it

**A document in the DLQ.** Read the `ExtractionCoverageError` diagnostics on the DLQ
message: they carry the triage facts, the Docling status, and whether OCR ran. The
usual causes are a scanned document with selective OCR disabled, a corrupt or
encrypted PDF, or a timeout on a very large document.

**Adding a Weaviate column.** Add it to `DEFAULT_CLASS_PROPERTIES` in
`services/weaviate-manager/app/services/weaviate_client.py`; `allowed_properties`
derives from that list, and
`_add_missing_properties` adds it to existing collections on startup. Do not restate
it in a second list — the two drifting is the original bug.

**After a schema change.** Run `python scripts/blue_green_reindex.py
--schema-migration`. It reports missing columns and how many objects actually carry
the structural fields, and exits non-zero while the migration is incomplete, so it
works as a deployment gate. New fields cannot be backfilled: they were dropped before
insert, so the source PDFs have to be re-uploaded.

**Changing the embedding model.** Change `DOCLING_TOKENIZER_MODEL` with it, or chunks
will be sized against a vocabulary that is not the one truncating them. Run
`python scripts/blue_green_reindex.py --target-dimension N` for the full sequence.

## Known limitations

- Formula and code enrichment are left at Docling's defaults, which is off. Nothing
  configures them, so a corpus that needs either would silently get plain text.
- Parent expansion caps a section at 12 sibling chunks. A pathologically long section
  is truncated rather than crowding out every other result.
- `evals/retrieval_golden_set.json` ships as a template. Its placeholder entries are skipped
  by the harness, so scores are only meaningful once real labels are added.
- Documents ingested before this change have no `parent_chunk_id`, so expansion skips
  them silently. `--schema-migration` is how you find out how many.
