# Evaluation harnesses

Three harnesses, measuring different things. Only the first two can detect a PDF
pipeline regression.

| Harness | Measures | Needs services? |
| --- | --- | --- |
| `extraction_integrity.py` | Did the pipeline preserve structure? | No |
| `retrieval_eval.py` | Recall@k / MRR over labelled queries | Only for `--endpoint` |
| `ragas_eval.py` | Answer faithfulness and relevancy | Only with `OPENAI_API_KEY` |

## Why answer-quality scoring is not enough

`ragas_eval.py` scores the synthesised answer. A weaker chunk set usually still
produces a plausible-sounding answer, so faithfulness and relevancy can stay flat
while retrieval quality drops. `retrieval_eval.py` scores the ranking directly,
and `extraction_integrity.py` scores the chunk records themselves. The PDF
pipeline only controls those two, so those two are the gates.

Note also that `golden_dataset.json` (used by `ragas_eval.py`) is **synthetic** —
its reference answers are generated placeholders, not real Day-2 content. It is
useful as a smoke test and useless as a quality gate. `retrieval_golden_set.json`
is the file to populate with real labelled data.

## 1. Extraction integrity

Scores the chunk records the service publishes to `chunk_events`. Counters exist
for the specific failure modes that are otherwise silent:

- structural metadata coverage, tracked separately at the chunk top level (which
  `weaviate-manager` reads) and inside `metadata` (which `arangodb-updater`
  reads), because a fix to one does not imply a fix to the other;
- realised boundary overlap between consecutive chunks of a document, measured
  from the text rather than read from config, since the configured value has been
  silently ignored;
- markdown tables whose header row was separated from their body rows;
- short high-signal chunks (error codes, CLI commands) that length filtering
  would otherwise discard.

```bash
python -m evals.extraction_integrity evals/baseline/all_chunks.json \
    --out evals/baseline/integrity.json

# After Phase 1, enforce the gate (exit 1 on failure):
python -m evals.extraction_integrity evals/after/all_chunks.json \
    --baseline evals/baseline/integrity.json \
    --enforce-gates
```

Coverage thresholds live in `COVERAGE_GATES`. They are expected to **fail before
Phase 1**; that failure is the measurement, not a broken harness.

## 2. Retrieval quality

```bash
# Offline, against a captured ranking file (no services needed)
python -m evals.retrieval_eval --results evals/baseline/rankings.json --per-case

# Live, against a running query-service
python -m evals.retrieval_eval \
    --endpoint http://localhost:8002/query \
    --tenant-id day2 \
    --out evals/after/retrieval.json \
    --baseline evals/baseline/retrieval.json \
    --min-recall-at-5 0.80 --min-mrr 0.70
```

Set `NOVUS_EVAL_TOKEN` for a bearer token when the gateway requires auth. Never
put a token on the command line.

`retrieval_golden_set.json` ships as a **template**: its single placeholder entry
is flagged `"template": true` and skipped, so an unpopulated file reports zero
usable cases and exits 2 rather than reporting a fake perfect score. Populate it
following the `labelling_instructions` in that file before trusting any number.

Alongside Recall@k and MRR the harness reports `citation_readiness`: the fraction
of returned results carrying a `page_number`. That catches the metadata defect
end-to-end, since recall can look acceptable while every citation is unresolvable.

## 3. Fixture corpus

Real Day-2 PDFs are tenant data and cannot be committed, so
`fixtures/generate_fixtures.py` builds a deterministic corpus that exercises the
same failure modes, paired with ground truth in `manifest.json`.

| Fixture | Exercises |
| --- | --- |
| `simple_text.pdf` | baseline extraction and heading attribution |
| `section_spans_pages.pdf` | a section crossing page 20, where slicing tore headings off |
| `tables_heavy.pdf` | table structure and header retention across a page break |
| `cli_output.pdf` | short high-signal text: error codes and CLI transcripts |
| `multi_column.pdf` | reading order in a two-column layout |
| `scanned.pdf` | image-only pages that yield zero text without OCR |
| `long_document.pdf` | 210 pages, for the per-page timing baseline |

PyMuPDF is required, so run it inside the service image:

```bash
docker compose run --rm --entrypoint python pdf-processing-service \
    /app/evals/fixtures/generate_fixtures.py --out /app/evals/fixtures/corpus
```

## 4. Capturing a baseline

`dump_chunks.py` calls `PDFProcessor.process_pdf` directly, bypassing Kafka and
MinIO, and reads per-stage timings out of the Prometheus registry the service
already populates. So a before/after comparison measures the pipeline and not the
messaging around it.

```bash
docker compose run --rm --entrypoint python pdf-processing-service \
    /app/evals/dump_chunks.py /app/evals/fixtures/corpus --out /app/evals/baseline

python -m evals.extraction_integrity evals/baseline/all_chunks.json \
    --out evals/baseline/integrity.json
```

`summary.json` records wall time, per-stage seconds, seconds per page, and
`documents_with_zero_chunks` — which is where `scanned.pdf` shows up before OCR
lands.

## Order of operations

1. Generate fixtures and capture the baseline (`dump_chunks.py`).
2. Score integrity on the baseline. Expect the gates to fail.
3. Populate `retrieval_golden_set.json` from the real corpus and record baseline
   Recall@k and MRR.
4. Make pipeline changes.
5. Re-score both. Integrity gates must pass; retrieval must not regress.
