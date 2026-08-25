# ADR-004: Sparse Retriever Abstraction

## Status

Accepted

## Context

Phase 0 used OpenSearch BM25 for sparse retrieval. Phase 3 targeted Weaviate native BM25, eliminating OpenSearch. Call sites should not hard-code a specific backend.

The OpenSearch migration completed without ever being cut over: no service in the pipeline wrote to the `document_chunks` index, so every sparse query against OpenSearch returned an empty result set while the container still consumed 2 GB of memory. The container also crash-looped, because its compose definition enabled the security plugin while suppressing the demo-certificate installer, leaving transport TLS unconfigured.

## Decision

Introduce `SparseRetriever` protocol and factory in `services/shared/sparse_retriever.py`:

- `WeaviateBM25SparseRetriever` — the only supported backend
- `create_sparse_retriever()` reads `SPARSE_RETRIEVER_BACKEND` and rejects any value other than `weaviate`

The OpenSearch implementation, service definition, and `opensearch-py` dependency have been removed.

## Consequences

- Weaviate holds both the dense vectors and the BM25 index, so sparse and dense retrieval share one tenant and filter model
- `WeaviateBM25SparseRetriever` searches the `text`, `content`, and `summary` properties; chunk text must remain a searchable property on `DocChunk`
- Unit tests mock the collection without a live datastore
- The protocol and factory remain so a future backend can be added without changing call sites

## References

- `services/shared/sparse_retriever.py`
- `tests/unit/test_sparse_retriever.py`
