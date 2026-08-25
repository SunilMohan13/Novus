# ADR-001: Track A Datastore Strategy (Weaviate + ArangoDB)

## Status

Accepted

## Context

Novus requires hybrid retrieval over technical documentation: dense vector similarity, sparse keyword matching, and multi-hop graph traversal for entities (devices, bugs, configurations). Alternative designs included adding OpenSearch as a third datastore or consolidating everything into a single vector database.

## Decision

Adopt **Track A**: Weaviate for vector + native BM25 hybrid search, ArangoDB for knowledge graph storage and traversal. Eliminate OpenSearch as a standalone container in the target architecture.

## Consequences

- Reduced operational surface area versus three datastores
- Graph-heavy queries remain first-class via ArangoDB
- Weaviate multi-tenancy and hybrid fusion align with Phase 3 roadmap
- OpenSearch-dependent code paths have been retired; see [ADR-004](ADR-004-sparse-retriever-abstraction.md)

## References

- `ARCHITECTURE_REVIEW_2026.md` — Track A rationale
- `services/shared/sparse_retriever.py` — backend factory
