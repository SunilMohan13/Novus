# ADR-005: Embedding Dimension Single Source of Truth

## Status

Accepted

## Context

Embedding dimension mismatches between Weaviate schema, embedding models, and ingestion workers cause silent indexing failures or query-time errors. Multiple services previously hard-coded `1536`.

## Decision

Centralize embedding dimension in `services/shared/embedding_config.py`:

- Canonical env var: `EMBEDDING_DIMENSION`
- Default: `1536` (text-embedding-3-small)
- Allow-list: `{384, 768, 1536, 3072}`
- `assert_schema_dimension_matches()` validates datastore schema at startup

## Consequences

- Model upgrades require env change only, not scattered code edits
- Invalid dimensions fail fast at startup
- All services must import from shared module (no local constants)

## References

- `services/shared/embedding_config.py`
- `tests/unit/test_embedding_config.py`
- `ARCHITECTURE_REVIEW_2026.md` — Phase 2 embedding upgrade path
