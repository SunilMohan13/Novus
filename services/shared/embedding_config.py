"""
Single source of truth for embedding dimension configuration.

All services MUST import EMBEDDING_DIMENSION from this module or read the
EMBEDDING_DIMENSION environment variable with the same default.
"""

from __future__ import annotations

import os
from functools import lru_cache

# Canonical env var name used across the platform
EMBEDDING_DIMENSION_ENV = "EMBEDDING_DIMENSION"

# Default matches text-embedding-3-small; Phase 2 upgrades via env change only
DEFAULT_EMBEDDING_DIMENSION = 1536

ALLOWED_EMBEDDING_DIMENSIONS = frozenset({384, 768, 1536, 3072})


@lru_cache(maxsize=1)
def get_embedding_dimension() -> int:
    """Return the configured embedding dimension from the environment."""
    raw = os.getenv(EMBEDDING_DIMENSION_ENV, str(DEFAULT_EMBEDDING_DIMENSION))
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(
            f"{EMBEDDING_DIMENSION_ENV} must be an integer, got {raw!r}"
        ) from exc
    if value not in ALLOWED_EMBEDDING_DIMENSIONS:
        raise ValueError(
            f"{EMBEDDING_DIMENSION_ENV}={value} not in {sorted(ALLOWED_EMBEDDING_DIMENSIONS)}"
        )
    return value


def assert_schema_dimension_matches(schema_dimension: int, *, context: str = "") -> None:
    """Raise if a datastore schema dimension does not match the configured value."""
    expected = get_embedding_dimension()
    if schema_dimension != expected:
        prefix = f"{context}: " if context else ""
        raise RuntimeError(
            f"{prefix}schema dimension {schema_dimension} != "
            f"configured {EMBEDDING_DIMENSION_ENV}={expected}"
        )
