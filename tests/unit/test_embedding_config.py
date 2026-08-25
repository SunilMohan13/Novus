"""Unit tests for shared embedding dimension configuration."""

from __future__ import annotations

import pytest
from embedding_config import (
    ALLOWED_EMBEDDING_DIMENSIONS,
    DEFAULT_EMBEDDING_DIMENSION,
    EMBEDDING_DIMENSION_ENV,
    assert_schema_dimension_matches,
    get_embedding_dimension,
)


def test_default_embedding_dimension(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(EMBEDDING_DIMENSION_ENV, raising=False)
    get_embedding_dimension.cache_clear()
    assert get_embedding_dimension() == DEFAULT_EMBEDDING_DIMENSION


def test_embedding_dimension_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(EMBEDDING_DIMENSION_ENV, "768")
    get_embedding_dimension.cache_clear()
    assert get_embedding_dimension() == 768


def test_invalid_embedding_dimension_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(EMBEDDING_DIMENSION_ENV, "999")
    get_embedding_dimension.cache_clear()
    with pytest.raises(ValueError, match="not in"):
        get_embedding_dimension()


def test_non_integer_embedding_dimension_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(EMBEDDING_DIMENSION_ENV, "abc")
    get_embedding_dimension.cache_clear()
    with pytest.raises(ValueError, match="must be an integer"):
        get_embedding_dimension()


def test_assert_schema_dimension_matches_success(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(EMBEDDING_DIMENSION_ENV, "1536")
    get_embedding_dimension.cache_clear()
    assert_schema_dimension_matches(1536, context="weaviate")


def test_assert_schema_dimension_mismatch_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(EMBEDDING_DIMENSION_ENV, "1536")
    get_embedding_dimension.cache_clear()
    with pytest.raises(RuntimeError, match="schema dimension 768"):
        assert_schema_dimension_matches(768, context="weaviate")


def test_allowed_dimensions_include_common_models() -> None:
    assert 384 in ALLOWED_EMBEDDING_DIMENSIONS
    assert 1536 in ALLOWED_EMBEDDING_DIMENSIONS
    assert 3072 in ALLOWED_EMBEDDING_DIMENSIONS
