"""
Tests for BM25 sparse retrieval tenant scoping.

Sparse retrieval failed on every query in production with "bm25() got an unexpected
keyword argument 'tenant'". The failure was caught and logged as a warning, so hybrid
search silently degraded to vector-only and nothing surfaced as an error -- the retrieval
quality just quietly dropped. These tests pin the calling convention so that regression
cannot recur silently.

Tenant scoping is also a data-isolation boundary, so the unscoped case is asserted
explicitly rather than assumed.
"""

from __future__ import annotations

import asyncio
import sys
from types import ModuleType
from typing import Any

import pytest

from sparse_retriever import WeaviateBM25SparseRetriever, _build_where_filter


class _StubFilterClause:
    """Records which properties a filter constrains, and supports & composition."""

    def __init__(self, constraints: dict[str, Any]) -> None:
        self.constraints = constraints

    def __and__(self, other: "_StubFilterClause") -> "_StubFilterClause":
        merged = dict(self.constraints)
        merged.update(other.constraints)
        return _StubFilterClause(merged)


class _StubFilter:
    @staticmethod
    def by_property(name: str) -> Any:
        class _Builder:
            @staticmethod
            def equal(value: Any) -> _StubFilterClause:
                return _StubFilterClause({name: value})

        return _Builder()


@pytest.fixture(autouse=True)
def weaviate_filter_stub(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Provide weaviate.classes.query.Filter when the real client is not installed.

    These tests are about the arguments this repo passes to bm25, not about Weaviate's
    filter implementation, so skipping the module when the client is absent would leave
    the tenant-scoping regression uncovered in a plain dev environment.

    Installed through monkeypatch so it is reverted after each test: a session-wide
    sys.modules entry would be visible to every other test module that imports weaviate.
    """
    try:
        import weaviate.classes.query  # noqa: F401
        return
    except ImportError:
        pass

    query_module = ModuleType("weaviate.classes.query")
    query_module.Filter = _StubFilter  # type: ignore[attr-defined]
    classes_module = ModuleType("weaviate.classes")
    classes_module.query = query_module  # type: ignore[attr-defined]
    weaviate_module = ModuleType("weaviate")
    weaviate_module.classes = classes_module  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "weaviate", weaviate_module)
    monkeypatch.setitem(sys.modules, "weaviate.classes", classes_module)
    monkeypatch.setitem(sys.modules, "weaviate.classes.query", query_module)


class FakeQuery:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def bm25(self, **kwargs: Any) -> Any:
        # Mirrors the real client: bm25 accepts no `tenant` argument. Accepting one here
        # would let the bug back in undetected.
        if "tenant" in kwargs:
            raise TypeError("bm25() got an unexpected keyword argument 'tenant'")
        self.calls.append(kwargs)
        return type("Response", (), {"objects": []})()


class FakeCollection:
    def __init__(self) -> None:
        self.query = FakeQuery()
        self.tenant_bound_to: str | None = None

    def with_tenant(self, tenant: str) -> FakeCollection:
        bound = FakeCollection()
        bound.query = self.query
        bound.tenant_bound_to = tenant
        return bound


def _search(retriever: WeaviateBM25SparseRetriever, **kwargs: Any) -> Any:
    return asyncio.run(retriever.search("bgp routing", **kwargs))


def test_bm25_is_not_called_with_a_tenant_kwarg() -> None:
    """The exact production failure: an invalid kwarg on every sparse query."""
    collection = FakeCollection()
    retriever = WeaviateBM25SparseRetriever(collection=collection)
    
    _search(retriever, tenant_id="gmail_com", top_k=10)
    
    assert len(collection.query.calls) == 1
    assert "tenant" not in collection.query.calls[0]


def test_tenant_is_applied_as_a_property_filter_when_not_multi_tenant() -> None:
    """
    Collections without native multi-tenancy store tenant as a property.

    DocChunk is such a collection, and the dense path already filters on tenant_id; the
    sparse path has to match or the two halves of hybrid search disagree on scope.
    """
    collection = FakeCollection()
    retriever = WeaviateBM25SparseRetriever(collection=collection)
    
    _search(retriever, tenant_id="gmail_com", top_k=10)
    
    where = collection.query.calls[0].get("filters")
    assert where is not None
    assert getattr(where, "constraints", {}).get("tenant_id") == "gmail_com"
    assert collection.tenant_bound_to is None


def test_native_multi_tenancy_binds_the_collection_instead() -> None:
    """When a tenant name is configured, scope via with_tenant, not a filter."""
    collection = FakeCollection()
    retriever = WeaviateBM25SparseRetriever(collection=collection, tenant_name="tenant_a")
    
    _search(retriever, tenant_id="ignored_when_bound", top_k=10)
    
    call = collection.query.calls[0]
    assert "tenant" not in call
    # No tenant_id property filter is added, because the collection itself is scoped.
    assert call.get("filters") is None


def test_extra_filters_are_combined_with_the_tenant_filter() -> None:
    collection = FakeCollection()
    retriever = WeaviateBM25SparseRetriever(collection=collection)
    
    _search(retriever, tenant_id="gmail_com", top_k=5, filters={"chunk_type": "text"})
    
    where = collection.query.calls[0].get("filters")
    assert getattr(where, "constraints", {}) == {
        "chunk_type": "text",
        "tenant_id": "gmail_com",
    }


def test_query_properties_and_limit_are_forwarded() -> None:
    collection = FakeCollection()
    retriever = WeaviateBM25SparseRetriever(collection=collection)
    
    _search(retriever, tenant_id="gmail_com", top_k=7)
    
    call = collection.query.calls[0]
    assert call["limit"] == 7
    assert call["query_properties"] == WeaviateBM25SparseRetriever.DEFAULT_QUERY_PROPERTIES


def test_no_filters_means_no_filter_argument() -> None:
    """An unscoped call must not pass filters=None, which the client would reject."""
    assert _build_where_filter({}) is None
