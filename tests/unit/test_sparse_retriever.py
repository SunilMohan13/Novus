"""Unit tests for sparse retriever abstractions."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from sparse_retriever import (
    WeaviateBM25SparseRetriever,
    create_sparse_retriever,
)


@pytest.mark.asyncio
async def test_weaviate_bm25_sparse_retriever() -> None:
    obj = MagicMock()
    obj.uuid = "uuid-1"
    obj.properties = {"chunk_id": "chunk-1", "content": "OSPF area config"}
    obj.metadata = MagicMock(score=3.2)

    response = MagicMock(objects=[obj])
    collection = MagicMock()
    collection.query.bm25 = MagicMock(return_value=response)
    # A configured tenant is applied by binding the collection, so with_tenant must return
    # something that still carries the stubbed query. Returning a bare auto-generated mock
    # here would silently yield zero results.
    collection.with_tenant = MagicMock(return_value=collection)

    retriever = WeaviateBM25SparseRetriever(collection, tenant_name="cisco_com")
    results = await retriever.search("OSPF", tenant_id="cisco_com", top_k=5)

    assert results[0]["chunk_id"] == "chunk-1"
    assert results[0]["source"] == "weaviate_bm25"
    collection.with_tenant.assert_called_once_with("cisco_com")
    collection.query.bm25.assert_called_once()
    # bm25 takes no tenant argument; passing one raised a TypeError on every real query.
    assert "tenant" not in collection.query.bm25.call_args.kwargs


def test_create_sparse_retriever_defaults_to_weaviate(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SPARSE_RETRIEVER_BACKEND", raising=False)
    retriever = create_sparse_retriever(collection=MagicMock())
    assert isinstance(retriever, WeaviateBM25SparseRetriever)


def test_create_sparse_retriever_weaviate_backend(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SPARSE_RETRIEVER_BACKEND", "weaviate")
    retriever = create_sparse_retriever(collection=MagicMock())
    assert isinstance(retriever, WeaviateBM25SparseRetriever)


def test_create_sparse_retriever_rejects_unknown_backend(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SPARSE_RETRIEVER_BACKEND", "opensearch")
    with pytest.raises(ValueError, match="Unsupported sparse retriever backend"):
        create_sparse_retriever(collection=MagicMock())
