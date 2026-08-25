"""
Sparse retrieval protocol and implementations.

Weaviate native BM25 is the only supported backend. The protocol and factory are
retained so alternative backends can be added without changing call sites.
"""

from __future__ import annotations

import os
from abc import ABC, abstractmethod
from typing import Any, ClassVar, Protocol, runtime_checkable


@runtime_checkable
class SparseRetriever(Protocol):
    """Protocol for sparse/BM25 retrieval backends."""

    async def search(
        self,
        query: str,
        *,
        tenant_id: str,
        top_k: int = 50,
        filters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Return ranked sparse retrieval results."""
        ...


class BaseSparseRetriever(ABC):
    @abstractmethod
    async def search(
        self,
        query: str,
        *,
        tenant_id: str,
        top_k: int = 50,
        filters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        raise NotImplementedError


def _build_where_filter(property_filters: dict[str, Any]) -> Any:
    """
    Build a conjunction of property equality filters, or None if there are none.

    Raises if the Weaviate filter API is missing while a tenant scope was requested:
    silently dropping a tenant filter would serve one tenant's documents to another, so
    failing the query is the safer outcome.
    """
    if not property_filters:
        return None

    try:
        from weaviate.classes.query import Filter
    except ImportError as exc:
        if "tenant_id" in property_filters:
            raise RuntimeError(
                "weaviate Filter API unavailable; refusing to run a sparse query that "
                "cannot be scoped to its tenant"
            ) from exc
        return None

    where_filter = None
    for key, value in property_filters.items():
        clause = Filter.by_property(key).equal(value)
        where_filter = clause if where_filter is None else where_filter & clause
    return where_filter


class WeaviateBM25SparseRetriever(BaseSparseRetriever):
    """Weaviate native BM25 sparse retriever."""

    DEFAULT_QUERY_PROPERTIES: ClassVar[list[str]] = ["text", "content", "summary"]

    def __init__(
        self,
        collection: Any,
        tenant_name: str | None = None,
        query_properties: list[str] | None = None,
    ) -> None:
        self._collection = collection
        self._tenant = tenant_name
        self._query_properties = query_properties or self.DEFAULT_QUERY_PROPERTIES

    async def search(
        self,
        query: str,
        *,
        tenant_id: str,
        top_k: int = 50,
        filters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        import asyncio

        def _bm25() -> Any:
            kwargs: dict[str, Any] = {
                "limit": top_k,
                "query_properties": self._query_properties,
            }

            # Tenant scoping has two distinct mechanisms in Weaviate and they are not
            # interchangeable:
            #
            #  * Native multi-tenancy is bound to the *collection* via with_tenant().
            #  * Collections without multi-tenancy carry tenant as an ordinary property
            #    and must be filtered like any other property.
            #
            # `bm25()` accepts no `tenant` argument in either case. Passing one raised
            # "bm25() got an unexpected keyword argument 'tenant'" on every query, so
            # sparse retrieval failed 100% of the time and hybrid search silently
            # degraded to vector-only. The dense path already filters on the tenant_id
            # property, so this now matches it.
            collection = self._collection
            property_filters = dict(filters or {})
            if self._tenant:
                collection = collection.with_tenant(self._tenant)
            elif tenant_id:
                property_filters["tenant_id"] = tenant_id

            where_filter = _build_where_filter(property_filters)
            if where_filter is not None:
                kwargs["filters"] = where_filter

            return collection.query.bm25(query=query, **kwargs)

        response = await asyncio.to_thread(_bm25)
        results: list[dict[str, Any]] = []
        for obj in getattr(response, "objects", []) or []:
            props = obj.properties or {}
            text_value = props.get("text") or props.get("content") or ""
            results.append(
                {
                    "chunk_id": props.get("chunk_id") or str(obj.uuid),
                    "content": text_value,
                    "text": text_value,
                    "score": getattr(obj.metadata, "score", 0.0) or 0.0,
                    "source": "weaviate_bm25",
                    "metadata": props,
                }
            )
        return results


def create_sparse_retriever(
    backend: str | None = None,
    **kwargs: Any,
) -> BaseSparseRetriever:
    """Factory selecting sparse retriever backend from env or explicit arg."""
    configured = backend or os.getenv("SPARSE_RETRIEVER_BACKEND") or "weaviate"
    selected = configured.strip().lower()
    if selected != "weaviate":
        raise ValueError(
            f"Unsupported sparse retriever backend {selected!r}; only 'weaviate' is supported"
        )
    if "collection" not in kwargs:
        raise ValueError("WeaviateBM25SparseRetriever requires collection=...")
    return WeaviateBM25SparseRetriever(**kwargs)
