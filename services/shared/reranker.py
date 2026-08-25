"""
Cross-encoder reranking interface shared across services.
"""

from __future__ import annotations

import asyncio
import logging
from functools import lru_cache
from typing import Any

logger = logging.getLogger(__name__)

DEFAULT_CROSS_ENCODER_MODEL = "cross-encoder/ms-marco-MiniLM-L-6-v2"


@lru_cache(maxsize=1)
def _load_cross_encoder(model_name: str = DEFAULT_CROSS_ENCODER_MODEL):
    try:
        from sentence_transformers import CrossEncoder
    except ImportError as exc:
        raise RuntimeError(
            "sentence-transformers required for cross-encoder reranking"
        ) from exc
    logger.info("Loading cross-encoder model: %s", model_name)
    return CrossEncoder(model_name)


async def warm_cross_encoder(model_name: str = DEFAULT_CROSS_ENCODER_MODEL) -> bool:
    """
    Load the cross-encoder ahead of the first query.

    The model is otherwise fetched from the HuggingFace Hub inside the first request that
    reranks. That made the first query take ~40s against an api-gateway timeout of 30s, so
    the very first question a user asked returned nothing while every later one worked.

    Returns True if the model is resident, False if it could not be loaded -- reranking
    already degrades to base scores in that case, so a failure here is not fatal.
    """
    try:
        await asyncio.to_thread(_load_cross_encoder, model_name)
        logger.info("Cross-encoder warm and resident: %s", model_name)
        return True
    except Exception as exc:
        logger.warning("Cross-encoder warmup failed, reranking will use base scores: %s", exc)
        return False


async def rerank_with_cross_encoder(
    query: str,
    documents: list[dict[str, Any]],
    *,
    content_key: str = "content",
    top_k: int | None = None,
    model_name: str = DEFAULT_CROSS_ENCODER_MODEL,
) -> list[dict[str, Any]]:
    """
    Rerank documents using a cross-encoder model.

    Falls back to existing scores if model unavailable.
    """
    if not documents:
        return []

    pairs = [(query, doc.get(content_key, "")) for doc in documents]

    def _predict() -> list[float]:
        model = _load_cross_encoder(model_name)
        scores = model.predict(pairs)
        return [float(s) for s in scores]

    try:
        scores = await asyncio.to_thread(_predict)
    except Exception as exc:
        logger.warning("Cross-encoder rerank failed, using base scores: %s", exc)
        return documents[:top_k] if top_k else documents

    reranked: list[dict[str, Any]] = []
    # pairs is built 1:1 from documents, so a length mismatch means the model
    # broke its contract; dropping documents silently would corrupt results.
    for doc, score in zip(documents, scores, strict=True):
        updated = dict(doc)
        updated["cross_encoder_score"] = score
        updated["enhanced_score"] = score
        updated["final_score"] = score
        reranked.append(updated)

    reranked.sort(key=lambda x: x.get("enhanced_score", 0.0), reverse=True)
    if top_k is not None:
        return reranked[:top_k]
    return reranked
