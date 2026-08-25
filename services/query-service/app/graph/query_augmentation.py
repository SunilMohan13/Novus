"""
Query augmentation: HyDE and query decomposition.
"""

from __future__ import annotations

import asyncio
import logging
import re
from typing import Any, Callable, Dict, List, Optional

try:
    from novus_shared.prompt_registry import PROMPT_QUERY_AUGMENTATION_HYDE, get_prompt
except ImportError:
    from prompt_registry import PROMPT_QUERY_AUGMENTATION_HYDE, get_prompt  # type: ignore

logger = logging.getLogger(__name__)


async def generate_hyde_document(
    query: str,
    llm_invoke: Callable[[str], str],
) -> str:
    """Generate a hypothetical document for HyDE retrieval."""
    prompt = get_prompt(PROMPT_QUERY_AUGMENTATION_HYDE, variables={"query": query})
    return await asyncio.to_thread(llm_invoke, prompt)


def decompose_query(query: str) -> List[str]:
    """
    Split compound queries into sub-queries.

    Uses simple heuristics; complex cases are handled by the planner LLM later.
    """
    normalized = query.strip()
    if not normalized:
        return []

    parts = re.split(r"\band\b|\balso\b|\bplus\b|;", normalized, flags=re.IGNORECASE)
    sub_queries = [part.strip(" ?.") for part in parts if part.strip()]
    return sub_queries or [normalized]


async def augment_query(
    query: str,
    *,
    llm_invoke: Optional[Callable[[str], str]] = None,
    enable_hyde: bool = True,
    enable_decomposition: bool = True,
) -> Dict[str, Any]:
    """Return augmented query artifacts for retrieval."""
    result: Dict[str, Any] = {"original_query": query, "sub_queries": [query]}

    if enable_decomposition:
        sub_queries = decompose_query(query)
        result["sub_queries"] = sub_queries

    if enable_hyde and llm_invoke is not None:
        try:
            result["hyde_document"] = await generate_hyde_document(query, llm_invoke)
        except Exception as exc:
            logger.warning("HyDE generation failed: %s", exc)
            result["hyde_document"] = None

    return result
