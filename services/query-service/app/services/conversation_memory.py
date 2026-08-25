"""
Short-term conversation memory and follow-up query contextualization.

Multi-turn RAG fails for a reason that is easy to miss: the *retrieval* step, not the
answer step, is what breaks. A follow-up like "explain stage 3 of that" contains almost no
retrievable signal -- embedding it finds documents about the words "stage" and "that", and
BM25 finds nothing useful at all. Feeding conversation history to the synthesis LLM does
not help, because by then the wrong chunks have already been retrieved.

So this module does two things, in order:

  1. Rewrites a context-dependent follow-up into a standalone question, using the recent
     turns, *before* anything is retrieved.
  2. Stores a rolling window of turns per conversation so the rewrite has something to
     work from on the next request.

History lives in Redis rather than in the request so that continuation does not depend on
every client remembering to send it, and is keyed by tenant so one tenant's conversation
can never seed another's rewrite.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from typing import Any, List, Optional

logger = logging.getLogger(__name__)


# A rewrite costs an LLM call, so it is only worth doing when the query actually depends on
# prior context. These are the markers of a query that cannot stand on its own.
_PRONOUN_PATTERN = re.compile(
    r"\b(it|its|it's|that|this|these|those|they|them|their|he|she|him|her|his|hers|"
    r"the former|the latter|the above|the same)\b",
    re.IGNORECASE,
)

# Openers that continue a previous thought rather than starting a new one.
_CONTINUATION_PATTERN = re.compile(
    r"^\s*(and|also|what about|how about|why|why not|then|so|but|ok|okay|yes|no|"
    r"more|tell me more|continue|go on|next|elaborate|expand|summarize|summarise|"
    r"explain more|any other|anything else|which one|what else)\b",
    re.IGNORECASE,
)

# Very short queries are almost always continuations ("stage 3?", "and pruning?").
_SHORT_QUERY_WORD_COUNT = 5


@dataclass
class ConversationTurn:
    """One completed question/answer exchange."""

    question: str
    answer: str

    def to_dict(self) -> dict:
        return {"question": self.question, "answer": self.answer}

    @classmethod
    def from_dict(cls, data: dict) -> "ConversationTurn":
        return cls(
            question=str(data.get("question", "")),
            answer=str(data.get("answer", "")),
        )


CONTEXTUALIZE_PROMPT = """Given a conversation and a follow-up question, rewrite the follow-up as a standalone question that can be understood without the conversation.

CONVERSATION SO FAR:
{history}

FOLLOW-UP QUESTION: {question}

RULES:
1. Resolve every pronoun and reference ("it", "that", "the second one") into the explicit thing it refers to.
2. Keep the user's original intent and scope exactly. Do not answer the question.
3. Do not add facts, qualifiers or topics that the user did not ask about.
4. If the follow-up is already standalone, return it unchanged.
5. Return ONLY the rewritten question, as a single line, with no preamble or quotes.

STANDALONE QUESTION:"""


def needs_contextualization(query: str) -> bool:
    """
    Decide whether a query depends on earlier turns.

    Conservative on purpose: rewriting a question that was already standalone risks
    distorting it, and every rewrite costs an LLM call on the latency-critical path. A
    query is treated as dependent if it carries an unresolved reference, opens like a
    continuation, or is too short to be self-contained.
    """
    stripped = query.strip()
    if not stripped:
        return False

    if _CONTINUATION_PATTERN.match(stripped):
        return True
    if _PRONOUN_PATTERN.search(stripped):
        return True
    return len(stripped.split()) <= _SHORT_QUERY_WORD_COUNT


class ConversationMemory:
    """Redis-backed rolling window of conversation turns."""

    def __init__(
        self,
        redis_client: Any,
        *,
        prefix: str = "novus:conversation",
        max_turns: int = 6,
        ttl_seconds: int = 24 * 3600,
    ) -> None:
        self._redis = redis_client
        self._prefix = prefix
        self._max_turns = max_turns
        self._ttl = ttl_seconds

    def _key(self, tenant_id: str, conversation_id: str) -> str:
        # Tenant is part of the key, not a stored field, so a conversation id guessed or
        # reused across tenants cannot read another tenant's history.
        return f"{self._prefix}:{tenant_id}:{conversation_id}"

    async def get_turns(
        self, tenant_id: str, conversation_id: str, limit: Optional[int] = None
    ) -> List[ConversationTurn]:
        """Return recent turns, oldest first. Never raises; memory is best-effort."""
        if not conversation_id:
            return []
        try:
            raw = await self._redis.get(self._key(tenant_id, conversation_id))
        except Exception as exc:
            logger.warning("Conversation history read failed: %s", exc)
            return []

        if not raw:
            return []
        try:
            payload = json.loads(raw)
        except (TypeError, json.JSONDecodeError):
            logger.warning("Discarding malformed conversation history for %s", conversation_id)
            return []

        turns = [ConversationTurn.from_dict(item) for item in payload if isinstance(item, dict)]
        if limit is not None:
            turns = turns[-limit:]
        return turns

    async def append_turn(
        self,
        tenant_id: str,
        conversation_id: str,
        question: str,
        answer: str,
    ) -> None:
        """
        Append a completed turn, trimming to the window size and refreshing the TTL.

        Failures are logged and swallowed: losing conversation memory degrades follow-up
        quality, but it must never fail a query that already produced an answer.
        """
        if not conversation_id or not question:
            return
        try:
            turns = await self.get_turns(tenant_id, conversation_id)
            turns.append(ConversationTurn(question=question, answer=answer or ""))
            trimmed = turns[-self._max_turns:]
            # set(ex=...) rather than setex: redis-py deprecated setex, and its
            # warning was printing on every turn.
            await self._redis.set(
                self._key(tenant_id, conversation_id),
                json.dumps([turn.to_dict() for turn in trimmed]),
                ex=self._ttl,
            )
        except Exception as exc:
            logger.warning("Conversation history write failed: %s", exc)

    async def clear(self, tenant_id: str, conversation_id: str) -> None:
        """Forget a conversation."""
        if not conversation_id:
            return
        try:
            await self._redis.delete(self._key(tenant_id, conversation_id))
        except Exception as exc:
            logger.warning("Conversation history clear failed: %s", exc)


def format_history(turns: List[ConversationTurn], max_answer_chars: int = 400) -> str:
    """
    Render turns for a prompt.

    Answers are truncated because only enough of the previous answer to resolve a
    reference is needed; passing full multi-paragraph answers would crowd out the
    retrieved context that the model is supposed to be grounding itself in.
    """
    lines = []
    for turn in turns:
        lines.append(f"User: {turn.question}")
        answer = " ".join((turn.answer or "").split())
        if len(answer) > max_answer_chars:
            answer = answer[:max_answer_chars] + "..."
        if answer:
            lines.append(f"Assistant: {answer}")
    return "\n".join(lines)


async def contextualize_query(
    query: str,
    turns: List[ConversationTurn],
    llm: Any,
    *,
    max_history_turns: int = 3,
) -> str:
    """
    Rewrite a follow-up into a standalone question.

    Returns the original query unchanged when there is no history, when the query already
    stands alone, or when the rewrite fails or looks unusable. Retrieval on the original
    words is a worse outcome than retrieval on a rewrite, but it beats retrieval on a
    hallucinated or empty rewrite.
    """
    if not turns or not llm or not needs_contextualization(query):
        return query

    recent = turns[-max_history_turns:]
    prompt = CONTEXTUALIZE_PROMPT.format(
        history=format_history(recent),
        question=query,
    )

    try:
        import asyncio

        response = await asyncio.to_thread(lambda: llm.invoke(prompt))
    except Exception as exc:
        logger.warning("Query contextualization failed, using original query: %s", exc)
        return query

    rewritten = getattr(response, "content", response)
    if not isinstance(rewritten, str):
        return query

    rewritten = " ".join(rewritten.split()).strip().strip('"').strip()

    # Guard against a model that returns an explanation, an empty string, or an entire
    # answer instead of a question. A rewrite far longer than the original is a sign the
    # model started answering, which would poison retrieval.
    if not rewritten:
        return query
    if len(rewritten) > max(len(query) * 8, 400):
        logger.warning("Contextualized query looks like an answer, using original")
        return query

    if rewritten != query:
        logger.info("Contextualized follow-up: %r -> %r", query, rewritten)
    return rewritten
