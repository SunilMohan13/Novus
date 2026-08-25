"""
Tests for multi-turn conversation memory and follow-up query rewriting.

The point of this feature is retrieval, not phrasing. A follow-up like "explain stage 3 of
that" embeds to almost nothing useful, so unless it is rewritten into a standalone question
*before* retrieval, the pipeline searches for the wrong thing and no amount of conversation
history in the synthesis prompt can recover. These tests therefore focus on when a rewrite
happens, when it must not, and on the failure paths -- because conversation memory sits on
the critical path of every query and must never be able to break one.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from tests.conftest import load_service_module

_module = load_service_module("query-service", "services.conversation_memory")

ConversationMemory = _module.ConversationMemory
ConversationTurn = _module.ConversationTurn
contextualize_query = _module.contextualize_query
format_history = _module.format_history
needs_contextualization = _module.needs_contextualization


class FakeRedis:
    """Minimal async Redis supporting the get/set/delete used by ConversationMemory."""

    def __init__(self, *, fail: bool = False) -> None:
        self.store: dict[str, bytes] = {}
        self.fail = fail
        self.ttls: dict[str, int] = {}

    async def get(self, key: str):
        if self.fail:
            raise ConnectionError("redis down")
        return self.store.get(key)

    async def set(self, key: str, value: str, ex: int | None = None) -> None:
        if self.fail:
            raise ConnectionError("redis down")
        self.store[key] = value.encode()
        if ex is not None:
            self.ttls[key] = ex

    async def delete(self, key: str) -> None:
        if self.fail:
            raise ConnectionError("redis down")
        self.store.pop(key, None)


class FakeLLM:
    """LLM stub that returns a canned rewrite and records prompts."""

    def __init__(self, reply: str) -> None:
        self.reply = reply
        self.prompts: list[str] = []

    def invoke(self, prompt: str):
        self.prompts.append(prompt)
        return type("Response", (), {"content": self.reply})()


# ---------------------------------------------------------------------------
# When is a query context-dependent?
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "query",
    [
        "explain stage 3 of that",
        "what about the tabular path?",
        "and the pruning layer",
        "tell me more",
        "why?",
        "stage 3?",
        "how does it work",
        "summarize those",
    ],
)
def test_follow_ups_are_detected(query: str) -> None:
    assert needs_contextualization(query) is True


@pytest.mark.parametrize(
    "query",
    [
        "explain briefly about the Hybrid LLM Framework for Structured Information Extraction",
        "What are the deterministic preprocessing steps in the six-stage pipeline?",
        "List the contributions claimed by the authors of the paper",
    ],
)
def test_standalone_questions_are_left_alone(query: str) -> None:
    """
    Rewriting an already-standalone question risks distorting it and costs an LLM call.

    This is the guard against paying latency on every single turn of a conversation.
    """
    assert needs_contextualization(query) is False


def test_empty_query_is_not_contextualized() -> None:
    assert needs_contextualization("   ") is False


# ---------------------------------------------------------------------------
# Rewriting
# ---------------------------------------------------------------------------

def _turns() -> list:
    return [
        ConversationTurn(
            question="explain the Hybrid LLM Framework",
            answer="It is a six-stage pipeline for structured extraction.",
        )
    ]


def test_follow_up_is_rewritten_into_a_standalone_query() -> None:
    llm = FakeLLM("What is stage 3 of the Hybrid LLM Framework pipeline?")
    
    result = asyncio.run(contextualize_query("explain stage 3 of that", _turns(), llm))
    
    assert result == "What is stage 3 of the Hybrid LLM Framework pipeline?"
    assert "explain the Hybrid LLM Framework" in llm.prompts[0]


def test_no_history_means_no_rewrite_and_no_llm_call() -> None:
    llm = FakeLLM("should not be used")
    
    result = asyncio.run(contextualize_query("explain stage 3 of that", [], llm))
    
    assert result == "explain stage 3 of that"
    assert llm.prompts == []


def test_standalone_query_skips_the_llm_entirely() -> None:
    llm = FakeLLM("should not be used")
    query = "What are the deterministic preprocessing steps in the six-stage pipeline?"
    
    result = asyncio.run(contextualize_query(query, _turns(), llm))
    
    assert result == query
    assert llm.prompts == []


def test_llm_failure_falls_back_to_the_original_query() -> None:
    """A rewrite failure must degrade to single-turn behaviour, not fail the query."""

    class BrokenLLM:
        def invoke(self, prompt: str):
            raise RuntimeError("provider unavailable")
    
    result = asyncio.run(contextualize_query("what about that?", _turns(), BrokenLLM()))
    
    assert result == "what about that?"


def test_answer_shaped_rewrite_is_rejected() -> None:
    """
    A model that starts answering instead of rewriting would poison retrieval.

    The rewritten query is what gets embedded, so a multi-paragraph "rewrite" would search
    for the model's own guess rather than the user's question.
    """
    llm = FakeLLM("Stage 3 dispatches windows to a thread pool. " * 40)
    
    result = asyncio.run(contextualize_query("what about that?", _turns(), llm))
    
    assert result == "what about that?"


def test_empty_rewrite_is_rejected() -> None:
    llm = FakeLLM("   ")
    
    result = asyncio.run(contextualize_query("what about that?", _turns(), llm))
    
    assert result == "what about that?"


def test_rewrite_is_stripped_of_quotes() -> None:
    llm = FakeLLM('"What is stage 3 of the pipeline?"')
    
    result = asyncio.run(contextualize_query("what about that?", _turns(), llm))
    
    assert result == "What is stage 3 of the pipeline?"


# ---------------------------------------------------------------------------
# Storage
# ---------------------------------------------------------------------------

def test_turns_round_trip() -> None:
    redis = FakeRedis()
    memory = ConversationMemory(redis)
    
    asyncio.run(memory.append_turn("t1", "conv1", "first question", "first answer"))
    turns = asyncio.run(memory.get_turns("t1", "conv1"))
    
    assert len(turns) == 1
    assert turns[0].question == "first question"
    assert turns[0].answer == "first answer"


def test_window_is_trimmed_to_max_turns() -> None:
    redis = FakeRedis()
    memory = ConversationMemory(redis, max_turns=3)
    
    for i in range(6):
        asyncio.run(memory.append_turn("t1", "conv1", f"q{i}", f"a{i}"))
    turns = asyncio.run(memory.get_turns("t1", "conv1"))
    
    # Oldest dropped, newest kept, order preserved.
    assert [t.question for t in turns] == ["q3", "q4", "q5"]


def test_conversations_are_isolated_by_tenant() -> None:
    """
    Tenant is part of the Redis key, so a shared or guessed conversation id cannot leak.

    A leak here would put one tenant's questions into another tenant's rewrite prompt.
    """
    redis = FakeRedis()
    memory = ConversationMemory(redis)
    
    asyncio.run(memory.append_turn("tenant_a", "shared_id", "tenant a question", "a"))
    
    assert asyncio.run(memory.get_turns("tenant_b", "shared_id")) == []
    assert len(asyncio.run(memory.get_turns("tenant_a", "shared_id"))) == 1


def test_conversations_are_isolated_by_id() -> None:
    redis = FakeRedis()
    memory = ConversationMemory(redis)
    
    asyncio.run(memory.append_turn("t1", "conv1", "question one", "a"))
    
    assert asyncio.run(memory.get_turns("t1", "conv2")) == []


def test_ttl_is_applied_and_refreshed() -> None:
    """Every write must carry a TTL, or abandoned conversations leak in Redis forever."""
    redis = FakeRedis()
    memory = ConversationMemory(redis, ttl_seconds=1234)
    
    asyncio.run(memory.append_turn("t1", "conv1", "q", "a"))
    asyncio.run(memory.append_turn("t1", "conv1", "q2", "a2"))
    
    assert set(redis.ttls.values()) == {1234}
    assert len(redis.ttls) == len(redis.store)


def test_redis_failure_does_not_raise() -> None:
    """
    Memory is best-effort: a Redis outage must not fail a query that has an answer.

    append_turn runs after synthesis has succeeded, so raising here would discard a good
    answer the user already waited for.
    """
    memory = ConversationMemory(FakeRedis(fail=True))
    
    assert asyncio.run(memory.get_turns("t1", "conv1")) == []
    asyncio.run(memory.append_turn("t1", "conv1", "q", "a"))  # must not raise
    asyncio.run(memory.clear("t1", "conv1"))  # must not raise


def test_malformed_history_is_discarded_not_fatal() -> None:
    redis = FakeRedis()
    memory = ConversationMemory(redis)
    redis.store[memory._key("t1", "conv1")] = b"{not json"
    
    assert asyncio.run(memory.get_turns("t1", "conv1")) == []


def test_missing_conversation_id_is_a_no_op() -> None:
    redis = FakeRedis()
    memory = ConversationMemory(redis)
    
    asyncio.run(memory.append_turn("t1", "", "q", "a"))
    
    assert redis.store == {}


def test_get_turns_respects_limit() -> None:
    redis = FakeRedis()
    memory = ConversationMemory(redis, max_turns=10)
    
    for i in range(5):
        asyncio.run(memory.append_turn("t1", "conv1", f"q{i}", f"a{i}"))
    turns = asyncio.run(memory.get_turns("t1", "conv1", limit=2))
    
    assert [t.question for t in turns] == ["q3", "q4"]


def test_stored_payload_is_plain_json() -> None:
    """Readable in redis-cli, which matters when debugging a bad follow-up."""
    redis = FakeRedis()
    memory = ConversationMemory(redis)
    
    asyncio.run(memory.append_turn("t1", "conv1", "q", "a"))
    payload = json.loads(redis.store[memory._key("t1", "conv1")])
    
    assert payload == [{"question": "q", "answer": "a"}]


# ---------------------------------------------------------------------------
# Prompt formatting
# ---------------------------------------------------------------------------

def test_history_formatting_includes_both_sides() -> None:
    text = format_history([ConversationTurn(question="q1", answer="a1")])
    
    assert "User: q1" in text
    assert "Assistant: a1" in text


def test_long_answers_are_truncated_in_history() -> None:
    """
    Full prior answers would crowd out the retrieved context in the synthesis prompt.

    Only enough of the previous answer to resolve a reference is needed.
    """
    turn = ConversationTurn(question="q", answer="word " * 500)
    
    text = format_history([turn], max_answer_chars=100)
    
    assert "..." in text
    assert len(text) < 250
