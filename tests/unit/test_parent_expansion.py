"""
Tests for small-to-big parent expansion.

The value of expansion is that the answer usually sits a few paragraphs from the
symptom that matched. The risks are that it destroys attribution (the citation
should still point at the matched passage, not the section) or that it silently
swallows a Weaviate failure into an empty context, so both are pinned here.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from tests.conftest import load_service_module

# Deliberately not via sys.path: putting services/query-service on the path makes its
# `app` package resolvable as a bare `app`, which shadows api-gateway's `app.security`
# for every test collected afterwards.
parent_expansion = load_service_module("query-service", "graph.parent_expansion")

ParentExpander = parent_expansion.ParentExpander
build_expanded_text = parent_expansion.build_expanded_text


def _settings(**overrides):
    base = {"enable_parent_expansion": True, "parent_expansion_top_k": 5}
    base.update(overrides)
    return SimpleNamespace(**base)


def _sibling(chunk_id: str, text: str, page: int = 1, index: int = 0):
    return {
        "chunk_id": chunk_id,
        "text": text,
        "content": text,
        "page_number": page,
        "metadata": {
            "parent_chunk_id": "sectionA",
            "source_chunk_index": index,
            "page_number": page,
            "text_raw": text,
        },
    }


def _hit(chunk_id: str = "c2", parent: str | None = "sectionA", score: float = 0.9):
    return {
        "chunk_id": chunk_id,
        "text": "Neighbour stuck in EXSTART.",
        "content": "Neighbour stuck in EXSTART.",
        "score": score,
        "page_number": 1,
        "metadata": {"parent_chunk_id": parent} if parent else {},
    }


class _FakeWeaviate:
    """Minimal stand-in for the v4 client's fetch_objects path."""

    def __init__(self, siblings, raise_on_fetch=False):
        self._siblings = siblings
        self._raise = raise_on_fetch
        self.fetch_calls = 0

    def collections(self):  # pragma: no cover - replaced below
        raise NotImplementedError


def _client(siblings, raise_on_fetch=False):
    tracker = SimpleNamespace(fetch_calls=0, last_limit=None)

    def fetch_objects(filters=None, limit=None):
        tracker.fetch_calls += 1
        tracker.last_limit = limit
        if raise_on_fetch:
            raise RuntimeError("weaviate unavailable")
        objects = []
        for sibling in siblings:
            obj = MagicMock()
            obj.properties = {**sibling["metadata"], **{
                "chunk_id": sibling["chunk_id"],
                "text": sibling["text"],
                "content": sibling["text"],
                "page_number": sibling["page_number"],
            }}
            obj.uuid = sibling["chunk_id"]
            objects.append(obj)
        return SimpleNamespace(objects=objects)

    collection = SimpleNamespace(query=SimpleNamespace(fetch_objects=fetch_objects))
    client = SimpleNamespace(collections=SimpleNamespace(get=lambda name: collection))
    return client, tracker


def _state(results, tenant_id="tenant-a"):
    return {
        "tenant_id": tenant_id,
        "retrieval_results": results,
        "execution_plan": {"collections": ["DocChunk"]},
    }


@pytest.fixture
def siblings():
    return [
        _sibling("c1", "OSPF neighbours stay in EXSTART when MTUs differ.", index=0),
        _sibling("c2", "Neighbour stuck in EXSTART.", index=1),
        _sibling("c3", "Resolution: set matching MTU on both interfaces.", index=2),
    ]


class TestExpansion:
    async def test_the_matched_chunk_is_widened_to_its_whole_section(self, siblings):
        client, _ = _client(siblings)
        expander = ParentExpander(SimpleNamespace(weaviate=client), _settings())

        state = await expander.expand(_state([_hit()]))
        text = state["retrieval_results"][0]["text"]

        assert "Resolution: set matching MTU" in text
        assert "MTUs differ" in text
        assert state["parent_expanded_count"] == 1

    async def test_the_matched_passage_stays_identifiable(self, siblings):
        """
        Without a marker the LLM cites the section, and an engineer following the
        citation lands on prose instead of the line that answered them.
        """
        client, _ = _client(siblings)
        expander = ParentExpander(SimpleNamespace(weaviate=client), _settings())

        state = await expander.expand(_state([_hit()]))
        text = state["retrieval_results"][0]["text"]

        assert ">>> Neighbour stuck in EXSTART." in text
        assert text.count(">>>") == 1

    async def test_retrieval_identity_is_preserved_for_citations(self, siblings):
        client, _ = _client(siblings)
        expander = ParentExpander(SimpleNamespace(weaviate=client), _settings())

        state = await expander.expand(_state([_hit(chunk_id="c2", score=0.87)]))
        result = state["retrieval_results"][0]

        assert result["chunk_id"] == "c2"
        assert result["score"] == 0.87
        assert result["page_number"] == 1
        assert result["parent_expanded"] is True

    async def test_section_text_is_ordered_by_page_then_index(self):
        client, _ = _client(
            [
                _sibling("c3", "Third.", page=2, index=2),
                _sibling("c1", "First.", page=1, index=0),
                _sibling("c2", "Second.", page=1, index=1),
            ]
        )
        expander = ParentExpander(SimpleNamespace(weaviate=client), _settings())

        state = await expander.expand(_state([_hit(chunk_id="c2")]))
        text = state["retrieval_results"][0]["text"]

        assert text.index("First.") < text.index("Second.") < text.index("Third.")

    async def test_one_fetch_serves_results_sharing_a_section(self, siblings):
        """Several top hits routinely come from one section; refetching it is waste."""
        client, tracker = _client(siblings)
        expander = ParentExpander(SimpleNamespace(weaviate=client), _settings())

        await expander.expand(_state([_hit("c1"), _hit("c2"), _hit("c3")]))
        assert tracker.fetch_calls == 1

    async def test_only_the_configured_number_of_results_is_expanded(self, siblings):
        client, _ = _client(siblings)
        expander = ParentExpander(
            SimpleNamespace(weaviate=client), _settings(parent_expansion_top_k=1)
        )

        results = [_hit("c1"), _hit("c2")]
        state = await expander.expand(_state(results))

        assert state["retrieval_results"][0].get("parent_expanded") is True
        assert state["retrieval_results"][1].get("parent_expanded") is None


class TestDegradation:
    async def test_a_weaviate_failure_leaves_the_original_chunks_intact(self):
        """Expansion is an enhancement; losing it must not lose the answer."""
        client, _ = _client([], raise_on_fetch=True)
        expander = ParentExpander(SimpleNamespace(weaviate=client), _settings())

        original = _hit()
        state = await expander.expand(_state([original]))

        assert state["retrieval_results"][0]["text"] == "Neighbour stuck in EXSTART."
        assert "parent_expanded" not in state["retrieval_results"][0]

    async def test_chunks_without_a_parent_id_are_left_alone(self, siblings):
        """Documents indexed before the schema change have no parent id."""
        client, tracker = _client(siblings)
        expander = ParentExpander(SimpleNamespace(weaviate=client), _settings())

        state = await expander.expand(_state([_hit(parent=None)]))

        assert tracker.fetch_calls == 0
        assert state["retrieval_results"][0]["text"] == "Neighbour stuck in EXSTART."

    async def test_a_lone_chunk_in_its_section_is_not_rewritten(self):
        client, _ = _client([_sibling("c2", "Neighbour stuck in EXSTART.")])
        expander = ParentExpander(SimpleNamespace(weaviate=client), _settings())

        state = await expander.expand(_state([_hit()]))
        assert state["retrieval_results"][0].get("parent_expanded") is None

    async def test_disabling_the_feature_skips_the_fetch(self, siblings):
        client, tracker = _client(siblings)
        expander = ParentExpander(
            SimpleNamespace(weaviate=client), _settings(enable_parent_expansion=False)
        )

        await expander.expand(_state([_hit()]))
        assert tracker.fetch_calls == 0

    async def test_a_missing_weaviate_client_is_survivable(self, siblings):
        expander = ParentExpander(SimpleNamespace(weaviate=None), _settings())
        state = await expander.expand(_state([_hit()]))
        assert state["retrieval_results"][0]["text"] == "Neighbour stuck in EXSTART."

    async def test_no_results_is_a_no_op(self):
        client, tracker = _client([])
        expander = ParentExpander(SimpleNamespace(weaviate=client), _settings())
        state = await expander.expand(_state([]))
        assert state["retrieval_results"] == []
        assert tracker.fetch_calls == 0


class TestTextStitching:
    def test_the_matched_chunk_leads_when_the_fetch_missed_it(self):
        """
        If the sibling query does not return the matched chunk, its text must still
        be present: it is the only part known to be relevant.
        """
        child = _hit(chunk_id="missing")
        text = build_expanded_text(child, [_sibling("c1", "Some other text.")])
        assert text.startswith(">>> Neighbour stuck in EXSTART.")
        assert "Some other text." in text

    def test_duplicate_sibling_text_appears_once(self):
        child = _hit(chunk_id="c1")
        text = build_expanded_text(
            child, [_sibling("c1", "Same body."), _sibling("c2", "Same body.")]
        )
        assert text.count("Same body.") == 1

    def test_a_huge_section_is_capped(self):
        child = _hit(chunk_id="c0")
        many = [_sibling(f"c{i}", f"Paragraph {i}.", index=i) for i in range(40)]
        text = build_expanded_text(child, many)
        assert text.count("Paragraph") <= parent_expansion.MAX_SIBLINGS_PER_PARENT

    def test_the_clean_body_is_preferred_over_the_contextual_prefix(self):
        """
        Repeating "Document: X / Section: Y" once per sibling would fill the context
        with the same header instead of content.
        """
        sibling = _sibling("c1", "Body text.")
        sibling["text"] = "Document: Guide\nSection: OSPF\nBody text."
        sibling["metadata"]["text_raw"] = "Body text."
        text = build_expanded_text(_hit(chunk_id="c1"), [sibling])
        assert "Document: Guide" not in text
        assert "Body text." in text
