"""
Tests for weaviate-manager's object preparation.

Two behaviours are pinned here because both were silently losing data:
structural fields were explicitly dropped before insert, so page and section
attribution never reached the vector store; and `content` (the BM25 field) was an
alias of the contextualized `text`, so every chunk of a document repeated the same
title and section tokens.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from tests.conftest import load_service_module

weaviate_client = load_service_module("weaviate-manager", "services.weaviate_client")


@pytest.fixture
def client():
    settings = SimpleNamespace(vector_dimensions=1536)
    return weaviate_client.WeaviateManager(settings)


def _chunk(**overrides):
    base = {
        "chunk_id": "abc123",
        "text": "Document: Router Guide\nSection: OSPF > Neighbours\nNeighbour stuck in EXSTART.",
        "text_raw": "Neighbour stuck in EXSTART.",
        "page_number": 42,
        "page_range": [42, 43],
        "section_title": "Neighbours",
        "heading_path": "OSPF > Neighbours",
        "heading_level": 2,
        "parent_chunk_id": "parent99",
        "tenant_id": "tenant-a",
        "metadata": {},
    }
    base.update(overrides)
    return base


class TestStructuralFields:
    def test_section_title_and_heading_level_survive(self, client):
        prepared = client._prepare_object(_chunk())
        assert prepared["section_title"] == "Neighbours"
        assert prepared["heading_level"] == 2

    def test_heading_path_and_parent_id_survive(self, client):
        prepared = client._prepare_object(_chunk())
        assert prepared["heading_path"] == "OSPF > Neighbours"
        assert prepared["parent_chunk_id"] == "parent99"

    def test_page_attribution_survives(self, client):
        prepared = client._prepare_object(_chunk())
        assert prepared["page_number"] == 42
        assert prepared["page_range"] == [42, 43]

    def test_structural_fields_are_read_from_nested_metadata_as_a_fallback(self, client):
        """
        arangodb-updater consumes these from `metadata`, so the pipeline writes both
        copies. Either may be the one that arrives.
        """
        chunk = _chunk(
            section_title=None,
            heading_level=None,
            parent_chunk_id=None,
            metadata={
                "section_title": "Neighbours",
                "heading_level": 2,
                "parent_chunk_id": "parent99",
            },
        )
        prepared = client._prepare_object(chunk)
        assert prepared["section_title"] == "Neighbours"
        assert prepared["heading_level"] == 2
        assert prepared["parent_chunk_id"] == "parent99"

    def test_a_top_level_value_is_not_overwritten_by_metadata(self, client):
        chunk = _chunk(section_title="Correct", metadata={"section_title": "Stale"})
        assert client._prepare_object(chunk)["section_title"] == "Correct"


class TestBm25Field:
    def test_bm25_content_uses_the_clean_text_not_the_contextual_prefix(self, client):
        prepared = client._prepare_object(_chunk())
        assert prepared["content"] == "Neighbour stuck in EXSTART."
        assert "Document: Router Guide" not in prepared["content"]

    def test_the_embedded_text_keeps_its_context(self, client):
        prepared = client._prepare_object(_chunk())
        assert prepared["text"].startswith("Document: Router Guide")

    def test_a_chunk_without_raw_text_still_gets_a_bm25_field(self, client):
        """Older producers do not emit text_raw; they must not end up unsearchable."""
        prepared = client._prepare_object(_chunk(text_raw=None, text="Plain body."))
        assert prepared["content"] == "Plain body."

    def test_content_only_input_backfills_text(self, client):
        chunk = _chunk(text=None, text_raw=None, content="Only content.")
        prepared = client._prepare_object(chunk)
        assert prepared["text"] == "Only content."


class TestTypeCoercion:
    def test_a_non_numeric_heading_level_is_dropped_rather_than_failing_the_batch(self, client):
        prepared = client._prepare_object(_chunk(heading_level="two"))
        assert "heading_level" not in prepared
        assert prepared["chunk_id"] == "abc123"

    def test_a_scalar_page_range_is_normalised_to_a_list(self, client):
        prepared = client._prepare_object(_chunk(page_range=7))
        assert prepared["page_range"] == [7]

    def test_an_unparseable_page_range_is_dropped(self, client):
        prepared = client._prepare_object(_chunk(page_range=["one", "two"]))
        assert "page_range" not in prepared

    def test_string_numbers_are_coerced(self, client):
        prepared = client._prepare_object(_chunk(page_number="42", heading_level="2"))
        assert prepared["page_number"] == 42
        assert prepared["heading_level"] == 2


class TestAllowlist:
    def test_every_new_field_is_in_the_allowlist(self, client):
        for field in (
            "section_title",
            "heading_path",
            "heading_level",
            "parent_chunk_id",
            "page_range",
        ):
            assert field in client.allowed_properties, field

    def test_helper_fields_do_not_leak_into_weaviate(self, client):
        prepared = client._prepare_object(_chunk())
        assert "text_raw" not in prepared
        assert "metadata" not in prepared
