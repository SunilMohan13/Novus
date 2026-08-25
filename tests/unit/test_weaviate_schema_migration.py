"""
Tests for reconciling the DocChunk schema on an existing collection.

Adding a property to `_default_class_properties` used to reach only newly created
collections. On an existing one the field either vanished or was invented by
Weaviate's auto-schema with a guessed type, and neither shows up as an error — just
as missing section attribution and no small-to-big expansion.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from tests.conftest import load_service_module

weaviate_client = load_service_module("weaviate-manager", "services.weaviate_client")


def _settings(**overrides):
    base = {
        "default_class_name": "DocChunk",
        "vector_dimensions": 1536,
        "hnsw_ef_construction": 128,
        "hnsw_max_connections": 32,
        "enable_native_multi_tenancy": False,
        "weaviate_url": "http://weaviate:8080",
        "weaviate_api_key": None,
        "batch_size": 100,
    }
    base.update(overrides)
    return SimpleNamespace(**base)


@pytest.fixture
def manager():
    instance = object.__new__(weaviate_client.WeaviateManager)
    instance.settings = _settings()
    instance.http = SimpleNamespace(post=AsyncMock())
    instance.http.post.return_value = SimpleNamespace(raise_for_status=lambda: None)
    return instance


def _schema(*property_names: str):
    return {
        "class": "DocChunk",
        "properties": [{"name": name, "dataType": ["text"]} for name in property_names],
    }


class TestPropertyReconciliation:
    async def test_the_new_structural_columns_are_added_to_an_old_collection(self, manager):
        added = await manager._add_missing_properties(_schema("chunk_id", "text", "content"))

        for expected in ("parent_chunk_id", "heading_path", "page_range", "section_title"):
            assert expected in added

    async def test_page_range_is_added_as_an_int_array(self, manager):
        """
        Auto-schema would infer number[] from a list of ints, and the two types are
        not interchangeable for filtering.
        """
        await manager._add_missing_properties(_schema("chunk_id"))

        bodies = [call.kwargs["json"] for call in manager.http.post.call_args_list]
        page_range = next(b for b in bodies if b["name"] == "page_range")
        assert page_range["dataType"] == ["int[]"]

    async def test_properties_go_to_the_collection_specific_endpoint(self, manager):
        await manager._add_missing_properties(_schema("chunk_id"))

        urls = {call.args[0] for call in manager.http.post.call_args_list}
        assert urls == {"/v1/schema/DocChunk/properties"}

    async def test_an_up_to_date_collection_is_left_untouched(self, manager):
        current = _schema(*[p["name"] for p in manager._default_class_properties()])

        added = await manager._add_missing_properties(current)

        assert added == []
        manager.http.post.assert_not_called()

    async def test_one_rejected_property_does_not_block_the_others(self, manager):
        """Startup must not hinge on a single column Weaviate refuses."""
        calls = {"n": 0}

        async def post(url, json):
            calls["n"] += 1
            if json["name"] == "parent_chunk_id":
                raise RuntimeError("422 unprocessable")
            return SimpleNamespace(raise_for_status=lambda: None)

        manager.http.post = AsyncMock(side_effect=post)
        added = await manager._add_missing_properties(_schema("chunk_id"))

        assert "parent_chunk_id" not in added
        assert "heading_path" in added

    async def test_bm25_settings_survive_reconciliation(self, manager):
        """
        A text column added without word tokenization is invisible to BM25, so a
        keyword query for an error code would silently miss it.
        """
        await manager._add_missing_properties(_schema("chunk_id"))

        bodies = [call.kwargs["json"] for call in manager.http.post.call_args_list]
        content = next(b for b in bodies if b["name"] == "content")
        assert content["indexSearchable"] is True
        assert content["tokenization"] == "word"


class TestSharedDefinition:
    def test_create_and_reconcile_read_the_same_property_list(self, manager):
        """
        The two paths diverging is the original bug: a column added to the create
        body never reached an existing collection.
        """
        names = [p["name"] for p in manager._default_class_properties()]
        assert len(names) == len(set(names))
        for required in (
            "section_title",
            "heading_path",
            "heading_level",
            "parent_chunk_id",
            "page_range",
            "page_number",
        ):
            assert required in names

    def test_every_declared_column_is_writable(self, manager):
        """
        A column with no matching entry in allowed_properties is filtered out before
        insert, so it would be declared and permanently empty.
        """
        allowed = {p["name"] for p in weaviate_client.DEFAULT_CLASS_PROPERTIES} | set(
            weaviate_client.CONTENT_TYPE_ONLY_PROPERTIES
        )
        declared = {p["name"] for p in manager._default_class_properties()}

        assert declared <= allowed, f"declared but never written: {sorted(declared - allowed)}"

    def test_mutating_a_returned_definition_does_not_corrupt_the_constant(self, manager):
        """The definitions become request bodies; a shared dict would leak edits."""
        first = manager._default_class_properties()
        first[0]["dataType"] = ["blob"]

        assert manager._default_class_properties()[0]["dataType"] != ["blob"]
