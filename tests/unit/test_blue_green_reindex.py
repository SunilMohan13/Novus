"""
Tests for the reindex planner's schema-migration mode.

A partially migrated collection is the dangerous state: search still works, so the
only signal is that answers cite the wrong granularity. The planner's job is to turn
that into an explicit non-zero exit.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "blue_green_reindex.py"
_spec = importlib.util.spec_from_file_location("blue_green_reindex", SCRIPT)
reindex = importlib.util.module_from_spec(_spec)
assert _spec.loader is not None
_spec.loader.exec_module(reindex)


def _schema_report(missing: list[str] | None = None):
    missing = missing or []
    present = [p for p in reindex.REQUIRED_PROPERTIES if p not in missing]
    return {
        "class": "DocChunk",
        "present_properties": sorted(present),
        "missing_properties": sorted(missing),
    }


def _coverage(ratio: float, sampled: int = 100):
    return {
        "sampled": sampled,
        "coverage": {
            prop: {"populated": int(sampled * ratio), "ratio": ratio}
            for prop in reindex.COVERAGE_PROPERTIES
        },
    }


class TestSchemaMigrationPlan:
    def test_a_fully_migrated_collection_needs_no_work(self):
        plan = reindex.plan_schema_migration(_schema_report(), _coverage(1.0))

        assert plan["migration_complete"] is True
        assert plan["steps"] == [
            "No action required: schema and object coverage are both current"
        ]

    def test_missing_columns_are_reported_as_a_restart(self):
        plan = reindex.plan_schema_migration(
            _schema_report(missing=["parent_chunk_id"]), _coverage(1.0)
        )

        assert plan["migration_complete"] is False
        assert any("parent_chunk_id" in step for step in plan["steps"])

    def test_empty_columns_require_re_ingesting_not_a_backfill(self):
        """
        The values were dropped before insert, so there is nothing in Weaviate to
        backfill from; suggesting an in-place update would be a wasted maintenance
        window.
        """
        plan = reindex.plan_schema_migration(_schema_report(), _coverage(0.1))

        assert plan["migration_complete"] is False
        assert plan["under_populated_properties"]
        assert any("Re-upload the source PDFs" in step for step in plan["steps"])
        assert not any("backfill in place" in step for step in plan["steps"])

    def test_a_present_but_empty_column_is_not_reported_as_migrated(self):
        """Schema inspection alone would call this done."""
        plan = reindex.plan_schema_migration(_schema_report(), _coverage(0.0))
        assert plan["migration_complete"] is False

    def test_an_unsampled_collection_is_not_assumed_current(self):
        plan = reindex.plan_schema_migration(_schema_report(), {"sampled": 0})
        assert plan["migration_complete"] is False

    def test_near_complete_coverage_is_accepted(self):
        """A handful of chunks legitimately have no section heading."""
        plan = reindex.plan_schema_migration(_schema_report(), _coverage(0.97))
        assert plan["migration_complete"] is True


class TestExitCode:
    def test_an_incomplete_migration_exits_non_zero_for_use_as_a_gate(self, monkeypatch):
        monkeypatch.setattr(
            reindex, "inspect_schema", lambda *a, **k: _schema_report(missing=["page_range"])
        )
        monkeypatch.setattr(reindex, "sample_property_coverage", lambda *a, **k: _coverage(0.2))

        assert reindex._run_schema_migration("http://weaviate:8080", "DocChunk") == 2

    def test_a_complete_migration_exits_zero(self, monkeypatch):
        monkeypatch.setattr(reindex, "inspect_schema", lambda *a, **k: _schema_report())
        monkeypatch.setattr(reindex, "sample_property_coverage", lambda *a, **k: _coverage(1.0))

        assert reindex._run_schema_migration("http://weaviate:8080", "DocChunk") == 0

    def test_an_unreachable_cluster_is_an_error_not_a_pass(self, monkeypatch):
        def boom(*args, **kwargs):
            raise OSError("connection refused")

        monkeypatch.setattr(reindex, "inspect_schema", boom)
        assert reindex._run_schema_migration("http://weaviate:8080", "DocChunk") == 1


class TestAuth:
    def test_the_api_key_is_sent_when_configured(self, monkeypatch):
        """
        Against a secured cluster, omitting it surfaces as "schema unreachable",
        which reads as a network problem rather than a missing credential.
        """
        monkeypatch.setenv("WEAVIATE_API_KEY", "test-key-value")
        assert reindex._auth_headers() == {"Authorization": "Bearer test-key-value"}

    def test_no_header_is_sent_on_an_open_cluster(self, monkeypatch):
        monkeypatch.delenv("WEAVIATE_API_KEY", raising=False)
        assert reindex._auth_headers() == {}


class TestDimensionPlan:
    def test_the_tokenizer_is_called_out_alongside_the_embedding_model(self):
        """
        Changing the embedding model without the tokenizer silently sizes chunks
        against a different vocabulary than the one that truncates them.
        """
        plan = reindex.plan_reindex(3072)
        assert any("DOCLING_TOKENIZER_MODEL" in step for step in plan["steps"])

    def test_validation_points_at_the_retrieval_harnesses(self):
        plan = reindex.plan_reindex(3072)
        assert any("retrieval_eval.py" in step for step in plan["steps"])
