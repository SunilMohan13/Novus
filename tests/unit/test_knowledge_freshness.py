"""Unit tests for the Knowledge Freshness Engine (mocked ArangoDB)."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

import pytest
from freshness import (
    DOCUMENT_METADATA_COLLECTION,
    ENTITIES_COLLECTION,
    RELATIONS_COLLECTION,
    FreshnessEngine,
    compute_freshness_score,
    next_scan_time,
)

TENANT = "cisco_com"
NOW = datetime.fromisoformat("2026-08-04T12:00:00+00:00")
DAY = 86400


class FakeAQL:
    def __init__(self, results: dict[str, list[Any]]) -> None:
        self.results = results
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def execute(self, query: str, bind_vars: dict[str, Any] | None = None) -> list[Any]:
        bind_vars = bind_vars or {}
        self.calls.append((query, bind_vars))
        for marker, rows in self.results.items():
            if marker in query:
                return list(rows)
        return []


class FakeArangoDB:
    def __init__(self, results: dict[str, list[Any]] | None = None) -> None:
        self.aql = FakeAQL(results or {})


def _engine(db: FakeArangoDB, **kwargs: Any) -> FreshnessEngine:
    options: dict[str, Any] = {
        "ttl_seconds": 30 * DAY,
        "half_life_seconds": 14 * DAY,
        "min_score": 0.25,
    }
    options.update(kwargs)
    return FreshnessEngine(db, **options)


def _record(key: str, *, verified_days_ago: float | None = None, **extra: Any) -> dict[str, Any]:
    record: dict[str, Any] = {"key": key, "document_id": "doc-1"}
    if verified_days_ago is not None:
        record["last_verified_at"] = (NOW - timedelta(days=verified_days_ago)).isoformat()
    record.update(extra)
    return record


# ----------------------------------------------------------------------
# Scoring
# ----------------------------------------------------------------------
def test_fresh_knowledge_scores_one() -> None:
    assert compute_freshness_score(0, half_life_seconds=14 * DAY) == 1.0


def test_score_halves_every_half_life() -> None:
    assert compute_freshness_score(14 * DAY, half_life_seconds=14 * DAY) == pytest.approx(0.5)
    assert compute_freshness_score(28 * DAY, half_life_seconds=14 * DAY) == pytest.approx(0.25)


def test_lifecycle_status_penalties_apply() -> None:
    base = compute_freshness_score(DAY, half_life_seconds=14 * DAY)
    deprecated = compute_freshness_score(
        DAY, half_life_seconds=14 * DAY, approval_status="deprecated"
    )
    draft = compute_freshness_score(DAY, half_life_seconds=14 * DAY, approval_status="draft")
    superseded = compute_freshness_score(DAY, half_life_seconds=14 * DAY, superseded=True)

    assert deprecated == pytest.approx(base * 0.25, rel=1e-3)
    assert draft == pytest.approx(base * 0.75, rel=1e-3)
    assert superseded == pytest.approx(base * 0.25, rel=1e-3)


def test_score_is_clamped_and_rejects_invalid_half_life() -> None:
    assert compute_freshness_score(-5, half_life_seconds=DAY) == 1.0
    assert 0.0 <= compute_freshness_score(3650 * DAY, half_life_seconds=DAY) <= 1.0
    with pytest.raises(ValueError):
        compute_freshness_score(1, half_life_seconds=0)


# ----------------------------------------------------------------------
# Record evaluation
# ----------------------------------------------------------------------
def test_recent_knowledge_is_not_stale() -> None:
    engine = _engine(FakeArangoDB())

    evaluation = engine.evaluate_record(_record("e1", verified_days_ago=1), now=NOW)

    assert evaluation["stale"] is False
    assert evaluation["reason"] == "fresh"
    assert evaluation["age_seconds"] == pytest.approx(DAY)


def test_knowledge_past_ttl_is_stale() -> None:
    engine = _engine(FakeArangoDB())

    evaluation = engine.evaluate_record(_record("e1", verified_days_ago=45), now=NOW)

    assert evaluation["stale"] is True
    assert evaluation["reason"] == "ttl_exceeded"


def test_never_verified_knowledge_is_stale() -> None:
    engine = _engine(FakeArangoDB())

    evaluation = engine.evaluate_record({"key": "e1"}, now=NOW)

    assert evaluation["stale"] is True
    assert evaluation["reason"] == "never_verified"


def test_fallback_timestamp_is_used_when_never_verified() -> None:
    engine = _engine(FakeArangoDB())
    record = {"key": "e1", "fallback_timestamp": (NOW - timedelta(days=2)).isoformat()}

    evaluation = engine.evaluate_record(record, now=NOW)

    assert evaluation["stale"] is False
    assert evaluation["age_seconds"] == pytest.approx(2 * DAY)


def test_deprecated_knowledge_is_stale_before_ttl() -> None:
    engine = _engine(FakeArangoDB())

    evaluation = engine.evaluate_record(
        _record("e1", verified_days_ago=10, approval_status="deprecated"), now=NOW
    )

    assert evaluation["stale"] is True
    assert evaluation["reason"] == "below_min_score"


def test_unparsable_timestamp_is_treated_as_never_verified() -> None:
    engine = _engine(FakeArangoDB())

    evaluation = engine.evaluate_record({"key": "e1", "last_verified_at": "not-a-date"}, now=NOW)

    assert evaluation["reason"] == "never_verified"


# ----------------------------------------------------------------------
# Database access
# ----------------------------------------------------------------------
def test_scan_uses_tenant_bind_variable() -> None:
    db = FakeArangoDB({"FOR d IN entities": [_record("e1", verified_days_ago=1)]})
    engine = _engine(db)

    records = engine.scan_collection(TENANT, ENTITIES_COLLECTION)

    query, bind_vars = db.aql.calls[-1]
    assert bind_vars["tenant_id"] == TENANT
    assert "@tenant_id" in query
    assert len(records) == 1


def test_scan_rejects_unknown_collection() -> None:
    engine = _engine(FakeArangoDB())

    with pytest.raises(ValueError):
        engine.scan_collection(TENANT, "chunks")


def test_persist_scores_sends_tenant_and_update_bind_vars() -> None:
    db = FakeArangoDB({"IN entities": ["e1"]})
    engine = _engine(db)
    evaluations = [engine.evaluate_record(_record("e1", verified_days_ago=40), now=NOW)]

    updated = engine.persist_scores(TENANT, ENTITIES_COLLECTION, evaluations)

    _query, bind_vars = db.aql.calls[-1]
    assert updated == 1
    assert bind_vars["tenant_id"] == TENANT
    assert bind_vars["updates"][0]["key"] == "e1"
    assert bind_vars["updates"][0]["stale"] is True


def test_persist_scores_skips_empty_batches() -> None:
    db = FakeArangoDB()
    engine = _engine(db)

    assert engine.persist_scores(TENANT, ENTITIES_COLLECTION, []) == 0
    assert db.aql.calls == []


def test_mark_verified_stamps_every_collection_for_the_tenant() -> None:
    db = FakeArangoDB({"UPDATE d WITH": ["k1"]})
    engine = _engine(db)

    counts = engine.mark_verified(TENANT, "doc-1", source_version="2.1")

    assert set(counts) == {
        ENTITIES_COLLECTION,
        RELATIONS_COLLECTION,
        DOCUMENT_METADATA_COLLECTION,
    }
    for _query, bind_vars in db.aql.calls:
        assert bind_vars["tenant_id"] == TENANT
        assert bind_vars["document_id"] == "doc-1"
        assert bind_vars["source_version"] == "2.1"


# ----------------------------------------------------------------------
# Scan orchestration and event emission
# ----------------------------------------------------------------------
def test_scan_tenant_emits_stale_events_with_tenant_id() -> None:
    db = FakeArangoDB(
        {
            "FOR d IN entities": [_record("e-old", verified_days_ago=90)],
            "FOR d IN relations": [_record("r-old", verified_days_ago=90)],
            "FOR d IN document_metadata": [_record("d-fresh", verified_days_ago=1)],
        }
    )
    engine = _engine(db)

    stats, events = engine.scan_tenant(TENANT, now=NOW)

    assert stats["scanned"] == 3
    assert stats["stale"] == 2
    assert {event.payload.target_type.value for event in events} == {"entity", "relation"}
    for event in events:
        assert event.tenant_id == TENANT
        assert event.event_type.value == "knowledge.stale"
        assert event.payload.ttl_seconds == 30 * DAY
        assert event.to_kafka()["payload"]["document_id"] == "doc-1"


def test_scan_tenant_caps_emitted_events() -> None:
    records = [_record(f"e{index}", verified_days_ago=90) for index in range(5)]
    db = FakeArangoDB({"FOR d IN entities": records})
    engine = _engine(db, max_events_per_scan=2)

    stats, events = engine.scan_tenant(TENANT, now=NOW)

    assert stats["stale"] == 5
    assert len(events) == 2


def test_list_tenants_tolerates_query_failure() -> None:
    class ExplodingAQL(FakeAQL):
        def execute(self, query: str, bind_vars: dict[str, Any] | None = None) -> list[Any]:
            raise RuntimeError("arango down")

    db = FakeArangoDB()
    db.aql = ExplodingAQL({})

    assert _engine(db).list_tenants() == []


def test_next_scan_time_adds_the_interval() -> None:
    assert next_scan_time(1800, now=NOW) == NOW + timedelta(seconds=1800)
