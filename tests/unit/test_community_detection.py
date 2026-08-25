"""Unit tests for hierarchical GraphRAG community detection (mocked ArangoDB)."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import pytest
from community_detection import (
    ALGORITHM_PREGEL,
    ALGORITHM_PYTHON_LPA,
    BELONGS_TO_COLLECTION,
    COMMUNITIES_COLLECTION,
    CommunityDetector,
    build_community_events,
    group_by_label,
    label_propagation,
)

TENANT = "cisco_com"

ENTITIES: dict[str, dict[str, str]] = {
    "cisco_com_protocol_bgp": {"name": "BGP", "entity_type": "Protocol"},
    "cisco_com_protocol_ospf": {"name": "OSPF", "entity_type": "Protocol"},
    "cisco_com_concept_routing": {"name": "Routing", "entity_type": "Concept"},
    "cisco_com_device_isr": {"name": "ISR", "entity_type": "Device"},
    "cisco_com_device_asr": {"name": "ASR", "entity_type": "Device"},
    "cisco_com_concept_hardware": {"name": "Hardware", "entity_type": "Concept"},
}

EDGES: list[tuple[str, str, float]] = [
    ("cisco_com_protocol_bgp", "cisco_com_protocol_ospf", 0.9),
    ("cisco_com_protocol_ospf", "cisco_com_concept_routing", 0.9),
    ("cisco_com_concept_routing", "cisco_com_protocol_bgp", 0.9),
    ("cisco_com_device_isr", "cisco_com_device_asr", 0.9),
    ("cisco_com_device_asr", "cisco_com_concept_hardware", 0.9),
    ("cisco_com_concept_hardware", "cisco_com_device_isr", 0.9),
]


class FakeCollection:
    def __init__(self) -> None:
        self.documents: list[dict[str, Any]] = []

    def insert(self, document: dict[str, Any], overwrite: bool = False) -> dict[str, Any]:
        self.documents.append(document)
        return {"_key": document.get("_key")}

    def add_hash_index(self, fields: list[str], unique: bool = False) -> None:
        return None


class FakeAQL:
    def __init__(self, owner: FakeArangoDB) -> None:
        self.owner = owner
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def execute(self, query: str, bind_vars: dict[str, Any] | None = None) -> list[Any]:
        bind_vars = bind_vars or {}
        self.calls.append((query, bind_vars))
        return self.owner.answer(query, bind_vars)


class FakeArangoDB:
    """Minimal ArangoDB stand-in that routes AQL by shape, never by data."""

    def __init__(self, *, pregel: Any = None, pregel_labels: dict[str, str] | None = None) -> None:
        self.aql = FakeAQL(self)
        self.collections: dict[str, FakeCollection] = {}
        self.created: list[tuple[str, bool]] = []
        self.pregel_labels = pregel_labels or {}
        if pregel is not None:
            self.pregel = pregel

    # collection plumbing -------------------------------------------------
    def has_collection(self, name: str) -> bool:
        return name in self.collections

    def create_collection(self, name: str, edge: bool = False) -> FakeCollection:
        self.created.append((name, edge))
        self.collections[name] = FakeCollection()
        return self.collections[name]

    def collection(self, name: str) -> FakeCollection:
        return self.collections.setdefault(name, FakeCollection())

    def has_graph(self, name: str) -> bool:
        return False

    # query routing -------------------------------------------------------
    def answer(self, query: str, bind_vars: dict[str, Any]) -> list[Any]:
        tenant_id = bind_vars.get("tenant_id")
        if "COLLECT tenant" in query:
            return [TENANT]
        if "e[@result_field]" in query:
            return [
                {"key": key, "label": label}
                for key, label in self.pregel_labels.items()
                if tenant_id == TENANT
            ]
        if "RETURN e._key" in query:
            return list(ENTITIES) if tenant_id == TENANT else []
        if "entity_type: e.entity_type" in query:
            keys = set(bind_vars.get("keys", []))
            return [
                {"key": key, "name": value["name"], "entity_type": value["entity_type"]}
                for key, value in ENTITIES.items()
                if key in keys and tenant_id == TENANT
            ]
        if "CONCAT(" in query:
            return ["BGP peers_with OSPF"]
        if "from: source._key" in query:
            if tenant_id != TENANT:
                return []
            return [{"from": src, "to": dst, "weight": weight} for src, dst, weight in EDGES]
        raise AssertionError(f"Unexpected AQL query: {query}")


def _detector(db: FakeArangoDB, **kwargs: Any) -> CommunityDetector:
    options: dict[str, Any] = {"prefer_pregel": False, "min_community_size": 1}
    options.update(kwargs)
    return CommunityDetector(db, **options)


# ----------------------------------------------------------------------
# Pure algorithm
# ----------------------------------------------------------------------
def test_label_propagation_separates_disjoint_clusters() -> None:
    labels = label_propagation(list(ENTITIES), EDGES)

    communities = group_by_label(labels)
    assert len(communities) == 2
    assert sorted(len(members) for members in communities.values()) == [3, 3]


def test_label_propagation_is_deterministic() -> None:
    first = label_propagation(list(ENTITIES), EDGES)
    second = label_propagation(list(reversed(list(ENTITIES))), list(reversed(EDGES)))

    assert first == second


def test_label_propagation_keeps_isolated_nodes_separate() -> None:
    labels = label_propagation(["a", "b", "lonely"], [("a", "b", 1.0)])

    communities = group_by_label(labels)
    assert len(communities) == 2


def test_group_by_label_orders_communities_by_size() -> None:
    communities = group_by_label({"a": "x", "b": "x", "c": "y"})

    assert communities["c0"] == ["a", "b"]
    assert communities["c1"] == ["c"]


# ----------------------------------------------------------------------
# Tenant-scoped graph loading
# ----------------------------------------------------------------------
def test_load_edges_filters_by_tenant_using_bind_vars() -> None:
    db = FakeArangoDB()
    detector = _detector(db)

    edges = detector.load_edges(TENANT)

    query, bind_vars = db.aql.calls[-1]
    assert bind_vars == {"tenant_id": TENANT}
    assert "@tenant_id" in query
    assert len(edges) == len(EDGES)


def test_load_edges_returns_nothing_for_other_tenants() -> None:
    detector = _detector(FakeArangoDB())

    assert detector.load_edges("other_tenant") == []


# ----------------------------------------------------------------------
# Algorithm selection
# ----------------------------------------------------------------------
def test_detection_falls_back_to_python_label_propagation() -> None:
    detector = _detector(FakeArangoDB(), prefer_pregel=True)

    algorithm, communities = detector.detect_entity_communities(TENANT)

    assert algorithm == ALGORITHM_PYTHON_LPA
    assert len(communities) == 2


def test_detection_uses_pregel_when_available() -> None:
    pregel = MagicMock()
    pregel.create_job = MagicMock(return_value="job-1")
    pregel.job = MagicMock(return_value={"state": "done"})
    labels = {key: ("group-a" if "protocol" in key else "group-b") for key in ENTITIES}
    db = FakeArangoDB(pregel=pregel, pregel_labels=labels)
    detector = _detector(db, prefer_pregel=True, pregel_algorithm="slpa")

    algorithm, communities = detector.detect_entity_communities(TENANT)

    assert algorithm == ALGORITHM_PREGEL
    assert pregel.create_job.call_args.kwargs["algorithm"] == "slpa"
    assert len(communities) == 2


def test_pregel_failure_falls_back_to_python() -> None:
    pregel = MagicMock()
    pregel.create_job = MagicMock(side_effect=RuntimeError("pregel disabled"))
    detector = _detector(FakeArangoDB(pregel=pregel), prefer_pregel=True)

    algorithm, communities = detector.detect_entity_communities(TENANT)

    assert algorithm == ALGORITHM_PYTHON_LPA
    assert communities


def test_unknown_pregel_algorithm_falls_back_to_label_propagation() -> None:
    detector = _detector(FakeArangoDB(), pregel_algorithm="leiden")

    assert detector.pregel_algorithm == "labelpropagation"


# ----------------------------------------------------------------------
# Hierarchy
# ----------------------------------------------------------------------
def test_meta_communities_merge_connected_level_one_communities() -> None:
    detector = _detector(FakeArangoDB())
    communities = {"c0": ["a", "b"], "c1": ["c", "d"], "c2": ["e", "f"]}
    edges = [("a", "b", 1.0), ("b", "c", 1.0), ("c", "d", 1.0), ("e", "f", 1.0)]

    meta = detector.detect_meta_communities(communities, edges)

    merged = [members for members in meta.values() if len(members) > 1]
    assert merged == [["c0", "c1"]]


async def test_run_persists_two_levels_with_tenant_scoped_documents() -> None:
    db = FakeArangoDB()
    detector = _detector(db, max_levels=2)

    result = await detector.run(TENANT)

    communities = db.collection(COMMUNITIES_COLLECTION).documents
    memberships = db.collection(BELONGS_TO_COLLECTION).documents

    assert result["tenant_id"] == TENANT
    assert result["algorithm"] == ALGORITHM_PYTHON_LPA
    assert {level["level"] for level in result["levels"]} == {1, 2}
    assert all(document["tenant_id"] == TENANT for document in communities)
    assert all(document["tenant_id"] == TENANT for document in memberships)
    assert {document["level"] for document in communities} == {1, 2}
    assert any(edge["_from"].startswith("entities/") for edge in memberships)
    assert any(edge["_from"].startswith(f"{COMMUNITIES_COLLECTION}/") for edge in memberships)


async def test_run_summaries_fall_back_to_heuristic_without_llm() -> None:
    db = FakeArangoDB()
    detector = _detector(db, max_levels=1)

    result = await detector.run(TENANT)

    assert result["communities"]
    for community in result["communities"]:
        assert community["summary_model"] == "heuristic"
        assert str(community["size"]) in community["summary"]


def test_community_schema_creates_collections_and_edge_collection() -> None:
    db = FakeArangoDB()

    _detector(db).ensure_community_schema()

    assert (COMMUNITIES_COLLECTION, False) in db.created
    assert (BELONGS_TO_COLLECTION, True) in db.created


# ----------------------------------------------------------------------
# Event bus mapping
# ----------------------------------------------------------------------
async def test_build_community_events_emits_tenant_scoped_bus_messages() -> None:
    detector = _detector(FakeArangoDB(), max_levels=1)
    result = await detector.run(TENANT)

    events = build_community_events(result, source_service="community-detector")

    assert events
    for event in events:
        assert event["event_type"] == "community.updated"
        assert event["tenant_id"] == TENANT
        assert event["payload"]["level"] == 1
        assert event["source_service"] == "community-detector"


@pytest.mark.parametrize("tenant", ["", "unknown_tenant"])
async def test_run_is_a_noop_for_tenants_without_entities(tenant: str) -> None:
    detector = _detector(FakeArangoDB())

    result = await detector.run(tenant)

    assert result["communities_created"] == 0
