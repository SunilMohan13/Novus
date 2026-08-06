"""
Hierarchical GraphRAG community detection over the ArangoDB entity graph.

Runs community detection per tenant, builds at least two hierarchy levels
(communities of entities, then communities of communities), generates an LLM
summary per community and persists everything into the ``communities`` and
``belongs_to`` collections.

Algorithm selection is decided at runtime:
  1. ArangoDB native Pregel (``labelpropagation`` / ``slpa``) when the installed
     python-arango client and server expose the Pregel API.
  2. Pure-Python label propagation over the edge list otherwise, so no new
     hard dependency is introduced.
"""

from __future__ import annotations

import logging
import re
import time
from collections import defaultdict
from contextlib import suppress
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Sequence, Tuple

logger = logging.getLogger(__name__)

ENTITIES_COLLECTION = "entities"
RELATIONS_COLLECTION = "relations"
COMMUNITIES_COLLECTION = "communities"
BELONGS_TO_COLLECTION = "belongs_to"
UNIFIED_GRAPH_NAME = "novus_unified_graph"

PREGEL_RESULT_FIELD = "novus_community"
PREGEL_ALGORITHMS = ("labelpropagation", "slpa")

ALGORITHM_PREGEL = "arangodb-pregel"
ALGORITHM_PYTHON_LPA = "python-label-propagation"

COMMUNITY_SUMMARY_PROMPT = """You are a knowledge graph analyst summarizing a community of related \
entities extracted from enterprise technical documentation.

Write a concise summary (3-5 sentences) of what this community of entities is about.

Rules:
- Describe the shared technical theme, not the list of names.
- Mention the most important entities and how they relate.
- State facts only; do not speculate beyond the provided entities and relations.
- No preamble, no markdown headings, plain prose only.
"""


def _normalize_key(value: str) -> str:
    """Produce a safe ArangoDB document key fragment."""
    normalized = re.sub(r"[^a-zA-Z0-9_\-]", "_", str(value).strip().lower())
    return normalized[:120] or "unknown"


def label_propagation(
    nodes: Sequence[str],
    edges: Iterable[Tuple[str, str, float]],
    *,
    max_iterations: int = 20,
) -> Dict[str, str]:
    """Deterministic synchronous label propagation over an undirected edge list.

    Ties are broken by the lexicographically smallest label and nodes are visited
    in sorted order so repeated runs on the same graph produce identical results.
    """
    adjacency: Dict[str, Dict[str, float]] = defaultdict(dict)
    ordered_nodes = sorted(set(nodes))
    for node in ordered_nodes:
        adjacency.setdefault(node, {})

    for source, target, weight in edges:
        if source == target or source not in adjacency or target not in adjacency:
            continue
        adjacency[source][target] = adjacency[source].get(target, 0.0) + weight
        adjacency[target][source] = adjacency[target].get(source, 0.0) + weight

    labels = {node: node for node in ordered_nodes}

    for _ in range(max_iterations):
        changed = False
        for node in ordered_nodes:
            neighbours = adjacency[node]
            if not neighbours:
                continue
            scores: Dict[str, float] = defaultdict(float)
            for neighbour, weight in neighbours.items():
                scores[labels[neighbour]] += weight
            best = min(sorted(scores.items()), key=lambda item: (-item[1], item[0]))[0]
            if best != labels[node]:
                labels[node] = best
                changed = True
        if not changed:
            break

    return labels


def group_by_label(labels: Dict[str, str]) -> Dict[str, List[str]]:
    """Turn a node->label map into stable community ids ordered by size."""
    members: Dict[str, List[str]] = defaultdict(list)
    for node, label in labels.items():
        members[label].append(node)

    ordered = sorted(members.items(), key=lambda item: (-len(item[1]), item[0]))
    return {f"c{index}": sorted(member_nodes) for index, (_, member_nodes) in enumerate(ordered)}


class CommunityDetector:
    """Detect, summarize and persist hierarchical entity communities."""

    def __init__(
        self,
        db: Any,
        *,
        max_levels: int = 2,
        min_community_size: int = 2,
        max_summaries_per_level: int = 50,
        max_members_in_prompt: int = 40,
        pregel_algorithm: str = "labelpropagation",
        pregel_timeout_seconds: int = 120,
        prefer_pregel: bool = True,
        summary_model: str = "gpt-4",
    ) -> None:
        self.db = db
        self.max_levels = max(1, max_levels)
        self.min_community_size = max(1, min_community_size)
        self.max_summaries_per_level = max_summaries_per_level
        self.max_members_in_prompt = max_members_in_prompt
        self.pregel_algorithm = (
            pregel_algorithm if pregel_algorithm in PREGEL_ALGORITHMS else "labelpropagation"
        )
        self.pregel_timeout_seconds = pregel_timeout_seconds
        self.prefer_pregel = prefer_pregel
        self.summary_model = summary_model
        self._llm: Any = None

    # ------------------------------------------------------------------
    # Schema
    # ------------------------------------------------------------------
    def ensure_community_schema(self) -> None:
        """Create the communities collection, belongs_to edges and indexes."""
        if self.db is None:
            raise RuntimeError("ArangoDB database not initialized")

        if not self.db.has_collection(COMMUNITIES_COLLECTION):
            self.db.create_collection(COMMUNITIES_COLLECTION)
            logger.info("Created collection: %s", COMMUNITIES_COLLECTION)

        if not self.db.has_collection(BELONGS_TO_COLLECTION):
            self.db.create_collection(BELONGS_TO_COLLECTION, edge=True)
            logger.info("Created collection: %s", BELONGS_TO_COLLECTION)

        for fields in (["tenant_id", "level"], ["tenant_id", "community_id"]):
            with suppress(Exception):
                self.db.collection(COMMUNITIES_COLLECTION).add_hash_index(
                    fields=fields, unique=False
                )
        with suppress(Exception):
            self.db.collection(BELONGS_TO_COLLECTION).add_hash_index(
                fields=["tenant_id", "level"], unique=False
            )

        self._ensure_graph_edge_definition()

    def _ensure_graph_edge_definition(self) -> None:
        try:
            if not self.db.has_graph(UNIFIED_GRAPH_NAME):
                return
            graph = self.db.graph(UNIFIED_GRAPH_NAME)
            graph.create_edge_definition(
                edge_collection=BELONGS_TO_COLLECTION,
                from_vertex_collections=[ENTITIES_COLLECTION, COMMUNITIES_COLLECTION],
                to_vertex_collections=[COMMUNITIES_COLLECTION],
            )
        except Exception:
            # Edge definition already present, or graph managed elsewhere.
            pass

    # ------------------------------------------------------------------
    # Graph loading (tenant scoped, bind variables only)
    # ------------------------------------------------------------------
    def load_entity_keys(self, tenant_id: str) -> List[str]:
        aql = """
        FOR e IN entities
            FILTER e.tenant_id == @tenant_id
            RETURN e._key
        """
        cursor = self.db.aql.execute(aql, bind_vars={"tenant_id": tenant_id})
        return [str(key) for key in cursor]

    def load_entity_names(self, tenant_id: str, keys: Sequence[str]) -> Dict[str, Dict[str, Any]]:
        if not keys:
            return {}
        aql = """
        FOR e IN entities
            FILTER e.tenant_id == @tenant_id AND e._key IN @keys
            RETURN {key: e._key, name: e.name, entity_type: e.entity_type}
        """
        cursor = self.db.aql.execute(
            aql, bind_vars={"tenant_id": tenant_id, "keys": list(keys)}
        )
        return {row["key"]: row for row in cursor}

    def load_edges(self, tenant_id: str) -> List[Tuple[str, str, float]]:
        """Load intra-tenant relation edges as (from_key, to_key, weight)."""
        aql = """
        FOR r IN relations
            LET source = DOCUMENT(r._from)
            LET target = DOCUMENT(r._to)
            FILTER source != null AND target != null
            FILTER source.tenant_id == @tenant_id AND target.tenant_id == @tenant_id
            RETURN {
                from: source._key,
                to: target._key,
                weight: r.confidence == null ? 1.0 : r.confidence
            }
        """
        cursor = self.db.aql.execute(aql, bind_vars={"tenant_id": tenant_id})
        edges: List[Tuple[str, str, float]] = []
        for row in cursor:
            edges.append((str(row["from"]), str(row["to"]), float(row.get("weight") or 1.0)))
        return edges

    def load_relation_samples(
        self, tenant_id: str, keys: Sequence[str], limit: int = 25
    ) -> List[str]:
        """Human-readable relation triples inside a community, for the LLM prompt."""
        if not keys:
            return []
        aql = """
        FOR r IN relations
            LET source = DOCUMENT(r._from)
            LET target = DOCUMENT(r._to)
            FILTER source != null AND target != null
            FILTER source.tenant_id == @tenant_id AND target.tenant_id == @tenant_id
            FILTER source._key IN @keys AND target._key IN @keys
            LIMIT @limit
            RETURN CONCAT(source.name, " ", r.relation_type, " ", target.name)
        """
        try:
            cursor = self.db.aql.execute(
                aql,
                bind_vars={"tenant_id": tenant_id, "keys": list(keys), "limit": limit},
            )
            return [str(row) for row in cursor]
        except Exception as exc:
            logger.warning("Relation sample query failed: %s", exc)
            return []

    def list_tenants(self) -> List[str]:
        aql = """
        FOR e IN entities
            FILTER e.tenant_id != null
            COLLECT tenant = e.tenant_id
            RETURN tenant
        """
        try:
            return [str(tenant) for tenant in self.db.aql.execute(aql)]
        except Exception as exc:
            logger.warning("Tenant discovery failed: %s", exc)
            return []

    # ------------------------------------------------------------------
    # Detection
    # ------------------------------------------------------------------
    def pregel_available(self) -> bool:
        pregel = getattr(self.db, "pregel", None)
        return pregel is not None and callable(getattr(pregel, "create_job", None))

    def detect_entity_communities(self, tenant_id: str) -> Tuple[str, Dict[str, List[str]]]:
        """Return (algorithm_used, {community_id: [entity_key, ...]})."""
        nodes = self.load_entity_keys(tenant_id)
        if not nodes:
            logger.info("No entities for tenant %s; skipping community detection", tenant_id)
            return ALGORITHM_PYTHON_LPA, {}

        if self.prefer_pregel and self.pregel_available():
            try:
                labels = self._detect_via_pregel(tenant_id, nodes)
                if labels:
                    logger.info(
                        "Community detection path: ArangoDB Pregel (%s) for tenant %s",
                        self.pregel_algorithm,
                        tenant_id,
                    )
                    return ALGORITHM_PREGEL, group_by_label(labels)
                logger.warning("Pregel returned no labels; falling back to Python LPA")
            except Exception as exc:
                logger.warning("Pregel community detection unavailable (%s); falling back", exc)
        else:
            logger.info("Pregel API not available; using Python label propagation")

        edges = self.load_edges(tenant_id)
        labels = label_propagation(nodes, edges)
        logger.info(
            "Community detection path: pure-Python label propagation for tenant %s "
            "(%d nodes, %d edges)",
            tenant_id,
            len(nodes),
            len(edges),
        )
        return ALGORITHM_PYTHON_LPA, group_by_label(labels)

    def _detect_via_pregel(self, tenant_id: str, nodes: Sequence[str]) -> Dict[str, str]:
        """Run native Pregel community detection and read back tenant labels."""
        job_id = self.db.pregel.create_job(
            graph=UNIFIED_GRAPH_NAME,
            algorithm=self.pregel_algorithm,
            store=True,
            result_field=PREGEL_RESULT_FIELD,
        )

        deadline = time.time() + self.pregel_timeout_seconds
        while time.time() < deadline:
            job = self.db.pregel.job(job_id)
            state = (job or {}).get("state")
            if state == "done":
                break
            if state in {"canceled", "fatal error", "in error"}:
                raise RuntimeError(f"Pregel job ended in state '{state}'")
            time.sleep(1)
        else:
            raise TimeoutError("Pregel job did not finish before timeout")

        aql = """
        FOR e IN entities
            FILTER e.tenant_id == @tenant_id AND e[@result_field] != null
            RETURN {key: e._key, label: e[@result_field]}
        """
        cursor = self.db.aql.execute(
            aql, bind_vars={"tenant_id": tenant_id, "result_field": PREGEL_RESULT_FIELD}
        )
        labels = {str(row["key"]): str(row["label"]) for row in cursor}

        # Nodes untouched by Pregel (isolated vertices) become their own community.
        for node in nodes:
            labels.setdefault(node, node)
        return labels

    def detect_meta_communities(
        self, communities: Dict[str, List[str]], edges: Sequence[Tuple[str, str, float]]
    ) -> Dict[str, List[str]]:
        """Group level-N communities into level-N+1 communities via their cross edges."""
        if len(communities) < 2:
            return {}

        member_to_community = {
            member: community_id
            for community_id, members in communities.items()
            for member in members
        }

        meta_weights: Dict[Tuple[str, str], float] = defaultdict(float)
        for source, target, weight in edges:
            source_community = member_to_community.get(source)
            target_community = member_to_community.get(target)
            if not source_community or not target_community:
                continue
            if source_community == target_community:
                continue
            pair = tuple(sorted((source_community, target_community)))
            meta_weights[pair] += weight

        meta_edges = [(pair[0], pair[1], weight) for pair, weight in meta_weights.items()]
        labels = label_propagation(sorted(communities.keys()), meta_edges)
        return group_by_label(labels)

    # ------------------------------------------------------------------
    # Summarization
    # ------------------------------------------------------------------
    def _get_llm(self) -> Any:
        if self._llm is None:
            from llm_service.exports import get_llm

            self._llm = get_llm()
        return self._llm

    async def summarize_community(
        self,
        tenant_id: str,
        *,
        member_labels: Sequence[str],
        relation_samples: Sequence[str],
        level: int,
    ) -> Tuple[str, str]:
        """Return (summary, summary_model); falls back to a deterministic summary."""
        context_lines = [
            f"Hierarchy level: {level}",
            "Entities: " + ", ".join(member_labels[: self.max_members_in_prompt]),
        ]
        if relation_samples:
            context_lines.append("Relations: " + "; ".join(relation_samples))

        try:
            from langchain_core.messages import HumanMessage, SystemMessage

            llm = self._get_llm()
            response = await llm.ainvoke(
                [
                    SystemMessage(content=COMMUNITY_SUMMARY_PROMPT),
                    HumanMessage(content="\n".join(context_lines)[:8000]),
                ]
            )
            content = getattr(response, "content", str(response)).strip()
            if content:
                return content, self.summary_model
            raise ValueError("empty LLM summary")
        except Exception as exc:
            logger.warning("Community summarization fell back to heuristic: %s", exc)
            return self._heuristic_summary(member_labels, level), "heuristic"

    @staticmethod
    def _heuristic_summary(member_labels: Sequence[str], level: int) -> str:
        preview = ", ".join(member_labels[:10])
        suffix = "" if len(member_labels) <= 10 else f" and {len(member_labels) - 10} more"
        return (
            f"Level {level} community of {len(member_labels)} related knowledge items: "
            f"{preview}{suffix}."
        )

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------
    def persist_community(
        self,
        *,
        tenant_id: str,
        community_id: str,
        level: int,
        member_ids: Sequence[str],
        summary: str,
        summary_model: str,
        algorithm: str,
    ) -> str:
        key = f"{_normalize_key(tenant_id)}_l{level}_{_normalize_key(community_id)}"[:254]
        document = {
            "_key": key,
            "community_id": community_id,
            "tenant_id": tenant_id,
            "level": level,
            "member_entity_ids": list(member_ids),
            "size": len(member_ids),
            "created_at": datetime.now(timezone.utc).isoformat(),
            "summary": summary,
            "summary_model": summary_model,
            "algorithm": algorithm,
        }
        self.db.collection(COMMUNITIES_COLLECTION).insert(document, overwrite=True)
        return key

    def persist_membership(
        self,
        *,
        tenant_id: str,
        member_ids: Sequence[str],
        community_key: str,
        level: int,
        member_collection: str,
    ) -> int:
        collection = self.db.collection(BELONGS_TO_COLLECTION)
        written = 0
        for member_id in member_ids:
            edge_key = f"{_normalize_key(member_id)}_{community_key}"[:254]
            collection.insert(
                {
                    "_key": edge_key,
                    "_from": f"{member_collection}/{member_id}",
                    "_to": f"{COMMUNITIES_COLLECTION}/{community_key}",
                    "tenant_id": tenant_id,
                    "level": level,
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                },
                overwrite=True,
            )
            written += 1
        return written

    # ------------------------------------------------------------------
    # Orchestration
    # ------------------------------------------------------------------
    async def run(self, tenant_id: str) -> Dict[str, Any]:
        """Detect, summarize and persist all hierarchy levels for one tenant."""
        started = time.time()
        self.ensure_community_schema()

        algorithm, level_one = self.detect_entity_communities(tenant_id)
        edges = self.load_edges(tenant_id)

        results: List[Dict[str, Any]] = []
        levels_summary: List[Dict[str, Any]] = []

        current_communities = level_one
        member_collection = ENTITIES_COLLECTION
        entity_names = self.load_entity_names(tenant_id, self.load_entity_keys(tenant_id))
        community_key_by_id: Dict[str, str] = {}

        for level in range(1, self.max_levels + 1):
            eligible = {
                community_id: members
                for community_id, members in current_communities.items()
                if len(members) >= self.min_community_size
            }
            if not eligible:
                break

            persisted_this_level: Dict[str, str] = {}
            for index, (community_id, members) in enumerate(
                sorted(eligible.items(), key=lambda item: (-len(item[1]), item[0]))
            ):
                if level == 1:
                    member_labels = [
                        entity_names.get(member, {}).get("name", member) for member in members
                    ]
                    relation_samples = self.load_relation_samples(tenant_id, members)
                else:
                    member_labels = [
                        f"community {member}" for member in members
                    ]
                    relation_samples = []

                if index < self.max_summaries_per_level:
                    summary, summary_model = await self.summarize_community(
                        tenant_id,
                        member_labels=member_labels,
                        relation_samples=relation_samples,
                        level=level,
                    )
                else:
                    summary = self._heuristic_summary(member_labels, level)
                    summary_model = "heuristic"

                community_key = self.persist_community(
                    tenant_id=tenant_id,
                    community_id=community_id,
                    level=level,
                    member_ids=members,
                    summary=summary,
                    summary_model=summary_model,
                    algorithm=algorithm if level == 1 else ALGORITHM_PYTHON_LPA,
                )
                persisted_this_level[community_id] = community_key

                member_document_ids = (
                    members
                    if level == 1
                    else [
                        community_key_by_id[member]
                        for member in members
                        if member in community_key_by_id
                    ]
                )
                self.persist_membership(
                    tenant_id=tenant_id,
                    member_ids=member_document_ids,
                    community_key=community_key,
                    level=level,
                    member_collection=member_collection,
                )

                results.append(
                    {
                        "community_id": community_id,
                        "community_key": community_key,
                        "level": level,
                        "size": len(members),
                        "member_entity_ids": list(members),
                        "summary": summary,
                        "summary_model": summary_model,
                        "algorithm": algorithm if level == 1 else ALGORITHM_PYTHON_LPA,
                    }
                )

            levels_summary.append({"level": level, "communities": len(persisted_this_level)})

            if level >= self.max_levels:
                break

            meta = self.detect_meta_communities(eligible, edges)
            if not meta:
                break
            community_key_by_id = persisted_this_level
            edges = self._meta_edges(eligible, edges)
            current_communities = meta
            member_collection = COMMUNITIES_COLLECTION

        return {
            "tenant_id": tenant_id,
            "algorithm": algorithm,
            "levels": levels_summary,
            "communities": results,
            "communities_created": len(results),
            "duration_seconds": round(time.time() - started, 3),
            "detected_at": datetime.now(timezone.utc).isoformat(),
        }

    @staticmethod
    def _meta_edges(
        communities: Dict[str, List[str]], edges: Sequence[Tuple[str, str, float]]
    ) -> List[Tuple[str, str, float]]:
        """Collapse member edges into edges between their communities."""
        member_to_community = {
            member: community_id
            for community_id, members in communities.items()
            for member in members
        }
        aggregated: Dict[Tuple[str, str], float] = defaultdict(float)
        for source, target, weight in edges:
            source_community = member_to_community.get(source)
            target_community = member_to_community.get(target)
            if not source_community or not target_community:
                continue
            if source_community == target_community:
                continue
            pair = tuple(sorted((source_community, target_community)))
            aggregated[pair] += weight
        return [(pair[0], pair[1], weight) for pair, weight in aggregated.items()]


def build_community_events(
    detection_result: Dict[str, Any], *, source_service: str
) -> List[Dict[str, Any]]:
    """Map a detection result to CommunityUpdated Knowledge Event Bus messages."""
    try:
        from novus_shared.knowledge_events import CommunityUpdated, CommunityUpdatedPayload
    except ImportError:  # pragma: no cover - local dev import path
        from knowledge_events import CommunityUpdated, CommunityUpdatedPayload  # type: ignore

    tenant_id = detection_result.get("tenant_id", "default")
    events: List[Dict[str, Any]] = []
    for community in detection_result.get("communities", []):
        event = CommunityUpdated(
            tenant_id=tenant_id,
            source_service=source_service,
            payload=CommunityUpdatedPayload(
                community_id=community["community_id"],
                level=community["level"],
                size=community["size"],
                algorithm=community["algorithm"],
                member_entity_ids=community.get("member_entity_ids", []),
                summary=community.get("summary"),
                summary_model=community.get("summary_model"),
            ),
        )
        events.append(event.to_kafka())
    return events


__all__ = [
    "ALGORITHM_PREGEL",
    "ALGORITHM_PYTHON_LPA",
    "BELONGS_TO_COLLECTION",
    "COMMUNITIES_COLLECTION",
    "COMMUNITY_SUMMARY_PROMPT",
    "CommunityDetector",
    "build_community_events",
    "group_by_label",
    "label_propagation",
]
