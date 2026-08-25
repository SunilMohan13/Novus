"""
Metadata-Aware Query Router for leveraging ML-extracted document metadata.

This agent queries ArangoDB for stored document metadata (domains, topics, entities,
confidence scores) and uses it to:
1. Enrich query understanding with actual document inventory
2. Route queries to the most relevant document domains
3. Provide context-aware search filtering
4. Improve retrieval precision by leveraging ML-extracted entities

Author: Novus Query Service
Version: 1.0
"""

from __future__ import annotations
import asyncio
import logging
import json
from typing import Any, Dict, List, Optional, Set
from datetime import datetime

from .base import AsyncAgent
from ..utils.shared_imports import PrometheusMetrics

logger = logging.getLogger(__name__)


class MetadataAwareQueryRouter(AsyncAgent):
    """
    Intelligent query router that leverages ML-extracted metadata from ArangoDB.
    
    This agent:
    1. Queries ArangoDB document_metadata collection for available domains/topics
    2. Matches query intent with stored document metadata
    3. Enriches query context with metadata-based routing decisions
    4. Provides entity-aware filtering for improved retrieval
    
    Attributes:
        name: Agent identifier
        orchestrator: Query orchestrator with ArangoDB access
        metrics: Optional Prometheus metrics
        metadata_cache: Cache for frequently accessed metadata
        cache_ttl: Cache time-to-live in seconds (default: 300 = 5 minutes)
    """
    
    name = "metadata_aware_router"

    def __init__(self, orchestrator, metrics: Optional[PrometheusMetrics] = None):
        """
        Initialize the metadata-aware query router.
        
        Args:
            orchestrator: Query orchestrator with ArangoDB client
            metrics: Optional Prometheus metrics instance
        """
        super().__init__(metrics)
        self.orchestrator = orchestrator
        self.metadata_cache: Dict[str, Any] = {}
        self.cache_timestamp: Optional[datetime] = None
        self.cache_ttl = 300  # 5 minutes
        
        # Statistics tracking
        self.router_stats = {
            "queries_routed": 0,
            "metadata_hits": 0,
            "metadata_misses": 0,
            "cache_hits": 0,
            "domain_matches": 0,
            "entity_matches": 0
        }

    async def run(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """
        Execute metadata-aware query routing.
        
        Args:
            context: Query context with parsed query information
            
        Returns:
            Enriched context with metadata-based routing decisions
        """
        try:
            start_time = datetime.now()
            query = context.get("query", "")
            parsed = context.get("parsed", {})
            
            logger.info(f"[MetadataAwareRouter] Analyzing query: '{query[:100]}...'")
            
            # Step 1: Get document inventory from ArangoDB metadata
            document_inventory = await self._get_document_inventory()
            
            if not document_inventory:
                logger.warning("[MetadataAwareRouter] No document metadata available in ArangoDB")
                return context
            
            logger.info(f"[MetadataAwareRouter] Found {document_inventory['total_documents']} documents "
                       f"across {len(document_inventory['domains'])} domains")
            
            # Step 2: Match query to available domains
            matched_domains = self._match_query_to_domains(
                query, parsed, document_inventory
            )
            
            # Step 3: Extract relevant entities from metadata
            relevant_entities = self._extract_relevant_entities(
                query, parsed, document_inventory, matched_domains
            )
            
            # Step 4: Determine routing strategy
            routing_strategy = self._determine_routing_strategy(
                query, parsed, matched_domains, relevant_entities, document_inventory
            )
            
            # Step 5: Enrich context with metadata-aware routing
            context["metadata_routing"] = {
                "matched_domains": matched_domains,
                "relevant_entities": relevant_entities,
                "routing_strategy": routing_strategy,
                "document_inventory": {
                    "total_documents": document_inventory["total_documents"],
                    "domains": list(document_inventory["domains"].keys()),
                    "top_topics": document_inventory["top_topics"][:5]
                },
                "metadata_available": True
            }
            
            # Update parsed context with metadata insights
            if matched_domains:
                context["parsed"]["metadata_domains"] = matched_domains
                self.router_stats["domain_matches"] += 1
            
            if relevant_entities:
                context["parsed"]["metadata_entities"] = relevant_entities
                self.router_stats["entity_matches"] += 1
            
            # Add routing hints for downstream agents
            context["routing_hints"] = {
                "use_metadata_filtering": True,
                "preferred_domains": matched_domains,
                "entity_filters": relevant_entities,
                "confidence_threshold": routing_strategy.get("confidence_threshold", 0.6)
            }
            
            duration = (datetime.now() - start_time).total_seconds()
            self.router_stats["queries_routed"] += 1
            
            logger.info(f"[MetadataAwareRouter] Routing completed in {duration:.3f}s - "
                       f"Domains: {matched_domains}, Entities: {len(relevant_entities)} types")
            
            return context
            
        except Exception as e:
            logger.error(f"[MetadataAwareRouter] Routing failed: {e}", exc_info=True)
            # Return context unchanged on error (graceful degradation)
            return context

    async def _get_document_inventory(self) -> Dict[str, Any]:
        """
        Query ArangoDB for document metadata inventory.
        
        Returns comprehensive document metadata including domains, topics,
        entities, and confidence scores.
        
        Returns:
            Dictionary with document inventory statistics
        """
        try:
            # Check cache first
            if self._is_cache_valid():
                self.router_stats["cache_hits"] += 1
                logger.debug("[MetadataAwareRouter] Using cached metadata inventory")
                return self.metadata_cache
            
            arango_db = self.orchestrator.arango
            if not arango_db:
                logger.warning("[MetadataAwareRouter] ArangoDB not available")
                return {}
            
            # Query document_metadata collection for comprehensive inventory
            # Handle both new structure (dict with value) and legacy (string)
            query = """
            FOR doc IN document_metadata
                FILTER doc.confidence_overall >= 0.6 OR doc.confidence_score >= 0.5
                LET domain_value = IS_OBJECT(doc.domain) ? doc.domain.value : doc.domain
                LET type_value = IS_OBJECT(doc.document_type) ? doc.document_type.value : doc.document_type
                COLLECT domain = domain_value, 
                        document_type = type_value
                WITH COUNT INTO doc_count
                RETURN {
                    domain: domain,
                    document_type: document_type,
                    count: doc_count
                }
            """
            
            domain_stats = await asyncio.to_thread(
                lambda: list(arango_db.aql.execute(query))
            )
            
            # Query for available entities and topics
            # Support both new structure (main_topics, key_entities) and legacy (topics, entities)
            entities_query = """
            FOR doc IN document_metadata
                FILTER (doc.confidence_overall >= 0.6 OR doc.confidence_score >= 0.5)
                LIMIT 1000
                LET domain_value = IS_OBJECT(doc.domain) ? doc.domain.value : doc.domain
                LET main_topics_value = doc.main_topics != null ? doc.main_topics : doc.topics
                LET key_entities_value = doc.key_entities != null ? doc.key_entities : doc.entities
                RETURN {
                    domain: domain_value,
                    main_topics: main_topics_value,
                    sub_topics: doc.sub_topics,
                    key_entities: key_entities_value
                }
            """
            
            entity_docs = await asyncio.to_thread(
                lambda: list(arango_db.aql.execute(entities_query))
            )
            
            # Build inventory
            inventory = self._build_inventory_from_results(domain_stats, entity_docs)
            
            # Update cache
            self.metadata_cache = inventory
            self.cache_timestamp = datetime.now()
            
            self.router_stats["metadata_hits"] += 1
            logger.info(f"[MetadataAwareRouter] Metadata inventory refreshed: "
                       f"{inventory['total_documents']} documents")
            
            return inventory
            
        except Exception as e:
            logger.error(f"[MetadataAwareRouter] Failed to query metadata: {e}")
            self.router_stats["metadata_misses"] += 1
            return {}

    def _build_inventory_from_results(
        self, domain_stats: List[Dict], entity_docs: List[Dict]
    ) -> Dict[str, Any]:
        """Build comprehensive inventory from query results."""
        inventory = {
            "total_documents": 0,
            "domains": {},
            "document_types": {},
            "entities_by_domain": {},
            "topics_by_domain": {},
            "top_topics": []
        }
        
        # Process domain statistics
        for stat in domain_stats:
            domain = stat.get("domain") or "general"
            doc_type = stat.get("document_type") or "unknown"
            count = stat.get("count", 0)
            
            inventory["total_documents"] += count
            
            if domain not in inventory["domains"]:
                inventory["domains"][domain] = {"count": 0, "types": {}}
            
            inventory["domains"][domain]["count"] += count
            inventory["domains"][domain]["types"][doc_type] = count
            
            if doc_type not in inventory["document_types"]:
                inventory["document_types"][doc_type] = 0
            inventory["document_types"][doc_type] += count
        
        # Process entities and topics with new structure support
        topic_counts = {}
        for doc in entity_docs:
            domain = doc.get("domain") or "general"
            
            # Handle new structure: key_entities is a list of dicts with text, type, mentions, confidence
            key_entities = doc.get("key_entities") or []
            # Handle main_topics: list of dicts with value, confidence, mentions OR simple list
            main_topics = doc.get("main_topics") or []
            sub_topics = doc.get("sub_topics") or []
            
            # Aggregate entities by domain
            if domain not in inventory["entities_by_domain"]:
                inventory["entities_by_domain"][domain] = {}
            
            # Process new entity structure
            for entity in key_entities:
                if isinstance(entity, dict):
                    entity_text = entity.get("text", "")
                    entity_type = entity.get("type", "UNKNOWN")
                    
                    if entity_text:
                        if entity_type not in inventory["entities_by_domain"][domain]:
                            inventory["entities_by_domain"][domain][entity_type] = set()
                        inventory["entities_by_domain"][domain][entity_type].add(entity_text)
                elif isinstance(entity, str):
                    # Legacy format: simple string
                    if "GENERAL" not in inventory["entities_by_domain"][domain]:
                        inventory["entities_by_domain"][domain]["GENERAL"] = set()
                    inventory["entities_by_domain"][domain]["GENERAL"].add(entity)
            
            # Aggregate topics
            if domain not in inventory["topics_by_domain"]:
                inventory["topics_by_domain"][domain] = []
            
            # Process main_topics (can be list of dicts or simple list)
            for topic in main_topics:
                topic_value = topic.get("value") if isinstance(topic, dict) else topic
                if topic_value:
                    inventory["topics_by_domain"][domain].append(topic_value)
                    topic_counts[topic_value] = topic_counts.get(topic_value, 0) + 1
            
            # Process sub_topics (simple list)
            for topic in sub_topics:
                if topic and isinstance(topic, str):
                    inventory["topics_by_domain"][domain].append(topic)
                    topic_counts[topic] = topic_counts.get(topic, 0) + 1
        
        # Convert sets to lists for JSON serialization
        for domain in inventory["entities_by_domain"]:
            for entity_type in inventory["entities_by_domain"][domain]:
                inventory["entities_by_domain"][domain][entity_type] = list(
                    inventory["entities_by_domain"][domain][entity_type]
                )[:20]  # Limit to top 20
        
        # Get top topics
        inventory["top_topics"] = sorted(
            topic_counts.items(), key=lambda x: x[1], reverse=True
        )[:10]
        
        return inventory

    def _match_query_to_domains(
        self, query: str, parsed: Dict[str, Any], inventory: Dict[str, Any]
    ) -> List[str]:
        """
        Match query to available document domains.
        
        Uses query keywords, parsed entities, and domain keywords to find
        the most relevant domains.
        
        Returns:
            List of matched domain names, sorted by relevance
        """
        query_lower = query.lower()
        available_domains = inventory.get("domains", {})
        
        if not available_domains:
            return []
        
        # Domain-specific keywords
        domain_keywords = {
            "networking": ["network", "router", "switch", "bgp", "ospf", "mpls", "vpn", 
                          "protocol", "routing", "interface", "port"],
            "finance": ["revenue", "profit", "earnings", "financial", "quarter", "fiscal",
                       "income", "expense", "budget", "cost", "price", "sales"],
            "legal": ["contract", "agreement", "terms", "compliance", "regulation", 
                     "policy", "law", "legal", "clause", "liability"],
            "security": ["vulnerability", "cve", "security", "patch", "exploit", 
                        "authentication", "encryption", "firewall"],
            "operations": ["deployment", "installation", "configuration", "setup",
                          "maintenance", "upgrade", "troubleshoot", "procedure"],
            "general": []  # Catch-all
        }
        
        domain_scores = {}
        
        for domain in available_domains.keys():
            score = 0
            
            # Direct domain name match
            if domain.lower() in query_lower:
                score += 10
            
            # Keyword matching
            keywords = domain_keywords.get(domain, [])
            for keyword in keywords:
                if keyword in query_lower:
                    score += 2
            
            # Check entities from inventory
            domain_entities = inventory.get("entities_by_domain", {}).get(domain, {})
            for entity_type, entity_values in domain_entities.items():
                for entity_value in entity_values:
                    if isinstance(entity_value, str) and entity_value.lower() in query_lower:
                        score += 3
            
            # Check topics
            domain_topics = inventory.get("topics_by_domain", {}).get(domain, [])
            for topic in domain_topics:
                if isinstance(topic, str) and topic.lower() in query_lower:
                    score += 2
            
            # Boost score based on document count (prefer well-represented domains)
            doc_count = available_domains[domain].get("count", 0)
            if doc_count > 0:
                score += min(doc_count / 10, 5)  # Cap at +5
            
            if score > 0:
                domain_scores[domain] = score
        
        # Sort by score and return top matches
        matched = sorted(domain_scores.items(), key=lambda x: x[1], reverse=True)
        
        # Return domains with significant scores (threshold: 3)
        result = [domain for domain, score in matched if score >= 3]
        
        # If no matches, return top domain by document count
        if not result and available_domains:
            top_domain = max(available_domains.items(), key=lambda x: x[1].get("count", 0))
            result = [top_domain[0]]
        
        logger.debug(f"[MetadataAwareRouter] Domain matching scores: {domain_scores}")
        logger.info(f"[MetadataAwareRouter] Matched domains: {result}")
        
        return result[:3]  # Limit to top 3 domains

    def _extract_relevant_entities(
        self, 
        query: str, 
        parsed: Dict[str, Any], 
        inventory: Dict[str, Any],
        matched_domains: List[str]
    ) -> Dict[str, List[str]]:
        """
        Extract entities relevant to the query from stored metadata.
        
        Returns:
            Dictionary of entity types to entity values found in query
        """
        query_lower = query.lower()
        relevant_entities = {}
        
        # Focus on matched domains
        domains_to_check = matched_domains if matched_domains else list(inventory.get("domains", {}).keys())
        
        for domain in domains_to_check:
            domain_entities = inventory.get("entities_by_domain", {}).get(domain, {})
            
            for entity_type, entity_values in domain_entities.items():
                for entity_value in entity_values:
                    if isinstance(entity_value, str) and entity_value.lower() in query_lower:
                        if entity_type not in relevant_entities:
                            relevant_entities[entity_type] = []
                        
                        if entity_value not in relevant_entities[entity_type]:
                            relevant_entities[entity_type].append(entity_value)
        
        logger.info(f"[MetadataAwareRouter] Extracted entities: {relevant_entities}")
        return relevant_entities

    def _determine_routing_strategy(
        self,
        query: str,
        parsed: Dict[str, Any],
        matched_domains: List[str],
        relevant_entities: Dict[str, List[str]],
        inventory: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Determine the optimal routing strategy based on metadata analysis.
        
        Returns:
            Routing strategy configuration
        """
        strategy = {
            "use_domain_filtering": bool(matched_domains),
            "use_entity_filtering": bool(relevant_entities),
            "confidence_threshold": 0.6,
            "preferred_retrieval": "hybrid",
            "use_graph_expansion": False,
            "focus_areas": []
        }
        
        # Adjust confidence threshold based on domain match quality
        if len(matched_domains) == 1:
            # Strong single domain match - higher confidence
            strategy["confidence_threshold"] = 0.7
            strategy["focus_areas"].append("single_domain_focused")
        elif len(matched_domains) > 1:
            # Multi-domain query - lower threshold for broader coverage
            strategy["confidence_threshold"] = 0.5
            strategy["focus_areas"].append("multi_domain_comprehensive")
        
        # Enable graph expansion for complex queries with entities
        if len(relevant_entities) >= 2:
            strategy["use_graph_expansion"] = True
            strategy["focus_areas"].append("entity_relationship_aware")
        
        # Determine preferred retrieval method
        intent = parsed.get("intent", "factual")
        if intent in ("troubleshooting", "complex"):
            strategy["preferred_retrieval"] = "graph_augmented"
        elif relevant_entities:
            strategy["preferred_retrieval"] = "hybrid"
        else:
            strategy["preferred_retrieval"] = "vector"
        
        logger.info(f"[MetadataAwareRouter] Routing strategy: {strategy}")
        return strategy

    def _is_cache_valid(self) -> bool:
        """Check if metadata cache is still valid."""
        if not self.metadata_cache or not self.cache_timestamp:
            return False
        
        elapsed = (datetime.now() - self.cache_timestamp).total_seconds()
        return elapsed < self.cache_ttl

    def get_stats(self) -> Dict[str, Any]:
        """Get router statistics for monitoring."""
        return {
            **self.router_stats,
            "cache_valid": self._is_cache_valid(),
            "cached_documents": self.metadata_cache.get("total_documents", 0) if self.metadata_cache else 0
        }

    def clear_cache(self):
        """Manually clear the metadata cache."""
        self.metadata_cache = {}
        self.cache_timestamp = None
        logger.info("[MetadataAwareRouter] Cache cleared")

