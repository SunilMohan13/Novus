"""
Enhanced retrieval agents for comprehensive RAG with graph-augmented retrieval.

This module provides advanced retrieval capabilities including graph-based context expansion,
multi-modal retrieval strategies, and intelligent result ranking with comprehensive
performance monitoring and error handling.
"""

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional, Tuple

# Import shared utilities
from ..utils.shared_imports import BaseServiceException, ExternalServiceException, PrometheusMetrics

try:
    from novus_shared.fusion import reciprocal_rank_fusion
    from novus_shared.reranker import rerank_with_cross_encoder
except ImportError:  # pragma: no cover - local dev fallback
    from fusion import reciprocal_rank_fusion  # type: ignore
    from reranker import rerank_with_cross_encoder  # type: ignore

logger = logging.getLogger(__name__)


class GraphAugmentedRetrieval:
    """
    Enhanced graph-based retrieval with context expansion.
    
    Provides sophisticated retrieval capabilities that combine vector similarity
    with graph-based context expansion, document-level understanding, and
    intelligent result ranking for comprehensive RAG systems.
    
    Attributes:
        name: Agent identifier
        orchestrator: Query orchestrator for database access
        metrics: Optional Prometheus metrics for performance tracking
    """
    
    def __init__(self, orchestrator, metrics: Optional[PrometheusMetrics] = None):
        """
        Initialize the graph-augmented retrieval agent.
        
        Args:
            orchestrator: Query orchestrator instance for database operations
            metrics: Optional Prometheus metrics instance for instrumentation
        """
        self.orchestrator = orchestrator
        self.metrics = metrics
        self.name = "GraphAugmentedRetrieval"
        
        # Performance tracking
        self.retrieval_stats = {
            "vector_queries": 0,
            "graph_expansions": 0,
            "document_retrievals": 0,
            "total_results": 0
        }
    
    async def run(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """Execute graph-augmented retrieval with metadata-aware filtering"""
        try:
            query = context.get("query", "")
            plan = context.get("plan", {})
            tenant_id = plan.get("tenant_id", "default")
            
            # Get metadata routing hints
            metadata_routing = context.get("metadata_routing", {})
            routing_hints = context.get("routing_hints", {})
            
            if metadata_routing.get("metadata_available"):
                logger.info(f"[MetadataAware] Starting graph-augmented retrieval with metadata filtering")
                logger.info(f"[MetadataAware] Matched domains: {metadata_routing.get('matched_domains', [])}")
                logger.info(f"[MetadataAware] Relevant entities: {list(metadata_routing.get('relevant_entities', {}).keys())}")
            else:
                logger.info(f"Starting graph-augmented retrieval for query: {query}")
            
            # 1. Get initial vector similarity results
            vector_results = await self._get_vector_results(context)
            
            # 2. CRITICAL: Enrich results with ML metadata from ArangoDB
            if vector_results and self.orchestrator.arango:
                vector_results = await self._enrich_with_metadata(vector_results, tenant_id)
            
            # 3. Apply metadata filtering if available
            if routing_hints.get("use_metadata_filtering"):
                vector_results = self._apply_metadata_filters(vector_results, routing_hints)
            
            # 4. Expand context using graph relationships
            expanded_results = await self._expand_with_graph_context(vector_results, tenant_id)
            
            # 5. Get document-level context
            document_context = await self._get_document_context(expanded_results, tenant_id)
            
            # 6. Combine and rank results
            combined_results = self._combine_and_rank_results(
                vector_results, expanded_results, document_context
            )
            
            # Update context with enhanced results
            context.setdefault("retrieval_results", []).extend(combined_results)
            context["graph_augmented_count"] = len(combined_results)
            
            logger.info(f"Graph-augmented retrieval completed with {len(combined_results)} results")
            return context
            
        except Exception as e:
            logger.error(f"Graph-augmented retrieval failed: {e}")
            return context
    
    async def _get_vector_results(self, context: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Get initial vector similarity results"""
        # Extract existing vector results from context
        existing_results = context.get("retrieval_results", [])
        vector_results = [r for r in existing_results if r.get("source") == "vector"]
        
        if not vector_results:
            # Perform vector search using Weaviate
            query = context.get("query", "")
            plan = context.get("plan", {})
            tenant_id = plan.get("tenant_id", "NOVUS_RAG")
            acl_level = plan.get("acl_level", "public")
            top_k = plan.get("top_k", 6)
            
            try:
                vector_results = await self._perform_vector_search(
                    query, tenant_id, acl_level, top_k
                )
                logger.info(f"Vector search returned {len(vector_results)} results")
            except Exception as e:
                logger.error(f"Vector search failed: {e}")
                return []
        
        return vector_results
    
    def _apply_metadata_filters(
        self, results: List[Dict[str, Any]], routing_hints: Dict[str, Any]
    ) -> List[Dict[str, Any]]:
        """
        Apply metadata-based filtering to retrieval results.
        
        This method BOOSTS results with matching metadata rather than filtering out
        results without metadata. This ensures we don't lose valuable vector search
        results while still promoting domain-relevant content.
        """
        preferred_domains = routing_hints.get("preferred_domains", [])
        entity_filters = routing_hints.get("entity_filters", {})
        confidence_threshold = routing_hints.get("confidence_threshold", 0.4)  # Lowered from 0.6
        
        if not preferred_domains and not entity_filters:
            return results
        
        logger.info(f"[MetadataFilter] Applying metadata boosting - Domains: {preferred_domains}, "
                   f"Entities: {len(entity_filters)} types, Min confidence: {confidence_threshold}")
        
        processed_results = []
        boosted_count = 0
        low_confidence_kept = 0
        no_metadata_count = 0
        
        for result in results:
            # Get result metadata (may not exist for all results)
            result_domain = result.get("domain", "")
            result_entities = result.get("entities", {})
            result_confidence = result.get("confidence_score")
            
            # Track results without metadata - we keep these!
            has_metadata = result_confidence is not None or result_domain or result_entities
            
            if not has_metadata:
                no_metadata_count += 1
                # Keep results without metadata - they're still valuable vector matches
                processed_results.append(result)
                continue
            
            # For results WITH metadata, only filter if confidence is very low
            if result_confidence is not None and result_confidence < confidence_threshold:
                # Still keep low confidence results but mark them
                low_confidence_kept += 1
                result["low_confidence"] = True
            
            # Calculate relevance boost based on metadata matching
            relevance_boost = 0.0
            
            # Domain matching - stronger boost
            if preferred_domains and result_domain in preferred_domains:
                relevance_boost += 0.25
                logger.debug(f"[MetadataFilter] Domain match boost: {result_domain}")
            
            # Entity matching - check both structured entities and text content
            entity_matches = 0
            text_content = result.get("text", "").lower()
            
            for entity_type, entity_values in entity_filters.items():
                # Check structured entities
                if entity_type in result_entities:
                    result_entity_values = result_entities[entity_type]
                    if isinstance(result_entity_values, list):
                        # Check for any matching entity values
                        if any(ev in result_entity_values for ev in entity_values):
                            entity_matches += 1
                
                # Also check text content for entity mentions
                for entity_value in entity_values:
                    if isinstance(entity_value, str) and entity_value.lower() in text_content:
                        entity_matches += 1
                        break  # Only count once per entity type
            
            if entity_matches > 0:
                relevance_boost += min(entity_matches * 0.1, 0.35)  # Increased cap from 0.3
                logger.debug(f"[MetadataFilter] Entity match boost: {entity_matches} matches")
            
            # Apply boost to result score
            if relevance_boost > 0:
                boosted_count += 1
                original_score = result.get("score", 0.0)
                result["score"] = min(original_score + relevance_boost, 1.0)
                result["metadata_boost"] = relevance_boost
            
            processed_results.append(result)
        
        # Sort by adjusted score
        processed_results.sort(key=lambda x: x.get("score", 0.0), reverse=True)
        
        logger.info(f"[MetadataFilter] Results: {len(processed_results)}/{len(results)} kept "
                   f"({boosted_count} boosted, {no_metadata_count} without metadata, "
                   f"{low_confidence_kept} low confidence kept)")
        
        return processed_results
    
    async def _enrich_with_metadata(
        self, results: List[Dict[str, Any]], tenant_id: str
    ) -> List[Dict[str, Any]]:
        """
        Enrich vector search results with LLM-extracted metadata from ArangoDB.
        
        This method links vector search results (from Weaviate) with their corresponding
        dynamic metadata (from ArangoDB's document_metadata collection) using chunk_id -> event_id mapping.
        """
        if not self.orchestrator.arango:
            logger.warning("[MetadataEnrich] ArangoDB not available, skipping enrichment")
            return results
        
        try:
            enriched_results = []
            enriched_count = 0
            
            for result in results:
                chunk_id = result.get("chunk_id")
                if not chunk_id:
                    # No chunk_id, keep result as-is
                    enriched_results.append(result)
                    continue
                
                # Query ArangoDB to get document metadata for this chunk
                # Support both new structure (main_topics, key_entities) and legacy (topics, entities)
                aql_query = """
                FOR chunk IN chunk_metadata
                    FILTER chunk.chunk_id == @chunk_id
                    FILTER chunk.tenant_id == @tenant_id OR NOT HAS(chunk, 'tenant_id')
                    LIMIT 1
                    FOR doc IN document_metadata
                        FILTER doc.event_id == chunk.document_id
                        LIMIT 1
                        LET domain_value = IS_OBJECT(doc.domain) ? doc.domain.value : doc.domain
                        LET type_value = IS_OBJECT(doc.document_type) ? doc.document_type.value : doc.document_type
                        LET main_topics_value = doc.main_topics != null ? doc.main_topics : doc.topics
                        LET key_entities_value = doc.key_entities != null ? doc.key_entities : doc.entities
                        RETURN {
                            domain: domain_value,
                            document_type: type_value,
                            main_topics: main_topics_value,
                            sub_topics: doc.sub_topics,
                            key_entities: key_entities_value,
                            confidence_overall: doc.confidence_overall != null ? doc.confidence_overall : doc.confidence_score,
                            language: IS_OBJECT(doc.language) ? doc.language.value : doc.language,
                            extraction_method: doc.extraction_method,
                            summary: doc.summary
                        }
                """
                
                try:
                    metadata_results = await asyncio.to_thread(
                        lambda: list(self.orchestrator.arango.aql.execute(
                            aql_query,
                            bind_vars={
                                "chunk_id": chunk_id,
                                "tenant_id": tenant_id
                            }
                        ))
                    )
                    
                    if metadata_results:
                        # Enrich result with NEW metadata structure
                        metadata = metadata_results[0]
                        result.update({
                            "domain": metadata.get("domain"),
                            "document_type": metadata.get("document_type"),
                            "main_topics": metadata.get("main_topics", []),
                            "sub_topics": metadata.get("sub_topics", []),
                            "key_entities": metadata.get("key_entities", []),
                            "confidence_score": metadata.get("confidence_overall"),
                            "language": metadata.get("language"),
                            "extraction_method": metadata.get("extraction_method"),
                            "summary": metadata.get("summary"),
                            "metadata_enriched": True
                        })
                        enriched_count += 1
                        logger.debug(f"[MetadataEnrich] Enriched chunk {chunk_id[:20]}... with domain={metadata.get('domain')}")
                    else:
                        logger.debug(f"[MetadataEnrich] No metadata found for chunk {chunk_id[:20]}...")
                
                except Exception as e:
                    logger.warning(f"[MetadataEnrich] Failed to enrich chunk {chunk_id}: {e}")
                
                enriched_results.append(result)
            
            logger.info(f"[MetadataEnrich] Enriched {enriched_count}/{len(results)} results with ML metadata from ArangoDB")
            return enriched_results
            
        except Exception as e:
            logger.error(f"[MetadataEnrich] Metadata enrichment failed: {e}")
            return results
    
    async def _perform_vector_search(self, query: str, tenant_id: str, acl_level: str, top_k: int) -> List[Dict[str, Any]]:
        """Perform vector similarity search in Weaviate"""
        try:
            if not self.orchestrator.weaviate:
                logger.warning("Weaviate client not available")
                return []
            
            # Get embeddings function
            from llm_service.exports import get_embeddings_function
            from llm_service.core.cache_manager import get_cache_manager
            
            embeddings_func = get_embeddings_function()
            
            if not embeddings_func:
                logger.error("Embeddings function not available")
                return []
            
            # Generate query embedding
            try:
                # Try to get cached embedding first (saves ~0.5s)
                cache_manager = get_cache_manager()
                
                import xxhash
                query_hash = xxhash.xxh64(query.lower().strip().encode()).hexdigest()
                query_vector = cache_manager.get_cached_embedding(query_hash)
                if query_vector:
                    logger.info(f"Using cached embedding for query (saved API call)")
                else:
                    logger.info(f"Generating embedding for query: '{query[:50]}...'")
                    query_vector = await embeddings_func.aembed_query(query)
                    logger.info(f"Generated query embedding with {len(query_vector)} dimensions")
                    
                    # Cache for future use
                    cache_manager.cache_embedding(query_hash, query_vector)
            except Exception as e:
                logger.error(f"Failed to generate query embedding: {e}")
                return []
            
            # Resolve the collection name through collection registry
            try:
                # Use default collection for now - should be resolved through router
                collection_name = "DocChunk"  # This is the actual collection name in Weaviate
                logger.debug(f"Using collection: {collection_name}")
                collection = self.orchestrator.weaviate.collections.get(collection_name)
            except Exception as e:
                logger.error(f"Failed to get collection {collection_name}: {e}")
                return []
            
            # Build where filter for tenant_id and acl_level
            from weaviate.classes.query import Filter
            
            where_filter = Filter.by_property("tenant_id").equal(tenant_id)
            logger.debug(f"Applying filter for tenant_id: {tenant_id}")
            
            # Perform vector search with performance monitoring
            logger.debug(f"Performing vector search with query vector of {len(query_vector)} dimensions, top_k={top_k}")
            logger.debug(f"Tenant filter would be: {where_filter}")
            
            import time
            search_start = time.time()
            
            response = await asyncio.to_thread(
                lambda: collection.query.near_vector(
                    near_vector=query_vector,
                    limit=top_k,
                    return_metadata=["distance", "score"]
                )
            )
            
            search_duration = time.time() - search_start
            logger.info(f"[PERF] GraphAugmented vector search completed in {search_duration:.3f}s for {len(response.objects)} results")
            
            # Convert results to expected format
            results = []
            for obj in response.objects:
                result = {
                    "id": str(obj.uuid),
                    "chunk_id": obj.properties.get("chunk_id"),
                    "text": obj.properties.get("text", ""),
                    "summary": obj.properties.get("summary", ""),
                    "topic": obj.properties.get("topic", ""),
                    "device": obj.properties.get("device", ""),
                    "pdf_name": obj.properties.get("pdf_name", ""),
                    "page_number": obj.properties.get("page_number", 0),
                    "tenant_id": obj.properties.get("tenant_id", ""),
                    "acl_level": obj.properties.get("acl_level", ""),
                    "score": getattr(obj.metadata, "score", 0.0),
                    "distance": getattr(obj.metadata, "distance", 1.0),
                    "source": "vector",
                    "result_type": "vector_search"
                }
                results.append(result)
            
            logger.info(f"Vector search completed: {len(results)} results found for tenant {tenant_id}")
            if results:
                logger.info(f"Sample result: {results[0].get('text', '')[:100]}...")
            return results
            
        except Exception as e:
            logger.error(f"Vector search error: {e}")
            return []
    
    async def _expand_with_graph_context(self, 
                                       vector_results: List[Dict[str, Any]], 
                                       tenant_id: str) -> List[Dict[str, Any]]:
        """Expand results using graph relationships"""
        try:
            if not self.orchestrator.arango:
                return []
            
            expanded_results = []
            
            for result in vector_results:
                chunk_id = result.get("chunk_id") or result.get("id")
                if not chunk_id:
                    continue
                
                # Query for related chunks through relationships (not graph traversal)
                # Since relationships use source_id/target_id instead of _from/_to
                aql_query = """
                FOR rel IN @@rel_collection
                    FILTER rel.source_id == @chunk_id OR rel.target_id == @chunk_id
                    FILTER rel.relationship_type IN ["semantically_similar", "contains_chunk", "references"]
                    AND rel.confidence >= 0.6
                    LET related_chunk_id = (rel.source_id == @chunk_id ? rel.target_id : rel.source_id)
                    FOR chunk IN @@chunk_collection
                        FILTER chunk.chunk_id == related_chunk_id
                        LIMIT 5
                        RETURN {
                            chunk: chunk,
                            relationship: rel,
                            path_distance: 1,
                            original_chunk_id: @chunk_id
                        }
                """
                
                try:
                    arango_results = await asyncio.to_thread(
                        lambda: list(self.orchestrator.arango.aql.execute(
                            aql_query,
                            bind_vars={
                                "@rel_collection": "relationship_metadata",
                                "@chunk_collection": "chunk_metadata",
                                "chunk_id": chunk_id  # Use plain chunk_id without collection prefix
                            }
                        ))
                    )
                    
                    for arango_result in arango_results:
                        chunk_data = arango_result.get("chunk", {})
                        relationship = arango_result.get("relationship", {})
                        
                        expanded_result = {
                            "chunk_id": chunk_data.get("chunk_id"),
                            "text": chunk_data.get("text", ""),
                            "content_type": chunk_data.get("content_type", "text"),
                            "source": "graph_expansion",
                            "score": relationship.get("confidence", 0.5),
                            "relationship_type": relationship.get("relationship_type"),
                            "path_distance": arango_result.get("path_distance", 1),
                            "original_result": chunk_id,
                            "metadata": chunk_data
                        }
                        
                        expanded_results.append(expanded_result)
                        
                except Exception as e:
                    logger.warning(f"Graph expansion failed for chunk {chunk_id}: {e}")
            
            logger.info(f"Graph expansion added {len(expanded_results)} related chunks")
            return expanded_results
            
        except Exception as e:
            logger.error(f"Graph context expansion failed: {e}")
            return []
    
    async def _get_document_context(self, 
                                  results: List[Dict[str, Any]], 
                                  tenant_id: str) -> List[Dict[str, Any]]:
        """Get document-level context for better understanding"""
        try:
            if not self.orchestrator.arango:
                return []
            
            document_contexts = []
            seen_documents = set()
            
            for result in results:
                chunk_id = result.get("chunk_id")
                if not chunk_id:
                    continue
                
                # Get document metadata for this chunk
                aql_query = """
                FOR chunk IN @@chunk_collection
                    FILTER chunk.chunk_id == @chunk_id
                    FOR doc IN @@doc_collection
                        FILTER doc.event_id == chunk.document_id
                        LIMIT 1
                        RETURN {
                            document: doc,
                            chunk: chunk
                        }
                """
                try:
                    doc_results = await asyncio.to_thread(
                        lambda: list(self.orchestrator.arango.aql.execute(
                            aql_query,
                            bind_vars={
                                "@chunk_collection": "chunk_metadata",
                                "@doc_collection": "document_metadata",
                                "chunk_id": chunk_id
                            }
                        ))
                    )
                    
                    for doc_result in doc_results:
                        doc_data = doc_result.get("document", {})
                        doc_id = doc_data.get("event_id")
                        
                        if doc_id not in seen_documents:
                            seen_documents.add(doc_id)
                            
                            document_context = {
                                "document_id": doc_id,
                                "title": doc_data.get("document_title", ""),
                                "summary": doc_data.get("document_summary", ""),
                                "content_types": doc_data.get("content_types", []),
                                "total_chunks": doc_data.get("total_chunks", 0),
                                "quality_scores": doc_data.get("quality_scores", {}),
                                "source": "document_context",
                                "score": 0.8,  # High score for document context
                                "related_chunk": chunk_id
                            }
                            
                            document_contexts.append(document_context)
                    
                except Exception as e:
                    logger.warning(f"Document context retrieval failed for chunk {chunk_id}: {e}")
            
            logger.info(f"Retrieved {len(document_contexts)} document contexts")
            return document_contexts
            
        except Exception as e:
            logger.error(f"Document context retrieval failed: {e}")
            return []
    
    def _combine_and_rank_results(self, 
                                vector_results: List[Dict[str, Any]],
                                expanded_results: List[Dict[str, Any]],
                                document_contexts: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Combine ranked lists using Reciprocal Rank Fusion."""
        try:
            for result in vector_results:
                result["result_type"] = "primary_vector"
            for result in expanded_results:
                result["result_type"] = "graph_expanded"
            for result in document_contexts:
                result["result_type"] = "document_context"

            # Graph results keep distance ordering so RRF ranks closer hops higher
            ordered_expanded = sorted(
                expanded_results, key=lambda r: r.get("path_distance", 1)
            )

            ranked_lists = [
                lst for lst in (vector_results, ordered_expanded, document_contexts) if lst
            ]
            if not ranked_lists:
                return []

            return reciprocal_rank_fusion(ranked_lists, top_n=20)

        except Exception as e:
            logger.error(f"Result combination and ranking failed: {e}")
            return vector_results


class ContentTypeRouter:
    """Route queries to appropriate retrieval strategies based on content type"""
    
    def __init__(self, orchestrator):
        self.orchestrator = orchestrator
        self.name = "ContentTypeRouter"
    
    async def run(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """Route query based on detected content type preferences"""
        try:
            query = context.get("query", "")
            plan = context.get("plan", {})
            
            # Detect query intent and preferred content types
            content_preferences = self._detect_content_preferences(query)
            
            # Update plan with content type routing
            plan["content_type_preferences"] = content_preferences
            plan["routing_strategy"] = self._determine_routing_strategy(content_preferences)
            
            context["plan"] = plan
            context["content_routing_applied"] = True
            
            logger.info(f"Content routing: preferences={content_preferences}, strategy={plan['routing_strategy']}")
            return context
            
        except Exception as e:
            logger.error(f"Content type routing failed: {e}")
            return context
    
    def _detect_content_preferences(self, query: str) -> List[str]:
        """Detect preferred content types from query"""
        query_lower = query.lower()
        preferences = []
        
        # Technical content indicators
        technical_keywords = ["configure", "protocol", "interface", "command", "error", "procedure", "setup"]
        if any(kw in query_lower for kw in technical_keywords):
            preferences.append("technical")
        
        # Structured content indicators
        structured_keywords = ["table", "list", "specification", "parameters", "values", "options"]
        if any(kw in query_lower for kw in structured_keywords):
            preferences.append("structured")
        
        # Mixed content as default
        if not preferences:
            preferences.append("mixed")
        
        return preferences
    
    def _determine_routing_strategy(self, content_preferences: List[str]) -> str:
        """Determine retrieval strategy based on content preferences"""
        if "technical" in content_preferences:
            return "technical_focused"
        elif "structured" in content_preferences:
            return "structured_focused"
        else:
            return "balanced"


class MultimodalRetrieval:
    """Handle retrieval across different content modalities"""
    
    def __init__(self, orchestrator):
        self.orchestrator = orchestrator
        self.name = "MultimodalRetrieval"
    
    async def run(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """Execute multimodal retrieval with vector search and metadata-aware filtering"""
        try:
            plan = context.get("plan", {})
            query = context.get("query", "")
            tenant_id = plan.get("tenant_id", "default")
            top_k = plan.get("top_k", 6)
            
            # Get metadata routing hints
            metadata_routing = context.get("metadata_routing", {})
            routing_hints = context.get("routing_hints", {})
            
            if metadata_routing.get("metadata_available"):
                logger.info(f"[MetadataAware] MultimodalRetrieval executing with metadata filtering")
                logger.info(f"[MetadataAware] Domains: {metadata_routing.get('matched_domains', [])}")
                logger.info(f"[MetadataAware] Entities: {list(metadata_routing.get('relevant_entities', {}).keys())}")
            else:
                logger.info(f"MultimodalRetrieval executing vector search for: '{query[:50]}...'")
            
            # Perform vector search directly
            vector_results = []
            if query and self.orchestrator.weaviate:
                try:
                    # Get embeddings function
                    from llm_service.exports import get_embeddings_function
                    from llm_service.core.cache_manager import get_cache_manager
                    
                    embeddings_func = get_embeddings_function()
                    
                    if embeddings_func:
                        # Try to get cached embedding first (saves ~0.5s)
                        cache_manager = get_cache_manager()
                        
                        import xxhash
                        query_hash = xxhash.xxh64(query.lower().strip().encode()).hexdigest()
                        query_vector = cache_manager.get_cached_embedding(query_hash)
                        if query_vector:
                            logger.info(f"Using cached embedding for query (saved API call)")
                        else:
                            # Generate query embedding
                            query_vector = await embeddings_func.aembed_query(query)
                            logger.info(f"Generated embedding with {len(query_vector)} dimensions")
                            
                            # Cache for future use
                            cache_manager.cache_embedding(query_hash, query_vector)
                        
                        # Get collection and perform search
                        collection = self.orchestrator.weaviate.collections.get("DocChunk")
                        
                        # Build filters with metadata awareness
                        from weaviate.classes.query import Filter
                        where_filter = Filter.by_property("tenant_id").equal(tenant_id)
                        
                        # Add domain filtering if metadata routing provided domains
                        if routing_hints.get("use_metadata_filtering"):
                            preferred_domains = routing_hints.get("preferred_domains", [])
                            confidence_threshold = routing_hints.get("confidence_threshold", 0.6)
                            
                            if preferred_domains:
                                logger.info(f"[MetadataFilter] Adding Weaviate domain filter: {preferred_domains}")
                                try:
                                    # Add domain filter - supports multiple domains with OR
                                    if len(preferred_domains) == 1:
                                        domain_filter = Filter.by_property("domain").equal(preferred_domains[0])
                                        where_filter = where_filter & domain_filter
                                    elif len(preferred_domains) > 1:
                                        # Multiple domains: use contains_any if available, else OR
                                        domain_filter = Filter.by_property("domain").contains_any(preferred_domains)
                                        where_filter = where_filter & domain_filter
                                except Exception as e:
                                    logger.warning(f"[MetadataFilter] Failed to add domain filter, will use post-filtering: {e}")
                            
                            # Add confidence filtering
                            try:
                                confidence_filter = Filter.by_property("confidence_score").greater_or_equal(confidence_threshold)
                                where_filter = where_filter & confidence_filter
                                logger.info(f"[MetadataFilter] Adding confidence filter: >= {confidence_threshold}")
                            except Exception as e:
                                logger.warning(f"[MetadataFilter] Failed to add confidence filter: {e}")
                        
                        # Perform vector search with tenant filtering
                        # Optimized: Reduced over-fetching from 2x to 1.3x (saves time)
                        fetch_multiplier = 1.3 if routing_hints.get("use_metadata_filtering") else 1.0
                        fetch_limit = max(top_k, int(top_k * fetch_multiplier))
                        
                        logger.debug(f"Applying filter: {where_filter}")
                        logger.debug(f"Vector search: fetching {fetch_limit} results (top_k={top_k})")
                        
                        import time
                        search_start = time.time()
                        
                        response = await asyncio.to_thread(
                            lambda: collection.query.near_vector(
                                near_vector=query_vector,
                                limit=fetch_limit,
                                return_metadata=["distance", "score"],
                                filters=where_filter
                            )
                        )
                        
                        search_duration = time.time() - search_start
                        logger.info(f"[PERF] Vector search completed in {search_duration:.3f}s for {len(response.objects)} results")
                        
                        # Convert results
                        for obj in response.objects:
                            result = {
                                "id": str(obj.uuid),
                                "chunk_id": obj.properties.get("chunk_id"),
                                "text": obj.properties.get("text", ""),
                                "summary": obj.properties.get("summary", ""),
                                "topic": obj.properties.get("topic", ""),
                                "device": obj.properties.get("device", ""),
                                "pdf_name": obj.properties.get("pdf_name", ""),
                                "page_number": obj.properties.get("page_number", 0),
                                "tenant_id": obj.properties.get("tenant_id", ""),
                                "score": getattr(obj.metadata, "score", 0.0),
                                "distance": getattr(obj.metadata, "distance", 1.0),
                                "source": "vector",
                                "result_type": "multimodal_vector_search"
                            }
                            vector_results.append(result)
                        
                        logger.info(f"Vector search found {len(vector_results)} results")
                        
                        # CRITICAL: Enrich results with ML metadata from ArangoDB
                        if vector_results and self.orchestrator.arango:
                            vector_results = await self._enrich_with_metadata(vector_results, tenant_id)
                        
                        # Apply metadata-based post-filtering and boosting
                        if routing_hints.get("use_metadata_filtering"):
                            vector_results = self._apply_metadata_post_filtering(
                                vector_results, routing_hints, metadata_routing
                            )
                            logger.info(f"After metadata filtering: {len(vector_results)} results")
                        
                except Exception as e:
                    logger.error(f"Vector search failed in MultimodalRetrieval: {e}")
            
            # Add results to context
            context.setdefault("retrieval_results", []).extend(vector_results)
            context["multimodal_results_count"] = len(vector_results)
            
            logger.info(f"Multimodal retrieval completed with {len(vector_results)} results")
            return context
            
        except Exception as e:
            logger.error(f"Multimodal retrieval failed: {e}")
            return context
    
    async def _enrich_with_metadata(
        self, results: List[Dict[str, Any]], tenant_id: str
    ) -> List[Dict[str, Any]]:
        """
        Enrich vector search results with ML-extracted metadata from ArangoDB.
        
        This method links vector search results (from Weaviate) with their corresponding
        ML metadata (from ArangoDB's document_metadata collection) using chunk_id -> event_id mapping.
        """
        if not self.orchestrator.arango:
            logger.warning("[MetadataEnrich] ArangoDB not available, skipping enrichment")
            return results
        
        try:
            enriched_results = []
            enriched_count = 0
            
            for result in results:
                chunk_id = result.get("chunk_id")
                if not chunk_id:
                    # No chunk_id, keep result as-is
                    enriched_results.append(result)
                    continue
                
                # Query ArangoDB to get document metadata for this chunk
                aql_query = """
                FOR chunk IN chunk_metadata
                    FILTER chunk.chunk_id == @chunk_id
                    FILTER chunk.tenant_id == @tenant_id OR NOT HAS(chunk, 'tenant_id')
                    LIMIT 1
                    FOR doc IN document_metadata
                        FILTER doc.event_id == chunk.document_id
                        LIMIT 1
                        RETURN {
                            domain: doc.domain,
                            topics: doc.topics,
                            entities: doc.entities,
                            document_type: doc.document_type,
                            confidence_score: doc.confidence_score,
                            extraction_method: doc.extraction_method
                        }
                """
                
                try:
                    metadata_results = await asyncio.to_thread(
                        lambda: list(self.orchestrator.arango.aql.execute(
                            aql_query,
                            bind_vars={
                                "chunk_id": chunk_id,
                                "tenant_id": tenant_id
                            }
                        ))
                    )
                    
                    if metadata_results:
                        # Enrich result with ML metadata
                        metadata = metadata_results[0]
                        result.update({
                            "domain": metadata.get("domain"),
                            "topics": metadata.get("topics", []),
                            "entities": metadata.get("entities", {}),
                            "document_type": metadata.get("document_type"),
                            "confidence_score": metadata.get("confidence_score"),
                            "extraction_method": metadata.get("extraction_method"),
                            "metadata_enriched": True
                        })
                        enriched_count += 1
                        logger.debug(f"[MetadataEnrich] Enriched chunk {chunk_id[:20]}... with domain={metadata.get('domain')}")
                    else:
                        logger.debug(f"[MetadataEnrich] No metadata found for chunk {chunk_id[:20]}...")
                
                except Exception as e:
                    logger.warning(f"[MetadataEnrich] Failed to enrich chunk {chunk_id}: {e}")
                
                enriched_results.append(result)
            
            logger.info(f"[MetadataEnrich] Enriched {enriched_count}/{len(results)} results with ML metadata from ArangoDB")
            return enriched_results
            
        except Exception as e:
            logger.error(f"[MetadataEnrich] Metadata enrichment failed: {e}")
            return results
    
    def _apply_metadata_post_filtering(
        self,
        results: List[Dict[str, Any]],
        routing_hints: Dict[str, Any],
        metadata_routing: Dict[str, Any]
    ) -> List[Dict[str, Any]]:
        """
        Apply metadata-based score boosting to results.
        
        This method BOOSTS scores rather than filtering out results:
        1. Boosts scores for results matching preferred domains
        2. Boosts scores for results containing relevant entities
        3. Re-ranks results based on metadata relevance
        4. Keeps ALL results to maximize context availability
        """
        preferred_domains = routing_hints.get("preferred_domains", [])
        entity_filters = routing_hints.get("entity_filters", {})
        
        logger.info(f"[MetadataFilter] Post-filtering with domains={preferred_domains}, "
                   f"entities={len(entity_filters)} types")
        
        scored_results = []
        boosted_count = 0
        
        for result in results:
            text = result.get("text", "").lower()
            original_score = result.get("score", 0.0)
            metadata_boost = 0.0
            match_reasons = []
            
            # Domain matching boost - increased for consistency
            result_domain = result.get("domain", "")
            if result_domain and result_domain in preferred_domains:
                metadata_boost += 0.25  # Increased from 0.15
                match_reasons.append(f"domain:{result_domain}")
            
            # Entity matching boost - check text content
            for entity_type, entity_values in entity_filters.items():
                entity_matched = False
                for entity_value in entity_values:
                    if isinstance(entity_value, str) and entity_value.lower() in text:
                        if not entity_matched:  # Only count once per entity type
                            metadata_boost += 0.1  # Increased from 0.05
                            match_reasons.append(f"{entity_type}:{entity_value}")
                            entity_matched = True
            
            # Calculate final score
            final_score = min(1.0, original_score + metadata_boost)
            
            # Add metadata information to result
            result["original_score"] = original_score
            result["metadata_boost"] = metadata_boost
            result["final_score"] = final_score
            result["metadata_match_reasons"] = match_reasons
            result["score"] = final_score
            
            if metadata_boost > 0:
                boosted_count += 1
            
            scored_results.append(result)
        
        # Sort by final score
        scored_results.sort(key=lambda x: x.get("final_score", 0.0), reverse=True)
        
        # Log summary
        logger.info(f"[MetadataFilter] Processed {len(scored_results)} results, {boosted_count} boosted")
        
        # Log top matches
        if scored_results:
            top_3 = scored_results[:3]
            for i, res in enumerate(top_3, 1):
                logger.info(f"[MetadataFilter] Top {i}: score={res.get('final_score', 0):.3f}, "
                           f"boost={res.get('metadata_boost', 0):.3f}, "
                           f"matches={res.get('metadata_match_reasons', [])}")
        
        return scored_results
    
    async def _retrieve_by_content_type(self, 
                                      context: Dict[str, Any], 
                                      content_type: str) -> List[Dict[str, Any]]:
        """Retrieve results for specific content type"""
        try:
            query = context.get("query", "")
            plan = context.get("plan", {})
            tenant_id = plan.get("tenant_id", "default")
            
            # This would integrate with the enhanced Weaviate manager
            # to query content-type specific classes
            
            # Mock implementation for now
            results = []
            
            # In real implementation, this would:
            # 1. Query content-type specific Weaviate classes
            # 2. Apply content-type specific filtering
            # 3. Use content-type optimized embeddings
            
            logger.info(f"Retrieved {len(results)} results for content type: {content_type}")
            return results
            
        except Exception as e:
            logger.error(f"Content type retrieval failed for {content_type}: {e}")
            return []


class SemanticReranker:
    """Advanced semantic reranking with multiple scoring factors"""
    
    def __init__(self, orchestrator):
        self.orchestrator = orchestrator
        self.name = "SemanticReranker"
    
    async def run(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """Execute semantic reranking"""
        try:
            query = context.get("query", "")
            results = context.get("retrieval_results", [])
            
            if not results:
                return context
            
            # Apply semantic reranking
            reranked_results = await self._rerank_results(query, results)
            
            # Update context with reranked results
            context["retrieval_results"] = reranked_results
            context["semantic_reranking_applied"] = True
            
            logger.info(f"Semantic reranking completed for {len(reranked_results)} results")
            return context
            
        except Exception as e:
            logger.error(f"Semantic reranking failed: {e}")
            return context
    
    async def _rerank_results(self, query: str, results: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Rerank results with a cross-encoder, falling back to heuristic scoring.

        The cross-encoder gives true query-document relevance; the heuristic
        factors below only run when the model is unavailable.
        """
        if not results:
            return results

        try:
            reranked = await rerank_with_cross_encoder(
                query, results, content_key="text"
            )
            if reranked and reranked[0].get("cross_encoder_score") is not None:
                return reranked
        except Exception as e:
            logger.warning(f"Cross-encoder rerank unavailable, using heuristics: {e}")

        return await self._heuristic_rerank(query, results)

    async def _heuristic_rerank(self, query: str, results: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Legacy multi-factor heuristic reranking (cross-encoder fallback)."""
        try:
            # Calculate enhanced scores for each result with metadata-aware boosting
            for result in results:
                base_score = result.get("score", 0.5)
                
                # Factor 1: Content type alignment
                content_alignment = self._calculate_content_alignment(query, result)
                
                # Factor 2: Quality score boost
                quality_boost = result.get("chunk_quality_score", 0.5) * 0.2
                
                # Factor 3: Recency factor (if available)
                recency_factor = self._calculate_recency_factor(result)
                
                # Factor 4: Graph centrality (for graph-expanded results)
                centrality_boost = self._calculate_centrality_boost(result)
                
                # NEW Factor 5: Confidence-based boost (from LLM metadata extraction)
                confidence_boost = self._calculate_confidence_boost(result)
                
                # NEW Factor 6: Entity match boost (when query entities match chunk entities)
                entity_boost = self._calculate_entity_match_boost(query, result)
                
                # NEW Factor 7: Topic relevance boost (when topics match query intent)
                topic_boost = self._calculate_topic_relevance_boost(query, result)
                
                # Combine factors with adjusted weights
                enhanced_score = (
                    base_score * 0.50 +         # Reduced from 0.6 to make room for new factors
                    content_alignment * 0.15 +  # Reduced slightly
                    quality_boost +             # 0.1 max (chunk quality)
                    recency_factor * 0.05 +     # Reduced from 0.1
                    centrality_boost +          # 0.1 max (graph connectivity)
                    confidence_boost +          # NEW: 0.1 max (metadata confidence)
                    entity_boost +              # NEW: 0.15 max (entity matching)
                    topic_boost                 # NEW: 0.1 max (topic relevance)
                )
                
                result["enhanced_score"] = min(enhanced_score, 1.0)  # Cap at 1.0
                result["reranking_factors"] = {
                    "base_score": base_score,
                    "content_alignment": content_alignment,
                    "quality_boost": quality_boost,
                    "recency_factor": recency_factor,
                    "centrality_boost": centrality_boost,
                    "confidence_boost": confidence_boost,
                    "entity_boost": entity_boost,
                    "topic_boost": topic_boost
                }
            
            # Sort by enhanced score
            results.sort(key=lambda x: x.get("enhanced_score", 0), reverse=True)
            
            return results
            
        except Exception as e:
            logger.error(f"Result reranking failed: {e}")
            return results
    
    def _calculate_content_alignment(self, query: str, result: Dict[str, Any]) -> float:
        """Calculate how well content aligns with query intent"""
        content_type = result.get("content_type", "text")
        query_lower = query.lower()
        
        # Simple alignment scoring
        if content_type == "technical" and any(kw in query_lower for kw in ["configure", "protocol", "command"]):
            return 0.3
        elif content_type == "structured" and any(kw in query_lower for kw in ["table", "list", "parameters"]):
            return 0.3
        
        return 0.1  # Default alignment
    
    def _calculate_recency_factor(self, result: Dict[str, Any]) -> float:
        """Calculate recency factor based on processing timestamp"""
        try:
            timestamp_str = result.get("processing_timestamp") or result.get("created_at")
            if not timestamp_str:
                return 0.0
            
            # Simple recency calculation - newer content gets slight boost
            # This is a simplified implementation
            return 0.05  # Small boost for having timestamp
            
        except Exception:
            return 0.0
    
    def _calculate_centrality_boost(self, result: Dict[str, Any]) -> float:
        """Calculate boost based on graph centrality"""
        result_type = result.get("result_type", "")
        
        if result_type == "graph_expanded":
            # Boost for being connected in the graph
            return 0.1
        elif result_type == "document_context":
            # Boost for being document-level context
            return 0.15
        
        return 0.0
    
    def _calculate_confidence_boost(self, result: Dict[str, Any]) -> float:
        """
        Calculate boost based on LLM metadata extraction confidence.
        Higher confidence metadata gets boosted in ranking.
        """
        confidence = result.get("confidence_score")
        if confidence is None:
            return 0.0
        
        # Boost increases with confidence above 0.5
        if confidence >= 0.8:
            return 0.1  # Max boost for high confidence
        elif confidence >= 0.6:
            return 0.05  # Medium boost
        elif confidence >= 0.5:
            return 0.02  # Small boost
        else:
            # Below 0.5 confidence, slight penalty
            return -0.05
    
    def _calculate_entity_match_boost(self, query: str, result: Dict[str, Any]) -> float:
        """
        Calculate boost when query mentions entities found in the chunk.
        Boosts results that contain entities mentioned in the query.
        """
        query_lower = query.lower()
        key_entities = result.get("key_entities", [])
        
        if not key_entities:
            return 0.0
        
        match_count = 0
        high_mention_count = 0
        
        for entity in key_entities:
            if isinstance(entity, dict):
                entity_text = entity.get("text", "").lower()
                entity_mentions = entity.get("mentions", 0)
                
                if entity_text and entity_text in query_lower:
                    match_count += 1
                    # Boost more if entity has many mentions (important entity)
                    if entity_mentions >= 5:
                        high_mention_count += 1
        
        # Calculate boost
        base_boost = min(match_count * 0.05, 0.10)  # Up to 0.10 for 2+ matches
        mention_boost = high_mention_count * 0.025  # Extra boost for important entities
        
        return min(base_boost + mention_boost, 0.15)  # Cap at 0.15
    
    def _calculate_topic_relevance_boost(self, query: str, result: Dict[str, Any]) -> float:
        """
        Calculate boost when chunk topics are relevant to query.
        Matches query keywords against main_topics and sub_topics.
        """
        query_lower = query.lower()
        main_topics = result.get("main_topics", [])
        sub_topics = result.get("sub_topics", [])
        
        if not main_topics and not sub_topics:
            return 0.0
        
        topic_match_score = 0.0
        
        # Check main topics (higher weight)
        for topic in main_topics:
            if isinstance(topic, dict):
                topic_value = topic.get("value", "").lower()
            else:
                topic_value = str(topic).lower()
            
            if topic_value:
                # Check for full match or partial keyword match
                if topic_value in query_lower or any(word in query_lower for word in topic_value.split()):
                    topic_match_score += 0.05  # Boost for main topic match
        
        # Check sub topics (lower weight)
        for topic in sub_topics:
            topic_value = topic.lower() if isinstance(topic, str) else str(topic).lower()
            
            if topic_value and topic_value in query_lower:
                topic_match_score += 0.02  # Smaller boost for sub topic match
        
        return min(topic_match_score, 0.10)  # Cap at 0.10


class ContextAssembler:
    """Assemble final context from multiple retrieval sources"""
    
    def __init__(self, orchestrator):
        self.orchestrator = orchestrator
        self.name = "ContextAssembler"
        self._parent_expander = None

    def _get_parent_expander(self):
        """
        Lazily build the expander so this path matches the LangGraph one.

        Without it, disabling LangGraph would quietly turn small-to-big retrieval
        off: chunks are sized for matching, not for answering, so the legacy path
        would synthesise from symptom-only passages.
        """
        if self._parent_expander is None:
            from ..graph.parent_expansion import ParentExpander

            self._parent_expander = ParentExpander(
                self.orchestrator, self.orchestrator.settings
            )
        return self._parent_expander

    async def run(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """Assemble final context for synthesis"""
        try:
            # Widen the top hits to their parent sections first, so assembly and
            # synthesis both see the full section rather than the matched snippet.
            context = await self._get_parent_expander().expand(context)

            results = context.get("retrieval_results", [])
            query = context.get("query", "")
            
            # Assemble comprehensive context
            assembled_context = self._assemble_context(query, results)
            
            # Update context
            context["assembled_context"] = assembled_context
            context["context_assembly_completed"] = True
            
            logger.info(f"Context assembly completed with {len(assembled_context['sections'])} sections")
            return context
            
        except Exception as e:
            logger.error(f"Context assembly failed: {e}")
            return context
    
    def _assemble_context(self, query: str, results: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Assemble comprehensive context from results"""
        try:
            # Group results by type and content
            primary_chunks = [r for r in results if r.get("result_type") == "primary_vector"]
            expanded_chunks = [r for r in results if r.get("result_type") == "graph_expanded"]
            document_contexts = [r for r in results if r.get("result_type") == "document_context"]
            
            assembled = {
                "query": query,
                "total_sources": len(results),
                "sections": [],
                "metadata": {
                    "primary_chunks": len(primary_chunks),
                    "expanded_chunks": len(expanded_chunks),
                    "document_contexts": len(document_contexts),
                    "assembly_timestamp": datetime.now(timezone.utc).isoformat()
                }
            }
            
            # Add primary content section
            if primary_chunks:
                primary_section = {
                    "type": "primary_content",
                    "title": "Most Relevant Content",
                    "chunks": primary_chunks[:5],  # Limit to top 5
                    "importance": "high"
                }
                assembled["sections"].append(primary_section)
            
            # Add expanded context section
            if expanded_chunks:
                expanded_section = {
                    "type": "related_content", 
                    "title": "Related Context",
                    "chunks": expanded_chunks[:3],  # Limit to top 3
                    "importance": "medium"
                }
                assembled["sections"].append(expanded_section)
            
            # Add document overview section
            if document_contexts:
                doc_section = {
                    "type": "document_overview",
                    "title": "Document Context",
                    "chunks": document_contexts[:2],  # Limit to top 2
                    "importance": "medium"
                }
                assembled["sections"].append(doc_section)
            
            return assembled
            
        except Exception as e:
            logger.error(f"Context assembly failed: {e}")
            return {
                "query": query,
                "sections": [],
                "error": str(e)
            }