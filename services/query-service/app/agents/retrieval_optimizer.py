"""
Parallel retrieval optimization for the Query Service.

This module provides optimized parallel database query execution
to significantly improve query processing performance.
"""

import asyncio
import logging
import time
from typing import Dict, Any, List, Optional, Tuple
from functools import lru_cache
from datetime import datetime

logger = logging.getLogger(__name__)


class ParallelRetrievalOptimizer:
    """
    Optimized parallel retrieval system for enhanced performance.
    
    Key optimizations:
    1. Parallel database queries
    2. Cached embeddings
    3. Optimized result merging
    4. Connection pooling
    """
    
    def __init__(self, orchestrator, max_concurrent: int = 5):
        """
        Initialize the parallel retrieval optimizer.
        
        Args:
            orchestrator: Query orchestrator instance
            max_concurrent: Maximum concurrent database operations
        """
        self.orchestrator = orchestrator
        self.max_concurrent = max_concurrent
        self.semaphore = asyncio.Semaphore(max_concurrent)
        
        # Performance tracking
        self.performance_stats = {
            "parallel_queries": 0,
            "cache_hits": 0,
            "total_time_saved": 0.0
        }
        
        # Embedding cache
        self._embedding_cache = {}
        self._cache_ttl = 3600  # 1 hour
    
    async def execute_parallel_retrieval(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """
        Execute parallel retrieval across all data sources.
        
        Args:
            context: Query processing context
            
        Returns:
            Enhanced context with parallel retrieval results
        """
        start_time = time.time()
        query = context.get("query", "")
        plan = context.get("plan", {})
        tenant_id = plan.get("tenant_id", "default")
        
        logger.info(f"Starting parallel retrieval for query: {query[:50]}...")
        
        # Create parallel tasks
        tasks = []
        
        # Task 1: Vector similarity search
        if plan.get("use_vector", True):
            tasks.append(self._vector_search_task(query, context))
        
        # Task 2: Graph traversal search
        if plan.get("use_graph", False):
            tasks.append(self._graph_search_task(query, context))
        
        # Task 3: Full-text search (OpenSearch)
        if plan.get("use_sparse", False):
            tasks.append(self._fulltext_search_task(query, context))
        
        # Execute all tasks in parallel
        try:
            results = await asyncio.gather(*tasks, return_exceptions=True)
            
            # Process results and handle exceptions
            vector_results = []
            graph_results = []
            fulltext_results = []
            
            for i, result in enumerate(results):
                if isinstance(result, Exception):
                    logger.error(f"Parallel task {i} failed: {result}")
                    continue
                
                if i == 0 and plan.get("use_vector", True):
                    vector_results = result
                elif i == 1 and plan.get("use_graph", False):
                    graph_results = result
                elif i == 2 and plan.get("use_sparse", False):
                    fulltext_results = result
            
            # Merge results intelligently
            merged_results = self._merge_parallel_results(
                vector_results, graph_results, fulltext_results
            )
            
            # Update context
            context["retrieval_results"] = merged_results
            context["parallel_retrieval_stats"] = {
                "vector_count": len(vector_results),
                "graph_count": len(graph_results),
                "fulltext_count": len(fulltext_results),
                "merged_count": len(merged_results),
                "execution_time": time.time() - start_time
            }
            
            self.performance_stats["parallel_queries"] += 1
            self.performance_stats["total_time_saved"] += max(0, 5.0 - (time.time() - start_time))
            
            logger.info(f"Parallel retrieval completed in {time.time() - start_time:.3f}s")
            return context
            
        except Exception as e:
            logger.error(f"Parallel retrieval failed: {e}")
            # Fallback to sequential execution
            return await self._fallback_sequential_retrieval(context)
    
    async def _vector_search_task(self, query: str, context: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Execute vector similarity search task."""
        async with self.semaphore:
            try:
                # Get cached embedding or generate new one
                embedding = await self._get_cached_embedding(query)
                
                if not self.orchestrator.weaviate:
                    return []
                
                plan = context.get("plan", {})
                tenant_id = plan.get("tenant_id", "default")
                top_k = plan.get("top_k", 6)
                
                # Use default collection
                collection_name = "DocChunk"
                collection = self.orchestrator.weaviate.collections.get(collection_name)
                
                # Build filters with metadata awareness
                from weaviate.classes.query import Filter
                where_filter = Filter.by_property("tenant_id").equal(tenant_id)
                
                # Extract routing hints from context for metadata filtering
                routing_hints = context.get("routing_hints", {})
                if routing_hints.get("use_metadata_filtering"):
                    preferred_domains = routing_hints.get("preferred_domains", [])
                    confidence_threshold = routing_hints.get("confidence_threshold", 0.6)
                    
                    # Add domain filter
                    if preferred_domains:
                        logger.info(f"[ParallelRetrieval] Adding domain filter: {preferred_domains}")
                        try:
                            if len(preferred_domains) == 1:
                                domain_filter = Filter.by_property("domain").equal(preferred_domains[0])
                                where_filter = where_filter & domain_filter
                            elif len(preferred_domains) > 1:
                                domain_filter = Filter.by_property("domain").contains_any(preferred_domains)
                                where_filter = where_filter & domain_filter
                        except Exception as e:
                            logger.warning(f"[ParallelRetrieval] Failed to add domain filter: {e}")
                    
                    # Add confidence filter
                    try:
                        confidence_filter = Filter.by_property("confidence_score").greater_or_equal(confidence_threshold)
                        where_filter = where_filter & confidence_filter
                        logger.info(f"[ParallelRetrieval] Adding confidence filter: >= {confidence_threshold}")
                    except Exception as e:
                        logger.warning(f"[ParallelRetrieval] Failed to add confidence filter: {e}")
                
                # Perform vector search with filters
                response = collection.query.near_vector(
                    near_vector=embedding,
                    limit=top_k * 2,  # Get more results for better ranking
                    return_metadata=["distance", "score"],
                    filters=where_filter
                )
                
                # Convert to standard format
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
                        "score": getattr(obj.metadata, "score", 0.0),
                        "distance": getattr(obj.metadata, "distance", 1.0),
                        "source": "vector_parallel",
                        "result_type": "vector_search"
                    }
                    results.append(result)
                
                logger.debug(f"Vector search returned {len(results)} results")
                return results
                
            except Exception as e:
                logger.error(f"Vector search task failed: {e}")
                return []
    
    async def _graph_search_task(self, query: str, context: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Execute graph traversal search task."""
        async with self.semaphore:
            try:
                if not self.orchestrator.arango:
                    return []
                
                # Get entities from query understanding
                parsed = context.get("parsed", {})
                device = parsed.get("device")
                topic = parsed.get("topic")
                
                if not device and not topic:
                    return []
                
                # Optimized AQL query for graph search
                aql_query = """
                FOR doc IN document_metadata
                    FILTER doc.device == @device OR doc.topic == @topic
                    FOR chunk IN chunk_metadata
                        FILTER chunk.document_id == doc.event_id
                        SORT chunk.chunk_quality_score DESC
                        LIMIT @limit
                        RETURN {
                            chunk_id: chunk.chunk_id,
                            text: chunk.text,
                            device: doc.device,
                            topic: doc.topic,
                            score: chunk.chunk_quality_score,
                            source: "graph_parallel"
                        }
                """
                
                results = list(self.orchestrator.arango.aql.execute(
                    aql_query,
                    bind_vars={
                        "device": device,
                        "topic": topic,
                        "limit": 10
                    }
                ))
                
                logger.debug(f"Graph search returned {len(results)} results")
                return results
                
            except Exception as e:
                logger.error(f"Graph search task failed: {e}")
                return []
    
    async def _fulltext_search_task(self, query: str, context: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Execute full-text search task."""
        async with self.semaphore:
            try:
                if not self.orchestrator.os:
                    return []
                
                plan = context.get("plan", {})
                tenant_id = plan.get("tenant_id", "default")
                
                # OpenSearch query
                search_body = {
                    "query": {
                        "bool": {
                            "must": [
                                {"match": {"text": query}},
                                {"term": {"tenant_id": tenant_id}}
                            ]
                        }
                    },
                    "size": 10,
                    "_source": ["chunk_id", "text", "device", "topic", "score"]
                }
                
                response = self.orchestrator.os.search(
                    index="document_chunks",
                    body=search_body
                )
                
                results = []
                for hit in response.get("hits", {}).get("hits", []):
                    source = hit["_source"]
                    result = {
                        "chunk_id": source.get("chunk_id"),
                        "text": source.get("text", ""),
                        "device": source.get("device", ""),
                        "topic": source.get("topic", ""),
                        "score": hit["_score"],
                        "source": "fulltext_parallel",
                        "result_type": "fulltext_search"
                    }
                    results.append(result)
                
                logger.debug(f"Full-text search returned {len(results)} results")
                return results
                
            except Exception as e:
                logger.error(f"Full-text search task failed: {e}")
                return []
    
    async def _get_cached_embedding(self, query: str) -> List[float]:
        """
        Get cached query embedding or generate new one.
        
        Args:
            query: Query string
            
        Returns:
            Query embedding vector
        """
        cache_key = f"embedding:{hash(query)}"
        current_time = time.time()
        
        # Check cache
        if cache_key in self._embedding_cache:
            embedding, timestamp = self._embedding_cache[cache_key]
            if current_time - timestamp < self._cache_ttl:
                self.performance_stats["cache_hits"] += 1
                return embedding
        
        # Generate new embedding
        try:
            from llm_service.exports import get_embeddings_function
            embeddings_func = get_embeddings_function()
            
            if embeddings_func:
                embedding = await embeddings_func.aembed_query(query)
                # Cache the result
                self._embedding_cache[cache_key] = (embedding, current_time)
                return embedding
            else:
                logger.error("Embeddings function not available")
                return []
                
        except Exception as e:
            logger.error(f"Failed to generate embedding: {e}")
            return []
    
    def _merge_parallel_results(self, 
                              vector_results: List[Dict[str, Any]],
                              graph_results: List[Dict[str, Any]],
                              fulltext_results: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Intelligently merge results from parallel searches.
        
        Args:
            vector_results: Results from vector search
            graph_results: Results from graph search
            fulltext_results: Results from full-text search
            
        Returns:
            Merged and ranked results
        """
        all_results = []
        seen_chunks = set()
        
        # Add vector results with highest priority
        for result in vector_results:
            chunk_id = result.get("chunk_id")
            if chunk_id and chunk_id not in seen_chunks:
                result["final_score"] = result.get("score", 0.5) * 1.0  # Full weight
                result["merge_source"] = "vector_primary"
                all_results.append(result)
                seen_chunks.add(chunk_id)
        
        # Add graph results with medium priority
        for result in graph_results:
            chunk_id = result.get("chunk_id")
            if chunk_id and chunk_id not in seen_chunks:
                result["final_score"] = result.get("score", 0.5) * 0.8  # Slight penalty
                result["merge_source"] = "graph_secondary"
                all_results.append(result)
                seen_chunks.add(chunk_id)
        
        # Add full-text results with lower priority
        for result in fulltext_results:
            chunk_id = result.get("chunk_id")
            if chunk_id and chunk_id not in seen_chunks:
                # Normalize OpenSearch scores
                normalized_score = min(result.get("score", 0) / 10.0, 1.0)
                result["final_score"] = normalized_score * 0.6  # Lower weight
                result["merge_source"] = "fulltext_tertiary"
                all_results.append(result)
                seen_chunks.add(chunk_id)
        
        # Sort by final score and limit results
        all_results.sort(key=lambda x: x.get("final_score", 0), reverse=True)
        
        # Return top results
        max_results = 20
        return all_results[:max_results]
    
    async def _fallback_sequential_retrieval(self, context: Dict[str, Any]) -> Dict[str, Any]:
        """Fallback to sequential retrieval if parallel fails."""
        logger.warning("Falling back to sequential retrieval")
        
        # Simple sequential execution
        vector_results = await self._vector_search_task(context.get("query", ""), context)
        context["retrieval_results"] = vector_results
        context["fallback_used"] = True
        
        return context
    
    def get_performance_stats(self) -> Dict[str, Any]:
        """Get performance statistics."""
        return {
            **self.performance_stats,
            "cache_size": len(self._embedding_cache),
            "average_time_saved": (
                self.performance_stats["total_time_saved"] / 
                max(1, self.performance_stats["parallel_queries"])
            )
        }
    
    def clear_cache(self):
        """Clear embedding cache."""
        self._embedding_cache.clear()
        logger.info("Embedding cache cleared")
