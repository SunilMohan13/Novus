"""
Query orchestrator service for the Novus platform.

This module provides comprehensive query orchestration with multi-database integration,
enhanced retrieval capabilities, and intelligent response synthesis for RAG systems.
"""

import asyncio
import logging
from datetime import datetime
from typing import Dict, Any, List, Optional
from urllib.parse import urlparse

import weaviate
from arango import ArangoClient

from ..config import Settings
from ..agents.query_analyzer import QueryUnderstandingAgent
from llm_service.exports import get_llm
from ..agents.metadata_aware_router import MetadataAwareQueryRouter
from ..agents.retrieval_agents import (
    GraphAugmentedRetrieval,
    ContentTypeRouter,
    MultimodalRetrieval,
    SemanticReranker,
    ContextAssembler
)

# Import shared utilities
from ..utils.shared_imports import (
    BaseServiceException,
    ExternalServiceException,
    PrometheusMetrics,
    get_weaviate_auth,
)

# Constants
ERROR_MESSAGE = "I apologize, but I encountered an error while processing your query."

logger = logging.getLogger(__name__)


class Orchestrator:
    """
    Query orchestrator for comprehensive RAG processing.
    
    Manages multi-database integration, enhanced retrieval pipelines, and
    intelligent response synthesis with comprehensive error handling and
    performance monitoring.
    
    Attributes:
        settings: Service configuration settings
        metrics: Optional Prometheus metrics instance
        weaviate: Weaviate vector database client
        arango: ArangoDB graph database client
    """
    
    def __init__(self, settings: Settings, metrics: Optional[PrometheusMetrics] = None):
        """
        Initialize the query orchestrator.
        
        Args:
            settings: Service configuration settings
            metrics: Optional Prometheus metrics instance for instrumentation
        """
        self.settings = settings
        self.metrics = metrics
        
        # Database clients
        self.weaviate = None
        self.arango = None
        
        # Enhanced agents for comprehensive RAG
        self._enhanced_pipeline: List[Any] = []
        
        # Enhanced retrieval components
        self.graph_retrieval = None
        self.content_router = None
        self.multimodal_retrieval = None
        self.semantic_reranker = None
        self.context_assembler = None
        
        # Parallel retrieval optimizer
        self.parallel_optimizer = None
        
        # Query result cache (Redis when available, otherwise in-memory fallback)
        self.redis_cache = None
        # Short-term conversation memory, enabling follow-up questions to be understood.
        self.conversation_memory = None
        self.query_cache: Dict[str, tuple[Dict[str, Any], float]] = {}
        self.query_cache_ttl = settings.cache_ttl  # From config (default: 3600s)
        self.query_cache_hits = 0
        self.query_cache_misses = 0

        # LangGraph execution engine
        self.langgraph_engine = None
        
        # Performance tracking
        self.query_stats = {
            "total_queries": 0,
            "successful_queries": 0,
            "failed_queries": 0,
            "average_response_time": 0.0
        }

    async def initialize(self):
        """Initialize orchestrator with enhanced retrieval capabilities"""
        # Initialize Weaviate v4 client
        parsed = urlparse(self.settings.weaviate_url)
        host = parsed.hostname or "weaviate"
        port = parsed.port or 8080
        try:
            self.weaviate = weaviate.connect_to_custom(
                http_host=host,
                http_port=port,
                http_secure=False,
                grpc_host=host,
                grpc_port=50051,
                grpc_secure=False,
                auth_credentials=get_weaviate_auth(
                    getattr(self.settings, "weaviate_api_key", None)
                ),
            )
        except Exception:
            self.weaviate = None
        
        self.arango = ArangoClient(hosts=self.settings.arango_url).db(
            self.settings.arango_database, 
            username=self.settings.arango_username, 
            password=self.settings.arango_password
        )
        
        # Build enhanced RAG pipeline with metadata-aware routing
        self._enhanced_pipeline = [
            QueryUnderstandingAgent(),
            MetadataAwareQueryRouter(self),  # NEW: Leverage ML-extracted metadata
            ContentTypeRouter(self),
            GraphAugmentedRetrieval(self),
            MultimodalRetrieval(self),
            SemanticReranker(self),
            ContextAssembler(self)
        ]
        
        # Initialize enhanced retrieval components
        self.metadata_router = MetadataAwareQueryRouter(self)
        self.graph_retrieval = GraphAugmentedRetrieval(self)
        self.content_router = ContentTypeRouter(self)
        self.multimodal_retrieval = MultimodalRetrieval(self)
        self.semantic_reranker = SemanticReranker(self)
        self.context_assembler = ContextAssembler(self)
        
        # Initialize parallel retrieval optimizer
        from ..agents.retrieval_optimizer import ParallelRetrievalOptimizer
        self.parallel_optimizer = ParallelRetrievalOptimizer(self, max_concurrent=5)
        
        # Initialize agent pipeline manager
        from ..agents.pipeline_orchestrator import AgentPipelineManager
        self.pipeline_manager = AgentPipelineManager(self)

        # Initialize Redis-backed cache when configured
        if getattr(self.settings, "redis_url", None):
            try:
                import redis.asyncio as aioredis

                try:
                    from novus_shared.cache import RedisCache
                except ImportError:
                    from cache import RedisCache  # type: ignore

                redis_client = aioredis.from_url(
                    self.settings.redis_url,
                    decode_responses=False,
                )
                self.redis_cache = RedisCache(
                    redis_client,
                    prefix="novus-query",
                    default_ttl=self.settings.cache_ttl,
                )
                logger.info("Redis query cache initialized")

                # Conversation memory shares the connection: it is the same Redis, and a
                # second pool would double connections for a few small keys.
                from .conversation_memory import ConversationMemory

                self.conversation_memory = ConversationMemory(
                    redis_client,
                    max_turns=getattr(self.settings, "conversation_max_turns", 6),
                    ttl_seconds=getattr(self.settings, "conversation_ttl_seconds", 24 * 3600),
                )
                logger.info("Conversation memory initialized (multi-turn follow-ups enabled)")
            except Exception as exc:
                logger.warning("Redis cache unavailable, using in-memory cache: %s", exc)

        if self.conversation_memory is None:
            logger.warning(
                "Conversation memory unavailable (no redis_url); follow-up questions will "
                "be treated as standalone queries"
            )

        # Initialize LangGraph Dynamic Execution Engine
        if self.settings.enable_langgraph:
            from ..graph import DynamicExecutionEngine

            self.langgraph_engine = DynamicExecutionEngine(self, self.settings)
            logger.info("LangGraph DynamicExecutionEngine initialized")
        
        logging.info("Orchestrator initialized with enhanced RAG capabilities, metadata-aware routing, parallel retrieval, and optimized pipeline")

    async def execute(self, plan: Dict[str, Any]) -> Dict[str, Any]:
        """Execute query plan with enhanced RAG pipeline"""
        start_time = datetime.now()
        debug = bool(plan.get("debug"))
        query = plan.get("query", "")
        tenant_id = plan.get("tenant_id", "unknown")
        
        logger.info(f"Executing enhanced query plan for tenant {tenant_id}: debug={debug}")
        logger.debug(f"Query plan: {plan}")
        
        # Check query cache if enabled (saves 100% time for repeat queries)
        if self.settings.enable_query_caching:
            cached_result = await self._get_cached_query_result(query, tenant_id)
            if cached_result:
                logger.info(f"[CACHE HIT] Returning cached result for query: '{query[:50]}...'")
                self.query_cache_hits += 1
                return cached_result
            else:
                logger.debug(f"[CACHE MISS] Processing query: '{query[:50]}...'")
                self.query_cache_misses += 1

        if self.settings.enable_langgraph and self.langgraph_engine:
            try:
                result = await self.langgraph_engine.execute(plan)
                if self.settings.enable_query_caching and result:
                    await self._cache_query_result(query, tenant_id, result)
                return result
            except Exception as exc:
                logger.warning("LangGraph execution failed, falling back to legacy pipeline: %s", exc)
        
        result = await self._execute_enhanced_pipeline(plan, start_time)
        
        # Cache result if enabled
        if self.settings.enable_query_caching and result:
            await self._cache_query_result(query, tenant_id, result)
        
        return result
    
    async def _execute_enhanced_pipeline(self, plan: Dict[str, Any], start_time: datetime) -> Dict[str, Any]:
        """Execute enhanced RAG pipeline with graph-augmented retrieval"""
        try:
            query = plan.get("query", "")
            debug = bool(plan.get("debug"))
            tenant_id = plan.get("tenant_id", "unknown")
            
            logger.info(f"Starting enhanced pipeline for query: '{query[:100]}...'")
            
            context: Dict[str, Any] = {
                "query": query, 
                "plan": plan, 
                "trace": [], 
                "retrieval_results": [],
                "pipeline_type": "enhanced"
            }
            
            # Use pipeline manager execution
            if (self.pipeline_manager and 
                self.settings.enable_optimized_pipeline and 
                plan.get("enable_optimized_pipeline", True)):
                logger.info("Using agent pipeline manager")
                try:
                    # Execute optimized pipeline (includes parallel retrieval)
                    context = await self.pipeline_manager.execute_optimized_pipeline(context)
                    
                    # Skip traditional pipeline execution
                    logger.info("Pipeline manager execution completed")
                    
                except Exception as e:
                    logger.warning(f"Pipeline manager failed, falling back to traditional: {e}")
                    # Fallback to traditional pipeline execution
                    context = await self._execute_traditional_pipeline(context, plan)
            else:
                # Traditional pipeline execution
                context = await self._execute_traditional_pipeline(context, plan)
            
            # Apply fusion and synthesis if we have results
            if context.get("retrieval_results"):
                logger.info(f"Processing retrieval results: {len(context.get('retrieval_results', []))} items")
                try:
                    # Use assembled context if available, otherwise fall back to retrieval results
                    if context.get("assembled_context"):
                        synthesis_input = context["assembled_context"]
                    else:
                        synthesis_input = {"sections": [{"chunks": context["retrieval_results"]}]}
                    
                    # Generate comprehensive answer
                    answer = await self._generate_enhanced_answer(
                        query,
                        synthesis_input,
                        conversation_history=plan.get("conversation_history", ""),
                    )
                    
                except Exception as e:
                    logging.error(f"Enhanced synthesis failed: {e}")
                    answer = ERROR_MESSAGE
            else:
                logger.warning(f"No retrieval results found for query: '{query[:100]}...' for tenant {tenant_id}")
                answer = ("I couldn't find relevant information to answer your query. "
                         "This might be because:\n"
                         "1. The documents haven't been ingested yet\n"
                         "2. The query doesn't match available content\n"
                         "3. There's an issue with the data indexing\n\n"
                         "Please check if the document collection is properly populated.")
            
            total_duration = (datetime.now() - start_time).total_seconds()
            
            result = {
                "results": context.get("retrieval_results", []),
                "synthesis": answer,
                "answer": answer,  # Keep for backward compatibility
                "pipeline_type": "enhanced",
                "retrieval_count": len(context.get("retrieval_results", [])),
                "graph_augmented": context.get("graph_augmented_count", 0),
                "multimodal_results": context.get("multimodal_results_count", 0),
                "semantic_reranking": context.get("semantic_reranking_applied", False),
                "context_assembly": context.get("context_assembly_completed", False),
                "duration": total_duration,
                "trace": context.get("trace", []) if debug else [],
                "assembled_context": context.get("assembled_context") if debug else None,
                "timestamp": start_time.isoformat()
            }
            
            logging.info(f"Enhanced pipeline completed in {total_duration:.3f}s")
            return result
            
        except Exception as e:
            logging.error(f"Enhanced pipeline execution failed: {e}")
            return {
                "results": [],
                "synthesis": "I apologize, but I encountered an error while processing your query.",
                "answer": "I apologize, but I encountered an error while processing your query.",
                "pipeline_type": "enhanced",
                "error": str(e),
                "duration": (datetime.now() - start_time).total_seconds()
            }
    
    async def _execute_traditional_pipeline(self, context: Dict[str, Any], plan: Dict[str, Any]) -> Dict[str, Any]:
        """Execute traditional sequential pipeline as fallback."""
        logger.info("Executing traditional sequential pipeline")
        
        # Use parallel retrieval for better performance
        if (self.parallel_optimizer and 
            self.settings.enable_parallel_retrieval and 
            plan.get("enable_parallel_retrieval", True)):
            logger.info("Using parallel retrieval optimization")
            try:
                context = await self.parallel_optimizer.execute_parallel_retrieval(context)
                
                # Skip retrieval agents if parallel retrieval succeeded
                retrieval_agent_names = ["GraphAugmentedRetrieval", "ContentTypeRouter", "MultimodalRetrieval"]
                filtered_pipeline = [
                    agent for agent in self._enhanced_pipeline 
                    if getattr(agent, "name", agent.__class__.__name__) not in retrieval_agent_names
                ]
                
                logger.info(f"Processing through {len(filtered_pipeline)} optimized pipeline steps")
                pipeline_to_execute = filtered_pipeline
                
            except Exception as e:
                logger.warning(f"Parallel retrieval failed, falling back to sequential: {e}")
                pipeline_to_execute = self._enhanced_pipeline
        else:
            logger.info(f"Processing through {len(self._enhanced_pipeline)} pipeline steps")
            pipeline_to_execute = self._enhanced_pipeline
        
        # Execute pipeline
        for i, agent in enumerate(pipeline_to_execute):
            step_start = datetime.now()
            step_name = getattr(agent, "name", agent.__class__.__name__)
            
            logger.debug(f"Step {i+1}/{len(pipeline_to_execute)}: Starting '{step_name}'")
            
            try:
                context = await agent.run(context)
                step_duration = (datetime.now() - step_start).total_seconds()
                
                context["trace"].append({
                    "step": step_name,
                    "duration": step_duration,
                    "status": "completed",
                    "timestamp": step_start.isoformat()
                })
                
                logger.info(f"Step {i+1}: '{step_name}' completed in {step_duration:.3f}s")
                
                # Log intermediate results for key steps
                if "results" in context:
                    results_count = len(context.get("results", []))
                    logger.debug(f"Step {i+1}: '{step_name}' produced {results_count} results")
                
            except Exception as e:
                logger.error(f"Step {i+1}: '{step_name}' failed: {e}")
                logger.exception(f"Full exception for step '{step_name}':")
                context["trace"].append({
                    "step": step_name,
                    "status": "failed",
                    "error": str(e),
                    "timestamp": step_start.isoformat()
                })
        
        return context
    
    
    async def _generate_enhanced_answer(
        self,
        query: str,
        assembled_context: Dict[str, Any],
        conversation_history: str = "",
    ) -> str:
        """Generate comprehensive answer using assembled context and consolidated LLM provider."""
        try:
            # Use our consolidated LLM provider instead of direct OpenAI
            llm = get_llm()
            if not llm:
                return "LLM service not available for synthesis."
            
            # Build comprehensive prompt from assembled context
            context_text = self._build_context_from_assembly(assembled_context)
            
            # The conversation is supplied for continuity of phrasing only. It is stated
            # explicitly as not being a source of facts, because prior answers are model
            # output: treating them as evidence lets an early mistake harden into a
            # premise that later turns build on.
            history_block = ""
            if conversation_history:
                history_block = f"""
                Earlier conversation (for resolving what the user is referring to, NOT a source of facts):
                {conversation_history}
"""
            
            prompt = f"""Based on the following comprehensive context, provide a clear, detailed, and user-friendly answer to the user's question.
{history_block}
                Context Information:
                {context_text}

                User Question: {query}

                Please provide an answer that:
                1. Directly addresses the question
                2. Uses only the relevant information from the context
                3. Excludes any mention of sources, references, or citations
                4. Is clear and well-structured
                5. Reads as a natural continuation of the conversation above, if any
                6. States plainly when the context does not contain the answer, instead of
                   relying on the earlier conversation to fill the gap

                Answer:"""

            # Use LangChain LLM (supports both Azure and OpenAI)
            try:
                # Sync LangChain clients block the event loop; offload them
                response = await asyncio.to_thread(lambda: llm.invoke(prompt))
                if hasattr(response, 'content'):
                    return response.content
                else:
                    return str(response)
            except Exception as e:
                logging.error(f"LLM synthesis failed: {e}")
                return f"I apologize, but I encountered an error while generating the response: {str(e)}"
            
        except Exception as e:
            logging.error(f"Enhanced answer generation failed: {e}")
            return ERROR_MESSAGE
    
    def _build_context_from_assembly(self, assembled_context: Dict[str, Any]) -> str:
        """Build context text from assembled context structure"""
        try:
            context_parts = []
            sections = assembled_context.get("sections", [])
            
            for section in sections:
                section_title = section.get("title", "Information")
                chunks = section.get("chunks", [])
                
                if chunks:
                    context_parts.append(f"\n## {section_title}")
                    
                    for i, chunk in enumerate(chunks[:3]):  # Limit chunks per section
                        text = chunk.get("text", "")
                        source = chunk.get("source", "unknown")
                        score = chunk.get("score", 0)
                        
                        if text:
                            context_parts.append(f"\n### Source {i+1} ({source}, relevance: {score:.2f})")
                            context_parts.append(text[:500])  # Limit chunk size
            
            return "\n".join(context_parts)
            
        except Exception as e:
            logging.error(f"Context building failed: {e}")
            return "Context assembly error"

    def _get_query_cache_key(self, query: str, tenant_id: str) -> str:
        """Generate cache key for a query"""
        import hashlib
        combined = f"{tenant_id}:{query.lower().strip()}"
        return hashlib.md5(combined.encode()).hexdigest()
    
    async def _get_cached_query_result(self, query: str, tenant_id: str) -> Optional[Dict[str, Any]]:
        """Get cached query result if available and not expired"""
        cache_key = self._get_query_cache_key(query, tenant_id)

        if self.redis_cache:
            try:
                cached = await self.redis_cache.get("query", cache_key)
                if cached is not None:
                    return cached
            except Exception as exc:
                logger.warning("Redis cache get failed: %s", exc)

        if cache_key in self.query_cache:
            result, timestamp = self.query_cache[cache_key]
            import time
            if time.time() - timestamp < self.query_cache_ttl:
                return result
            del self.query_cache[cache_key]

        return None
    
    @staticmethod
    def _is_cacheable_result(result: Dict[str, Any]) -> bool:
        """Only cache successful, non-empty results.

        Caching a 0-result or error response poisons the cache: a later identical
        query returns the empty answer for the whole TTL, hiding recovery once the
        documents are actually indexed. Retrieval count is the source of truth, with
        the results list as a fallback when the count is absent.
        """
        if not result or result.get("error"):
            return False
        count = result.get("retrieval_count")
        if count is None:
            count = len(result.get("results") or [])
        return count > 0

    async def _cache_query_result(self, query: str, tenant_id: str, result: Dict[str, Any]):
        """Cache a query result for future reuse"""
        import time

        if not self._is_cacheable_result(result):
            logger.debug(
                "Skipping cache for empty/error result: '%s...'", query[:50]
            )
            return

        cache_key = self._get_query_cache_key(query, tenant_id)

        if self.redis_cache:
            try:
                await self.redis_cache.set(
                    "query",
                    cache_key,
                    result,
                    ttl=self.query_cache_ttl,
                )
                return
            except Exception as exc:
                logger.warning("Redis cache set failed, using in-memory fallback: %s", exc)

        max_cache_size = 500
        if len(self.query_cache) >= max_cache_size:
            sorted_entries = sorted(
                self.query_cache.items(),
                key=lambda x: x[1][1]
            )
            num_to_remove = max_cache_size // 10
            for key, _ in sorted_entries[:num_to_remove]:
                del self.query_cache[key]
            logger.info(f"Query cache cleanup: removed {num_to_remove} entries")

        self.query_cache[cache_key] = (result, time.time())
        logger.debug(f"Cached query result: '{query[:50]}...'")
    
    def get_cache_stats(self) -> Dict[str, Any]:
        """Get query cache statistics"""
        total_requests = self.query_cache_hits + self.query_cache_misses
        hit_rate = self.query_cache_hits / total_requests if total_requests > 0 else 0.0
        
        return {
            "cache_enabled": self.settings.enable_query_caching,
            "cache_backend": "redis" if self.redis_cache else "memory",
            "total_entries": len(self.query_cache),
            "cache_hits": self.query_cache_hits,
            "cache_misses": self.query_cache_misses,
            "hit_rate": hit_rate,
            "ttl_seconds": self.query_cache_ttl
        }
    
    def clear_query_cache(self):
        """Clear the query result cache"""
        self.query_cache.clear()
        self.query_cache_hits = 0
        self.query_cache_misses = 0
        logger.info("Query cache cleared")

    async def cleanup(self):
        """
        Clean up database connections and other resources.
        """
        try:
            # Clear caches
            self.clear_query_cache()
            
            # Close Weaviate connection
            if self.weaviate:
                self.weaviate.close()
                self.weaviate = None
                logger.info("Weaviate client closed successfully")
        except Exception as e:
            logger.warning(f"Error closing Weaviate client: {e}")
        
        try:
            # Close ArangoDB connection (if it has a close method)
            if hasattr(self.arango, 'close'):
                self.arango.close()
                self.arango = None
                logger.info("ArangoDB client closed successfully")
        except Exception as e:
            logger.warning(f"Error closing ArangoDB client: {e}")

