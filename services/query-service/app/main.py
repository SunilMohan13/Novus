"""
Query Service for the Novus platform.

This service handles query processing, retrieval from multiple data sources,
LLM interactions, and response synthesis for the RAG pipeline.
"""

import logging
import os
import time
import warnings
from contextlib import asynccontextmanager
from typing import Dict, Any, List, Optional
from urllib.parse import urlparse

# Suppress specific warnings at module level
warnings.filterwarnings("ignore", category=ResourceWarning, module="asyncio")
warnings.filterwarnings("ignore", message="unclosed transport", category=ResourceWarning)

import weaviate
import yaml
from fastapi import FastAPI, HTTPException, Response
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from .config import get_settings
from .services.router import QueryRouter
from .services.orchestrator import Orchestrator

# Import LLM utilities from llm-service (mounted at /app/llm_service)
from llm_service.exports import get_llm_info, clear_llm_cache

# Import shared utilities
from .utils.shared_imports import (
    setup_logging, PrometheusMetrics, timed_operation,
    BaseServiceException, ValidationException
)
from .utils.query_metrics import QueryServiceMetrics, get_query_metrics

logger = logging.getLogger(__name__)

# Initialize global metrics instance
_global_metrics = None

def get_global_metrics():
    """Get or create global metrics instance for decorators."""
    global _global_metrics
    if _global_metrics is None:
        settings = get_settings()
        _global_metrics = QueryServiceMetrics(settings.service_name, settings.service_version)
    return _global_metrics


# Pydantic models
class QueryRequest(BaseModel):
    """Query request model with validation."""
    query: str = Field(..., description="Search query", min_length=1, max_length=1000)
    tenant_id: str = Field(..., description="Tenant identifier")
    filters: Optional[Dict[str, Any]] = Field(default=None, description="Search filters")
    top_k: int = Field(default=6, description="Number of results to return", ge=1, le=100)
    synthesize: Optional[bool] = Field(default=True, description="Enable response synthesis")
    debug: Optional[bool] = Field(default=False, description="Enable debug mode")
    user_email: Optional[str] = Field(default=None, description="User email for context")


class QueryResponse(BaseModel):
    """Query response model."""
    query: str = Field(..., description="Original query")
    results: List[Dict[str, Any]] = Field(..., description="Search results")
    synthesis: Optional[str] = Field(default=None, description="Synthesized response")
    metadata: Dict[str, Any] = Field(default_factory=dict, description="Response metadata")
    debug_info: Optional[Dict[str, Any]] = Field(default=None, description="Debug information")
    processing_time_ms: int = Field(..., description="Processing time in milliseconds")


class HealthResponse(BaseModel):
    """Health check response model."""
    status: str = Field(..., description="Service health status")
    service: str = Field(..., description="Service name")
    version: str = Field(..., description="Service version")
    components: Dict[str, str] = Field(default_factory=dict, description="Component health status")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Application lifespan manager.
    
    Handles startup and shutdown of application resources including
    query processing components, database connections, and monitoring.
    """
    settings = get_settings()
    
    # Setup enhanced logging
    service_logger = setup_logging(
        service_name=settings.service_name,
        service_version=settings.service_version,
        log_level=settings.log_level,
        log_format=settings.log_format,
        enable_file_logging=settings.enable_file_logging,
        log_file_path=settings.log_file_path
    )
    
    # Ensure root logger also uses the configured level for all modules
    root_logger = logging.getLogger()
    root_logger.setLevel(getattr(logging, settings.log_level.upper()))
    
    # Configure uvicorn loggers to use our format
    uvicorn_logger = logging.getLogger("uvicorn")
    uvicorn_access_logger = logging.getLogger("uvicorn.access")
    
    # Ensure all uvicorn logs go through our configured handlers
    for handler in service_logger.handlers:
        uvicorn_logger.addHandler(handler)
        uvicorn_access_logger.addHandler(handler)
    
    # Use the configured service logger instead of module logger
    global logger
    logger = service_logger
    
    logger.info(f"Starting {settings.service_name} v{settings.service_version}")
    
    # Suppress noisy third-party warnings
    logging.getLogger("asyncio").setLevel(logging.WARNING)
    logging.getLogger("weaviate.warnings").setLevel(logging.ERROR)
    logging.getLogger("urllib3").setLevel(logging.WARNING)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    
    # Initialize metrics - use global instance
    metrics = get_global_metrics()
    app.state.metrics = metrics
    
    # Initialize RAG status monitor if enabled
    if settings.enable_rag_monitoring:
        from .monitoring.rag_status_monitor import RAGStatusMonitor
        rag_monitor = RAGStatusMonitor()
        app.state.rag_monitor = rag_monitor
        logger.info("RAG Status Monitor initialized")
    else:
        app.state.rag_monitor = None
        logger.info("RAG Status Monitor disabled")
    
    # Initialize query processing components
    router = QueryRouter(settings)
    orchestrator = Orchestrator(settings)
    
    try:
        await router.initialize()
        await orchestrator.initialize()
        logger.info("Query processing components initialized successfully")
    except Exception as e:
        logger.error(f"Failed to initialize query components: {e}")
        raise
    
    # Store in app state for use in endpoints
    app.state.router = router
    app.state.orchestrator = orchestrator
    
    # Initialize Weaviate client for inspection endpoints
    try:
        parsed = urlparse(settings.weaviate_url)
        host = parsed.hostname or "weaviate"
        port = parsed.port or 8080
        client = weaviate.connect_to_custom(
            http_host=host,
            http_port=port,
            http_secure=False,
            grpc_host=host,
            grpc_port=50051,
            grpc_secure=False,
        )
        app.state.weaviate_client = client
        logger.info("Weaviate client initialized successfully")
    except Exception as e:
        logger.error(f"Failed to initialize Weaviate client: {e}")
        # Don't fail startup if Weaviate is unavailable
        app.state.weaviate_client = None
    
    yield
    
    # Shutdown
    logger.info("Shutting down Query Service")
    try:
        if hasattr(app.state, 'weaviate_client') and app.state.weaviate_client:
            app.state.weaviate_client.close()
    except Exception as e:
        logger.warning(f"Error closing Weaviate client: {e}")
    
    # Cleanup query processing components
    try:
        if hasattr(router, 'cleanup'):
            await router.cleanup()
        if hasattr(orchestrator, 'cleanup'):
            await orchestrator.cleanup()
    except Exception as e:
        logger.warning(f"Error during component cleanup: {e}")


def create_app() -> FastAPI:
    """
    Create and configure the FastAPI application.
    
    Returns:
        FastAPI: Configured application instance
    """
    settings = get_settings()
    
    # Load external OpenAPI if present
    openapi_schema = None
    docs_path = os.path.join(os.path.dirname(__file__), "..", "docs", "openapi.yaml")
    if os.path.exists(docs_path):
        try:
            with open(docs_path, "r") as f:
                openapi_schema = yaml.safe_load(f)
            logger.info("Loaded external OpenAPI schema")
        except Exception as e:
            logger.warning(f"Failed to load OpenAPI schema: {e}")
            openapi_schema = None

    # Create FastAPI application
    app = FastAPI(
        title="Query Service",
        version=settings.service_version,
        description="RAG query processing and response synthesis service",
        lifespan=lifespan
    )

    # Add CORS middleware
    if settings.enable_cors:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=settings.cors_origins,
            allow_credentials=True,
            allow_methods=settings.cors_methods,
            allow_headers=settings.cors_headers,
        )
        logger.info("CORS middleware enabled")

    # Override OpenAPI if loaded
    if openapi_schema:
        app.openapi = lambda: openapi_schema

    # Health check endpoints
    @app.get("/health", response_model=HealthResponse)
    async def health_check() -> HealthResponse:
        """
        Comprehensive health check endpoint.
        
        Returns:
            HealthResponse: Service health status with component details
        """
        components = {}
        overall_status = "healthy"
        
        # Check Weaviate connection
        try:
            if app.state.weaviate_client:
                ready = app.state.weaviate_client.is_ready()
                components["weaviate"] = "healthy" if ready else "unhealthy"
                if not ready:
                    overall_status = "degraded"
            else:
                components["weaviate"] = "unavailable"
                overall_status = "degraded"
        except Exception:
            components["weaviate"] = "error"
            overall_status = "degraded"
        
        # Check query processing components
        try:
            if hasattr(app.state, 'router') and app.state.router:
                components["query_router"] = "healthy"
            else:
                components["query_router"] = "unavailable"
                overall_status = "degraded"
                
            if hasattr(app.state, 'orchestrator') and app.state.orchestrator:
                components["orchestrator"] = "healthy"
            else:
                components["orchestrator"] = "unavailable"
                overall_status = "degraded"
        except Exception:
            components["query_router"] = "error"
            components["orchestrator"] = "error"
            overall_status = "unhealthy"
        
        return HealthResponse(
            status=overall_status,
            service=settings.service_name,
            version=settings.service_version,
            components=components
        )

    @app.get("/health/llm")
    async def llm_health() -> Dict[str, Any]:
        """
        Get LLM provider health and configuration status.
        
        Returns:
            Dict[str, Any]: LLM health information
        """
        try:
            llm_info = get_llm_info()
            is_healthy = llm_info.get("cache_valid", False) or llm_info.get("token_valid", False)
            
            return {
                "status": "healthy" if is_healthy else "degraded",
                "llm_info": llm_info,
                "timestamp": time.time()
            }
        except Exception as e:
            logger.error(f"LLM health check failed: {e}")
            return {
                "status": "unhealthy", 
                "error": str(e),
                "timestamp": time.time()
            }

    @app.post("/health/llm/refresh")
    async def refresh_llm() -> Dict[str, str]:
        """
        Refresh LLM cache and tokens.
        
        Returns:
            Dict[str, str]: Refresh status message
            
        Raises:
            HTTPException: If refresh fails
        """
        try:
            clear_llm_cache()
            logger.info("LLM cache cleared successfully")
            return {"status": "refreshed", "message": "LLM cache cleared"}
        except Exception as e:
            logger.error(f"Failed to refresh LLM cache: {e}")
            raise HTTPException(status_code=500, detail=f"LLM cache refresh failed: {str(e)}")

    @app.get("/status/rag")
    async def get_rag_status() -> Dict[str, Any]:
        """
        Get RAG (Red/Amber/Green) system status.
        
        Returns:
            Dict[str, Any]: Comprehensive system health status
        """
        try:
            rag_monitor = app.state.rag_monitor
            health = rag_monitor.get_system_health()
            
            return {
                "status": health.overall_status.value,
                "components": {k: v.value for k, v in health.component_statuses.items()},
                "uptime_percentage": health.uptime_percentage,
                "alerts": health.alerts,
                "timestamp": health.timestamp.isoformat(),
                "performance_summary": rag_monitor.get_performance_summary()
            }
        except Exception as e:
            logger.error(f"Failed to get RAG status: {e}")
            raise HTTPException(status_code=500, detail=f"RAG status check failed: {str(e)}")

    @app.get("/status/pipeline")
    async def get_pipeline_performance() -> Dict[str, Any]:
        """
        Get optimized pipeline performance statistics.
        
        Returns:
            Dict[str, Any]: Pipeline performance metrics
        """
        try:
            orchestrator = app.state.orchestrator
            if not orchestrator or not hasattr(orchestrator, 'pipeline_manager'):
                return {"error": "Pipeline manager not available"}
            
            if not orchestrator.pipeline_manager:
                return {"error": "Pipeline manager not initialized"}
            
            stats = orchestrator.pipeline_manager.get_performance_stats()
            
            return {
                "status": "active",
                "performance_stats": stats,
                "timestamp": time.time()
            }
        except Exception as e:
            logger.error(f"Failed to get pipeline performance: {e}")
            raise HTTPException(status_code=500, detail=f"Pipeline performance check failed: {str(e)}")

    # Metrics endpoint
    @app.get("/metrics")
    async def metrics_endpoint():
        """
        Prometheus metrics endpoint.
        
        Returns:
            Response: Metrics in Prometheus format
        """
        if not settings.enable_metrics:
            raise HTTPException(status_code=404, detail="Metrics disabled")
        
        try:
            metrics_data = app.state.metrics.get_metrics()
            return Response(
                content=metrics_data,
                media_type="text/plain; version=0.0.4; charset=utf-8"
            )
        except Exception as e:
            logger.error(f"Failed to generate metrics: {e}")
            raise HTTPException(status_code=500, detail="Failed to generate metrics")

    # Weaviate inspection endpoints
    @app.get("/weaviate/health")
    async def weaviate_health() -> Dict[str, Any]:
        """
        Check Weaviate database health.
        
        Returns:
            Dict[str, Any]: Weaviate health status
        """
        try:
            client = app.state.weaviate_client
            if not client:
                return {"ready": False, "error": "Weaviate client not initialized"}
            
            ready = client.is_ready()
            return {"ready": bool(ready)}
        except Exception as e:
            logger.error(f"Weaviate health check failed: {e}")
            return {"ready": False, "error": str(e)}

    @app.get("/weaviate/status")
    async def weaviate_status() -> Dict[str, Any]:
        """
        Get detailed Weaviate status including collections and counts.
        
        Returns:
            Dict[str, Any]: Weaviate status information
            
        Raises:
            HTTPException: If Weaviate is unavailable
        """
        try:
            client = app.state.weaviate_client
            if not client:
                raise HTTPException(status_code=503, detail="Weaviate client not available")
            
            collections = client.collections.list_all()
            counts = {}
            
            for name in collections:
                try:
                    col = client.collections.get(name)
                    try:
                        agg = col.aggregate.over_all(total_count=True)
                        counts[name] = getattr(agg, "total_count", None)
                    except Exception as e:
                        logger.warning(f"Failed to get count for collection {name}: {e}")
                        counts[name] = None
                except Exception as e:
                    logger.warning(f"Failed to access collection {name}: {e}")
                    counts[name] = None
            
            return {
                "weaviate_url": settings.weaviate_url,
                "collections": collections,
                "counts": counts,
                "total_collections": len(collections)
            }
        except HTTPException:
            raise
        except Exception as e:
            logger.error(f"Failed to get Weaviate status: {e}")
            raise HTTPException(status_code=500, detail=f"Weaviate status check failed: {str(e)}")

    @app.get("/weaviate/collections")
    async def weaviate_collections() -> Dict[str, Any]:
        """
        List all Weaviate collections.
        
        Returns:
            Dict[str, Any]: Collection information
            
        Raises:
            HTTPException: If Weaviate is unavailable
        """
        try:
            client = app.state.weaviate_client
            if not client:
                raise HTTPException(status_code=503, detail="Weaviate client not available")
            
            collections = client.collections.list_all()
            
            # Extract just the collection names for the list
            if isinstance(collections, dict):
                names = list(collections.keys())
                # Also provide detailed info
                return {
                    "collections": names,
                    "details": {name: str(config) for name, config in collections.items()}
                }
            else:
                return {"collections": collections}
        except HTTPException:
            raise
        except Exception as e:
            logger.error(f"Failed to list Weaviate collections: {e}")
            raise HTTPException(status_code=500, detail=f"Failed to list collections: {str(e)}")

    @app.get("/weaviate/collections/{name}")
    async def weaviate_collection_info(name: str) -> Dict[str, Any]:
        """
        Get detailed information about a specific Weaviate collection.
        
        Args:
            name: Collection name
            
        Returns:
            Dict[str, Any]: Collection information
            
        Raises:
            HTTPException: If collection not found or Weaviate unavailable
        """
        try:
            client = app.state.weaviate_client
            if not client:
                raise HTTPException(status_code=503, detail="Weaviate client not available")
            
            # Get collection configuration
            cfg = client.collections.get(name).config.get()
            
            # Get collection count
            count = None
            try:
                agg = client.collections.get(name).aggregate.over_all(total_count=True)
                count = getattr(agg, "total_count", None)
            except Exception as e:
                logger.warning(f"Failed to get count for collection {name}: {e}")
            
            return {
                "name": name,
                "config": cfg,
                "count": count
            }
        except HTTPException:
            raise
        except Exception as e:
            logger.error(f"Failed to get collection info for {name}: {e}")
            raise HTTPException(status_code=500, detail=f"Failed to get collection info: {str(e)}")

    # Main query endpoint
    @app.post("/query", response_model=QueryResponse)
    @timed_operation(get_global_metrics(), "query_processing")
    async def process_query(req: QueryRequest) -> QueryResponse:
        """
        Process a query through the RAG pipeline.
        
        Args:
            req: Query request with parameters
            
        Returns:
            QueryResponse: Query results and synthesis
            
        Raises:
            HTTPException: If query processing fails
        """
        start_time = time.time()
        query_id = f"q_{int(time.time())}"
        
        # Security validation (if enabled)
        settings = get_settings()
        if settings.enable_input_validation:
            from .security.validator import SecurityValidator
            
            # Validate query
            is_valid, error_msg = SecurityValidator.validate_query(req.query)
            if not is_valid:
                logger.warning(f"[{query_id}] Invalid query rejected: {error_msg}")
                raise HTTPException(status_code=400, detail=f"Invalid query: {error_msg}")
            
            # Validate tenant ID
            is_valid, error_msg = SecurityValidator.validate_tenant_id(req.tenant_id)
            if not is_valid:
                logger.warning(f"[{query_id}] Invalid tenant ID rejected: {error_msg}")
                raise HTTPException(status_code=400, detail=f"Invalid tenant ID: {error_msg}")
            
            # Validate filters
            if req.filters:
                is_valid, error_msg = SecurityValidator.validate_filters(req.filters)
                if not is_valid:
                    logger.warning(f"[{query_id}] Invalid filters rejected: {error_msg}")
                    raise HTTPException(status_code=400, detail=f"Invalid filters: {error_msg}")
            
            # Validate user email if provided
            if req.user_email:
                is_valid, error_msg = SecurityValidator.validate_user_email(req.user_email)
                if not is_valid:
                    logger.warning(f"[{query_id}] Invalid user email rejected: {error_msg}")
                    raise HTTPException(status_code=400, detail=f"Invalid user email: {error_msg}")
            
            # Sanitize query for processing
            original_query = req.query
            req.query = SecurityValidator.sanitize_query(req.query)
            
            if req.query != original_query:
                logger.info(f"[{query_id}] Query sanitized for security")
        
        try:
            router = app.state.router
            orchestrator = app.state.orchestrator
            metrics = app.state.metrics
            
            if not router or not orchestrator:
                logger.error("Query processing components not available")
                raise HTTPException(status_code=503, detail="Query processing components not available")
            
            logger.info(f"[{query_id}] Processing query for tenant {req.tenant_id}")
            logger.info(f"[{query_id}] Query: {req.query}")
            logger.debug(f"[{query_id}] Request parameters: tenant_id={req.tenant_id}, top_k={req.top_k}, "
                        f"synthesize={req.synthesize}, debug={req.debug}, user_email={req.user_email}")
            
            # Route the query to determine processing plan
            logger.debug(f"[{query_id}] Starting query routing")
            plan = await router.route(req)
            logger.info(f"[{query_id}] Query routed successfully")
            logger.debug(f"[{query_id}] Generated plan: {plan}")
            
            # Override plan settings from request
            if req.synthesize is not None:
                plan["synthesize"] = bool(req.synthesize)
                logger.debug(f"[{query_id}] Overriding synthesize setting to: {req.synthesize}")
            if req.debug is not None:
                plan["debug"] = bool(req.debug)
                logger.debug(f"[{query_id}] Overriding debug setting to: {req.debug}")
            
            # Add user context if available
            if req.user_email:
                plan["user_context"] = {"email": req.user_email}
                logger.debug(f"[{query_id}] Added user context for: {req.user_email}")
            
            # Execute the query plan
            logger.info(f"[{query_id}] Starting query execution")
            result = await orchestrator.execute(plan)
            logger.info(f"[{query_id}] Query execution completed")
            
            # Log result summary
            results_count = len(result.get("results", []))
            has_synthesis = bool(result.get("synthesis"))
            logger.info(f"[{query_id}] Retrieved {results_count} results, synthesis_generated={has_synthesis}")
            
            # Calculate processing time
            processing_time_ms = int((time.time() - start_time) * 1000)
            logger.info(f"[{query_id}] Total processing time: {processing_time_ms}ms")
            
            # Record metrics
            metrics.record_business_operation("query_processing", time.time() - start_time, True)
            
            # Record RAG monitoring metrics (if enabled)
            rag_status = None
            if app.state.rag_monitor:
                rag_status = app.state.rag_monitor.record_query_metrics(
                    query_id=query_id,
                    processing_time=time.time() - start_time,
                    success=True,
                    result_count=len(result.get("results", [])),
                    metadata={
                        "tenant_id": req.tenant_id,
                        "synthesis_generated": bool(result.get("synthesis")),
                        "parallel_retrieval": result.get("parallel_retrieval_stats") is not None
                    }
                )
            
            # Create response
            response = QueryResponse(
                query=req.query,
                results=result.get("results", []),
                synthesis=result.get("synthesis"),
                metadata=result.get("metadata", {}),
                debug_info=result.get("debug_info") if req.debug else None,
                processing_time_ms=processing_time_ms
            )
            
            rag_status_str = rag_status.value if rag_status else "disabled"
            logger.info(f"[{query_id}] Query processed successfully in {processing_time_ms}ms, returned {len(response.results)} results, RAG status: {rag_status_str}")
            return response
            
        except HTTPException:
            logger.warning(f"[{query_id}] HTTP exception during query processing")
            raise
        except Exception as e:
            # Record error metrics
            processing_time = time.time() - start_time
            app.state.metrics.record_business_operation("query_processing", processing_time, False)
            app.state.metrics.record_error(type(e).__name__, "query_processing")
            
            # Record RAG monitoring metrics for failed query (if enabled)
            rag_status = None
            if app.state.rag_monitor:
                rag_status = app.state.rag_monitor.record_query_metrics(
                    query_id=query_id,
                    processing_time=processing_time,
                    success=False,
                    result_count=0,
                    metadata={
                        "tenant_id": req.tenant_id,
                        "error_type": type(e).__name__,
                        "error_message": str(e)
                    }
                )
            
            rag_status_str = rag_status.value if rag_status else "disabled"
            logger.error(f"[{query_id}] Query processing failed after {processing_time*1000:.1f}ms: {e}, RAG status: {rag_status_str}")
            logger.exception(f"[{query_id}] Full exception details:")
            raise HTTPException(status_code=500, detail=f"Query processing failed: {str(e)}")

    return app


app = create_app()


if __name__ == "__main__":
    import uvicorn
    
    # Create the app instance here to avoid double initialization
    application = create_app()
    uvicorn.run(
        application,
        host="0.0.0.0",
        port=8002,
        log_level="info",
        reload=False
    )
