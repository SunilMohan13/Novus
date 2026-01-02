"""
Enhanced Prometheus metrics for Query Service.

This module provides comprehensive metrics collection specifically
tailored for query processing, RAG pipeline, and agent performance.
"""

import time
import logging
from typing import Dict, Any, Optional, List
from functools import wraps
from dataclasses import dataclass
from enum import Enum

from .shared_imports import PrometheusMetrics

logger = logging.getLogger(__name__)


class QueryComplexity(Enum):
    """Query complexity levels for metrics."""
    SIMPLE = "simple"
    STANDARD = "standard"
    COMPLEX = "complex"


class RAGStatus(Enum):
    """RAG status levels for metrics."""
    GREEN = "green"
    AMBER = "amber"
    RED = "red"


@dataclass
class QueryMetrics:
    """Query processing metrics data."""
    query_id: str
    processing_time: float
    result_count: int
    complexity: QueryComplexity
    rag_status: RAGStatus
    success: bool
    error_type: Optional[str] = None


class QueryServiceMetrics(PrometheusMetrics):
    """
    Enhanced metrics collection for Query Service.
    
    Extends the base PrometheusMetrics with query-specific metrics
    for comprehensive monitoring and analysis.
    """
    
    def __init__(self, service_name: str = "query-service", service_version: str = "1.0.0"):
        """
        Initialize Query Service metrics.
        
        Args:
            service_name: Name of the service
            service_version: Version of the service
        """
        super().__init__(service_name, service_version)
        
        if not self.enabled:
            return
        
        # Query processing metrics
        self.query_requests_total = self.create_custom_counter(
            'query_requests_total',
            'Total number of query requests processed',
            ['tenant_id', 'complexity', 'status']
        )
        
        self.query_processing_duration = self.create_custom_histogram(
            'query_processing_duration_seconds',
            'Query processing duration in seconds',
            ['tenant_id', 'complexity'],
            buckets=[0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0]
        )
        
        self.query_result_count = self.create_custom_histogram(
            'query_result_count',
            'Number of results returned per query',
            ['tenant_id', 'complexity'],
            buckets=[0, 1, 5, 10, 25, 50, 100, 250, 500, 1000]
        )
        
        # RAG pipeline metrics
        self.rag_pipeline_steps_total = self.create_custom_counter(
            'rag_pipeline_steps_total',
            'Total number of RAG pipeline steps executed',
            ['step_name', 'status']
        )
        
        self.rag_pipeline_step_duration = self.create_custom_histogram(
            'rag_pipeline_step_duration_seconds',
            'RAG pipeline step duration in seconds',
            ['step_name'],
            buckets=[0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0]
        )
        
        self.rag_status_gauge = self.create_custom_gauge(
            'rag_system_status',
            'Current RAG system status (0=red, 1=amber, 2=green)',
            ['component']
        )
        
        # Agent execution metrics
        self.agent_executions_total = self.create_custom_counter(
            'agent_executions_total',
            'Total number of agent executions',
            ['agent_name', 'status', 'execution_mode']
        )
        
        self.agent_execution_duration = self.create_custom_histogram(
            'agent_execution_duration_seconds',
            'Agent execution duration in seconds',
            ['agent_name', 'execution_mode'],
            buckets=[0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0]
        )
        
        self.parallel_agent_efficiency = self.create_custom_gauge(
            'parallel_agent_efficiency_ratio',
            'Parallel agent execution efficiency ratio',
            ['pipeline_type']
        )
        
        # Database operation metrics
        self.database_query_duration = self.create_custom_histogram(
            'database_query_duration_seconds',
            'Database query duration in seconds',
            ['database_type', 'operation_type'],
            buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5]
        )
        
        self.database_connections_active = self.create_custom_gauge(
            'database_connections_active_count',
            'Number of active database connections',
            ['database_type']
        )
        
        self.database_connection_pool_efficiency = self.create_custom_gauge(
            'database_connection_pool_efficiency_ratio',
            'Database connection pool efficiency ratio',
            ['database_type']
        )
        
        # Retrieval metrics
        self.retrieval_operations_total = self.create_custom_counter(
            'retrieval_operations_total',
            'Total number of retrieval operations',
            ['retrieval_type', 'status']
        )
        
        self.retrieval_result_relevance = self.create_custom_histogram(
            'retrieval_result_relevance_score',
            'Relevance score of retrieval results',
            ['retrieval_type'],
            buckets=[0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0]
        )
        
        self.semantic_reranking_improvement = self.create_custom_histogram(
            'semantic_reranking_improvement_ratio',
            'Improvement ratio from semantic reranking',
            [],
            buckets=[0.0, 0.05, 0.1, 0.15, 0.2, 0.25, 0.3, 0.4, 0.5, 0.75, 1.0]
        )
        
        # LLM interaction metrics
        self.llm_requests_total = self.create_custom_counter(
            'llm_requests_total',
            'Total number of LLM requests',
            ['model_type', 'request_type', 'status']
        )
        
        self.llm_request_duration = self.create_custom_histogram(
            'llm_request_duration_seconds',
            'LLM request duration in seconds',
            ['model_type', 'request_type'],
            buckets=[0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 30.0, 60.0]
        )
        
        self.llm_token_usage = self.create_custom_histogram(
            'llm_token_usage_count',
            'Number of tokens used in LLM requests',
            ['model_type', 'token_type'],
            buckets=[10, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 25000]
        )
        
        # Cache metrics
        self.cache_operations_total = self.create_custom_counter(
            'cache_operations_total',
            'Total number of cache operations',
            ['cache_type', 'operation', 'result']
        )
        
        self.cache_hit_ratio = self.create_custom_gauge(
            'cache_hit_ratio',
            'Cache hit ratio',
            ['cache_type']
        )
        
        # Performance optimization metrics
        self.optimization_effectiveness = self.create_custom_gauge(
            'optimization_effectiveness_ratio',
            'Effectiveness of performance optimizations',
            ['optimization_type']
        )
        
        self.resource_utilization = self.create_custom_gauge(
            'resource_utilization_percent',
            'Resource utilization percentage',
            ['resource_type']
        )
    
    def record_query_request(
        self,
        tenant_id: str,
        complexity: QueryComplexity,
        processing_time: float,
        result_count: int,
        success: bool,
        error_type: Optional[str] = None
    ) -> None:
        """
        Record query request metrics.
        
        Args:
            tenant_id: Tenant identifier
            complexity: Query complexity level
            processing_time: Processing time in seconds
            result_count: Number of results returned
            success: Whether the query was successful
            error_type: Type of error if unsuccessful
        """
        if not self.enabled:
            return
        
        status = 'success' if success else 'error'
        
        self.query_requests_total.labels(
            tenant_id=tenant_id,
            complexity=complexity.value,
            status=status,
            service=self.service_name
        ).inc()
        
        self.query_processing_duration.labels(
            tenant_id=tenant_id,
            complexity=complexity.value,
            service=self.service_name
        ).observe(processing_time)
        
        self.query_result_count.labels(
            tenant_id=tenant_id,
            complexity=complexity.value,
            service=self.service_name
        ).observe(result_count)
        
        if not success and error_type:
            self.record_error(error_type, 'query_processing')
    
    def record_rag_pipeline_step(
        self,
        step_name: str,
        duration: float,
        success: bool
    ) -> None:
        """
        Record RAG pipeline step metrics.
        
        Args:
            step_name: Name of the pipeline step
            duration: Step duration in seconds
            success: Whether the step was successful
        """
        if not self.enabled:
            return
        
        status = 'success' if success else 'error'
        
        self.rag_pipeline_steps_total.labels(
            step_name=step_name,
            status=status,
            service=self.service_name
        ).inc()
        
        self.rag_pipeline_step_duration.labels(
            step_name=step_name,
            service=self.service_name
        ).observe(duration)
    
    def record_agent_execution(
        self,
        agent_name: str,
        duration: float,
        execution_mode: str,
        success: bool
    ) -> None:
        """
        Record agent execution metrics.
        
        Args:
            agent_name: Name of the agent
            duration: Execution duration in seconds
            execution_mode: Execution mode (sequential, parallel)
            success: Whether execution was successful
        """
        if not self.enabled:
            return
        
        status = 'success' if success else 'error'
        
        self.agent_executions_total.labels(
            agent_name=agent_name,
            status=status,
            execution_mode=execution_mode,
            service=self.service_name
        ).inc()
        
        self.agent_execution_duration.labels(
            agent_name=agent_name,
            execution_mode=execution_mode,
            service=self.service_name
        ).observe(duration)
    
    def record_database_operation(
        self,
        database_type: str,
        operation_type: str,
        duration: float,
        success: bool = True
    ) -> None:
        """
        Record database operation metrics.
        
        Args:
            database_type: Type of database (weaviate, arango, opensearch)
            operation_type: Type of operation (query, insert, update, delete)
            duration: Operation duration in seconds
            success: Whether operation was successful
        """
        if not self.enabled:
            return
        
        # Use parent class method for basic DB metrics
        super().record_db_operation(operation_type, database_type, duration, success)
        
        # Record enhanced database metrics
        self.database_query_duration.labels(
            database_type=database_type,
            operation_type=operation_type,
            service=self.service_name
        ).observe(duration)
    
    def record_retrieval_operation(
        self,
        retrieval_type: str,
        relevance_score: Optional[float] = None,
        success: bool = True
    ) -> None:
        """
        Record retrieval operation metrics.
        
        Args:
            retrieval_type: Type of retrieval (vector, graph, fulltext)
            relevance_score: Relevance score of results
            success: Whether retrieval was successful
        """
        if not self.enabled:
            return
        
        status = 'success' if success else 'error'
        
        self.retrieval_operations_total.labels(
            retrieval_type=retrieval_type,
            status=status,
            service=self.service_name
        ).inc()
        
        if relevance_score is not None:
            self.retrieval_result_relevance.labels(
                retrieval_type=retrieval_type,
                service=self.service_name
            ).observe(relevance_score)
    
    def record_llm_request(
        self,
        model_type: str,
        request_type: str,
        duration: float,
        input_tokens: Optional[int] = None,
        output_tokens: Optional[int] = None,
        success: bool = True
    ) -> None:
        """
        Record LLM request metrics.
        
        Args:
            model_type: Type of LLM model
            request_type: Type of request (completion, embedding)
            duration: Request duration in seconds
            input_tokens: Number of input tokens
            output_tokens: Number of output tokens
            success: Whether request was successful
        """
        if not self.enabled:
            return
        
        status = 'success' if success else 'error'
        
        self.llm_requests_total.labels(
            model_type=model_type,
            request_type=request_type,
            status=status,
            service=self.service_name
        ).inc()
        
        self.llm_request_duration.labels(
            model_type=model_type,
            request_type=request_type,
            service=self.service_name
        ).observe(duration)
        
        if input_tokens is not None:
            self.llm_token_usage.labels(
                model_type=model_type,
                token_type='input',
                service=self.service_name
            ).observe(input_tokens)
        
        if output_tokens is not None:
            self.llm_token_usage.labels(
                model_type=model_type,
                token_type='output',
                service=self.service_name
            ).observe(output_tokens)
    
    def record_cache_operation(
        self,
        cache_type: str,
        operation: str,
        hit: bool
    ) -> None:
        """
        Record cache operation metrics.
        
        Args:
            cache_type: Type of cache (query, embedding, llm)
            operation: Cache operation (get, set, delete)
            hit: Whether it was a cache hit
        """
        if not self.enabled:
            return
        
        result = 'hit' if hit else 'miss'
        
        self.cache_operations_total.labels(
            cache_type=cache_type,
            operation=operation,
            result=result,
            service=self.service_name
        ).inc()
    
    def update_rag_status(self, component: str, status: RAGStatus) -> None:
        """
        Update RAG system status.
        
        Args:
            component: Component name
            status: RAG status level
        """
        if not self.enabled:
            return
        
        status_value = {'red': 0, 'amber': 1, 'green': 2}[status.value]
        
        self.rag_status_gauge.labels(
            component=component,
            service=self.service_name
        ).set(status_value)
    
    def update_connection_pool_stats(
        self,
        database_type: str,
        active_connections: int,
        efficiency_ratio: float
    ) -> None:
        """
        Update database connection pool statistics.
        
        Args:
            database_type: Type of database
            active_connections: Number of active connections
            efficiency_ratio: Connection pool efficiency ratio
        """
        if not self.enabled:
            return
        
        self.database_connections_active.labels(
            database_type=database_type,
            service=self.service_name
        ).set(active_connections)
        
        self.database_connection_pool_efficiency.labels(
            database_type=database_type,
            service=self.service_name
        ).set(efficiency_ratio)
    
    def update_cache_hit_ratio(self, cache_type: str, hit_ratio: float) -> None:
        """
        Update cache hit ratio.
        
        Args:
            cache_type: Type of cache
            hit_ratio: Hit ratio (0.0 to 1.0)
        """
        if not self.enabled:
            return
        
        self.cache_hit_ratio.labels(
            cache_type=cache_type,
            service=self.service_name
        ).set(hit_ratio)


def query_metrics_decorator(metrics: QueryServiceMetrics, operation_type: str):
    """
    Decorator for automatic query operation metrics collection.
    
    Args:
        metrics: QueryServiceMetrics instance
        operation_type: Type of operation being measured
    """
    def decorator(func):
        @wraps(func)
        async def async_wrapper(*args, **kwargs):
            start_time = time.time()
            success = True
            error_type = None
            
            try:
                result = await func(*args, **kwargs)
                return result
            except Exception as e:
                success = False
                error_type = type(e).__name__
                metrics.record_error(error_type, func.__name__)
                raise
            finally:
                duration = time.time() - start_time
                metrics.record_business_operation(operation_type, duration, success)
        
        @wraps(func)
        def sync_wrapper(*args, **kwargs):
            start_time = time.time()
            success = True
            error_type = None
            
            try:
                result = func(*args, **kwargs)
                return result
            except Exception as e:
                success = False
                error_type = type(e).__name__
                metrics.record_error(error_type, func.__name__)
                raise
            finally:
                duration = time.time() - start_time
                metrics.record_business_operation(operation_type, duration, success)
        
        # Return appropriate wrapper based on function type
        import asyncio
        if asyncio.iscoroutinefunction(func):
            return async_wrapper
        else:
            return sync_wrapper
    
    return decorator


# Global metrics instance
_query_metrics: Optional[QueryServiceMetrics] = None


def get_query_metrics() -> QueryServiceMetrics:
    """Get or create global query metrics instance."""
    global _query_metrics
    if _query_metrics is None:
        _query_metrics = QueryServiceMetrics()
    return _query_metrics
