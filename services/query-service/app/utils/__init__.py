"""
Utility modules for the Query Service.
"""

from .shared_imports import (
    setup_logging,
    PrometheusMetrics,
    timed_operation,
    BaseServiceException,
    ValidationException,
    ExternalServiceException
)

from .logging_utils import (
    CorrelationLogger,
    get_correlation_logger,
    log_performance,
    log_function_call,
    sanitize_for_logging,
    LoggingMixin
)

from .db_pool import (
    DatabaseConnectionPool,
    ConnectionStats,
    get_connection_pool,
    initialize_database_connections
)

from .query_metrics import (
    QueryServiceMetrics,
    QueryComplexity,
    RAGStatus,
    QueryMetrics,
    query_metrics_decorator,
    get_query_metrics
)

__all__ = [
    'setup_logging',
    'PrometheusMetrics',
    'timed_operation', 
    'BaseServiceException',
    'ValidationException',
    'ExternalServiceException',
    'CorrelationLogger',
    'get_correlation_logger',
    'log_performance',
    'log_function_call',
    'sanitize_for_logging',
    'LoggingMixin',
    'DatabaseConnectionPool',
    'ConnectionStats',
    'get_connection_pool',
    'initialize_database_connections',
    'QueryServiceMetrics',
    'QueryComplexity',
    'RAGStatus',
    'QueryMetrics',
    'query_metrics_decorator',
    'get_query_metrics'
]
