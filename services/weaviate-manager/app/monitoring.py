"""
Monitoring and metrics configuration for the Weaviate Manager Service.

This module provides comprehensive Prometheus metrics and logging configuration
for monitoring vector storage operations, performance, and health status.
"""

import logging
import sys
from typing import Optional

from prometheus_client import Counter, Histogram, Gauge, start_http_server


# Comprehensive Prometheus metrics for Weaviate operations
INDEXING_BATCHES_TOTAL = Counter(
    'weaviate_indexing_batches_total',
    'Total embedding batches processed by status',
    ['status', 'collection']
)

INDEXING_DURATION_SECONDS = Histogram(
    'weaviate_indexing_duration_seconds',
    'Time spent indexing vectors in seconds',
    ['operation', 'collection']
)

ACTIVE_INDEXING_JOBS = Gauge(
    'weaviate_active_indexing_jobs',
    'Number of currently active indexing jobs'
)

VECTOR_OPERATIONS_TOTAL = Counter(
    'weaviate_vector_operations_total',
    'Total vector operations performed',
    ['operation', 'status']
)

COLLECTION_OPERATIONS_TOTAL = Counter(
    'weaviate_collection_operations_total',
    'Total collection management operations',
    ['operation', 'status']
)

KAFKA_MESSAGE_PROCESSING_TIME = Histogram(
    'weaviate_kafka_message_processing_seconds',
    'Time spent processing Kafka messages',
    ['message_type']
)

WEAVIATE_CONNECTION_STATUS = Gauge(
    'weaviate_connection_status',
    'Weaviate connection health status (1=healthy, 0=unhealthy)'
)

OBJECTS_STORED_TOTAL = Counter(
    'weaviate_objects_stored_total',
    'Total objects stored in Weaviate',
    ['collection', 'content_type']
)

QUERY_DURATION_SECONDS = Histogram(
    'weaviate_query_duration_seconds',
    'Time spent executing queries',
    ['query_type', 'collection']
)

QUERY_RESULTS_TOTAL = Counter(
    'weaviate_query_results_total',
    'Total query results returned',
    ['query_type', 'status']
)

BATCH_SIZE_HISTOGRAM = Histogram(
    'weaviate_batch_size',
    'Distribution of batch sizes processed',
    buckets=[1, 5, 10, 25, 50, 100, 250, 500, 1000]
)

ERROR_RATE = Counter(
    'weaviate_errors_total',
    'Total errors encountered',
    ['error_type', 'component']
)


def setup_monitoring(port: int = 8006, log_level: str = "INFO") -> None:
    """
    Setup comprehensive monitoring and logging for the Weaviate Manager Service.
    
    Args:
        port: Port number for Prometheus metrics endpoint
        log_level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
    
    Raises:
        OSError: If the metrics port is already in use
        ValueError: If invalid log level is provided
    """
    # Validate log level
    valid_levels = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
    if log_level.upper() not in valid_levels:
        raise ValueError(f"Invalid log level: {log_level}. Must be one of {valid_levels}")
    
    # Configure structured logging
    logging.basicConfig(
        level=getattr(logging, log_level.upper()),
        format='%(asctime)s - %(name)s - %(levelname)s - %(funcName)s:%(lineno)d - %(message)s',
        handlers=[
            logging.StreamHandler(sys.stdout),
        ]
    )
    
    # Set specific logger levels for external libraries
    logging.getLogger("kafka").setLevel(logging.WARNING)
    logging.getLogger("weaviate").setLevel(logging.INFO)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("prometheus_client").setLevel(logging.WARNING)
    
    # Start Prometheus metrics server
    try:
        start_http_server(port)
        logger = logging.getLogger("weaviate-manager.monitoring")
        logger.info(f"Prometheus metrics server started on port {port}")
        
        # Initialize connection status
        WEAVIATE_CONNECTION_STATUS.set(0)
        
        logger.info("Monitoring setup completed for weaviate-manager service")
        
    except OSError as e:
        logger = logging.getLogger("weaviate-manager.monitoring")
        logger.error(f"Failed to start metrics server on port {port}: {e}")
        raise


def update_connection_status(healthy: bool) -> None:
    """
    Update the Weaviate connection health status metric.
    
    Args:
        healthy: True if connection is healthy, False otherwise
    """
    WEAVIATE_CONNECTION_STATUS.set(1 if healthy else 0)


def record_indexing_batch(
    status: str, 
    collection: str, 
    duration: Optional[float] = None,
    batch_size: Optional[int] = None
) -> None:
    """
    Record metrics for an indexing batch operation.
    
    Args:
        status: Operation status (success, error, timeout)
        collection: Name of the collection
        duration: Time taken for the operation in seconds
        batch_size: Number of objects in the batch
    """
    INDEXING_BATCHES_TOTAL.labels(status=status, collection=collection).inc()
    
    if duration is not None:
        INDEXING_DURATION_SECONDS.labels(
            operation="batch_index", 
            collection=collection
        ).observe(duration)
    
    if batch_size is not None:
        BATCH_SIZE_HISTOGRAM.observe(batch_size)


def record_vector_operation(operation: str, status: str) -> None:
    """
    Record metrics for vector operations.
    
    Args:
        operation: Type of operation (store, query, delete)
        status: Operation status (success, error)
    """
    VECTOR_OPERATIONS_TOTAL.labels(operation=operation, status=status).inc()


def record_error(error_type: str, component: str) -> None:
    """
    Record error metrics.
    
    Args:
        error_type: Type of error (connection, timeout, validation)
        component: Component where error occurred (weaviate, kafka, collection)
    """
    ERROR_RATE.labels(error_type=error_type, component=component).inc()
