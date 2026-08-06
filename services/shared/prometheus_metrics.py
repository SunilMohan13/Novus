"""
Prometheus metrics instrumentation for microservices.

This module provides standardized metrics collection and exposition
for monitoring service performance, errors, and business metrics.
"""

import time
from functools import wraps
from typing import Dict, Any, Optional, Callable, List
import logging

try:
    from prometheus_client import (
        Counter, Histogram, Gauge, Info, Enum,
        CollectorRegistry, generate_latest, CONTENT_TYPE_LATEST,
        start_http_server, multiprocess, CollectorRegistry
    )
    PROMETHEUS_AVAILABLE = True
except ImportError:
    PROMETHEUS_AVAILABLE = False
    # Create dummy classes for when prometheus is not available
    class Counter:  # type: ignore[no-redef]
        def __init__(self, *args, **kwargs): pass
        def inc(self, *args, **kwargs): pass
        def labels(self, *args, **kwargs): return self
    
    class Histogram:  # type: ignore[no-redef]
        def __init__(self, *args, **kwargs): pass
        def observe(self, *args, **kwargs): pass
        def time(self): return self
        def labels(self, *args, **kwargs): return self
        def __enter__(self): return self
        def __exit__(self, *args): pass
    
    class Gauge:  # type: ignore[no-redef]
        def __init__(self, *args, **kwargs): pass
        def set(self, *args, **kwargs): pass
        def inc(self, *args, **kwargs): pass
        def dec(self, *args, **kwargs): pass
        def labels(self, *args, **kwargs): return self
    
    class Info:  # type: ignore[no-redef]
        def __init__(self, *args, **kwargs): pass
        def info(self, *args, **kwargs): pass


logger = logging.getLogger(__name__)


class PrometheusMetrics:
    """
    Centralized metrics collection for microservices.
    
    Provides standardized metrics for HTTP requests, database operations,
    message queue operations, and custom business metrics.
    """
    
    def __init__(self, service_name: str, service_version: str = "1.0.0"):
        """
        Initialize metrics collector.
        
        Args:
            service_name: Name of the microservice
            service_version: Version of the microservice
        """
        self.service_name = service_name
        self.service_version = service_version
        self.enabled = PROMETHEUS_AVAILABLE
        
        if not self.enabled:
            logger.warning("Prometheus client not available. Metrics collection disabled.")
            return
            
        # Service info - using Info metric without labels for compatibility
        self.service_info = Info(
            'service_info',
            'Information about the service'
        )
        self.service_info.info({
            'service_name': service_name,
            'version': service_version
        })
        
        # HTTP request metrics
        self.http_requests_total = Counter(
            'http_requests_total',
            'Total number of HTTP requests',
            ['method', 'endpoint', 'status_code', 'service']
        )
        
        self.http_request_duration = Histogram(
            'http_request_duration_seconds',
            'HTTP request duration in seconds',
            ['method', 'endpoint', 'service'],
            buckets=[0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0]
        )
        
        self.http_request_size = Histogram(
            'http_request_size_bytes',
            'HTTP request size in bytes',
            ['method', 'endpoint', 'service']
        )
        
        self.http_response_size = Histogram(
            'http_response_size_bytes',
            'HTTP response size in bytes',
            ['method', 'endpoint', 'service']
        )
        
        # Database metrics
        self.db_operations_total = Counter(
            'database_operations_total',
            'Total number of database operations',
            ['operation', 'table', 'status', 'service']
        )
        
        self.db_operation_duration = Histogram(
            'database_operation_duration_seconds',
            'Database operation duration in seconds',
            ['operation', 'table', 'service']
        )
        
        self.db_connections_active = Gauge(
            'database_connections_active',
            'Number of active database connections',
            ['service']
        )
        
        # Message queue metrics
        self.mq_messages_produced = Counter(
            'message_queue_messages_produced_total',
            'Total number of messages produced',
            ['topic', 'service']
        )
        
        self.mq_messages_consumed = Counter(
            'message_queue_messages_consumed_total',
            'Total number of messages consumed',
            ['topic', 'status', 'service']
        )
        
        self.mq_message_processing_duration = Histogram(
            'message_queue_processing_duration_seconds',
            'Message processing duration in seconds',
            ['topic', 'service']
        )
        
        # Business metrics
        self.business_operations_total = Counter(
            'business_operations_total',
            'Total number of business operations',
            ['operation_type', 'status', 'service']
        )
        
        self.business_operation_duration = Histogram(
            'business_operation_duration_seconds',
            'Business operation duration in seconds',
            ['operation_type', 'service']
        )
        
        # System metrics
        self.memory_usage_bytes = Gauge(
            'memory_usage_bytes',
            'Memory usage in bytes',
            ['service']
        )
        
        self.cpu_usage_percent = Gauge(
            'cpu_usage_percent',
            'CPU usage percentage',
            ['service']
        )
        
        # Error metrics
        self.errors_total = Counter(
            'errors_total',
            'Total number of errors',
            ['error_type', 'component', 'service']
        )
        
        # Custom metrics registry
        self.custom_metrics: Dict[str, Any] = {}
        
    def record_http_request(
        self,
        method: str,
        endpoint: str,
        status_code: int,
        duration: float,
        request_size: Optional[int] = None,
        response_size: Optional[int] = None
    ) -> None:
        """
        Record HTTP request metrics.
        
        Args:
            method: HTTP method
            endpoint: Request endpoint
            status_code: Response status code
            duration: Request duration in seconds
            request_size: Request size in bytes (optional)
            response_size: Response size in bytes (optional)
        """
        if not self.enabled:
            return
            
        labels = {'method': method, 'endpoint': endpoint, 'service': self.service_name}
        
        self.http_requests_total.labels(
            method=method,
            endpoint=endpoint,
            status_code=str(status_code),
            service=self.service_name
        ).inc()
        
        self.http_request_duration.labels(**labels).observe(duration)
        
        if request_size is not None:
            self.http_request_size.labels(**labels).observe(request_size)
            
        if response_size is not None:
            self.http_response_size.labels(**labels).observe(response_size)
    
    def record_db_operation(
        self,
        operation: str,
        table: str,
        duration: float,
        success: bool = True
    ) -> None:
        """
        Record database operation metrics.
        
        Args:
            operation: Database operation type (select, insert, update, delete)
            table: Table name
            duration: Operation duration in seconds
            success: Whether operation was successful
        """
        if not self.enabled:
            return
            
        status = 'success' if success else 'error'
        
        self.db_operations_total.labels(
            operation=operation,
            table=table,
            status=status,
            service=self.service_name
        ).inc()
        
        self.db_operation_duration.labels(
            operation=operation,
            table=table,
            service=self.service_name
        ).observe(duration)
    
    def record_message_produced(self, topic: str) -> None:
        """
        Record message production metrics.
        
        Args:
            topic: Message topic/queue name
        """
        if not self.enabled:
            return
            
        self.mq_messages_produced.labels(
            topic=topic,
            service=self.service_name
        ).inc()
    
    def record_message_consumed(
        self,
        topic: str,
        duration: float,
        success: bool = True
    ) -> None:
        """
        Record message consumption metrics.
        
        Args:
            topic: Message topic/queue name
            duration: Processing duration in seconds
            success: Whether processing was successful
        """
        if not self.enabled:
            return
            
        status = 'success' if success else 'error'
        
        self.mq_messages_consumed.labels(
            topic=topic,
            status=status,
            service=self.service_name
        ).inc()
        
        self.mq_message_processing_duration.labels(
            topic=topic,
            service=self.service_name
        ).observe(duration)
    
    def record_business_operation(
        self,
        operation_type: str,
        duration: float,
        success: bool = True
    ) -> None:
        """
        Record business operation metrics.
        
        Args:
            operation_type: Type of business operation
            duration: Operation duration in seconds
            success: Whether operation was successful
        """
        if not self.enabled:
            return
            
        status = 'success' if success else 'error'
        
        self.business_operations_total.labels(
            operation_type=operation_type,
            status=status,
            service=self.service_name
        ).inc()
        
        self.business_operation_duration.labels(
            operation_type=operation_type,
            service=self.service_name
        ).observe(duration)
    
    def record_error(self, error_type: str, component: str) -> None:
        """
        Record error metrics.
        
        Args:
            error_type: Type of error
            component: Component where error occurred
        """
        if not self.enabled:
            return
            
        self.errors_total.labels(
            error_type=error_type,
            component=component,
            service=self.service_name
        ).inc()
    
    def set_gauge(self, metric_name: str, value: float, labels: Optional[Dict[str, str]] = None) -> None:
        """
        Set gauge metric value.
        
        Args:
            metric_name: Name of the gauge metric
            value: Value to set
            labels: Optional labels
        """
        if not self.enabled:
            return
            
        if hasattr(self, metric_name):
            metric = getattr(self, metric_name)
            if labels:
                metric.labels(**labels, service=self.service_name).set(value)
            else:
                metric.labels(service=self.service_name).set(value)
    
    def create_custom_counter(
        self,
        name: str,
        description: str,
        labels: Optional[List[str]] = None
    ) -> Counter:
        """
        Create a custom counter metric.
        
        Args:
            name: Metric name
            description: Metric description
            labels: Optional label names
            
        Returns:
            Counter metric instance
        """
        if not self.enabled:
            return Counter()
            
        if labels is None:
            labels = []
        labels.append('service')
        
        counter = Counter(name, description, labels)
        self.custom_metrics[name] = counter
        return counter
    
    def create_custom_histogram(
        self,
        name: str,
        description: str,
        labels: Optional[List[str]] = None,
        buckets: Optional[List[float]] = None
    ) -> Histogram:
        """
        Create a custom histogram metric.
        
        Args:
            name: Metric name
            description: Metric description
            labels: Optional label names
            buckets: Optional histogram buckets
            
        Returns:
            Histogram metric instance
        """
        if not self.enabled:
            return Histogram()
            
        if labels is None:
            labels = []
        labels.append('service')
        
        histogram = Histogram(name, description, labels, buckets=buckets)
        self.custom_metrics[name] = histogram
        return histogram
    
    def create_custom_gauge(
        self,
        name: str,
        description: str,
        labels: Optional[List[str]] = None
    ) -> Gauge:
        """
        Create a custom gauge metric.
        
        Args:
            name: Metric name
            description: Metric description
            labels: Optional label names
            
        Returns:
            Gauge metric instance
        """
        if not self.enabled:
            return Gauge()
            
        if labels is None:
            labels = []
        labels.append('service')
        
        gauge = Gauge(name, description, labels)
        self.custom_metrics[name] = gauge
        return gauge
    
    def get_metrics(self) -> str:
        """
        Get metrics in Prometheus format.
        
        Returns:
            Metrics string in Prometheus format
        """
        if not self.enabled:
            return "# Prometheus client not available\n"
            
        try:
            return generate_latest()
        except Exception as e:
            logger.error(f"Failed to generate metrics: {e}")
            return f"# Error generating metrics: {e}\n"


def timed_operation(metrics: PrometheusMetrics, operation_type: str):
    """
    Decorator to time business operations.
    
    Args:
        metrics: PrometheusMetrics instance
        operation_type: Type of operation being timed
        
    Returns:
        Decorator function
    """
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        async def async_wrapper(*args, **kwargs):
            start_time = time.time()
            success = True
            try:
                result = await func(*args, **kwargs)
                return result
            except Exception as e:
                success = False
                metrics.record_error(type(e).__name__, func.__name__)
                raise
            finally:
                duration = time.time() - start_time
                metrics.record_business_operation(operation_type, duration, success)
        
        @wraps(func)
        def sync_wrapper(*args, **kwargs):
            start_time = time.time()
            success = True
            try:
                result = func(*args, **kwargs)
                return result
            except Exception as e:
                success = False
                metrics.record_error(type(e).__name__, func.__name__)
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


def setup_metrics_server(port: int = 8000) -> None:
    """
    Start Prometheus metrics HTTP server.
    
    Args:
        port: Port to serve metrics on
    """
    if not PROMETHEUS_AVAILABLE:
        logger.warning("Prometheus client not available. Metrics server not started.")
        return
        
    try:
        start_http_server(port)
        logger.info(f"Metrics server started on port {port}")
    except Exception as e:
        logger.error(f"Failed to start metrics server: {e}")
