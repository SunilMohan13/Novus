import logging
from prometheus_fastapi_instrumentator import Instrumentator
from prometheus_client import Counter, Histogram, Gauge
from fastapi import FastAPI

# Custom metrics for collection registry
collections_total = Counter(
    'collections_total',
    'Total number of collections',
    ['tenant_id', 'status']
)

collection_operations_total = Counter(
    'collection_operations_total',
    'Total collection operations',
    ['operation', 'status']
)

version_operations_total = Counter(
    'version_operations_total',
    'Total version operations',
    ['operation', 'status']
)

collection_resolution_duration_seconds = Histogram(
    'collection_resolution_duration_seconds',
    'Time spent resolving collections',
    ['cache_hit']
)

active_collections_gauge = Gauge(
    'active_collections_current',
    'Number of currently active collections'
)

deprecated_collections_gauge = Gauge(
    'deprecated_collections_current',
    'Number of currently deprecated collections'
)

cache_operations_total = Counter(
    'cache_operations_total',
    'Total cache operations',
    ['operation', 'result']
)

def setup_monitoring(app: FastAPI):
    """Setup monitoring for collection registry service"""
    
    # Setup Prometheus instrumentator
    instrumentator = Instrumentator(
        should_group_status_codes=False,
        should_ignore_untemplated=True,
        should_respect_env_var=True,
        should_instrument_requests_inprogress=True,
        excluded_handlers=["/health", "/metrics"],
        env_var_name="ENABLE_METRICS",
    )
    
    instrumentator.instrument(app)
    instrumentator.expose(app, endpoint="/metrics")
    
    # Setup logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    logger = logging.getLogger("collection-registry")
    logger.info("Monitoring setup completed")

def record_collection_operation(operation: str, status: str):
    """Record collection operation metrics"""
    collection_operations_total.labels(operation=operation, status=status).inc()

def record_version_operation(operation: str, status: str):
    """Record version operation metrics"""
    version_operations_total.labels(operation=operation, status=status).inc()

def record_collection_count(tenant_id: str, status: str, count: int):
    """Record collection count metrics"""
    collections_total.labels(tenant_id=tenant_id, status=status).inc(count)

def record_resolution_duration(cache_hit: bool, duration: float):
    """Record collection resolution duration"""
    cache_hit_str = "hit" if cache_hit else "miss"
    collection_resolution_duration_seconds.labels(cache_hit=cache_hit_str).observe(duration)

def update_active_collections_count(count: int):
    """Update active collections gauge"""
    active_collections_gauge.set(count)

def update_deprecated_collections_count(count: int):
    """Update deprecated collections gauge"""
    deprecated_collections_gauge.set(count)

def record_cache_operation(operation: str, result: str):
    """Record cache operation metrics"""
    cache_operations_total.labels(operation=operation, result=result).inc()
