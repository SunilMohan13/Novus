import logging
from prometheus_client import Counter, Histogram, Gauge, start_http_server

# Metrics for embedding service
embedding_requests_total = Counter(
    'embedding_requests_total',
    'Total embedding requests',
    ['tenant_id', 'model', 'status']
)

embedding_generation_duration_seconds = Histogram(
    'embedding_generation_duration_seconds',
    'Embedding generation duration in seconds',
    ['tenant_id', 'model', 'batch_size']
)

embeddings_generated_total = Counter(
    'embeddings_generated_total',
    'Total embeddings generated',
    ['tenant_id', 'model']
)

embedding_cache_hits_total = Counter(
    'embedding_cache_hits_total',
    'Total embedding cache hits',
    ['tenant_id']
)

embedding_cache_misses_total = Counter(
    'embedding_cache_misses_total',
    'Total embedding cache misses',
    ['tenant_id']
)

gcprod_operations_total = Counter(
    'gcprod_operations_total',
    'Total GC-PROD operations',
    ['tenant_id', 'operation', 'status']
)

active_embedding_jobs = Gauge(
    'active_embedding_jobs',
    'Number of active embedding jobs'
)

embedding_queue_size = Gauge(
    'embedding_queue_size',
    'Current embedding queue size'
)

def setup_monitoring():
    """Setup monitoring for embedding service"""
    # Setup logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    # Start Prometheus metrics server
    start_http_server(8005)
    
    logger = logging.getLogger("embedding-service")
    logger.info("Monitoring setup completed")

def record_embedding_request(tenant_id: str, model: str, status: str):
    """Record embedding request"""
    embedding_requests_total.labels(tenant_id=tenant_id, model=model, status=status).inc()

def record_embedding_duration(tenant_id: str, model: str, batch_size: int, duration: float):
    """Record embedding generation duration"""
    embedding_generation_duration_seconds.labels(
        tenant_id=tenant_id, model=model, batch_size=str(batch_size)
    ).observe(duration)

def record_embeddings_generated(tenant_id: str, model: str, count: int):
    """Record embeddings generated"""
    embeddings_generated_total.labels(tenant_id=tenant_id, model=model).inc(count)

def record_cache_hit(tenant_id: str):
    """Record cache hit"""
    embedding_cache_hits_total.labels(tenant_id=tenant_id).inc()

def record_cache_miss(tenant_id: str):
    """Record cache miss"""
    embedding_cache_misses_total.labels(tenant_id=tenant_id).inc()

def record_gcprod_operation(tenant_id: str, operation: str, status: str):
    """Record GC-PROD operation"""
    gcprod_operations_total.labels(tenant_id=tenant_id, operation=operation, status=status).inc()

def increment_active_jobs():
    """Increment active embedding jobs"""
    active_embedding_jobs.inc()

def decrement_active_jobs():
    """Decrement active embedding jobs"""
    active_embedding_jobs.dec()

def update_queue_size(size: int):
    """Update embedding queue size"""
    embedding_queue_size.set(size)
