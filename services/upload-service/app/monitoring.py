import logging
from prometheus_fastapi_instrumentator import Instrumentator
from prometheus_client import Counter, Histogram, Gauge
from fastapi import FastAPI

# Custom metrics
upload_requests_total = Counter(
    'upload_requests_total', 
    'Total number of upload requests',
    ['tenant_id', 'status']
)

upload_file_size_bytes = Histogram(
    'upload_file_size_bytes',
    'Size of uploaded files in bytes',
    ['tenant_id']
)

upload_processing_duration_seconds = Histogram(
    'upload_processing_duration_seconds',
    'Time spent processing uploads',
    ['tenant_id', 'stage']
)

active_uploads_gauge = Gauge(
    'active_uploads_current',
    'Number of currently active uploads'
)

metadata_extraction_success_total = Counter(
    'metadata_extraction_success_total',
    'Successful metadata extractions',
    ['extraction_method']
)

metadata_extraction_errors_total = Counter(
    'metadata_extraction_errors_total',
    'Failed metadata extractions',
    ['error_type']
)

def setup_monitoring(app: FastAPI):
    """Setup monitoring and metrics for the upload service"""
    
    # Setup Prometheus instrumentator
    instrumentator = Instrumentator(
        should_group_status_codes=False,
        should_ignore_untemplated=True,
        should_respect_env_var=True,
        should_instrument_requests_inprogress=True,
        excluded_handlers=["/health", "/metrics"],
        env_var_name="ENABLE_METRICS",
        inprogress_name="upload_service_requests_inprogress",
        inprogress_labels=True,
    )
    
    instrumentator.instrument(app)
    instrumentator.expose(app, endpoint="/metrics")
    
    # Setup logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    logger = logging.getLogger("upload-service")
    logger.info("Monitoring setup completed")

def record_upload_request(tenant_id: str, status: str):
    """Record upload request metrics"""
    upload_requests_total.labels(tenant_id=tenant_id, status=status).inc()

def record_file_size(tenant_id: str, size_bytes: int):
    """Record file size metrics"""
    upload_file_size_bytes.labels(tenant_id=tenant_id).observe(size_bytes)

def record_processing_duration(tenant_id: str, stage: str, duration: float):
    """Record processing duration metrics"""
    upload_processing_duration_seconds.labels(tenant_id=tenant_id, stage=stage).observe(duration)

def increment_active_uploads():
    """Increment active uploads counter"""
    active_uploads_gauge.inc()

def decrement_active_uploads():
    """Decrement active uploads counter"""
    active_uploads_gauge.dec()

def record_metadata_extraction_success(method: str):
    """Record successful metadata extraction"""
    metadata_extraction_success_total.labels(extraction_method=method).inc()

def record_metadata_extraction_error(error_type: str):
    """Record metadata extraction error"""
    metadata_extraction_errors_total.labels(error_type=error_type).inc()
