"""
Enhanced monitoring system for PDF processing service.

This module provides comprehensive monitoring with:
- Detailed performance metrics
- Correlation ID tracking
- Memory and resource monitoring
- Processing stage analytics
- Error tracking and alerting
"""

import logging
import time
import psutil
import threading
from typing import Dict, Any, Optional, List
from dataclasses import dataclass, field
from contextlib import contextmanager
from datetime import datetime, timezone
from prometheus_client import (
    Counter, Histogram, Gauge, Info, start_http_server,
    CollectorRegistry, REGISTRY
)

logger = logging.getLogger(__name__)


# Enhanced Prometheus Metrics
class PDFProcessingMetrics:
    """Comprehensive PDF processing metrics collection"""
    
    def __init__(self, tenant_id: str = None, event_id: str = None):
        self.tenant_id = tenant_id or "default"
        self.event_id = event_id or "unknown"
        self.start_time = None
        self.stage_timers = {}
        
        # Service information
        self.service_info = Info(
            'pdf_processing_service_info',
            'PDF Processing Service information'
        )
        
        # Request metrics
        self.requests_total = Counter(
            'pdf_processing_requests_total',
            'Total PDF processing requests',
            ['tenant_id', 'status', 'processing_mode']
        )
        
        self.processing_duration = Histogram(
            'pdf_processing_duration_seconds',
            'PDF processing duration in seconds',
            ['tenant_id', 'processing_mode', 'pdf_size_category'],
            buckets=[0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, float('inf')]
        )
        
        # Stage-specific metrics
        self.stage_duration = Histogram(
            'pdf_processing_stage_duration_seconds',
            'Duration of individual processing stages',
            ['tenant_id', 'stage', 'processing_mode'],
            buckets=[0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 180.0, float('inf')]
        )
        
        # Content metrics
        self.pages_processed = Counter(
            'pdf_pages_processed_total',
            'Total PDF pages processed',
            ['tenant_id', 'processing_mode']
        )
        
        self.chunks_generated = Counter(
            'pdf_chunks_generated_total',
            'Total chunks generated',
            ['tenant_id', 'chunk_type', 'processing_mode']
        )
        
        self.tokens_processed = Counter(
            'pdf_tokens_processed_total',
            'Total tokens processed',
            ['tenant_id', 'processing_mode']
        )
        
        # Performance metrics
        self.processing_speed = Histogram(
            'pdf_processing_speed_pages_per_second',
            'PDF processing speed in pages per second',
            ['tenant_id', 'processing_mode'],
            buckets=[0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 50.0, float('inf')]
        )
        
        self.chunk_generation_speed = Histogram(
            'pdf_chunk_generation_speed_chunks_per_second',
            'Chunk generation speed',
            ['tenant_id', 'processing_mode'],
            buckets=[0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 50.0, 100.0, float('inf')]
        )
        
        # Parallel processing metrics
        self.parallel_efficiency = Histogram(
            'pdf_parallel_processing_efficiency',
            'Parallel processing efficiency ratio',
            ['tenant_id', 'worker_count'],
            buckets=[0.2, 0.5, 0.8, 1.0, 1.5, 2.0, 3.0, 4.0, float('inf')]
        )
        
        self.worker_utilization = Gauge(
            'pdf_processing_worker_utilization',
            'Current worker utilization',
            ['tenant_id', 'worker_type']
        )
        
        # Resource metrics
        self.memory_usage = Gauge(
            'pdf_processing_memory_usage_mb',
            'Memory usage in MB',
            ['process_stage', 'tenant_id']
        )
        
        self.cpu_usage = Gauge(
            'pdf_processing_cpu_usage_percent',
            'CPU usage percentage',
            ['tenant_id']
        )
        
        # Quality metrics
        self.deduplication_ratio = Histogram(
            'pdf_chunk_deduplication_ratio',
            'Ratio of chunks removed during deduplication',
            ['tenant_id'],
            buckets=[0.0, 0.05, 0.1, 0.2, 0.3, 0.5, 0.7, 1.0]
        )
        
        self.chunk_size_distribution = Histogram(
            'pdf_chunk_size_tokens',
            'Distribution of chunk sizes in tokens',
            ['tenant_id', 'chunk_type'],
            buckets=[100, 300, 500, 800, 1200, 1500, 2000, 3000, float('inf')]
        )
        
        # Error metrics
        self.errors_total = Counter(
            'pdf_processing_errors_total',
            'Total processing errors',
            ['tenant_id', 'error_type', 'stage']
        )
        
        self.retry_attempts = Counter(
            'pdf_processing_retry_attempts_total',
            'Total retry attempts',
            ['tenant_id', 'stage', 'retry_reason']
        )
        
        # Queue and concurrency metrics
        self.active_jobs = Gauge(
            'pdf_processing_active_jobs',
            'Number of active processing jobs',
            ['tenant_id']
        )
        
        self.queue_size = Gauge(
            'pdf_processing_queue_size',
            'Current processing queue size'
        )
        
        self.queue_wait_time = Histogram(
            'pdf_processing_queue_wait_seconds',
            'Time spent waiting in queue',
            ['tenant_id'],
            buckets=[0.1, 0.5, 1.0, 5.0, 10.0, 30.0, 60.0, 300.0, float('inf')]
        )
        
        # Liveness signals, scraped by the container healthcheck.
        #
        # A live process is not the same as a working worker: the loop can be
        # wedged or the consumer detached while the process is perfectly healthy,
        # which is exactly the state a process-existence check calls "up".
        self.worker_ready = Gauge(
            'pdf_processing_worker_ready',
            '1 once the worker has initialised its models, consumer and producer'
        )
        
        self.worker_heartbeat = Gauge(
            'pdf_processing_worker_heartbeat_timestamp_seconds',
            'Unix timestamp of the last poll-loop heartbeat'
        )
    
    def __enter__(self):
        """Context manager entry"""
        import time
        self.start_time = time.time()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit"""
        import time
        if self.start_time:
            total_duration = time.time() - self.start_time
            status = "success" if exc_type is None else "error"
            
            # Record basic metrics
            self.requests_total.labels(
                tenant_id=self.tenant_id,
                status=status,
                processing_mode="optimized"
            ).inc()
            
            self.processing_duration.labels(
                tenant_id=self.tenant_id,
                processing_mode="optimized",
                pdf_size_category="medium"
            ).observe(total_duration)
        
        return False  # Don't suppress exceptions
    
    def start_stage(self, stage_name: str):
        """Start timing a processing stage"""
        import time
        self.stage_timers[stage_name] = time.time()
    
    def end_stage(self, stage_name: str) -> float:
        """End timing a processing stage"""
        import time
        if stage_name in self.stage_timers:
            duration = time.time() - self.stage_timers[stage_name]
            
            # Record stage metrics
            self.stage_duration.labels(
                tenant_id=self.tenant_id,
                stage=stage_name,
                processing_mode="optimized"
            ).observe(duration)
            
            del self.stage_timers[stage_name]
            return duration
        return 0.0
    
    def record_processing_results(self, pages: int, chunks_before: int, chunks_after: int, 
                                workers_used: int, total_tokens: int):
        """Record comprehensive processing results"""
        import time
        if self.start_time:
            total_duration = time.time() - self.start_time
            
            # Record performance metrics
            self.pages_processed.labels(
                tenant_id=self.tenant_id,
                processing_mode="optimized"
            ).inc(pages)
            
            self.chunks_generated.labels(
                tenant_id=self.tenant_id,
                chunk_type="section",
                processing_mode="optimized"
            ).inc(chunks_after)
            
            self.tokens_processed.labels(
                tenant_id=self.tenant_id,
                processing_mode="optimized"
            ).inc(total_tokens)


# Global metrics instance
_metrics_instance: Optional[PDFProcessingMetrics] = None
_metrics_lock = threading.Lock()


def get_metrics() -> PDFProcessingMetrics:
    """Get or create global metrics instance"""
    global _metrics_instance
    if _metrics_instance is None:
        with _metrics_lock:
            if _metrics_instance is None:
                _metrics_instance = PDFProcessingMetrics()
    return _metrics_instance


@dataclass
class ProcessingSession:
    """Enhanced processing session with comprehensive tracking"""
    tenant_id: str
    event_id: str
    correlation_id: str
    start_time: float = field(default_factory=time.time)
    stage_timers: Dict[str, float] = field(default_factory=dict)
    stage_durations: Dict[str, float] = field(default_factory=dict)
    processing_mode: str = "sequential"
    worker_count: int = 1
    pdf_size_category: str = "medium"
    
    def __post_init__(self):
        self.metrics = get_metrics()
        self.metrics.active_jobs.labels(tenant_id=self.tenant_id).inc()
    
    def start_stage(self, stage_name: str):
        """Start timing a processing stage"""
        self.stage_timers[stage_name] = time.time()
        self._update_memory_usage(stage_name)
        logger.info(f"[{self.correlation_id}] Started stage: {stage_name}")
    
    def end_stage(self, stage_name: str) -> float:
        """End timing a processing stage"""
        if stage_name in self.stage_timers:
            duration = time.time() - self.stage_timers[stage_name]
            self.stage_durations[stage_name] = duration
            
            # Record stage metrics
            self.metrics.stage_duration.labels(
                tenant_id=self.tenant_id,
                stage=stage_name,
                processing_mode=self.processing_mode
            ).observe(duration)
            
            del self.stage_timers[stage_name]
            logger.info(f"[{self.correlation_id}] Completed stage: {stage_name} ({duration:.2f}s)")
            return duration
        return 0.0
    
    def record_processing_results(self, pages: int, chunks_before: int, chunks_after: int, 
                                total_tokens: int, chunk_sizes: List[int]):
        """Record comprehensive processing results"""
        total_duration = time.time() - self.start_time
        
        # Basic metrics
        self.metrics.requests_total.labels(
            tenant_id=self.tenant_id,
            status="success",
            processing_mode=self.processing_mode
        ).inc()
        
        self.metrics.processing_duration.labels(
            tenant_id=self.tenant_id,
            processing_mode=self.processing_mode,
            pdf_size_category=self.pdf_size_category
        ).observe(total_duration)
        
        self.metrics.pages_processed.labels(
            tenant_id=self.tenant_id,
            processing_mode=self.processing_mode
        ).inc(pages)
        
        self.metrics.chunks_generated.labels(
            tenant_id=self.tenant_id,
            chunk_type="section",
            processing_mode=self.processing_mode
        ).inc(chunks_after)
        
        self.metrics.tokens_processed.labels(
            tenant_id=self.tenant_id,
            processing_mode=self.processing_mode
        ).inc(total_tokens)
        
        # Performance metrics
        if total_duration > 0:
            pages_per_sec = pages / total_duration
            chunks_per_sec = chunks_after / total_duration
            
            self.metrics.processing_speed.labels(
                tenant_id=self.tenant_id,
                processing_mode=self.processing_mode
            ).observe(pages_per_sec)
            
            self.metrics.chunk_generation_speed.labels(
                tenant_id=self.tenant_id,
                processing_mode=self.processing_mode
            ).observe(chunks_per_sec)
        
        # Quality metrics
        if chunks_before > 0:
            dedup_ratio = (chunks_before - chunks_after) / chunks_before
            self.metrics.deduplication_ratio.labels(
                tenant_id=self.tenant_id
            ).observe(dedup_ratio)
        
        # Chunk size distribution
        for size in chunk_sizes:
            self.metrics.chunk_size_distribution.labels(
                tenant_id=self.tenant_id,
                chunk_type="section"
            ).observe(size)
        
        # Parallel processing efficiency
        if self.worker_count > 1:
            # Calculate efficiency based on actual vs expected speedup
            expected_speedup = min(self.worker_count, pages / 10)  # Assume 10 pages minimum per worker
            if expected_speedup > 1:
                # Rough efficiency calculation
                baseline_time = total_duration * self.worker_count  # Estimate sequential time
                efficiency = baseline_time / (total_duration * self.worker_count) if total_duration > 0 else 1.0
                
                self.metrics.parallel_efficiency.labels(
                    tenant_id=self.tenant_id,
                    worker_count=str(self.worker_count)
                ).observe(efficiency)
    
    def record_error(self, error_type: str, stage: str, error_message: str):
        """Record processing error"""
        self.metrics.errors_total.labels(
            tenant_id=self.tenant_id,
            error_type=error_type,
            stage=stage
        ).inc()
        
        self.metrics.requests_total.labels(
            tenant_id=self.tenant_id,
            status="error",
            processing_mode=self.processing_mode
        ).inc()
        
        logger.error(f"[{self.correlation_id}] Processing error in {stage}: {error_type} - {error_message}")
    
    def record_retry(self, stage: str, reason: str):
        """Record retry attempt"""
        self.metrics.retry_attempts.labels(
            tenant_id=self.tenant_id,
            stage=stage,
            retry_reason=reason
        ).inc()
        
        logger.warning(f"[{self.correlation_id}] Retry in {stage}: {reason}")
    
    def set_processing_mode(self, mode: str, worker_count: int = 1):
        """Set processing mode and worker count"""
        self.processing_mode = mode
        self.worker_count = worker_count
        
        self.metrics.worker_utilization.labels(
            tenant_id=self.tenant_id,
            worker_type="docling"
        ).set(worker_count)
    
    def set_pdf_size_category(self, pages: int, size_mb: float):
        """Set PDF size category for metrics"""
        if pages < 10 or size_mb < 1:
            self.pdf_size_category = "small"
        elif pages < 50 or size_mb < 10:
            self.pdf_size_category = "medium"
        elif pages < 200 or size_mb < 50:
            self.pdf_size_category = "large"
        else:
            self.pdf_size_category = "xlarge"
    
    def _update_memory_usage(self, stage: str):
        """Update memory usage metrics"""
        try:
            process = psutil.Process()
            memory_mb = process.memory_info().rss / 1024 / 1024
            
            self.metrics.memory_usage.labels(
                process_stage=stage,
                tenant_id=self.tenant_id
            ).set(memory_mb)
            
            # Update CPU usage
            cpu_percent = process.cpu_percent()
            self.metrics.cpu_usage.labels(
                tenant_id=self.tenant_id
            ).set(cpu_percent)
            
        except Exception as e:
            logger.debug(f"Failed to update resource metrics: {e}")
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        # Cleanup
        self.metrics.active_jobs.labels(tenant_id=self.tenant_id).dec()
        
        # Record final metrics if there was an error
        if exc_type is not None:
            error_type = exc_type.__name__ if exc_type else "Unknown"
            self.record_error(error_type, "overall", str(exc_val) if exc_val else "Unknown error")


class CorrelationLogger:
    """Enhanced logger with correlation ID and structured logging"""
    
    def __init__(self, name: str, correlation_id: str):
        self.logger = logging.getLogger(name)
        self.correlation_id = correlation_id
    
    def _format_message(self, message: str, **kwargs) -> str:
        """Format message with correlation ID and context"""
        context_parts = [f"[{self.correlation_id}]"]
        
        if kwargs:
            context_str = " | ".join(f"{k}={v}" for k, v in kwargs.items())
            context_parts.append(context_str)
        
        context = " ".join(context_parts)
        return f"{context} {message}"
    
    def info(self, message: str, **kwargs):
        self.logger.info(self._format_message(message, **kwargs))
    
    def debug(self, message: str, **kwargs):
        self.logger.debug(self._format_message(message, **kwargs))
    
    def warning(self, message: str, **kwargs):
        self.logger.warning(self._format_message(message, **kwargs))
    
    def error(self, message: str, **kwargs):
        self.logger.error(self._format_message(message, **kwargs))
    
    def exception(self, message: str, **kwargs):
        self.logger.exception(self._format_message(message, **kwargs))


def setup_enhanced_monitoring(service_name: str = "pdf-processing-service", 
                            service_version: str = "1.0.0",
                            metrics_port: int = 8004):
    """Setup enhanced monitoring with comprehensive metrics"""
    
    # Initialize metrics
    metrics = get_metrics()
    
    # Set service info
    metrics.service_info.info({
        'service_name': service_name,
        'version': service_version,
        'start_time': datetime.now(timezone.utc).isoformat()
    })
    
    # Setup logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    
    # Start Prometheus metrics server
    try:
        start_http_server(metrics_port)
        logger.info(f"Enhanced monitoring started on port {metrics_port}")
    except Exception as e:
        logger.error(f"Failed to start metrics server: {e}")
        raise
    
    return metrics


def get_correlation_logger(name: str, correlation_id: str) -> CorrelationLogger:
    """Get a correlation logger for structured logging"""
    return CorrelationLogger(name, correlation_id)


@contextmanager
def processing_session(tenant_id: str, event_id: str, correlation_id: str):
    """Context manager for processing session with comprehensive monitoring"""
    session = ProcessingSession(tenant_id, event_id, correlation_id)
    try:
        yield session
    finally:
        pass  # Cleanup handled by ProcessingSession.__exit__


# Convenience functions for backward compatibility
def record_processing_request(tenant_id: str, status: str, processing_mode: str = "sequential"):
    """Record PDF processing request"""
    metrics = get_metrics()
    metrics.requests_total.labels(
        tenant_id=tenant_id,
        status=status,
        processing_mode=processing_mode
    ).inc()


def update_queue_size(size: int):
    """Update processing queue size"""
    metrics = get_metrics()
    metrics.queue_size.set(size)


def record_queue_wait_time(tenant_id: str, wait_time: float):
    """Record queue wait time"""
    metrics = get_metrics()
    metrics.queue_wait_time.labels(tenant_id=tenant_id).observe(wait_time)


def mark_worker_ready(ready: bool = True):
    """Publish worker readiness for the container healthcheck."""
    get_metrics().worker_ready.set(1 if ready else 0)


def record_worker_heartbeat():
    """Stamp the current time as the last successful loop iteration."""
    get_metrics().worker_heartbeat.set(time.time())


# Compatibility functions for the optimized PDF processor
def record_docling_stage_duration(tenant_id: str, stage: str, duration: float, workers: int):
    """Record Docling processing stage duration with worker count"""
    metrics = get_metrics()
    if hasattr(metrics, 'stage_duration'):
        metrics.stage_duration.labels(
            tenant_id=tenant_id, 
            stage=stage, 
            processing_mode="parallel" if workers > 1 else "sequential"
        ).observe(duration)


def record_processing_speed(tenant_id: str, pages: int, duration: float, processing_mode: str = "parallel"):
    """Record PDF processing speed in pages per second"""
    metrics = get_metrics()
    if duration > 0 and hasattr(metrics, 'processing_speed'):
        pages_per_sec = pages / duration
        metrics.processing_speed.labels(
            tenant_id=tenant_id,
            processing_mode=processing_mode
        ).observe(pages_per_sec)


def record_chunk_generation_speed(tenant_id: str, chunks: int, duration: float, chunk_type: str = "section"):
    """Record chunk generation speed"""
    metrics = get_metrics()
    if duration > 0 and hasattr(metrics, 'chunk_generation_speed'):
        chunks_per_sec = chunks / duration
        metrics.chunk_generation_speed.labels(
            tenant_id=tenant_id,
            processing_mode="optimized"
        ).observe(chunks_per_sec)


def set_worker_utilization(tenant_id: str, worker_count: int):
    """Set current worker utilization"""
    metrics = get_metrics()
    if hasattr(metrics, 'worker_utilization'):
        metrics.worker_utilization.labels(
            tenant_id=tenant_id,
            worker_type="docling"
        ).set(worker_count)


def update_memory_usage(stage: str):
    """Update current memory usage for a processing stage"""
    try:
        import psutil
        process = psutil.Process()
        memory_mb = process.memory_info().rss / 1024 / 1024
        
        metrics = get_metrics()
        if hasattr(metrics, 'memory_usage'):
            metrics.memory_usage.labels(
                process_stage=stage,
                tenant_id="default"
            ).set(memory_mb)
        return memory_mb
    except ImportError:
        return 0.0


def record_deduplication_metrics(tenant_id: str, chunks_before: int, chunks_after: int):
    """Record deduplication effectiveness"""
    metrics = get_metrics()
    if chunks_before > 0 and hasattr(metrics, 'deduplication_ratio'):
        ratio = (chunks_before - chunks_after) / chunks_before
        metrics.deduplication_ratio.labels(tenant_id=tenant_id).observe(ratio)


def record_token_processing_rate(tenant_id: str, total_tokens: int, duration: float):
    """Record token processing rate"""
    metrics = get_metrics()
    if duration > 0 and hasattr(metrics, 'tokens_processed'):
        metrics.tokens_processed.labels(
            tenant_id=tenant_id,
            processing_mode="optimized"
        ).inc(total_tokens)
