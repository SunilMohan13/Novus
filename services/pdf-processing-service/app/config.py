"""
Optimized configuration settings for the PDF Processing Service.

This module provides enhanced configuration management with:
- Intelligent default values for optimal performance
- Advanced validation and constraints
- Environment-specific optimizations
- Performance tuning parameters
"""

from typing import Dict, Any, List, Optional, Union
from enum import Enum
import os
import psutil

from pydantic import Field, field_validator, ConfigDict, computed_field
from pydantic_settings import BaseSettings


class ProcessingMode(str, Enum):
    """Processing mode options"""
    SEQUENTIAL = "sequential"
    PARALLEL = "parallel"
    ADAPTIVE = "adaptive"  # Automatically choose based on PDF characteristics


class LogLevel(str, Enum):
    """Logging level options"""
    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


class OptimizedSettings(BaseSettings):
    """
    Optimized configuration settings for the PDF Processing Service.
    
    Provides intelligent defaults and advanced validation for optimal performance.
    """
    
    # Service identification
    service_name: str = Field(default="pdf-processing-service", description="Name of the service")
    service_version: str = Field(default="2.0.0", description="Version of the service")
    environment: str = Field(default="development", description="Environment (development, staging, production)")
    
    # Logging configuration with enhanced options
    log_level: LogLevel = Field(default=LogLevel.INFO, description="Logging level")
    log_format: str = Field(default="structured", description="Log format (structured or simple)")
    enable_file_logging: bool = Field(default=False, description="Enable file logging")
    log_file_path: Optional[str] = Field(default=None, description="Path to log file")
    enable_correlation_logging: bool = Field(default=True, description="Enable correlation ID logging")
    log_performance_metrics: bool = Field(default=True, description="Log performance metrics")
    
    # Monitoring configuration
    enable_metrics: bool = Field(default=True, description="Enable Prometheus metrics")
    metrics_port: int = Field(default=8004, description="Port for metrics endpoint")
    enable_detailed_metrics: bool = Field(default=True, description="Enable detailed performance metrics")
    metrics_collection_interval: int = Field(default=10, description="Metrics collection interval in seconds")
    
    # Kafka configuration with optimized defaults
    kafka_bootstrap_servers: str = Field(..., description="Kafka bootstrap servers")
    kafka_upload_topic: str = Field(default="upload_events", description="Topic for upload events")
    kafka_chunk_topic: str = Field(default="chunk_events", description="Topic for chunk events")
    kafka_status_topic: str = Field(default="status_updates", description="Topic for status updates")
    kafka_consumer_group: str = Field(default="pdf-processing-workers", description="Kafka consumer group")
    kafka_security_protocol: str = Field(default="PLAINTEXT", description="Kafka security protocol")
    kafka_sasl_mechanism: Optional[str] = Field(default=None, description="Kafka SASL mechanism")
    kafka_sasl_username: Optional[str] = Field(default=None, description="Kafka SASL username")
    kafka_sasl_password: Optional[str] = Field(default=None, description="Kafka SASL password")
    
    # Kafka timeout configuration (can be overridden by environment variables)
    kafka_session_timeout_ms: int = Field(default=300000, description="Kafka session timeout in milliseconds")
    kafka_heartbeat_interval_ms: int = Field(default=30000, description="Kafka heartbeat interval in milliseconds")
    kafka_max_poll_interval_ms: int = Field(default=3600000, description="Kafka max poll interval in milliseconds")
    
    # Optimized Kafka consumer configuration for long-running DocLing tasks
    @computed_field
    @property
    def kafka_consumer_config(self) -> Dict[str, Any]:
        """Generate Kafka consumer config with environment-configurable timeouts"""
        return {
            "auto_offset_reset": "earliest",
            "max_poll_records": 1,  # Process one at a time for long-running tasks
            "session_timeout_ms": self.kafka_session_timeout_ms,
            "heartbeat_interval_ms": self.kafka_heartbeat_interval_ms,
            "max_poll_interval_ms": self.kafka_max_poll_interval_ms,
            "request_timeout_ms": self.kafka_session_timeout_ms + 10000,  # Session timeout + 10 seconds
            "connections_max_idle_ms": 540000,  # 9 minutes
            "fetch_min_bytes": 1,
            "fetch_max_wait_ms": 500,
            "enable_auto_commit": False,  # Manual commit for reliability
        }
    
    # Optimized Kafka producer configuration
    kafka_producer_config: Dict[str, Any] = Field(default_factory=lambda: {
        "acks": "all",
        "retries": 5,
        "retry_backoff_ms": 100,
        "request_timeout_ms": 30000,
        "max_in_flight_requests_per_connection": 1,
        "batch_size": 16384,  # Optimize for throughput
        "linger_ms": 5,  # Small delay for batching
        "compression_type": "gzip",  # Compress messages
    })
    
    # Object Storage configuration
    minio_endpoint: str = Field(..., description="MinIO endpoint URL")
    minio_access_key: str = Field(..., description="MinIO access key")
    minio_secret_key: str = Field(..., description="MinIO secret key")
    minio_bucket_name: str = Field(..., description="MinIO bucket name")
    minio_secure: bool = Field(default=False, description="Use HTTPS for MinIO")
    minio_region: str = Field(default="us-east-1", description="MinIO region")
    
    # Redis configuration
    redis_url: str = Field(..., description="Redis connection URL")
    redis_max_connections: int = Field(default=20, description="Maximum Redis connections")
    redis_timeout: int = Field(default=5, description="Redis operation timeout in seconds")
    redis_status_ttl: int = Field(default=604800, description="Status tracking TTL in seconds (7 days)")
    
    # Optimized PDF Processing configuration
    processing_mode: ProcessingMode = Field(default=ProcessingMode.ADAPTIVE, description="Processing mode")
    
    # Chunking configuration - optimized for better performance
    chunk_size_tokens: int = Field(default=1500, description="Target chunk size in tokens")
    chunk_overlap_tokens: int = Field(default=200, description="Overlap between chunks in tokens")
    max_chunk_size: int = Field(default=2500, description="Maximum chunk size in tokens")
    min_chunk_size: int = Field(default=300, description="Minimum chunk size in tokens")
    chunk_batch_size: int = Field(default=50, description="Batch size for chunk publishing")
    
    # Intelligent chunking parameters
    enable_semantic_chunking: bool = Field(default=True, description="Enable semantic-aware chunking")
    enable_adaptive_chunking: bool = Field(default=True, description="Adapt chunk size based on content")
    chunk_quality_threshold: float = Field(default=0.7, description="Quality threshold for chunks")
    
    # Parallel processing configuration
    enable_parallel_processing: bool = Field(default=True, description="Enable parallel processing")
    max_workers: int = Field(default=0, description="Maximum worker processes (0 = auto-detect)")
    worker_memory_limit_mb: int = Field(default=1536, description="Memory limit per worker in MB")
    
    # DocLing configuration - optimized for performance
    docling_pages_per_chunk: int = Field(default=25, description="Pages per DocLing chunk (reduced for better parallelization)")
    docling_process_workers: int = Field(default=0, description="DocLing worker processes (0 = auto-detect)")
    docling_max_tokens: int = Field(default=1500, description="Maximum tokens per DocLing chunk")
    docling_overlap_tokens: int = Field(default=200, description="Overlap tokens for DocLing chunks")
    docling_enable_batching: bool = Field(default=True, description="Enable DocLing batching")
    docling_batch_size: int = Field(default=3, description="DocLing batch size")
    docling_split_by_title: bool = Field(default=True, description="Split by document titles")
    docling_split_by_page: bool = Field(default=False, description="Split by pages")
    
    # Performance optimization settings
    torch_num_threads: int = Field(default=0, description="Number of PyTorch threads (0 = auto-detect)")
    tokenizers_parallelism: bool = Field(default=True, description="Enable tokenizers parallelism")
    enable_memory_optimization: bool = Field(default=True, description="Enable memory optimizations")
    enable_cpu_optimization: bool = Field(default=True, description="Enable CPU optimizations")
    
    # Timeout settings - optimized for reliability
    processing_timeout: int = Field(default=3600, description="Overall processing timeout in seconds")
    worker_process_timeout: int = Field(default=1800, description="Worker process timeout in seconds")
    docling_processing_timeout: int = Field(default=1200, description="DocLing processing timeout in seconds")
    pdf_analysis_timeout: int = Field(default=300, description="PDF analysis timeout in seconds")
    
    # OCR configuration (disabled by default for performance)
    enable_ocr: bool = Field(default=False, description="Enable OCR processing")
    ocr_languages: List[str] = Field(default=["en"], description="OCR languages")
    ocr_confidence_threshold: float = Field(default=0.7, description="OCR confidence threshold")
    ocr_timeout: int = Field(default=300, description="OCR processing timeout in seconds")
    
    # Content analysis settings
    enable_table_extraction: bool = Field(default=True, description="Enable table extraction")
    enable_image_extraction: bool = Field(default=False, description="Enable image extraction")
    enable_metadata_extraction: bool = Field(default=True, description="Enable metadata extraction")
    
    # Quality control settings
    min_text_length: int = Field(default=50, description="Minimum text length for chunks")
    max_empty_chunks: int = Field(default=5, description="Maximum empty chunks allowed")
    enable_deduplication: bool = Field(default=True, description="Enable chunk deduplication")
    enable_quality_filtering: bool = Field(default=True, description="Enable quality filtering")
    
    # Advanced processing settings
    enable_async_summary_generation: bool = Field(default=True, description="Enable async summary generation")
    summary_batch_size: int = Field(default=10, description="Batch size for summary generation")
    enable_chunk_deduplication: bool = Field(default=True, description="Enable chunk deduplication")
    enable_progressive_processing: bool = Field(default=True, description="Enable progressive processing")
    
    # Memory management settings
    memory_limit_mb: int = Field(default=0, description="Memory limit in MB (0 = auto-detect)")
    enable_memory_monitoring: bool = Field(default=True, description="Enable memory monitoring")
    memory_cleanup_threshold: float = Field(default=0.8, description="Memory cleanup threshold (0.0-1.0)")
    
    # Error handling and retry settings
    max_retry_attempts: int = Field(default=3, description="Maximum retry attempts")
    retry_backoff_factor: float = Field(default=2.0, description="Retry backoff factor")
    enable_graceful_degradation: bool = Field(default=True, description="Enable graceful degradation")
    enable_fallback_processing: bool = Field(default=True, description="Enable fallback processing")
    
    # Computed fields for auto-detection
    @computed_field
    @property
    def auto_max_workers(self) -> int:
        """Auto-detect optimal number of workers"""
        if self.max_workers > 0:
            return self.max_workers
        
        cpu_count = os.cpu_count() or 4
        available_memory_gb = psutil.virtual_memory().available / (1024**3)
        
        # Very conservative approach: limit workers to prevent resource exhaustion
        max_by_cpu = max(1, min(2, cpu_count // 2))  # Cap at 2 workers
        max_by_memory = max(1, int(available_memory_gb // 2.5))  # 2.5GB per worker for safety
        
        return min(max_by_cpu, max_by_memory, 2)  # Cap at 2 workers for stability
    
    @computed_field
    @property
    def auto_docling_workers(self) -> int:
        """Auto-detect optimal number of DocLing workers"""
        if self.docling_process_workers > 0:
            return self.docling_process_workers
        
        # More conservative for DocLing due to memory requirements
        return max(1, min(self.auto_max_workers, 4))
    
    @computed_field
    @property
    def auto_torch_threads(self) -> int:
        """Auto-detect optimal number of PyTorch threads"""
        if self.torch_num_threads > 0:
            return self.torch_num_threads
        
        cpu_count = os.cpu_count() or 4
        # Conservative thread count to avoid oversubscription
        return max(1, min(cpu_count // 2, 4))
    
    @computed_field
    @property
    def auto_memory_limit_mb(self) -> int:
        """Auto-detect memory limit"""
        if self.memory_limit_mb > 0:
            return self.memory_limit_mb
        
        available_memory_mb = psutil.virtual_memory().available / (1024**2)
        # Use 70% of available memory, minimum 2GB
        return max(2048, int(available_memory_mb * 0.7))
    
    # Validation methods
    @field_validator('chunk_size_tokens', 'chunk_overlap_tokens', 'max_chunk_size', 'min_chunk_size')
    @classmethod
    def validate_chunk_params(cls, v: int) -> int:
        """Validate chunk parameters are reasonable."""
        if v <= 0:
            raise ValueError("Chunk parameters must be positive")
        if v > 10000:
            raise ValueError("Chunk parameters cannot exceed 10000")
        return v
    
    @field_validator('chunk_overlap_tokens')
    @classmethod
    def validate_chunk_overlap(cls, v: int, info) -> int:
        """Validate chunk overlap is less than chunk size."""
        if info.data and 'chunk_size_tokens' in info.data:
            chunk_size = info.data['chunk_size_tokens']
            if v >= chunk_size:
                raise ValueError("Chunk overlap must be less than chunk size")
        return v
    
    @field_validator('processing_timeout', 'worker_process_timeout', 'docling_processing_timeout')
    @classmethod
    def validate_timeouts(cls, v: int) -> int:
        """Validate timeout values are reasonable."""
        if v <= 0:
            raise ValueError("Timeout values must be positive")
        if v > 7200:  # 2 hours max
            raise ValueError("Timeout values cannot exceed 2 hours")
        return v
    
    @field_validator('ocr_confidence_threshold', 'chunk_quality_threshold', 'memory_cleanup_threshold')
    @classmethod
    def validate_thresholds(cls, v: float) -> float:
        """Validate threshold values are between 0 and 1."""
        if not 0.0 <= v <= 1.0:
            raise ValueError("Threshold values must be between 0.0 and 1.0")
        return v
    
    @field_validator('retry_backoff_factor')
    @classmethod
    def validate_backoff_factor(cls, v: float) -> float:
        """Validate retry backoff factor is reasonable."""
        if v < 1.0:
            raise ValueError("Retry backoff factor must be >= 1.0")
        if v > 10.0:
            raise ValueError("Retry backoff factor cannot exceed 10.0")
        return v
    
    def get_processing_strategy(self, page_count: int, file_size_mb: float) -> Dict[str, Any]:
        """
        Get optimal processing strategy based on PDF characteristics and current settings.
        
        Args:
            page_count: Number of pages in the PDF
            file_size_mb: File size in megabytes
            
        Returns:
            Dictionary with processing strategy parameters
        """
        strategy = {
            "use_parallel": False,
            "worker_count": 1,
            "pages_per_chunk": self.docling_pages_per_chunk,
            "max_tokens": self.docling_max_tokens,
            "processing_mode": "sequential"
        }
        
        if self.processing_mode == ProcessingMode.SEQUENTIAL:
            return strategy
        
        # Determine if parallel processing should be used
        if self.processing_mode == ProcessingMode.PARALLEL:
            use_parallel = True
        else:  # ADAPTIVE
            # Use parallel for larger PDFs
            use_parallel = (
                page_count >= 20 and 
                file_size_mb >= 5.0 and 
                self.enable_parallel_processing and
                not self.enable_ocr  # Disable parallel if OCR is enabled
            )
        
        if use_parallel:
            strategy.update({
                "use_parallel": True,
                "worker_count": min(self.auto_docling_workers, max(1, page_count // 20)),
                "processing_mode": "parallel"
            })
            
            # Adjust chunk size for parallel processing
            if page_count > 100:
                strategy["pages_per_chunk"] = min(80, self.docling_pages_per_chunk * 2)
            elif page_count < 30:
                strategy["pages_per_chunk"] = max(10, self.docling_pages_per_chunk // 2)
        
        return strategy
    
    model_config = ConfigDict(
        env_file=".env",
        case_sensitive=False,
        extra="allow",
        validate_assignment=True
    )


def get_optimized_settings() -> OptimizedSettings:
    """
    Get the optimized application settings.
    
    Returns:
        OptimizedSettings: Configuration settings instance with intelligent defaults
    """
    return OptimizedSettings()
