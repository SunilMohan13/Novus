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
    
    # How many chunk events are published per Kafka batch. Chunk *sizing* lives with
    # the Docling settings below, since it is the chunker that decides it.
    chunk_batch_size: int = Field(default=50, description="Batch size for chunk publishing")

    # Removed, along with the compose variables that set them: processing_mode,
    # chunk_size_tokens, chunk_overlap_tokens, max_chunk_size, min_chunk_size,
    # enable_semantic_chunking, enable_adaptive_chunking, chunk_quality_threshold,
    # enable_parallel_processing, max_workers and worker_memory_limit_mb.
    #
    # None were read by any code path. Chunk sizes come from docling_max_tokens and
    # docling_overlap_tokens, and parallelism from docling_document_concurrency, so
    # tuning the old names changed nothing while looking like it changed everything.
    
    # DocLing configuration
    #
    # Documents are converted in a single pass, so there is no pages-per-chunk
    # setting: slicing the PDF tore sections apart at arbitrary page boundaries and
    # existed only to enable a parallelism that was switched off in compose.
    # Parallelism now happens across documents (docling_document_concurrency).
    #
    # Removed deliberately: docling_split_by_title and docling_split_by_page.
    # HybridChunker has no such fields and, being a Pydantic model without an
    # `extra` policy, silently discarded them. A knob that does nothing is how this
    # class of bug recurs, so they are gone rather than left as documentation.
    docling_max_tokens: int = Field(
        default=512,
        description="Target tokens per chunk, counted with the embedder's tokenizer",
    )
    docling_overlap_tokens: int = Field(
        default=80,
        description="Tokens of the preceding chunk prepended for context (~15% of max_tokens)",
    )
    docling_tokenizer_model: str = Field(
        default="text-embedding-3-small",
        description="Model whose tokenizer sizes chunks; must match the embedding model",
    )
    docling_num_threads: int = Field(
        default=0,
        description="Docling inference threads (0 = auto-detect from CPU count)",
    )
    docling_document_concurrency: int = Field(
        default=1,
        description="Documents converted concurrently, each in a warm worker process",
    )
    docling_document_timeout: int = Field(
        default=1800,
        description="Docling per-document timeout in seconds; returns partial results on expiry",
    )
    # Removed with the slicing pipeline: docling_process_workers (workers now sit
    # at document level), docling_enable_batching and docling_batch_size (never
    # read by any code path).

    # Extraction coverage gate. A document failing these is routed to the DLQ
    # instead of being reported as successfully ingested.
    min_text_coverage_ratio: float = Field(
        default=0.5,
        description="Minimum fraction of pages needing a text layer when OCR did not run",
    )
    min_page_attribution_ratio: float = Field(
        default=0.6,
        description="Minimum fraction of extractable pages that must appear in some chunk",
    )

    # Selective OCR. Decided per document from PyMuPDF triage rather than globally,
    # and using the tesseract CLI already installed in the image rather than
    # EasyOCR's ~2GB of Torch weights.
    enable_selective_ocr: bool = Field(
        default=True,
        description="Enable OCR only for documents whose pages are largely image-only",
    )
    ocr_image_only_ratio_threshold: float = Field(
        default=0.2,
        description="Fraction of image-only pages above which a document gets OCR",
    )
    tesseract_languages: List[str] = Field(
        default=["eng"],
        description="Tesseract language codes (note: 'eng', not the ISO 'en')",
    )
    enable_table_structure_skip: bool = Field(
        default=True,
        description="Skip TableFormer for documents with no table signal on any page",
    )

    # Performance optimization settings.
    #
    # torch_num_threads covers incidental PyTorch/BLAS work only; Docling's own
    # inference is governed by docling_num_threads. Removed here:
    # enable_memory_optimization and enable_cpu_optimization, which named no
    # behaviour, and processing_timeout / worker_process_timeout, which were
    # superseded by docling_document_timeout and its derived outer guard.
    torch_num_threads: int = Field(default=0, description="Number of PyTorch threads (0 = auto-detect)")
    tokenizers_parallelism: bool = Field(default=True, description="Enable tokenizers parallelism")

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
    min_text_length: int = Field(
        default=50,
        description="Chunks shorter than this are merged into a neighbour, not discarded",
    )
    preserve_high_signal_short_chunks: bool = Field(
        default=True,
        description="Keep short chunks matching error-code/CLI patterns instead of merging them",
    )
    max_empty_chunks: int = Field(default=5, description="Maximum empty chunks allowed")
    enable_deduplication: bool = Field(default=True, description="Enable chunk deduplication")
    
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
    def auto_torch_threads(self) -> int:
        """Auto-detect optimal number of PyTorch threads"""
        if self.torch_num_threads > 0:
            return self.torch_num_threads
        
        cpu_count = os.cpu_count() or 4
        # Conservative thread count to avoid oversubscription
        return max(1, min(cpu_count // 2, 4))

    @computed_field
    @property
    def effective_torch_threads(self) -> int:
        """Threads for incidental PyTorch/BLAS work outside Docling's own inference."""
        return max(1, self.auto_torch_threads)

    @computed_field
    @property
    def effective_docling_threads(self) -> int:
        """
        Threads for Docling layout and TableFormer inference.

        Resolved here and passed explicitly as ``AcceleratorOptions.num_threads``.
        Left unset, Docling falls back to ``OMP_NUM_THREADS``, which the service
        seeds from ``TORCH_NUM_THREADS`` — so setting that to 2 quietly halved
        inference parallelism inside a 4-CPU container. Docling's own default is 4.
        """
        if self.docling_num_threads > 0:
            return self.docling_num_threads
        return max(1, min(os.cpu_count() or 4, 4))

    @computed_field
    @property
    def effective_document_concurrency(self) -> int:
        """
        Documents converted at once, bounded by memory.

        Each warm worker holds its own copy of the layout and TableFormer weights,
        so concurrency is capped by memory rather than CPU.
        """
        requested = max(1, self.docling_document_concurrency)
        memory_ceiling = max(1, int(self.auto_memory_limit_mb // 2048))
        return min(requested, memory_ceiling, max(1, (os.cpu_count() or 4) // 2))
    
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
    @field_validator('docling_max_tokens')
    @classmethod
    def validate_docling_max_tokens(cls, v: int) -> int:
        """
        Keep the chunk budget in a range that both retrieves and answers well.

        Too small and a symptom is separated from its resolution; too large and the
        symptom is diluted across the embedding, which is what made near-identical
        tickets indistinguishable.
        """
        if v < 128:
            raise ValueError("docling_max_tokens below 128 splits procedures mid-step")
        if v > 2048:
            raise ValueError(
                "docling_max_tokens above 2048 dilutes the match signal; use parent "
                "expansion at query time for wider answer context instead"
            )
        return v

    @field_validator(
        'docling_processing_timeout',
        'docling_document_timeout',
    )
    @classmethod
    def validate_timeouts(cls, v: int) -> int:
        """Validate timeout values are reasonable."""
        if v <= 0:
            raise ValueError("Timeout values must be positive")
        if v > 7200:  # 2 hours max
            raise ValueError("Timeout values cannot exceed 2 hours")
        return v
    
    @field_validator(
        'ocr_confidence_threshold',
        'memory_cleanup_threshold',
        'min_text_coverage_ratio',
        'min_page_attribution_ratio',
        'ocr_image_only_ratio_threshold',
    )
    @classmethod
    def validate_thresholds(cls, v: float) -> float:
        """Validate threshold values are between 0 and 1."""
        if not 0.0 <= v <= 1.0:
            raise ValueError("Threshold values must be between 0.0 and 1.0")
        return v

    @field_validator('docling_overlap_tokens')
    @classmethod
    def validate_docling_overlap(cls, v: int, info) -> int:
        """
        Overlap must leave room for new content.

        Half the chunk budget is already generous; beyond that consecutive chunks
        would be mostly duplicates of each other, which inflates the index and
        makes near-identical tickets even harder to tell apart.
        """
        if v < 0:
            raise ValueError("Overlap tokens cannot be negative")
        max_tokens = (info.data or {}).get('docling_max_tokens')
        if max_tokens and v >= max_tokens // 2:
            raise ValueError(
                f"docling_overlap_tokens ({v}) must be less than half of "
                f"docling_max_tokens ({max_tokens})"
            )
        return v

    @field_validator('docling_document_concurrency')
    @classmethod
    def validate_document_concurrency(cls, v: int) -> int:
        """Each concurrent document holds its own model copy, so cap this low."""
        if v < 1:
            raise ValueError("docling_document_concurrency must be at least 1")
        if v > 8:
            raise ValueError("docling_document_concurrency above 8 will exhaust memory")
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
