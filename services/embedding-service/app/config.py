"""
Configuration settings for the Embedding Service.

This module provides configuration management with environment variable
support and validation for the Embedding Service microservice.
"""

from typing import Dict, Any, List, Optional

from pydantic import Field, validator
from pydantic_settings import BaseSettings

# Model constants - Updated for dimension compatibility
DEFAULT_PRIMARY_MODEL = "text-embedding-3-small"
DEFAULT_FALLBACK_MODEL = "sentence-transformers/all-mpnet-base-v2"
DEFAULT_TERTIARY_MODEL = "sentence-transformers/all-MiniLM-L6-v2"

# Default embedding dimensions mapping
DEFAULT_EMBEDDING_DIMENSIONS = {
    "text-embedding-3-large": 3072,
    "text-embedding-3-small": 1536,
    "text-embedding-ada-002": 1536,
    "sentence-transformers/all-mpnet-base-v2": 768,
    "sentence-transformers/all-MiniLM-L6-v2": 384,
    "bge-large-en-v1.5": 1024,
    "bge-base-en-v1.5": 768
}


class Settings(BaseSettings):
    """
    Configuration settings for the Embedding Service.
    
    Handles text embedding generation, ML pipeline processing,
    and vector database integration for the RAG system.
    """
    # Service identification
    service_name: str = Field(default="embedding-service", description="Name of the service")
    service_version: str = Field(default="1.0.0", description="Version of the service")
    environment: str = Field(default="development", description="Environment (development, staging, production)")
    
    # Logging configuration
    log_level: str = Field(default="INFO", description="Logging level")
    log_format: str = Field(default="structured", description="Log format (structured or simple)")
    enable_file_logging: bool = Field(default=False, description="Enable file logging")
    log_file_path: Optional[str] = Field(default=None, description="Path to log file")
    
    # Monitoring configuration
    enable_metrics: bool = Field(default=True, description="Enable Prometheus metrics")
    metrics_port: int = Field(default=8000, description="Port for metrics endpoint")
    
    # Kafka configuration
    kafka_bootstrap_servers: str = Field(..., description="Kafka bootstrap servers")
    kafka_chunk_topic: str = Field(default="chunk_events", description="Topic for chunk events")
    kafka_embedding_topic: str = Field(default="embedding_events", description="Topic for embedding events")
    kafka_status_topic: str = Field(default="status_updates", description="Topic for status updates")
    kafka_consumer_group: str = Field(default="embedding-workers", description="Kafka consumer group")
    kafka_security_protocol: str = Field(default="PLAINTEXT", description="Kafka security protocol")
    kafka_sasl_mechanism: Optional[str] = Field(default=None, description="Kafka SASL mechanism")
    kafka_sasl_username: Optional[str] = Field(default=None, description="Kafka SASL username")
    kafka_sasl_password: Optional[str] = Field(default=None, description="Kafka SASL password")
    
    kafka_consumer_config: Dict = {
        "auto_offset_reset": "earliest",
        "max_poll_records": 5,  # Reduced to process fewer records per poll for faster commits
        "session_timeout_ms": 120000,  # 2 minutes - increased for long embedding operations
        "heartbeat_interval_ms": 10000,  # 10 seconds - heartbeat interval
        "max_poll_interval_ms": 900000,  # 15 minutes - max between polls for long embedding batches
        "request_timeout_ms": 130000,  # Must be larger than session_timeout_ms
        "auto_commit_interval_ms": 5000,  # Commit offsets every 5 seconds
        "connections_max_idle_ms": 540000,  # 9 minutes - keep connections alive
        "metadata_max_age_ms": 300000,  # 5 minutes - refresh metadata periodically
    }
    
    kafka_producer_config: Dict = {
        "acks": "all",
        "retries": 3,
        "retry_backoff_ms": 100,
        "max_request_size": 10485760,  # 10MB max message size
        # No buffer_memory: kafka-python never accepted it (it is a Java client setting),
        # and 3.x rejects unknown keys outright instead of ignoring them, so passing it
        # made the producer constructor raise and took the worker down at startup.
        "batch_size": 16384,           # 16KB batch size for efficiency
        "linger_ms": 5,                # Wait 5ms to batch messages
    }
    
    # Redis configuration
    redis_url: str
    
    # Embedding provider selection (single source of truth, shared with query-service).
    # "openai" -> use the OpenAI model and fail loudly if OpenAI is unavailable.
    # "local"  -> use the local SentenceTransformer model only (offline, no OpenAI).
    embedding_provider: str = Field(default="openai", description="Embedding provider: openai | local")

    # Embedding models configuration
    primary_embedding_model: str = Field(default=DEFAULT_PRIMARY_MODEL, description="Primary embedding model")
    fallback_embedding_model: str = Field(default=DEFAULT_FALLBACK_MODEL, description="Fallback embedding model")
    tertiary_embedding_model: str = Field(default=DEFAULT_TERTIARY_MODEL, description="Tertiary fallback model")
    
    # Model dimensions
    embedding_dimensions: Dict[str, int] = Field(
        default_factory=lambda: DEFAULT_EMBEDDING_DIMENSIONS.copy(),
        description="Mapping of model names to their embedding dimensions"
    )
    
    # Dimension projection configuration
    enable_dimension_projection: bool = Field(default=True, description="Enable dimension projection for fallback models")
    target_embedding_dimension: int = Field(default=1536, description="Target dimension for all embeddings")
    projection_method: str = Field(default="learned", description="Projection method: learned or interpolate")
    projection_cache_key: str = Field(default="embedding:projection:weights", description="Redis key for cached projection weights")
    
    # Redis configuration
    redis_url: str = Field(..., description="Redis connection URL")
    redis_max_connections: int = Field(default=20, description="Maximum Redis connections")
    redis_timeout: int = Field(default=5, description="Redis operation timeout in seconds")
    
    # OpenAI configuration (Enterprise) - Optional for local-only mode
    openai_api_key: str = Field(default="", description="OpenAI API key")
    openai_api_url: str = Field(default="", description="OpenAI API URL")
    openai_embedding_batch_size: int = Field(default=100, description="OpenAI embedding batch size")
    openai_max_retries: int = Field(default=3, description="Maximum OpenAI API retries")
    openai_timeout: int = Field(default=60, description="OpenAI API timeout in seconds")
    
    # Local model configuration
    local_model_cache_dir: str = Field(default="/app/models", description="Local model cache directory")
    enable_local_fallback: bool = Field(default=True, description="Enable local model fallback")
    local_batch_size: int = Field(default=32, description="Local model batch size")
    
    # Batch processing configuration
    chunk_batch_size: int = 50
    vector_store_batch_size: int = 5  # Reduced from 100 to avoid Kafka message size limits
    max_concurrent_batches: int = 3
    
    # GC-PROD configuration
    enable_gcprod: bool = False
    gcprod_model_path: str = "/app/models/gcprod"
    gcprod_graph_embedding_dim: int = 256
    gcprod_text_embedding_dim: int = 768
    gcprod_combined_dim: int = 512
    
    # Progressive distillation configuration
    enable_progressive_distillation: bool = False
    distillation_phases: List[str] = ["text_only", "1_hop_graph", "2_hop_graph"]
    teacher_model_1: str = "text-embedding-3-large"  # Text teacher
    teacher_model_2: str = "graph_embedding_model"   # Graph teacher
    student_model: str = "distilled_meta_model"      # Student model
    
    # Quality control
    min_embedding_quality_score: float = 0.7
    enable_embedding_validation: bool = True
    
    # Performance settings
    embedding_timeout: int = 300  # 5 minutes per batch
    memory_limit_mb: int = 4096
    gpu_memory_fraction: float = 0.8
    
    # Caching
    enable_embedding_cache: bool = True
    cache_ttl: int = 86400  # 24 hours
    
    @validator('openai_embedding_batch_size', 'local_batch_size', 'chunk_batch_size', 'vector_store_batch_size')
    def validate_batch_sizes(cls, v: int) -> int:
        """Validate batch sizes are reasonable."""
        if v <= 0:
            raise ValueError("Batch sizes must be positive")
        if v > 1000:
            raise ValueError("Batch sizes cannot exceed 1000")
        return v
    
    @validator('embedding_provider')
    def validate_embedding_provider(cls, v: str) -> str:
        """Validate the embedding provider is one of the supported single-provider values."""
        normalized = (v or "").strip().lower()
        if normalized not in ("openai", "local"):
            raise ValueError("embedding_provider must be one of: openai, local")
        return normalized

    @validator('primary_embedding_model', 'fallback_embedding_model', 'tertiary_embedding_model')
    def validate_embedding_models(cls, v: str, values: Dict[str, Any]) -> str:
        """Validate embedding model names."""
        embedding_dimensions = values.get('embedding_dimensions', DEFAULT_EMBEDDING_DIMENSIONS)
        if v not in embedding_dimensions:
            raise ValueError(f"Model {v} not found in embedding_dimensions configuration")
        return v
    
    @validator('target_embedding_dimension')
    def validate_target_dimension(cls, v: int) -> int:
        """Validate target embedding dimension."""
        if v not in [384, 768, 1536, 3072]:
            raise ValueError("Target dimension must be one of: 384, 768, 1536, 3072")
        return v
    
    @validator('projection_method')
    def validate_projection_method(cls, v: str) -> str:
        """Validate projection method."""
        if v not in ['learned', 'interpolate', 'pad']:
            raise ValueError("Projection method must be one of: learned, interpolate, pad")
        return v
    
    @validator('min_embedding_quality_score')
    def validate_quality_score(cls, v: float) -> float:
        """Validate quality score is between 0 and 1."""
        if not 0.0 <= v <= 1.0:
            raise ValueError("Quality score must be between 0.0 and 1.0")
        return v
    
    @validator('gpu_memory_fraction')
    def validate_gpu_memory_fraction(cls, v: float) -> float:
        """Validate GPU memory fraction is between 0 and 1."""
        if not 0.0 <= v <= 1.0:
            raise ValueError("GPU memory fraction must be between 0.0 and 1.0")
        return v
    
    @validator('memory_limit_mb')
    def validate_memory_limit(cls, v: int) -> int:
        """Validate memory limit is reasonable."""
        if v <= 0:
            raise ValueError("Memory limit must be positive")
        if v > 32768:  # 32GB max
            raise ValueError("Memory limit cannot exceed 32GB")
        return v
    
    def active_embedding_model(self) -> str:
        """Return the embedding model to use based on the configured provider.

        This is the single source of truth for which model ingestion embeds with,
        and it must match the model the query-service embeds with for a given
        EMBEDDING_PROVIDER value:
        - "local"  -> local SentenceTransformer model (fallback_embedding_model)
        - "openai" -> OpenAI model (primary_embedding_model)
        """
        if self.embedding_provider == "local":
            return self.fallback_embedding_model
        return self.primary_embedding_model

    class Config:
        """Pydantic configuration."""
        env_file = ".env"
        case_sensitive = False
        extra = "allow"


def get_settings() -> Settings:
    """
    Get the application settings.
    
    Returns:
        Settings: Configuration settings instance
    """
    return Settings()
