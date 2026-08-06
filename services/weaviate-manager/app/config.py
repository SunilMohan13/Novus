"""
Configuration settings for the Weaviate Manager Service.

This module provides configuration management with environment variable
support and validation for the Weaviate Manager microservice.
"""

from typing import Dict, Any, List, Optional

from pydantic import Field, validator
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """
    Configuration settings for the Weaviate Manager Service.
    
    Handles vector database operations, indexing, and collection management
    for the RAG system's vector storage layer.
    """
    
    # Service identification
    service_name: str = Field(default="weaviate-manager", description="Name of the service")
    service_version: str = Field(default="1.0.0", description="Version of the service")
    environment: str = Field(default="development", description="Environment (development, staging, production)")
    
    # Logging configuration
    log_level: str = Field(default="INFO", description="Logging level")
    log_format: str = Field(default="structured", description="Log format (structured or simple)")
    enable_file_logging: bool = Field(default=False, description="Enable file logging")
    log_file_path: Optional[str] = Field(default=None, description="Path to log file")
    
    # Monitoring configuration
    enable_metrics: bool = Field(default=True, description="Enable Prometheus metrics")
    metrics_port: int = Field(default=8006, description="Port for metrics endpoint")
    
    # Kafka configuration
    kafka_bootstrap_servers: str
    kafka_embedding_topic: str = "embedding_events"
    kafka_status_topic: str = "status_updates"
    kafka_consumer_group: str = "weaviate-workers"
    
    kafka_consumer_config: Dict = {
        "auto_offset_reset": "earliest",
        "max_poll_records": 3,  # Small batches for vector operations
        "session_timeout_ms": 30000,
        "heartbeat_interval_ms": 3000,
    }
    
    kafka_producer_config: Dict = {
        "acks": "all",
        "retries": 3,
        "retry_backoff_ms": 100,
    }
    
    # Weaviate configuration
    weaviate_url: str = Field(..., description="Weaviate database URL")
    weaviate_timeout: int = Field(default=60, description="Weaviate operation timeout in seconds")
    weaviate_batch_size: int = Field(default=100, description="Weaviate batch size for operations")
    weaviate_max_retries: int = Field(default=3, description="Maximum Weaviate operation retries")
    weaviate_api_key: Optional[str] = Field(default=None, description="Weaviate API key (if required)")
    weaviate_grpc_port: int = Field(default=50051, description="Weaviate gRPC port")
    weaviate_grpc_secure: bool = Field(default=False, description="Use secure gRPC connection")
    
    # Collection Registry configuration
    collection_registry_url: str = Field(..., description="Collection registry service URL")
    collection_registry_timeout: int = Field(default=30, description="Collection registry timeout in seconds")
    
    # Redis configuration (for caching)
    redis_url: str = Field(..., description="Redis connection URL")
    redis_max_connections: int = Field(default=20, description="Maximum Redis connections")
    redis_timeout: int = Field(default=5, description="Redis operation timeout in seconds")
    redis_cache_ttl: int = Field(default=3600, description="Cache TTL in seconds")
    
    # Schema management
    default_class_name: str = "DocChunk"
    enable_dynamic_classes: bool = False
    auto_create_classes: bool = True
    enable_native_multi_tenancy: bool = Field(
        default=False,
        description="Enable Weaviate native multi-tenancy on collections",
    )
    
    # Vector indexing configuration
    vector_index_type: str = "hnsw"
    hnsw_ef_construction: int = 200
    hnsw_ef_search: int = 50
    hnsw_max_connections: int = 64
    # Vector config — defaults from shared embedding_config (EMBEDDING_DIMENSION env)
    vector_dimensions: int = 1536
    
    # Batch processing
    max_concurrent_batches: int = 3
    batch_timeout_seconds: int = 300
    
    # Versioning and updates
    enable_versioning: bool = True
    version_field_name: str = "version"
    enable_soft_delete: bool = True
    
    # Performance settings
    enable_async_indexing: bool = True
    index_queue_size: int = 1000
    
    # Monitoring
    enable_metrics: bool = True
    metrics_port: int = 8006
    
    @validator('weaviate_batch_size')
    def validate_batch_size(cls, v: int) -> int:
        """Validate Weaviate batch size is reasonable."""
        if v <= 0:
            raise ValueError("Batch size must be positive")
        if v > 1000:
            raise ValueError("Batch size cannot exceed 1000")
        return v
    
    @validator('vector_dimensions')
    def validate_vector_dimensions(cls, v: int) -> int:
        """Validate vector dimensions are reasonable."""
        if v <= 0:
            raise ValueError("Vector dimensions must be positive")
        if v > 10000:
            raise ValueError("Vector dimensions cannot exceed 10000")
        return v
    
    @validator('hnsw_ef_construction', 'hnsw_ef_search', 'hnsw_max_connections')
    def validate_hnsw_params(cls, v: int) -> int:
        """Validate HNSW parameters are reasonable."""
        if v <= 0:
            raise ValueError("HNSW parameters must be positive")
        if v > 1000:
            raise ValueError("HNSW parameters cannot exceed 1000")
        return v
    
    @validator('vector_index_type')
    def validate_index_type(cls, v: str) -> str:
        """Validate vector index type."""
        valid_types = {"hnsw", "flat"}
        if v.lower() not in valid_types:
            raise ValueError(f"Invalid index type. Must be one of: {valid_types}")
        return v.lower()
    
    @validator('weaviate_url', 'collection_registry_url')
    def validate_urls(cls, v: str) -> str:
        """Validate URL format."""
        if not v.startswith(('http://', 'https://')):
            raise ValueError("URL must start with http:// or https://")
        return v
    
    class Config:
        """Pydantic configuration."""
        env_file = ".env"
        case_sensitive = False
        extra = "allow"


# Global settings instance for caching
_settings_instance: Optional[Settings] = None


def get_settings() -> Settings:
    """
    Get the application settings singleton.
    
    Creates and caches a Settings instance on first call,
    subsequent calls return the cached instance.
    
    Returns:
        Settings: Configuration settings instance
    """
    global _settings_instance
    
    if _settings_instance is None:
        _settings_instance = Settings()
    
    return _settings_instance


def reload_settings() -> Settings:
    """
    Force reload of application settings.
    
    Useful for testing or when configuration changes need to be picked up.
    
    Returns:
        Settings: New configuration settings instance
    """
    global _settings_instance
    
    _settings_instance = Settings()
    return _settings_instance
