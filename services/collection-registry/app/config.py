"""
Configuration settings for the Collection Registry Service.

This module provides configuration management with environment variable
support and validation for the Collection Registry microservice.
"""

from typing import Dict, Optional

from pydantic import Field, validator, ConfigDict
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """
    Configuration settings for the Collection Registry Service.
    
    Manages collection metadata, versioning, and registry operations
    for the RAG system's data organization layer.
    """
    
    model_config = ConfigDict(
        env_file=".env",
        case_sensitive=False,
        extra="ignore"  # Allow extra environment variables to be ignored
    )
    # Service identification
    service_name: str = Field(default="collection-registry", description="Name of the service")
    service_version: str = Field(default="1.0.0", description="Version of the service")
    environment: str = Field(default="development", description="Environment (development, staging, production)")
    
    # Logging configuration
    log_level: str = Field(default="INFO", description="Logging level")
    log_format: str = Field(default="structured", description="Log format (structured or simple)")
    enable_file_logging: bool = Field(default=False, description="Enable file logging")
    log_file_path: Optional[str] = Field(default=None, description="Path to log file")
    
    # MongoDB configuration (for persistent storage)
    mongo_uri: str = Field(..., description="MongoDB connection URI")
    mongo_database: str = Field(default="novus", description="MongoDB database name")
    mongo_collections_collection: str = Field(default="collections", description="Collections metadata collection name")
    mongo_versions_collection: str = Field(default="versions", description="Versions collection name")
    mongo_max_connections: int = Field(default=100, description="Maximum MongoDB connections")
    mongo_timeout: int = Field(default=30, description="MongoDB operation timeout in seconds")
    
    # Redis configuration (for caching)
    redis_url: str = Field(..., description="Redis connection URL")
    redis_max_connections: int = Field(default=20, description="Maximum Redis connections")
    redis_timeout: int = Field(default=5, description="Redis operation timeout in seconds")
    redis_cache_ttl: int = Field(default=3600, description="Registry cache TTL in seconds (1 hour)")
    
    # Collection management
    max_versions_per_collection: int = 10
    default_retention_days: int = 30
    enable_automatic_cleanup: bool = True
    cleanup_interval_hours: int = 24
    
    # Physical collection naming
    physical_collection_prefix: str = "novus_"
    use_uuid_in_physical_names: bool = True
    
    # Weaviate integration
    weaviate_url: str
    default_weaviate_class: str = "DocChunk"
    enable_dynamic_classes: bool = False
    
    # Monitoring
    enable_metrics: bool = True
    metrics_port: int = 8003


def get_settings() -> Settings:
    return Settings()
