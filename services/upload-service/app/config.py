"""
Configuration settings for the Upload Service.

This module provides configuration management with environment variable
support and validation for the Upload Service microservice.
"""

import os
from typing import Dict, List, Any

from pydantic import Field, validator
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """
    Configuration settings for the Upload Service.
    
    Handles file uploads, metadata extraction, object storage,
    and event publishing.
    """
    
    # Service identification
    service_name: str = Field(default="upload-service", description="Name of the service")
    service_version: str = Field(default="1.0.0", description="Version of the service")
    environment: str = Field(default="development", description="Environment (development, staging, production)")
    
    # Logging configuration
    log_level: str = Field(default="INFO", description="Logging level")
    log_format: str = Field(default="structured", description="Log format (structured or simple)")
    enable_file_logging: bool = Field(default=False, description="Enable file logging")
    log_file_path: str = Field(default="", description="Path to log file")
    
    # Monitoring configuration
    enable_metrics: bool = Field(default=True, description="Enable Prometheus metrics")
    metrics_port: int = Field(default=8001, description="Port for metrics endpoint")
    
    # Kafka configuration
    kafka_bootstrap_servers: str = Field(..., description="Kafka bootstrap servers")
    kafka_upload_topic: str = Field(default="upload_events", description="Topic for upload events")
    kafka_security_protocol: str = Field(default="PLAINTEXT", description="Kafka security protocol")
    kafka_sasl_mechanism: str = Field(default="", description="Kafka SASL mechanism")
    kafka_sasl_username: str = Field(default="", description="Kafka SASL username")
    kafka_sasl_password: str = Field(default="", description="Kafka SASL password")
    
    # Kafka producer configuration
    kafka_producer_config: Dict[str, Any] = Field(
        default_factory=lambda: {
            "acks": "all",
            "retries": 3,
            "retry_backoff_ms": 100,
            "request_timeout_ms": 30000,
            "batch_size": 16384,
            "linger_ms": 10,
            "compression_type": "gzip"
        },
        description="Kafka producer configuration"
    )
    
    # MinIO/Object Storage configuration
    minio_endpoint: str = Field(..., description="MinIO endpoint URL")
    minio_access_key: str = Field(..., description="MinIO access key")
    minio_secret_key: str = Field(..., description="MinIO secret key")
    minio_bucket_name: str = Field(default="documents", description="MinIO bucket name")
    minio_secure: bool = Field(default=False, description="Use HTTPS for MinIO")
    minio_region: str = Field(default="us-east-1", description="MinIO region")
    
    # Redis configuration
    redis_url: str = Field(..., description="Redis connection URL")
    redis_max_connections: int = Field(default=20, description="Maximum Redis connections")
    redis_timeout: int = Field(default=5, description="Redis operation timeout in seconds")
    redis_idempotency_ttl: int = Field(default=86400, description="Idempotency key TTL in seconds (24 hours)")
    redis_status_ttl: int = Field(default=604800, description="Status tracking TTL in seconds (7 days)")
    
    # File upload configuration
    max_file_size: int = Field(default=100 * 1024 * 1024, description="Maximum file size in bytes (100MB)")
    allowed_extensions: List[str] = Field(default=[".pdf"], description="Allowed file extensions")
    upload_temp_dir: str = Field(default="/tmp/uploads", description="Temporary upload directory")
    
    # Metadata extraction configuration
    use_lightweight_extraction: bool = Field(default=True, description="Use lightweight metadata extraction")
    extract_content_preview: bool = Field(default=True, description="Extract content preview from files")
    content_preview_length: int = Field(default=1000, description="Length of content preview")
    extract_file_properties: bool = Field(default=True, description="Extract file properties (size, dates, etc.)")
    
    # Performance configuration
    max_workers: int = Field(default=4, description="Maximum number of worker processes")
    request_timeout: int = Field(default=300, description="Request timeout in seconds (5 minutes for large files)")
    chunk_size: int = Field(default=8192, description="File read chunk size in bytes")
    
    # Security configuration
    enable_cors: bool = Field(default=True, description="Enable CORS middleware")
    cors_origins: List[str] = Field(default=["*"], description="Allowed CORS origins")
    cors_methods: List[str] = Field(default=["*"], description="Allowed CORS methods")
    cors_headers: List[str] = Field(default=["*"], description="Allowed CORS headers")
    
    @validator('max_file_size')
    def validate_max_file_size(cls, v: int) -> int:
        """Validate max file size is reasonable."""
        if v <= 0:
            raise ValueError("Max file size must be positive")
        if v > 1024 * 1024 * 1024:  # 1GB
            raise ValueError("Max file size cannot exceed 1GB")
        return v
    
    @validator('allowed_extensions')
    def validate_allowed_extensions(cls, v: List[str]) -> List[str]:
        """Validate file extensions format."""
        validated = []
        for ext in v:
            if not ext.startswith('.'):
                ext = f'.{ext}'
            validated.append(ext.lower())
        return validated
    
    @validator('upload_temp_dir')
    def validate_temp_dir(cls, v: str) -> str:
        """Ensure temp directory exists."""
        os.makedirs(v, exist_ok=True)
        return v
    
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
