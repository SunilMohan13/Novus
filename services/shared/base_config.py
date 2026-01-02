"""
Base configuration classes for microservices.

This module provides standardized configuration management with
environment variable support and validation.
"""

import os
from abc import ABC
from typing import Dict, Any, Optional, List, Union
from pydantic import Field, validator
from pydantic_settings import BaseSettings


class BaseServiceConfig(BaseSettings, ABC):
    """
    Base configuration class for all microservices.
    
    Provides common configuration fields and validation
    that all services need.
    """
    
    # Service identification
    service_name: str = Field(..., description="Name of the microservice")
    service_version: str = Field(default="1.0.0", description="Version of the microservice")
    environment: str = Field(default="development", description="Environment (development, staging, production)")
    
    # Logging configuration
    log_level: str = Field(default="INFO", description="Logging level")
    log_format: str = Field(default="structured", description="Log format (structured or simple)")
    enable_file_logging: bool = Field(default=False, description="Enable file logging")
    log_file_path: Optional[str] = Field(default=None, description="Path to log file")
    
    # Monitoring configuration
    enable_metrics: bool = Field(default=True, description="Enable Prometheus metrics")
    metrics_port: int = Field(default=8000, description="Port for metrics endpoint")
    enable_health_checks: bool = Field(default=True, description="Enable health check endpoints")
    
    # Security configuration
    enable_cors: bool = Field(default=True, description="Enable CORS middleware")
    cors_origins: List[str] = Field(default=["*"], description="Allowed CORS origins")
    cors_methods: List[str] = Field(default=["*"], description="Allowed CORS methods")
    cors_headers: List[str] = Field(default=["*"], description="Allowed CORS headers")
    
    # Performance configuration
    max_workers: int = Field(default=4, description="Maximum number of worker processes")
    request_timeout: int = Field(default=30, description="Request timeout in seconds")
    
    @validator('log_level')
    def validate_log_level(cls, v: str) -> str:
        """Validate log level is valid."""
        valid_levels = ['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL']
        if v.upper() not in valid_levels:
            raise ValueError(f'Invalid log level. Must be one of: {valid_levels}')
        return v.upper()
    
    @validator('environment')
    def validate_environment(cls, v: str) -> str:
        """Validate environment is valid."""
        valid_envs = ['development', 'staging', 'production', 'docker']
        if v.lower() not in valid_envs:
            raise ValueError(f'Invalid environment. Must be one of: {valid_envs}')
        return v.lower()
    
    class Config:
        """Pydantic configuration."""
        env_file = ".env"
        case_sensitive = False
        extra = "allow"  # Allow extra fields for service-specific config


class DatabaseConfig(BaseSettings):
    """Configuration for database connections."""
    
    # MongoDB configuration
    mongo_uri: Optional[str] = Field(default=None, description="MongoDB connection URI")
    mongo_db_name: str = Field(default="novus", description="MongoDB database name")
    mongo_max_connections: int = Field(default=100, description="Maximum MongoDB connections")
    mongo_timeout: int = Field(default=30, description="MongoDB operation timeout")
    
    # Redis configuration
    redis_url: Optional[str] = Field(default=None, description="Redis connection URL")
    redis_max_connections: int = Field(default=20, description="Maximum Redis connections")
    redis_timeout: int = Field(default=5, description="Redis operation timeout")
    
    # ArangoDB configuration
    arango_url: Optional[str] = Field(default=None, description="ArangoDB connection URL")
    arango_username: Optional[str] = Field(default=None, description="ArangoDB username")
    arango_password: Optional[str] = Field(default=None, description="ArangoDB password")
    arango_database: Optional[str] = Field(default=None, description="ArangoDB database name")
    
    # OpenSearch/Elasticsearch configuration
    opensearch_url: Optional[str] = Field(default=None, description="OpenSearch connection URL")
    opensearch_username: Optional[str] = Field(default=None, description="OpenSearch username")
    opensearch_password: Optional[str] = Field(default=None, description="OpenSearch password")
    
    # Weaviate configuration
    weaviate_url: Optional[str] = Field(default=None, description="Weaviate connection URL")
    weaviate_api_key: Optional[str] = Field(default=None, description="Weaviate API key")
    
    class Config:
        """Pydantic configuration."""
        env_file = ".env"
        case_sensitive = False


class MessageQueueConfig(BaseSettings):
    """Configuration for message queue connections."""
    
    # Kafka configuration
    kafka_bootstrap_servers: Optional[str] = Field(default=None, description="Kafka bootstrap servers")
    kafka_security_protocol: str = Field(default="PLAINTEXT", description="Kafka security protocol")
    kafka_sasl_mechanism: Optional[str] = Field(default=None, description="Kafka SASL mechanism")
    kafka_sasl_username: Optional[str] = Field(default=None, description="Kafka SASL username")
    kafka_sasl_password: Optional[str] = Field(default=None, description="Kafka SASL password")
    
    # Consumer configuration
    kafka_consumer_group: str = Field(default="default-group", description="Kafka consumer group")
    kafka_consumer_config: Dict[str, Any] = Field(
        default_factory=lambda: {
            "auto_offset_reset": "earliest",
            "enable_auto_commit": False,
            "max_poll_records": 500,
            "session_timeout_ms": 30000,
            "heartbeat_interval_ms": 3000,
        },
        description="Kafka consumer configuration"
    )
    
    # Producer configuration
    kafka_producer_config: Dict[str, Any] = Field(
        default_factory=lambda: {
            "acks": "all",
            "retries": 3,
            "retry_backoff_ms": 100,
            "request_timeout_ms": 30000,
            "delivery_timeout_ms": 120000,
        },
        description="Kafka producer configuration"
    )
    
    # Topic configuration
    kafka_upload_topic: str = Field(default="upload_events", description="Upload events topic")
    kafka_chunk_topic: str = Field(default="chunk_events", description="Chunk events topic")
    kafka_embedding_topic: str = Field(default="embedding_events", description="Embedding events topic")
    kafka_status_topic: str = Field(default="status_events", description="Status events topic")
    
    class Config:
        """Pydantic configuration."""
        env_file = ".env"
        case_sensitive = False


class ObjectStoreConfig(BaseSettings):
    """Configuration for object storage."""
    
    # MinIO/S3 configuration
    minio_endpoint: Optional[str] = Field(default=None, description="MinIO endpoint")
    minio_access_key: Optional[str] = Field(default=None, description="MinIO access key")
    minio_secret_key: Optional[str] = Field(default=None, description="MinIO secret key")
    minio_bucket_name: str = Field(default="documents", description="MinIO bucket name")
    minio_secure: bool = Field(default=False, description="Use HTTPS for MinIO")
    minio_region: str = Field(default="us-east-1", description="MinIO region")
    
    class Config:
        """Pydantic configuration."""
        env_file = ".env"
        case_sensitive = False


class AIConfig(BaseSettings):
    """Configuration for AI/ML services."""
    
    # OpenAI configuration
    openai_api_key: Optional[str] = Field(default=None, description="OpenAI API key")
    openai_api_url: Optional[str] = Field(default=None, description="OpenAI API URL")
    openai_model: str = Field(default="gpt-4", description="OpenAI model to use")
    
    # Azure OpenAI configuration
    azure_openai_key: Optional[str] = Field(default=None, description="Azure OpenAI key")
    azure_openai_endpoint: Optional[str] = Field(default=None, description="Azure OpenAI endpoint")
    azure_openai_version: Optional[str] = Field(default=None, description="Azure OpenAI API version")
    azure_deployment_name: Optional[str] = Field(default=None, description="Azure OpenAI deployment name")
    
    # Azure OpenAI Authentication
    token_url: Optional[str] = Field(default=None, description="Token URL for authentication")
    client_id: Optional[str] = Field(default=None, description="Client ID for authentication")
    client_secret: Optional[str] = Field(default=None, description="Client secret for authentication")
    azure_openai_app_key: Optional[str] = Field(default=None, description="Azure OpenAI app key")
    azure_user_id: Optional[str] = Field(default=None, description="Azure user ID")
    
    # Embedding configuration
    primary_embedding_model: str = Field(default="text-embedding-ada-002", description="Primary embedding model")
    embedding_dimensions: Dict[str, int] = Field(
        default_factory=lambda: {
            "text-embedding-ada-002": 1536,
            "text-embedding-3-small": 1536,
            "text-embedding-3-large": 3072,
        },
        description="Embedding dimensions for different models"
    )
    
    # Processing configuration
    max_file_size: int = Field(default=100 * 1024 * 1024, description="Maximum file size in bytes")
    allowed_extensions: List[str] = Field(default=[".pdf"], description="Allowed file extensions")
    chunk_size: int = Field(default=1000, description="Text chunk size")
    chunk_overlap: int = Field(default=200, description="Text chunk overlap")
    
    class Config:
        """Pydantic configuration."""
        env_file = ".env"
        case_sensitive = False


class ServiceURLConfig(BaseSettings):
    """Configuration for service URLs."""
    
    # Internal service URLs
    upload_service_url: Optional[str] = Field(default=None, description="Upload service URL")
    query_service_url: Optional[str] = Field(default=None, description="Query service URL")
    collection_registry_url: Optional[str] = Field(default=None, description="Collection registry URL")
    
    class Config:
        """Pydantic configuration."""
        env_file = ".env"
        case_sensitive = False


def create_service_config(
    service_name: str,
    config_classes: Optional[List[type]] = None
) -> BaseServiceConfig:
    """
    Create a complete service configuration by combining multiple config classes.
    
    Args:
        service_name: Name of the service
        config_classes: Additional config classes to include
        
    Returns:
        Combined configuration instance
    """
    if config_classes is None:
        config_classes = []
    
    # Base configuration
    class ServiceConfig(BaseServiceConfig):
        service_name: str = Field(default=service_name)
    
    # Add additional config classes
    for config_class in config_classes:
        ServiceConfig = type(
            'ServiceConfig',
            (ServiceConfig, config_class),
            {}
        )
    
    return ServiceConfig


def get_env_var(key: str, default: Optional[str] = None, required: bool = False) -> Optional[str]:
    """
    Get environment variable with validation.
    
    Args:
        key: Environment variable key
        default: Default value if not found
        required: Whether the variable is required
        
    Returns:
        Environment variable value
        
    Raises:
        ValueError: If required variable is not found
    """
    value = os.getenv(key, default)
    
    if required and value is None:
        raise ValueError(f"Required environment variable '{key}' not found")
    
    return value


def validate_config(config: BaseServiceConfig) -> None:
    """
    Validate service configuration.
    
    Args:
        config: Configuration to validate
        
    Raises:
        ValueError: If configuration is invalid
    """
    # Validate required fields based on service type
    if hasattr(config, 'kafka_bootstrap_servers') and config.kafka_bootstrap_servers:
        if not config.kafka_bootstrap_servers.strip():
            raise ValueError("Kafka bootstrap servers cannot be empty")
    
    # Validate database connections
    if hasattr(config, 'mongo_uri') and config.mongo_uri:
        if not config.mongo_uri.startswith(('mongodb://', 'mongodb+srv://')):
            raise ValueError("Invalid MongoDB URI format")
    
    # Validate ports
    if config.metrics_port < 1 or config.metrics_port > 65535:
        raise ValueError("Invalid metrics port number")
    
    # Additional validations can be added here
