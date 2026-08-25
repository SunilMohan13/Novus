"""
Configuration settings for the API Gateway service.

This module provides configuration management with environment variable
support and validation for the API Gateway microservice.
"""

from typing import List, Optional
from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """
    Configuration settings for the API Gateway service.
    
    Handles authentication, service routing, and database connections.
    """
    
    # Service identification
    service_name: str = Field(default="api-gateway", description="Name of the service")
    service_version: str = Field(default="1.0.0", description="Version of the service")
    environment: str = Field(default="development", description="Environment (development, staging, production)")
    
    # Service URLs
    upload_service_url: str = Field(..., description="URL of the upload service")
    query_service_url: str = Field(..., description="URL of the query service")
    collection_registry_url: str = Field(..., description="URL of the collection registry service")
    
    # Database URLs
    weaviate_url: str = Field(..., description="URL of the Weaviate vector database")
    weaviate_api_key: Optional[str] = Field(default=None, description="Weaviate API key")
    arango_url: str = Field(..., description="URL of the ArangoDB graph database")
    arango_username: str = Field(default="root", description="ArangoDB username")
    arango_password: str = Field(..., description="ArangoDB password")
    arango_database: str = Field(default="novus", description="ArangoDB database name")
    
    # JWT configuration
    jwt_secret: str = Field(..., description="Secret key for JWT token signing")
    jwt_algorithm: str = Field(default="HS256", description="JWT signing algorithm")
    jwt_expires_minutes: int = Field(default=60, description="JWT token expiration time in minutes")
    
    # MongoDB configuration
    mongo_uri: str = Field(..., description="MongoDB connection URI")
    mongo_db_name: str = Field(default="novus", description="MongoDB database name")
    mongo_max_connections: int = Field(default=100, description="Maximum MongoDB connections")
    mongo_timeout: int = Field(default=30, description="MongoDB operation timeout in seconds")
    
    # Redis (rate limiting)
    redis_url: str = Field(default="redis://redis:6379", description="Redis connection URL")

    # Rate limiting
    enable_rate_limiting: bool = Field(default=True, description="Enable Redis rate limiting")
    rate_limit_window_seconds: int = Field(default=60, description="Rate limit window")
    rate_limit_max_requests: int = Field(default=100, description="Max requests per window")

    # Security configuration
    enable_cors: bool = Field(default=True, description="Enable CORS middleware")
    cors_origins: List[str] = Field(
        default=["http://localhost:4200", "http://127.0.0.1:4200"],
        description="Allowed CORS origins",
    )
    cors_methods: List[str] = Field(default=["GET", "POST", "PUT", "DELETE", "OPTIONS"])
    cors_headers: List[str] = Field(default=["Authorization", "Content-Type"])

    @field_validator("cors_origins", mode="before")
    @classmethod
    def parse_cors_origins(cls, v):
        if isinstance(v, str):
            import json
            try:
                return json.loads(v)
            except json.JSONDecodeError:
                return [origin.strip() for origin in v.split(",") if origin.strip()]
        return v

    @model_validator(mode="after")
    def validate_cors_with_credentials(self):
        if self.enable_cors and "*" in self.cors_origins:
            raise ValueError(
                "CORS origins cannot include '*' when credentials are enabled; "
                "set explicit origins via CORS_ORIGINS"
            )
        return self
    
    # Logging configuration
    log_level: str = Field(default="INFO", description="Logging level")
    log_format: str = Field(default="structured", description="Log format (structured or simple)")
    enable_file_logging: bool = Field(default=False, description="Enable file logging")
    log_file_path: Optional[str] = Field(default=None, description="Path to log file")
    
    # Monitoring configuration
    enable_metrics: bool = Field(default=True, description="Enable Prometheus metrics")
    metrics_port: int = Field(default=8000, description="Port for metrics endpoint")
    
    # Performance configuration
    request_timeout: int = Field(default=30, description="Request timeout in seconds")
    # Query proxying needs its own, longer budget. A RAG query performs retrieval,
    # cross-encoder reranking and LLM synthesis, and the generic 30s timeout silently cut
    # it off: the gateway aborted, the SSE stream emitted an error event, and the UI showed
    # an empty answer even though query-service went on to return results successfully.
    query_timeout: int = Field(
        default=120, description="Timeout in seconds for query service requests"
    )
    max_request_size: int = Field(default=16 * 1024 * 1024, description="Maximum request size in bytes")
    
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

