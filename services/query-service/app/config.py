"""
Configuration settings for the Query Service.

This module provides configuration management with environment variable
support and validation for the Query Service microservice.
"""

from typing import Dict, List, Optional, Any

from pydantic import Field, field_validator, ConfigDict
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """
    Configuration settings for the Query Service.
    
    Handles query processing, retrieval, LLM interactions,
    and vector/graph database operations.
    """
    
    # Service identification
    service_name: str = Field(default="query-service", description="Name of the service")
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
    
    # Service URLs
    weaviate_url: str = Field(..., description="Weaviate vector database URL")
    arango_url: str = Field(..., description="ArangoDB URL")
    arango_username: str = Field(..., description="ArangoDB username")
    arango_password: str = Field(..., description="ArangoDB password")
    arango_database: str = Field(..., description="ArangoDB database name")
    opensearch_url: str = Field(..., description="OpenSearch/Elasticsearch URL")
    collection_registry_url: str = Field(..., description="Collection registry service URL")
    
    # OpenAI configuration (Enterprise) - for embeddings
    openai_api_key: str = Field(..., description="OpenAI API key")
    openai_api_url: str = Field(..., description="OpenAI API URL")
    openai_model: str = Field(default="gpt-4", description="OpenAI model to use")
    openai_embedding_model: str = Field(default="text-embedding-3-small", description="OpenAI embedding model (1536d)")
    embedding_dimension: int = Field(default=1536, description="Embedding dimension for vector search")
    
    # Azure OpenAI configuration - for LLM interactions (optional)
    azure_openai_key: Optional[str] = Field(default=None, description="Azure OpenAI API key")
    azure_openai_endpoint: Optional[str] = Field(default=None, description="Azure OpenAI endpoint")
    azure_openai_version: Optional[str] = Field(default=None, description="Azure OpenAI API version")
    azure_deployment_name: Optional[str] = Field(default=None, description="Azure OpenAI deployment name")
    
    # Azure OpenAI Authentication (optional)
    token_url: Optional[str] = Field(default=None, description="Token URL for authentication")
    client_id: Optional[str] = Field(default=None, description="Client ID for authentication")
    client_secret: Optional[str] = Field(default=None, description="Client secret for authentication")
    azure_openai_app_key: Optional[str] = Field(default=None, description="Azure OpenAI app key")
    azure_user_id: Optional[str] = Field(default=None, description="Azure user ID")
    
    # Query configuration
    top_k: int = Field(default=6, description="Default number of top results to return")
    dense_k: int = Field(default=50, description="Number of dense vector results")
    sparse_k: int = Field(default=50, description="Number of sparse retrieval results")
    max_query_length: int = Field(default=1000, description="Maximum query length in characters")
    query_timeout: int = Field(default=30, description="Query timeout in seconds")
    
    # Retrieval configuration
    similarity_threshold: float = Field(default=0.7, description="Minimum similarity threshold for results")
    enable_reranking: bool = Field(default=True, description="Enable result reranking")
    enable_query_expansion: bool = Field(default=True, description="Enable query expansion")
    enable_semantic_search: bool = Field(default=True, description="Enable semantic search")
    
    # LLM configuration
    llm_temperature: float = Field(default=0.1, description="LLM temperature for response generation")
    llm_max_tokens: int = Field(default=2000, description="Maximum tokens for LLM responses")
    llm_timeout: int = Field(default=30, description="LLM request timeout in seconds")
    enable_streaming: bool = Field(default=False, description="Enable streaming responses")
    
    # Caching configuration
    enable_query_cache: bool = Field(default=True, description="Enable query result caching")
    cache_ttl: int = Field(default=3600, description="Cache TTL in seconds")
    cache_max_size: int = Field(default=1000, description="Maximum cache size")
    
    # Performance configuration
    max_concurrent_queries: int = Field(default=10, description="Maximum concurrent queries")
    request_timeout: int = Field(default=60, description="Request timeout in seconds")
    max_workers: int = Field(default=4, description="Maximum number of worker processes")
    
    # Security configuration
    enable_cors: bool = Field(default=True, description="Enable CORS middleware")
    cors_origins: List[str] = Field(default=["*"], description="Allowed CORS origins")
    cors_methods: List[str] = Field(default=["*"], description="Allowed CORS methods")
    cors_headers: List[str] = Field(default=["*"], description="Allowed CORS headers")
    
    # Optimization Feature Flags
    enable_parallel_retrieval: bool = Field(default=True, description="Enable parallel database retrieval")
    enable_rag_monitoring: bool = Field(default=True, description="Enable RAG status monitoring")
    enable_input_validation: bool = Field(default=True, description="Enable security input validation")
    enable_query_caching: bool = Field(default=True, description="Enable query result caching")
    enable_enhanced_error_handling: bool = Field(default=True, description="Enable enhanced error handling")
    enable_optimized_pipeline: bool = Field(default=True, description="Enable optimized agent pipeline execution")
    
    # Metadata-Aware Routing Configuration
    enable_metadata_routing: bool = Field(default=True, description="Enable ML metadata-aware query routing")
    metadata_cache_ttl: int = Field(default=300, description="Metadata cache TTL in seconds (5 minutes)")
    metadata_confidence_threshold: float = Field(default=0.6, description="Minimum confidence for metadata filtering")
    metadata_domain_boost: float = Field(default=0.2, description="Score boost for domain matches")
    metadata_entity_boost: float = Field(default=0.1, description="Score boost per entity match")
    
    @field_validator('top_k', 'dense_k', 'sparse_k')
    @classmethod
    def validate_k_values(cls, v: int) -> int:
        """Validate k values are reasonable."""
        if v <= 0:
            raise ValueError("K values must be positive")
        if v > 1000:
            raise ValueError("K values cannot exceed 1000")
        return v
    
    @field_validator('similarity_threshold')
    @classmethod
    def validate_similarity_threshold(cls, v: float) -> float:
        """Validate similarity threshold is between 0 and 1."""
        if not 0.0 <= v <= 1.0:
            raise ValueError("Similarity threshold must be between 0.0 and 1.0")
        return v
    
    @field_validator('llm_temperature')
    @classmethod
    def validate_temperature(cls, v: float) -> float:
        """Validate LLM temperature is between 0 and 2."""
        if not 0.0 <= v <= 2.0:
            raise ValueError("LLM temperature must be between 0.0 and 2.0")
        return v
    
    model_config = ConfigDict(
        env_file=".env",
        case_sensitive=False,
        extra="allow"
    )


def get_settings() -> Settings:
    """
    Get the application settings.
    
    Returns:
        Settings: Configuration settings instance
    """
    return Settings()

