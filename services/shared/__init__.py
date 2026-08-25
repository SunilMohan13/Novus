"""
Shared utilities and configurations for microservices.

This package provides common functionality used across all microservices
including logging, metrics, configuration, and exception handling.
"""

from .logging_config import setup_logging, get_logger, LoggingConfig
from .prometheus_metrics import PrometheusMetrics, timed_operation, setup_metrics_server
from .base_config import (
    BaseServiceConfig, DatabaseConfig, MessageQueueConfig,
    ObjectStoreConfig, AIConfig, ServiceURLConfig, create_service_config
)
from .exceptions import (
    BaseServiceException, ValidationException, AuthenticationException,
    AuthorizationException, ResourceNotFoundException, DatabaseException,
    MessageQueueException, FileProcessingException, ExternalServiceException,
    RateLimitException, ErrorCode, handle_exception, create_error_response
)
from .status_tracker import (
    ProcessingStage, ProcessingStatus, StatusUpdate, StatusTracker, get_status_tracker
)
from .embedding_config import (
    get_embedding_dimension,
    assert_schema_dimension_matches,
    DEFAULT_EMBEDDING_DIMENSION,
    EMBEDDING_DIMENSION_ENV,
)
from .fusion import reciprocal_rank_fusion
from .sparse_retriever import (
    SparseRetriever,
    WeaviateBM25SparseRetriever,
    create_sparse_retriever,
)
from .reranker import rerank_with_cross_encoder, DEFAULT_CROSS_ENCODER_MODEL
from .weaviate_auth import (
    get_weaviate_auth,
    weaviate_auth_headers,
    WEAVIATE_API_KEY_ENV,
)
from .kafka_dlq import publish_to_dlq, build_dlq_payload, dlq_topic_name
from .knowledge_events import (
    KnowledgeEventType,
    KnowledgeTargetType,
    KnowledgeEvent,
    KnowledgeEventPayload,
    KnowledgeExtracted,
    KnowledgeExtractedPayload,
    KnowledgeValidated,
    KnowledgeValidatedPayload,
    KnowledgeStale,
    KnowledgeStalePayload,
    CommunityUpdated,
    CommunityUpdatedPayload,
    parse_knowledge_event,
    is_knowledge_event,
    publish_knowledge_event,
)
from .rate_limiter import RedisRateLimiter
from .cache import RedisCache
from .unified_graph_schema import UnifiedGraphSchema
from .otel_instrumentation import setup_otel, instrument_fastapi, get_tracer
from .prompt_registry import (
    PromptRegistry,
    get_prompt,
    get_prompt_registry,
    reset_prompt_registry,
    LOCAL_PROMPTS,
    PROMPT_QUERY_SYNTHESIS,
    PROMPT_QUERY_AUGMENTATION_HYDE,
)

__version__ = "1.1.0"

__all__ = [
    # Logging
    "setup_logging",
    "get_logger", 
    "LoggingConfig",
    
    # Metrics
    "PrometheusMetrics",
    "timed_operation",
    "setup_metrics_server",
    
    # Configuration
    "BaseServiceConfig",
    "DatabaseConfig",
    "MessageQueueConfig",
    "ObjectStoreConfig", 
    "AIConfig",
    "ServiceURLConfig",
    "create_service_config",
    
    # Exceptions
    "BaseServiceException",
    "ValidationException",
    "AuthenticationException",
    "AuthorizationException",
    "ResourceNotFoundException",
    "DatabaseException",
    "MessageQueueException", 
    "FileProcessingException",
    "ExternalServiceException",
    "RateLimitException",
    "ErrorCode",
    "handle_exception",
    "create_error_response",
    
    # Status Tracking
    "ProcessingStage",
    "ProcessingStatus",
    "StatusUpdate",
    "StatusTracker",
    "get_status_tracker",
    # Embedding
    "get_embedding_dimension",
    "assert_schema_dimension_matches",
    "DEFAULT_EMBEDDING_DIMENSION",
    "EMBEDDING_DIMENSION_ENV",
    # Fusion & retrieval
    "reciprocal_rank_fusion",
    "SparseRetriever",
    "WeaviateBM25SparseRetriever",
    "create_sparse_retriever",
    # Reranking
    "rerank_with_cross_encoder",
    "DEFAULT_CROSS_ENCODER_MODEL",
    # Weaviate auth
    "get_weaviate_auth",
    "weaviate_auth_headers",
    "WEAVIATE_API_KEY_ENV",
    # Kafka DLQ
    "publish_to_dlq",
    "build_dlq_payload",
    "dlq_topic_name",
    # Knowledge Event Bus
    "KnowledgeEventType",
    "KnowledgeTargetType",
    "KnowledgeEvent",
    "KnowledgeEventPayload",
    "KnowledgeExtracted",
    "KnowledgeExtractedPayload",
    "KnowledgeValidated",
    "KnowledgeValidatedPayload",
    "KnowledgeStale",
    "KnowledgeStalePayload",
    "CommunityUpdated",
    "CommunityUpdatedPayload",
    "parse_knowledge_event",
    "is_knowledge_event",
    "publish_knowledge_event",
    # Rate limiting & cache
    "RedisRateLimiter",
    "RedisCache",
    "UnifiedGraphSchema",
    # Observability
    "setup_otel",
    "instrument_fastapi",
    "get_tracer",
    # Prompt registry
    "PromptRegistry",
    "get_prompt",
    "get_prompt_registry",
    "reset_prompt_registry",
    "LOCAL_PROMPTS",
    "PROMPT_QUERY_SYNTHESIS",
    "PROMPT_QUERY_AUGMENTATION_HYDE",
]
