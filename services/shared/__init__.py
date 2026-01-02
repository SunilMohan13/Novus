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

__version__ = "1.0.0"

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
]
