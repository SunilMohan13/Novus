"""
Centralized shared imports utility for the Query Service.

This module provides a single point for importing shared utilities,
eliminating code duplication across the service modules.
"""

import os
import sys
from typing import Any, Dict, List, Optional, Tuple

# Import shared utilities with proper fallback pattern
try:
    # Try importing as installed package (Docker/production)
    from novus_shared import (
        setup_logging,
        get_logger,
        LoggingConfig,
        PrometheusMetrics,
        timed_operation,
        setup_metrics_server,
        BaseServiceException,
        ValidationException,
        ExternalServiceException,
        DatabaseException,
        AuthenticationException,
        AuthorizationException,
        ResourceNotFoundException,
        MessageQueueException,
        FileProcessingException,
        RateLimitException,
        ErrorCode,
        handle_exception,
        create_error_response
    )
except ImportError:
    # Fallback to relative import for development
    sys.path.append(os.path.join(os.path.dirname(__file__), '../../../shared'))
    try:
        from logging_config import setup_logging, get_logger, LoggingConfig
        from prometheus_metrics import PrometheusMetrics, timed_operation, setup_metrics_server
        from exceptions import (
            BaseServiceException, ValidationException, ExternalServiceException,
            DatabaseException, AuthenticationException, AuthorizationException,
            ResourceNotFoundException, MessageQueueException, FileProcessingException,
            RateLimitException, ErrorCode, handle_exception, create_error_response
        )
    except ImportError as e:
        # If shared modules are not available, create minimal fallbacks
        import logging
        
        def setup_logging(service_name: str, **kwargs):
            return logging.getLogger(service_name)
        
        def get_logger(name: str, **kwargs):
            return logging.getLogger(name)
        
        class LoggingConfig:
            def __init__(self, **kwargs):
                pass
        
        class PrometheusMetrics:
            def __init__(self, *args, **kwargs):
                pass
            def record_business_operation(self, *args, **kwargs):
                pass
            def record_error(self, *args, **kwargs):
                pass
        
        def timed_operation(metrics, operation_type):
            def decorator(func):
                return func
            return decorator
        
        def setup_metrics_server(port: int = 8000):
            pass
        
        class BaseServiceException(Exception):
            pass
        
        class ValidationException(BaseServiceException):
            pass
        
        class ExternalServiceException(BaseServiceException):
            pass
        
        class DatabaseException(BaseServiceException):
            pass
        
        class AuthenticationException(BaseServiceException):
            pass
        
        class AuthorizationException(BaseServiceException):
            pass
        
        class ResourceNotFoundException(BaseServiceException):
            pass
        
        class MessageQueueException(BaseServiceException):
            pass
        
        class FileProcessingException(BaseServiceException):
            pass
        
        class RateLimitException(BaseServiceException):
            pass
        
        class ErrorCode:
            pass
        
        def handle_exception(e):
            return str(e)
        
        def create_error_response(message: str, code: int = 500):
            return {"error": message, "code": code}

# Weaviate runs with API key auth enabled, so every client needs credentials.
try:
    from novus_shared.weaviate_auth import get_weaviate_auth
except ImportError:
    sys.path.append(os.path.join(os.path.dirname(__file__), '../../../shared'))
    try:
        from weaviate_auth import get_weaviate_auth
    except ImportError:
        def get_weaviate_auth(api_key: Optional[str] = None) -> Optional[Any]:
            key = (api_key if api_key is not None else os.getenv("WEAVIATE_API_KEY", "")) or ""
            key = key.strip()
            if not key or key.lower() in ("none", "null", "changeme"):
                return None
            from weaviate.classes.init import Auth
            return Auth.api_key(key)

# Export all imports for easy access
__all__ = [
    'setup_logging',
    'get_logger',
    'LoggingConfig',
    'PrometheusMetrics', 
    'timed_operation',
    'setup_metrics_server',
    'BaseServiceException',
    'ValidationException',
    'ExternalServiceException',
    'DatabaseException',
    'AuthenticationException',
    'AuthorizationException',
    'ResourceNotFoundException',
    'MessageQueueException',
    'FileProcessingException',
    'RateLimitException',
    'ErrorCode',
    'handle_exception',
    'create_error_response',
    'get_weaviate_auth'
]
