"""
Centralized logging configuration for all microservices.

This module provides standardized logging setup with proper formatting,
levels, and contextual information for debugging and monitoring.
"""

import logging
import logging.config
import os
import sys
from typing import Dict, Any, Optional
from datetime import datetime, timezone


# Third-party loggers that emit per-request or per-token detail. They are pinned to
# WARNING regardless of the service's own level, because a service running at DEBUG to
# debug its own logic does not want another library's transport internals: `httpcore`
# alone emits roughly ten DEBUG records per HTTP request, which is what buried the
# query-service logs (~2600 of 3900 lines) and made real errors unfindable.
#
# `httpx` was already silenced here, but `httpcore` is a *separate* logger underneath it
# and was left at the root level, so silencing httpx alone accomplished nothing.
NOISY_THIRD_PARTY_LOGGERS = (
    "kafka",
    "urllib3",
    "requests",
    "httpx",
    "httpcore",
    "hpack",
    "h2",
    "openai",
    "anthropic",
    "httpx_sse",
    "asyncio",
    "filelock",
    "fsspec",
    "huggingface_hub",
    "sentence_transformers",
    "transformers",
    "torch",
    "weaviate",
    "redis",
    "pymongo",
    "botocore",
    "boto3",
    "s3transfer",
    "matplotlib",
    "PIL",
)


def quiet_noisy_loggers(level: int = logging.WARNING) -> None:
    """
    Pin known-chatty third-party loggers at or above `level`.

    Called from setup_logging, but exposed separately so a service can re-apply it after
    importing a library that reconfigures logging on import.
    """
    for name in NOISY_THIRD_PARTY_LOGGERS:
        logging.getLogger(name).setLevel(level)
    # These two are noisy even at WARNING and their warnings are not actionable.
    logging.getLogger("weaviate.warnings").setLevel(logging.ERROR)
    logging.getLogger("transformers").setLevel(logging.ERROR)


class HealthCheckFilter(logging.Filter):
    """
    Drop access-log records for infrastructure polling endpoints.

    Docker health checks and the Prometheus scraper hit /health and /metrics every few
    seconds forever. Those lines crowd out real request logs -- in api-gateway they were
    essentially the entire log -- and carry no information a failing health check would
    not already surface.
    """

    SILENCED_PATHS = ("/health", "/metrics", "/ready", "/live")

    def filter(self, record: logging.LogRecord) -> bool:
        message = record.getMessage()
        return not any(f" {path} " in message or f"{path} HTTP" in message
                       for path in self.SILENCED_PATHS)


class ContextualFormatter(logging.Formatter):
    """Custom formatter that adds contextual information to log records."""
    
    def __init__(self, service_name: str, service_version: str = "1.0.0"):
        """
        Initialize the contextual formatter.
        
        Args:
            service_name: Name of the microservice
            service_version: Version of the microservice
        """
        super().__init__()
        self.service_name = service_name
        self.service_version = service_version
        
    def format(self, record: logging.LogRecord) -> str:
        """
        Format the log record with contextual information.
        
        Args:
            record: Log record to format
            
        Returns:
            Formatted log message string
        """
        # Add service context to the record
        record.service_name = self.service_name
        record.service_version = self.service_version
        record.timestamp = datetime.now(timezone.utc).isoformat()
        
        # Add request ID if available (can be set by middleware)
        if not hasattr(record, 'request_id'):
            record.request_id = getattr(record, 'request_id', 'N/A')
            
        # Add tenant ID if available
        if not hasattr(record, 'tenant_id'):
            record.tenant_id = getattr(record, 'tenant_id', 'N/A')
        
        # Format message with context
        formatter = logging.Formatter(
            fmt='%(timestamp)s - %(service_name)s:%(service_version)s - '
                '%(name)s - %(levelname)s - [%(request_id)s|%(tenant_id)s] - '
                '%(message)s'
        )
        
        return formatter.format(record)


def setup_logging(
    service_name: str,
    service_version: str = "1.0.0",
    log_level: str = "INFO",
    log_format: str = "structured",
    enable_file_logging: bool = False,
    log_file_path: Optional[str] = None
) -> logging.Logger:
    """
    Setup standardized logging configuration for a microservice.
    
    Args:
        service_name: Name of the microservice
        service_version: Version of the microservice  
        log_level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        log_format: Format type ('structured' or 'simple')
        enable_file_logging: Whether to enable file logging
        log_file_path: Path to log file (if file logging enabled)
        
    Returns:
        Configured logger instance
        
    Raises:
        ValueError: If invalid log level provided
    """
    # Validate log level
    numeric_level = getattr(logging, log_level.upper(), None)
    if not isinstance(numeric_level, int):
        raise ValueError(f'Invalid log level: {log_level}')
    
    # Create logger
    logger = logging.getLogger(service_name)
    logger.setLevel(numeric_level)
    
    # Clear existing handlers
    logger.handlers.clear()
    
    # This logger owns its output. Without this, records are emitted once by the handler
    # added below and a second time by any handler on the root logger, so every single
    # application log line appeared twice in the container output -- once structured and
    # once in basicConfig's "LEVEL:name:message" form.
    logger.propagate = False
    
    # Create console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(numeric_level)
    
    console_formatter: logging.Formatter
    if log_format == "structured":
        console_formatter = ContextualFormatter(service_name, service_version)
    else:
        console_formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
    
    console_handler.setFormatter(console_formatter)
    logger.addHandler(console_handler)
    
    # Add file handler if enabled
    if enable_file_logging:
        if not log_file_path:
            log_file_path = f"/var/log/{service_name}/{service_name}.log"
            
        # Create log directory if it doesn't exist
        os.makedirs(os.path.dirname(log_file_path), exist_ok=True)
        
        file_handler = logging.FileHandler(log_file_path)
        file_handler.setLevel(numeric_level)
        file_formatter = ContextualFormatter(service_name, service_version)
        file_handler.setFormatter(file_formatter)
        logger.addHandler(file_handler)
    
    # Set up third-party library logging levels
    quiet_noisy_loggers()
    
    # Route the web server's logs through this handler instead of its own, so there is one
    # format and one copy. Setting propagate=False is what prevents the duplicate: these
    # loggers previously kept their own handler *and* gained this one.
    for uvicorn_logger_name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        uvicorn_logger = logging.getLogger(uvicorn_logger_name)
        uvicorn_logger.handlers.clear()
        uvicorn_logger.addHandler(console_handler)
        uvicorn_logger.propagate = False
    logging.getLogger("uvicorn.access").addFilter(HealthCheckFilter())
    
    return logger


def get_logger(name: str, service_name: Optional[str] = None) -> logging.Logger:
    """
    Get a logger instance with proper configuration.
    
    Args:
        name: Logger name (usually __name__)
        service_name: Service name for context
        
    Returns:
        Configured logger instance
    """
    if service_name:
        return logging.getLogger(f"{service_name}.{name}")
    return logging.getLogger(name)


def add_request_context(
    logger: logging.Logger, request_id: str, tenant_id: Optional[str] = None
) -> None:
    """
    Add request context to logger for tracing.
    
    Args:
        logger: Logger instance to add context to
        request_id: Unique request identifier
        tenant_id: Tenant identifier (optional)
    """
    # This would typically be implemented with contextvars in production
    # For now, we'll use a simple approach
    setattr(logger, "request_id", request_id)
    if tenant_id:
        setattr(logger, "tenant_id", tenant_id)


class LoggingConfig:
    """Configuration class for logging settings."""
    
    def __init__(
        self,
        service_name: str,
        service_version: str = "1.0.0",
        log_level: str = "INFO",
        log_format: str = "structured",
        enable_file_logging: bool = False,
        log_file_path: Optional[str] = None,
        enable_metrics: bool = True
    ):
        """
        Initialize logging configuration.
        
        Args:
            service_name: Name of the microservice
            service_version: Version of the microservice
            log_level: Logging level
            log_format: Format type
            enable_file_logging: Whether to enable file logging
            log_file_path: Path to log file
            enable_metrics: Whether to enable logging metrics
        """
        self.service_name = service_name
        self.service_version = service_version
        self.log_level = log_level
        self.log_format = log_format
        self.enable_file_logging = enable_file_logging
        self.log_file_path = log_file_path
        self.enable_metrics = enable_metrics
        
    @classmethod
    def from_env(cls, service_name: str) -> 'LoggingConfig':
        """
        Create logging configuration from environment variables.
        
        Args:
            service_name: Name of the microservice
            
        Returns:
            LoggingConfig instance
        """
        return cls(
            service_name=service_name,
            service_version=os.getenv("SERVICE_VERSION", "1.0.0"),
            log_level=os.getenv("LOG_LEVEL", "INFO"),
            log_format=os.getenv("LOG_FORMAT", "structured"),
            enable_file_logging=os.getenv("ENABLE_FILE_LOGGING", "false").lower() == "true",
            log_file_path=os.getenv("LOG_FILE_PATH"),
            enable_metrics=os.getenv("ENABLE_LOGGING_METRICS", "true").lower() == "true"
        )
