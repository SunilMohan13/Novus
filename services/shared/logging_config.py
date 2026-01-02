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
    
    # Create console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(numeric_level)
    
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
    logging.getLogger("kafka").setLevel(logging.WARNING)
    logging.getLogger("urllib3").setLevel(logging.WARNING)
    logging.getLogger("requests").setLevel(logging.WARNING)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("transformers").setLevel(logging.ERROR)
    logging.getLogger("torch").setLevel(logging.WARNING)
    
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


def add_request_context(logger: logging.Logger, request_id: str, tenant_id: str = None) -> None:
    """
    Add request context to logger for tracing.
    
    Args:
        logger: Logger instance to add context to
        request_id: Unique request identifier
        tenant_id: Tenant identifier (optional)
    """
    # This would typically be implemented with contextvars in production
    # For now, we'll use a simple approach
    logger.request_id = request_id
    if tenant_id:
        logger.tenant_id = tenant_id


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
