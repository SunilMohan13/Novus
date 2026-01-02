"""
Centralized logging utilities for the Query Service.

This module provides enhanced logging capabilities including:
- Correlation ID tracking
- Structured logging helpers
- Performance logging
- Error context capture
"""

import logging
import time
import uuid
from contextlib import contextmanager
from typing import Dict, Any, Optional, Union
from functools import wraps


class CorrelationLogger:
    """
    Enhanced logger with correlation ID support and structured logging.
    """
    
    def __init__(self, logger: logging.Logger, correlation_id: Optional[str] = None):
        """
        Initialize correlation logger.
        
        Args:
            logger: Base logger instance
            correlation_id: Optional correlation ID for request tracking
        """
        self.logger = logger
        self.correlation_id = correlation_id or self._generate_correlation_id()
    
    @staticmethod
    def _generate_correlation_id() -> str:
        """Generate a unique correlation ID."""
        return f"corr_{int(time.time())}_{str(uuid.uuid4())[:8]}"
    
    def _format_message(self, message: str, extra: Optional[Dict[str, Any]] = None) -> str:
        """Format message with correlation ID and extra context."""
        prefix = f"[{self.correlation_id}]"
        if extra:
            extra_str = " | ".join(f"{k}={v}" for k, v in extra.items())
            return f"{prefix} {message} | {extra_str}"
        return f"{prefix} {message}"
    
    def info(self, message: str, extra: Optional[Dict[str, Any]] = None):
        """Log info message with correlation ID."""
        self.logger.info(self._format_message(message, extra))
    
    def debug(self, message: str, extra: Optional[Dict[str, Any]] = None):
        """Log debug message with correlation ID."""
        self.logger.debug(self._format_message(message, extra))
    
    def warning(self, message: str, extra: Optional[Dict[str, Any]] = None):
        """Log warning message with correlation ID."""
        self.logger.warning(self._format_message(message, extra))
    
    def error(self, message: str, extra: Optional[Dict[str, Any]] = None, exc_info: bool = False):
        """Log error message with correlation ID."""
        self.logger.error(self._format_message(message, extra), exc_info=exc_info)
    
    def exception(self, message: str, extra: Optional[Dict[str, Any]] = None):
        """Log exception with correlation ID and stack trace."""
        self.logger.exception(self._format_message(message, extra))


def get_correlation_logger(name: str, correlation_id: Optional[str] = None) -> CorrelationLogger:
    """
    Get a correlation logger for a module.
    
    Args:
        name: Logger name (usually __name__)
        correlation_id: Optional correlation ID
        
    Returns:
        CorrelationLogger: Enhanced logger instance
    """
    base_logger = logging.getLogger(name)
    return CorrelationLogger(base_logger, correlation_id)


@contextmanager
def log_performance(logger: Union[logging.Logger, CorrelationLogger], 
                   operation: str, 
                   extra: Optional[Dict[str, Any]] = None):
    """
    Context manager for performance logging.
    
    Args:
        logger: Logger instance
        operation: Operation name
        extra: Additional context
    """
    start_time = time.time()
    
    if isinstance(logger, CorrelationLogger):
        logger.info(f"Starting {operation}", extra)
    else:
        logger.info(f"Starting {operation}")
    
    try:
        yield
        duration = time.time() - start_time
        duration_ms = duration * 1000
        
        perf_extra = {"duration_ms": f"{duration_ms:.1f}"}
        if extra:
            perf_extra.update(extra)
        
        if isinstance(logger, CorrelationLogger):
            logger.info(f"Completed {operation}", perf_extra)
        else:
            logger.info(f"Completed {operation} in {duration_ms:.1f}ms")
            
    except Exception as e:
        duration = time.time() - start_time
        duration_ms = duration * 1000
        
        error_extra = {"duration_ms": f"{duration_ms:.1f}", "error": str(e)}
        if extra:
            error_extra.update(extra)
        
        if isinstance(logger, CorrelationLogger):
            logger.error(f"Failed {operation}", error_extra, exc_info=True)
        else:
            logger.error(f"Failed {operation} after {duration_ms:.1f}ms: {e}", exc_info=True)
        raise


def log_function_call(logger: Optional[Union[logging.Logger, CorrelationLogger]] = None):
    """
    Decorator for automatic function call logging.
    
    Args:
        logger: Optional logger instance
    """
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            func_logger = logger or logging.getLogger(func.__module__)
            func_name = f"{func.__module__}.{func.__name__}"
            
            with log_performance(func_logger, func_name):
                return func(*args, **kwargs)
        
        @wraps(func)
        async def async_wrapper(*args, **kwargs):
            func_logger = logger or logging.getLogger(func.__module__)
            func_name = f"{func.__module__}.{func.__name__}"
            
            with log_performance(func_logger, func_name):
                return await func(*args, **kwargs)
        
        return async_wrapper if hasattr(func, '__code__') and func.__code__.co_flags & 0x80 else wrapper
    
    return decorator


def sanitize_for_logging(data: Any, max_length: int = 1000) -> str:
    """
    Sanitize data for safe logging.
    
    Args:
        data: Data to sanitize
        max_length: Maximum string length
        
    Returns:
        str: Sanitized string representation
    """
    if data is None:
        return "None"
    
    # Convert to string
    str_data = str(data)
    
    # Truncate if too long
    if len(str_data) > max_length:
        str_data = str_data[:max_length] + "..."
    
    # Remove sensitive patterns
    sensitive_patterns = [
        (r'password["\']?\s*[:=]\s*["\']?[^"\'\s,}]+', 'password=***'),
        (r'token["\']?\s*[:=]\s*["\']?[^"\'\s,}]+', 'token=***'),
        (r'key["\']?\s*[:=]\s*["\']?[^"\'\s,}]+', 'key=***'),
        (r'secret["\']?\s*[:=]\s*["\']?[^"\'\s,}]+', 'secret=***'),
    ]
    
    import re
    for pattern, replacement in sensitive_patterns:
        str_data = re.sub(pattern, replacement, str_data, flags=re.IGNORECASE)
    
    return str_data


class LoggingMixin:
    """
    Mixin class to add logging capabilities to any class.
    """
    
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._logger = None
        self._correlation_id = None
    
    @property
    def logger(self) -> CorrelationLogger:
        """Get or create logger for this instance."""
        if self._logger is None:
            module_name = self.__class__.__module__
            class_name = self.__class__.__name__
            logger_name = f"{module_name}.{class_name}"
            self._logger = get_correlation_logger(logger_name, self._correlation_id)
        return self._logger
    
    def set_correlation_id(self, correlation_id: str):
        """Set correlation ID for this instance."""
        self._correlation_id = correlation_id
        self._logger = None  # Reset logger to pick up new correlation ID
