"""
Standardized exception classes for microservices.

This module provides a consistent exception hierarchy and error handling
patterns across all microservices.
"""

from typing import Dict, Any, Optional
import traceback
from enum import Enum


class ErrorCode(Enum):
    """Standardized error codes for all services."""
    
    # Generic errors
    UNKNOWN_ERROR = "UNKNOWN_ERROR"
    VALIDATION_ERROR = "VALIDATION_ERROR"
    CONFIGURATION_ERROR = "CONFIGURATION_ERROR"
    
    # Authentication/Authorization errors
    AUTHENTICATION_FAILED = "AUTHENTICATION_FAILED"
    AUTHORIZATION_FAILED = "AUTHORIZATION_FAILED"
    TOKEN_EXPIRED = "TOKEN_EXPIRED"
    INVALID_CREDENTIALS = "INVALID_CREDENTIALS"
    
    # Resource errors
    RESOURCE_NOT_FOUND = "RESOURCE_NOT_FOUND"
    RESOURCE_ALREADY_EXISTS = "RESOURCE_ALREADY_EXISTS"
    RESOURCE_LOCKED = "RESOURCE_LOCKED"
    RESOURCE_UNAVAILABLE = "RESOURCE_UNAVAILABLE"
    
    # Database errors
    DATABASE_CONNECTION_ERROR = "DATABASE_CONNECTION_ERROR"
    DATABASE_OPERATION_ERROR = "DATABASE_OPERATION_ERROR"
    DATABASE_TIMEOUT = "DATABASE_TIMEOUT"
    
    # Message queue errors
    MESSAGE_QUEUE_ERROR = "MESSAGE_QUEUE_ERROR"
    MESSAGE_PRODUCTION_ERROR = "MESSAGE_PRODUCTION_ERROR"
    MESSAGE_CONSUMPTION_ERROR = "MESSAGE_CONSUMPTION_ERROR"
    
    # File/Storage errors
    FILE_NOT_FOUND = "FILE_NOT_FOUND"
    FILE_TOO_LARGE = "FILE_TOO_LARGE"
    INVALID_FILE_TYPE = "INVALID_FILE_TYPE"
    STORAGE_ERROR = "STORAGE_ERROR"
    
    # Processing errors
    PROCESSING_ERROR = "PROCESSING_ERROR"
    PARSING_ERROR = "PARSING_ERROR"
    EMBEDDING_ERROR = "EMBEDDING_ERROR"
    
    # External service errors
    EXTERNAL_SERVICE_ERROR = "EXTERNAL_SERVICE_ERROR"
    EXTERNAL_SERVICE_TIMEOUT = "EXTERNAL_SERVICE_TIMEOUT"
    EXTERNAL_SERVICE_UNAVAILABLE = "EXTERNAL_SERVICE_UNAVAILABLE"
    
    # Rate limiting errors
    RATE_LIMIT_EXCEEDED = "RATE_LIMIT_EXCEEDED"
    QUOTA_EXCEEDED = "QUOTA_EXCEEDED"


class BaseServiceException(Exception):
    """
    Base exception class for all service exceptions.
    
    Provides consistent error handling with error codes, context,
    and structured error information.
    """
    
    def __init__(
        self,
        message: str,
        error_code: ErrorCode = ErrorCode.UNKNOWN_ERROR,
        context: Optional[Dict[str, Any]] = None,
        cause: Optional[Exception] = None,
        user_message: Optional[str] = None
    ):
        """
        Initialize the exception.
        
        Args:
            message: Technical error message for logging
            error_code: Standardized error code
            context: Additional context information
            cause: Original exception that caused this error
            user_message: User-friendly error message
        """
        super().__init__(message)
        self.message = message
        self.error_code = error_code
        self.context = context or {}
        self.cause = cause
        self.user_message = user_message or self._get_default_user_message()
        self.traceback = traceback.format_exc() if cause else None
        
    def _get_default_user_message(self) -> str:
        """Get default user-friendly message based on error code."""
        user_messages = {
            ErrorCode.UNKNOWN_ERROR: "An unexpected error occurred. Please try again later.",
            ErrorCode.VALIDATION_ERROR: "The provided data is invalid. Please check your input.",
            ErrorCode.AUTHENTICATION_FAILED: "Authentication failed. Please check your credentials.",
            ErrorCode.AUTHORIZATION_FAILED: "You don't have permission to perform this action.",
            ErrorCode.RESOURCE_NOT_FOUND: "The requested resource was not found.",
            ErrorCode.RESOURCE_ALREADY_EXISTS: "The resource already exists.",
            ErrorCode.FILE_TOO_LARGE: "The uploaded file is too large.",
            ErrorCode.INVALID_FILE_TYPE: "The file type is not supported.",
            ErrorCode.RATE_LIMIT_EXCEEDED: "Too many requests. Please try again later.",
            ErrorCode.EXTERNAL_SERVICE_UNAVAILABLE: "External service is temporarily unavailable.",
        }
        return user_messages.get(self.error_code, "An error occurred. Please try again later.")
    
    def to_dict(self) -> Dict[str, Any]:
        """
        Convert exception to dictionary for serialization.
        
        Returns:
            Dictionary representation of the exception
        """
        return {
            "error_code": self.error_code.value,
            "message": self.message,
            "user_message": self.user_message,
            "context": self.context,
            "cause": str(self.cause) if self.cause else None,
            "traceback": self.traceback
        }
    
    def __str__(self) -> str:
        """String representation of the exception."""
        return f"{self.error_code.value}: {self.message}"


class ValidationException(BaseServiceException):
    """Exception for validation errors."""
    
    def __init__(
        self,
        message: str,
        field: Optional[str] = None,
        value: Optional[Any] = None,
        **kwargs
    ):
        """
        Initialize validation exception.
        
        Args:
            message: Error message
            field: Field that failed validation
            value: Value that failed validation
            **kwargs: Additional arguments for BaseServiceException
        """
        context = kwargs.get('context', {})
        if field:
            context['field'] = field
        if value is not None:
            context['value'] = str(value)
        
        super().__init__(
            message=message,
            error_code=ErrorCode.VALIDATION_ERROR,
            context=context,
            **kwargs
        )


class AuthenticationException(BaseServiceException):
    """Exception for authentication errors."""
    
    def __init__(self, message: str, **kwargs):
        """Initialize authentication exception."""
        super().__init__(
            message=message,
            error_code=ErrorCode.AUTHENTICATION_FAILED,
            **kwargs
        )


class AuthorizationException(BaseServiceException):
    """Exception for authorization errors."""
    
    def __init__(self, message: str, **kwargs):
        """Initialize authorization exception."""
        super().__init__(
            message=message,
            error_code=ErrorCode.AUTHORIZATION_FAILED,
            **kwargs
        )


class ResourceNotFoundException(BaseServiceException):
    """Exception for resource not found errors."""
    
    def __init__(
        self,
        message: str,
        resource_type: Optional[str] = None,
        resource_id: Optional[str] = None,
        **kwargs
    ):
        """
        Initialize resource not found exception.
        
        Args:
            message: Error message
            resource_type: Type of resource not found
            resource_id: ID of resource not found
            **kwargs: Additional arguments for BaseServiceException
        """
        context = kwargs.get('context', {})
        if resource_type:
            context['resource_type'] = resource_type
        if resource_id:
            context['resource_id'] = resource_id
        
        super().__init__(
            message=message,
            error_code=ErrorCode.RESOURCE_NOT_FOUND,
            context=context,
            **kwargs
        )


class DatabaseException(BaseServiceException):
    """Exception for database errors."""
    
    def __init__(
        self,
        message: str,
        operation: Optional[str] = None,
        table: Optional[str] = None,
        **kwargs
    ):
        """
        Initialize database exception.
        
        Args:
            message: Error message
            operation: Database operation that failed
            table: Table involved in the operation
            **kwargs: Additional arguments for BaseServiceException
        """
        context = kwargs.get('context', {})
        if operation:
            context['operation'] = operation
        if table:
            context['table'] = table
        
        super().__init__(
            message=message,
            error_code=ErrorCode.DATABASE_OPERATION_ERROR,
            context=context,
            **kwargs
        )


class MessageQueueException(BaseServiceException):
    """Exception for message queue errors."""
    
    def __init__(
        self,
        message: str,
        topic: Optional[str] = None,
        operation: Optional[str] = None,
        **kwargs
    ):
        """
        Initialize message queue exception.
        
        Args:
            message: Error message
            topic: Message queue topic
            operation: Operation that failed (produce/consume)
            **kwargs: Additional arguments for BaseServiceException
        """
        context = kwargs.get('context', {})
        if topic:
            context['topic'] = topic
        if operation:
            context['operation'] = operation
        
        super().__init__(
            message=message,
            error_code=ErrorCode.MESSAGE_QUEUE_ERROR,
            context=context,
            **kwargs
        )


class FileProcessingException(BaseServiceException):
    """Exception for file processing errors."""
    
    def __init__(
        self,
        message: str,
        filename: Optional[str] = None,
        file_size: Optional[int] = None,
        **kwargs
    ):
        """
        Initialize file processing exception.
        
        Args:
            message: Error message
            filename: Name of the file being processed
            file_size: Size of the file
            **kwargs: Additional arguments for BaseServiceException
        """
        context = kwargs.get('context', {})
        if filename:
            context['filename'] = filename
        if file_size:
            context['file_size'] = file_size
        
        super().__init__(
            message=message,
            error_code=ErrorCode.PROCESSING_ERROR,
            context=context,
            **kwargs
        )


class ExternalServiceException(BaseServiceException):
    """Exception for external service errors."""
    
    def __init__(
        self,
        message: str,
        service_name: Optional[str] = None,
        status_code: Optional[int] = None,
        **kwargs
    ):
        """
        Initialize external service exception.
        
        Args:
            message: Error message
            service_name: Name of the external service
            status_code: HTTP status code from the service
            **kwargs: Additional arguments for BaseServiceException
        """
        context = kwargs.get('context', {})
        if service_name:
            context['service_name'] = service_name
        if status_code:
            context['status_code'] = status_code
        
        super().__init__(
            message=message,
            error_code=ErrorCode.EXTERNAL_SERVICE_ERROR,
            context=context,
            **kwargs
        )


class RateLimitException(BaseServiceException):
    """Exception for rate limiting errors."""
    
    def __init__(
        self,
        message: str,
        limit: Optional[int] = None,
        window: Optional[int] = None,
        **kwargs
    ):
        """
        Initialize rate limit exception.
        
        Args:
            message: Error message
            limit: Rate limit threshold
            window: Time window in seconds
            **kwargs: Additional arguments for BaseServiceException
        """
        context = kwargs.get('context', {})
        if limit:
            context['limit'] = limit
        if window:
            context['window'] = window
        
        super().__init__(
            message=message,
            error_code=ErrorCode.RATE_LIMIT_EXCEEDED,
            context=context,
            **kwargs
        )


def handle_exception(
    exception: Exception,
    logger,
    context: Optional[Dict[str, Any]] = None
) -> BaseServiceException:
    """
    Handle and convert any exception to a BaseServiceException.
    
    Args:
        exception: Original exception
        logger: Logger instance for logging
        context: Additional context information
        
    Returns:
        BaseServiceException instance
    """
    # If it's already a BaseServiceException, just return it
    if isinstance(exception, BaseServiceException):
        logger.error(f"Service exception: {exception}", extra=exception.context)
        return exception
    
    # Map common exception types to service exceptions
    exception_mapping = {
        ValueError: ValidationException,
        FileNotFoundError: ResourceNotFoundException,
        PermissionError: AuthorizationException,
        ConnectionError: DatabaseException,
        TimeoutError: ExternalServiceException,
    }
    
    exception_type = type(exception)
    service_exception_class = exception_mapping.get(exception_type, BaseServiceException)
    
    # Create service exception
    service_exception = service_exception_class(
        message=str(exception),
        context=context,
        cause=exception
    )
    
    logger.error(f"Unhandled exception converted: {service_exception}", extra=service_exception.context)
    return service_exception


def create_error_response(exception: BaseServiceException) -> Dict[str, Any]:
    """
    Create a standardized error response from an exception.
    
    Args:
        exception: Service exception
        
    Returns:
        Error response dictionary
    """
    return {
        "error": {
            "code": exception.error_code.value,
            "message": exception.user_message,
            "details": exception.context
        }
    }
