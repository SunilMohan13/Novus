"""
Security validation module for Query Service.

This module provides comprehensive input validation, sanitization,
and security checks to prevent injection attacks and data leakage.
"""

import re
import logging
from typing import Tuple, Dict, Any, List
from urllib.parse import urlparse

logger = logging.getLogger(__name__)


class SecurityValidator:
    """
    Comprehensive security validator for query processing.
    
    Features:
    - Input sanitization and validation
    - Injection attack prevention
    - Data leakage protection
    - Rate limiting support
    """
    
    # Dangerous patterns that could indicate injection attacks
    DANGEROUS_PATTERNS = [
        r'<script[^>]*>.*?</script>',  # XSS scripts
        r'javascript:',               # JavaScript URLs
        r'on\w+\s*=',                # Event handlers
        r'<iframe[^>]*>.*?</iframe>', # Iframes
        r'<object[^>]*>.*?</object>', # Objects
        r'<embed[^>]*>.*?</embed>',   # Embeds
        r'<link[^>]*>',               # Links
        r'<meta[^>]*>',               # Meta tags
        r'<style[^>]*>.*?</style>',   # Style tags
        r'expression\s*\(',           # CSS expressions
        r'url\s*\(',                  # CSS URLs
        r'@import',                   # CSS imports
        r'<!--.*?-->',                # HTML comments
        r'<!\[CDATA\[.*?\]\]>',      # CDATA sections
    ]
    
    # SQL injection patterns
    SQL_INJECTION_PATTERNS = [
        r'(\b(SELECT|INSERT|UPDATE|DELETE|DROP|CREATE|ALTER|EXEC|UNION|SCRIPT)\b)',
        r'(\b(OR|AND)\s+\d+\s*=\s*\d+)',
        r'(\b(OR|AND)\s+[\'"][^\'"]*[\'"])',
        r'(--|#|/\*|\*/)',
        r'(\bxp_cmdshell\b)',
        r'(\bsp_executesql\b)',
        r'(\bEXEC\s*\()',
    ]
    
    # AQL injection patterns (for ArangoDB)
    AQL_INJECTION_PATTERNS = [
        r'(\bFOR\s+\w+\s+IN\b)',
        r'(\bRETURN\b)',
        r'(\bFILTER\b)',
        r'(\bSORT\b)',
        r'(\bLIMIT\b)',
        r'(\bCOLLECT\b)',
        r'(\bUPSERT\b)',
        r'(\bREPLACE\b)',
        r'(\bREMOVE\b)',
    ]
    
    # Sensitive data patterns
    SENSITIVE_PATTERNS = [
        r'\b\d{4}[-\s]?\d{4}[-\s]?\d{4}[-\s]?\d{4}\b',  # Credit card
        r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b',  # Email
        r'\b\d{3}-\d{2}-\d{4}\b',  # SSN
        r'\b(?:\d{1,3}\.){3}\d{1,3}\b',  # IP addresses
        r'\b[A-Fa-f0-9]{32}\b',  # MD5 hashes
        r'\b[A-Fa-f0-9]{40}\b',  # SHA1 hashes
        r'\b[A-Za-z0-9+/]{40,}={0,2}\b',  # Base64 encoded data
    ]
    
    @classmethod
    def validate_query(cls, query: str) -> Tuple[bool, str]:
        """
        Validate user query for security and format compliance.
        
        Args:
            query: User query string
            
        Returns:
            Tuple of (is_valid, error_message)
        """
        if not query:
            return False, "Query cannot be empty"
        
        if not isinstance(query, str):
            return False, "Query must be a string"
        
        # Check length limits
        if len(query.strip()) == 0:
            return False, "Query cannot be empty after trimming"
        
        if len(query) > 10000:
            return False, "Query too long (maximum 10,000 characters)"
        
        # Check for non-printable characters
        if not query.isprintable():
            return False, "Query contains invalid non-printable characters"
        
        # Check for dangerous patterns
        is_safe, danger_msg = cls._check_dangerous_patterns(query)
        if not is_safe:
            return False, f"Query contains potentially dangerous content: {danger_msg}"
        
        # Check for injection attempts
        is_safe, injection_msg = cls._check_injection_patterns(query)
        if not is_safe:
            return False, f"Query contains potential injection attempt: {injection_msg}"
        
        return True, ""
    
    @classmethod
    def sanitize_query(cls, query: str) -> str:
        """
        Sanitize user query by removing dangerous content.
        
        Args:
            query: User query string
            
        Returns:
            Sanitized query string
        """
        if not query:
            return ""
        
        sanitized = query
        
        # Remove dangerous patterns
        for pattern in cls.DANGEROUS_PATTERNS:
            sanitized = re.sub(pattern, '', sanitized, flags=re.IGNORECASE | re.DOTALL)
        
        # Remove potential SQL injection patterns
        for pattern in cls.SQL_INJECTION_PATTERNS:
            sanitized = re.sub(pattern, '', sanitized, flags=re.IGNORECASE)
        
        # Remove potential AQL injection patterns
        for pattern in cls.AQL_INJECTION_PATTERNS:
            sanitized = re.sub(pattern, '', sanitized, flags=re.IGNORECASE)
        
        # Normalize whitespace
        sanitized = re.sub(r'\s+', ' ', sanitized).strip()
        
        # Limit length
        sanitized = sanitized[:1000]
        
        return sanitized
    
    @classmethod
    def validate_tenant_id(cls, tenant_id: str) -> Tuple[bool, str]:
        """
        Validate tenant ID format and security.
        
        Args:
            tenant_id: Tenant identifier
            
        Returns:
            Tuple of (is_valid, error_message)
        """
        if not tenant_id:
            return False, "Tenant ID cannot be empty"
        
        if not isinstance(tenant_id, str):
            return False, "Tenant ID must be a string"
        
        # Check length
        if len(tenant_id) > 100:
            return False, "Tenant ID too long (maximum 100 characters)"
        
        # Check format (alphanumeric, hyphens, underscores only)
        if not re.match(r'^[a-zA-Z0-9_-]+$', tenant_id):
            return False, "Tenant ID contains invalid characters (only alphanumeric, hyphens, and underscores allowed)"
        
        return True, ""
    
    @classmethod
    def validate_filters(cls, filters: Dict[str, Any]) -> Tuple[bool, str]:
        """
        Validate query filters for security.
        
        Args:
            filters: Query filters dictionary
            
        Returns:
            Tuple of (is_valid, error_message)
        """
        if not filters:
            return True, ""
        
        if not isinstance(filters, dict):
            return False, "Filters must be a dictionary"
        
        # Check number of filters
        if len(filters) > 20:
            return False, "Too many filters (maximum 20)"
        
        # Validate each filter
        for key, value in filters.items():
            # Validate key
            if not isinstance(key, str):
                return False, f"Filter key must be string: {key}"
            
            if len(key) > 100:
                return False, f"Filter key too long: {key}"
            
            if not re.match(r'^[a-zA-Z0-9_.-]+$', key):
                return False, f"Filter key contains invalid characters: {key}"
            
            # Validate value
            if isinstance(value, str):
                if len(value) > 1000:
                    return False, f"Filter value too long for key {key}"
                
                # Check for injection patterns in string values
                is_safe, msg = cls._check_injection_patterns(value)
                if not is_safe:
                    return False, f"Filter value contains potential injection: {key}={value}"
            
            elif isinstance(value, (int, float, bool)):
                # Numeric and boolean values are safe
                pass
            
            elif isinstance(value, list):
                if len(value) > 100:
                    return False, f"Filter array too large for key {key}"
                
                # Validate each item in list
                for item in value:
                    if isinstance(item, str) and len(item) > 100:
                        return False, f"Filter array item too long for key {key}"
            
            else:
                return False, f"Unsupported filter value type for key {key}: {type(value)}"
        
        return True, ""
    
    @classmethod
    def sanitize_log_data(cls, data: str) -> str:
        """
        Sanitize data for logging to prevent sensitive information leakage.
        
        Args:
            data: Data to be logged
            
        Returns:
            Sanitized data string
        """
        if not data:
            return ""
        
        sanitized = str(data)
        
        # Replace sensitive patterns
        for pattern in cls.SENSITIVE_PATTERNS:
            sanitized = re.sub(pattern, '[REDACTED]', sanitized)
        
        # Limit length for logs
        if len(sanitized) > 1000:
            sanitized = sanitized[:997] + "..."
        
        return sanitized
    
    @classmethod
    def validate_user_email(cls, email: str) -> Tuple[bool, str]:
        """
        Validate user email format.
        
        Args:
            email: User email address
            
        Returns:
            Tuple of (is_valid, error_message)
        """
        if not email:
            return True, ""  # Email is optional
        
        if not isinstance(email, str):
            return False, "Email must be a string"
        
        if len(email) > 254:  # RFC 5321 limit
            return False, "Email too long"
        
        # Basic email format validation
        email_pattern = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
        if not re.match(email_pattern, email):
            return False, "Invalid email format"
        
        return True, ""
    
    @classmethod
    def _check_dangerous_patterns(cls, text: str) -> Tuple[bool, str]:
        """Check for dangerous patterns in text."""
        for pattern in cls.DANGEROUS_PATTERNS:
            if re.search(pattern, text, re.IGNORECASE | re.DOTALL):
                return False, f"Dangerous pattern detected: {pattern}"
        return True, ""
    
    @classmethod
    def _check_injection_patterns(cls, text: str) -> Tuple[bool, str]:
        """Check for injection attack patterns."""
        # Check SQL injection
        for pattern in cls.SQL_INJECTION_PATTERNS:
            if re.search(pattern, text, re.IGNORECASE):
                return False, f"SQL injection pattern detected: {pattern}"
        
        # Check AQL injection
        for pattern in cls.AQL_INJECTION_PATTERNS:
            if re.search(pattern, text, re.IGNORECASE):
                return False, f"AQL injection pattern detected: {pattern}"
        
        return True, ""
    
    @classmethod
    def create_secure_aql_params(cls, **kwargs) -> Dict[str, Any]:
        """
        Create secure AQL query parameters.
        
        Args:
            **kwargs: Parameter values
            
        Returns:
            Dictionary of sanitized parameters
        """
        secure_params = {}
        
        for key, value in kwargs.items():
            # Validate parameter name
            if not re.match(r'^[a-zA-Z_][a-zA-Z0-9_]*$', key):
                logger.warning(f"Invalid parameter name: {key}")
                continue
            
            # Sanitize parameter value
            if isinstance(value, str):
                # Remove potential injection patterns
                sanitized_value = value
                for pattern in cls.AQL_INJECTION_PATTERNS:
                    sanitized_value = re.sub(pattern, '', sanitized_value, flags=re.IGNORECASE)
                secure_params[key] = sanitized_value[:1000]  # Limit length
            else:
                secure_params[key] = value
        
        return secure_params


class RateLimiter:
    """Simple in-memory rate limiter for query requests."""
    
    def __init__(self, max_requests: int = 100, window_seconds: int = 60):
        """
        Initialize rate limiter.
        
        Args:
            max_requests: Maximum requests per window
            window_seconds: Time window in seconds
        """
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self.requests = {}  # {client_id: [(timestamp, count), ...]}
    
    def is_allowed(self, client_id: str) -> Tuple[bool, Dict[str, Any]]:
        """
        Check if request is allowed for client.
        
        Args:
            client_id: Client identifier (IP, user ID, etc.)
            
        Returns:
            Tuple of (is_allowed, rate_limit_info)
        """
        import time
        
        current_time = time.time()
        window_start = current_time - self.window_seconds
        
        # Clean old entries
        if client_id in self.requests:
            self.requests[client_id] = [
                (timestamp, count) for timestamp, count in self.requests[client_id]
                if timestamp > window_start
            ]
        else:
            self.requests[client_id] = []
        
        # Count current requests
        current_requests = sum(count for _, count in self.requests[client_id])
        
        # Check limit
        if current_requests >= self.max_requests:
            return False, {
                "allowed": False,
                "current_requests": current_requests,
                "max_requests": self.max_requests,
                "window_seconds": self.window_seconds,
                "reset_time": window_start + self.window_seconds
            }
        
        # Add current request
        self.requests[client_id].append((current_time, 1))
        
        return True, {
            "allowed": True,
            "current_requests": current_requests + 1,
            "max_requests": self.max_requests,
            "window_seconds": self.window_seconds,
            "remaining_requests": self.max_requests - current_requests - 1
        }
