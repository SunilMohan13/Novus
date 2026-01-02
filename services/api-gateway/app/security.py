"""
Security utilities for the API Gateway service.

This module provides JWT token validation and authentication
middleware for protecting API endpoints.
"""

import logging
from datetime import datetime, timedelta, timezone
from typing import Optional

from fastapi import Header, HTTPException
from jose import jwt, JWTError

from .settings import get_settings

logger = logging.getLogger(__name__)


async def verify_token(authorization: str = Header(default="")) -> str:
    """
    Verify JWT token from Authorization header.
    
    Args:
        authorization: Authorization header value
        
    Returns:
        str: User email from token payload
        
    Raises:
        HTTPException: If token is invalid or expired
    """
    # Check for Bearer token format
    if not authorization.startswith("Bearer "):
        logger.warning("Missing or invalid authorization header format")
        raise HTTPException(status_code=401, detail="Missing or invalid token format")
    
    # Extract token
    token = authorization.split(" ", 1)[1]
    settings = get_settings()
    
    try:
        # Decode and validate token
        payload = jwt.decode(
            token,
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm]
        )
        
        # Extract email from payload
        email: Optional[str] = payload.get("sub")
        if not email:
            logger.warning("Token missing 'sub' field")
            raise HTTPException(
                status_code=401,
                detail="Invalid token: missing subject"
            )
        
        logger.debug(f"Successfully verified token for user: {email}")
        return email
        
    except JWTError as e:
        logger.warning(f"JWT validation failed: {e}")
        raise HTTPException(
            status_code=401,
            detail="Invalid or expired token"
        )
    except Exception as e:
        logger.error(f"Unexpected error during token verification: {e}")
        raise HTTPException(
            status_code=500,
            detail="Token verification failed"
        )


def create_access_token(email: str) -> str:
    """
    Create a new JWT access token.
    
    Args:
        email: User email to include in token
        
    Returns:
        str: Encoded JWT token
        
    Raises:
        Exception: If token creation fails
    """
    settings = get_settings()
    
    try:
        # Create token payload
        expire = datetime.now(timezone.utc) + timedelta(minutes=settings.jwt_expires_minutes)
        payload = {
            "sub": email,
            "exp": expire,
            "iat": datetime.now(timezone.utc),
            "type": "access_token"
        }
        
        # Encode token
        token = jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)
        
        logger.debug(f"Created access token for user: {email}")
        return token
        
    except Exception as e:
        logger.error(f"Failed to create access token: {e}")
        raise


def get_token_payload(token: str) -> dict:
    """
    Decode JWT token without verification (for debugging).
    
    Args:
        token: JWT token string
        
    Returns:
        dict: Token payload
        
    Raises:
        JWTError: If token cannot be decoded
    """
    try:
        # Decode without verification for inspection
        payload = jwt.get_unverified_claims(token)
        return payload
    except JWTError as e:
        logger.error(f"Failed to decode token payload: {e}")
        raise

