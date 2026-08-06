"""
Security utilities for the API Gateway service.

This module provides JWT token validation and authentication
middleware for protecting API endpoints.
"""

import logging
from datetime import UTC, datetime, timedelta

from fastapi import Header, HTTPException
from jose import JWTError, jwt

from .settings import get_settings

logger = logging.getLogger(__name__)


async def verify_token(authorization: str = Header(default="")) -> dict:
    """
    Verify JWT token from Authorization header.

    Returns:
        dict: Token claims including ``sub`` (email) and ``tenant_id``.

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
        
        email: str | None = payload.get("sub")
        tenant_id: str | None = payload.get("tenant_id")
        if not email:
            logger.warning("Token missing 'sub' field")
            raise HTTPException(
                status_code=401,
                detail="Invalid token: missing subject"
            )
        if not tenant_id:
            logger.warning("Token missing 'tenant_id' claim for user %s", email)
            raise HTTPException(
                status_code=401,
                detail="Invalid token: missing tenant_id"
            )

        logger.debug("Verified token for user=%s tenant=%s", email, tenant_id)
        return {"sub": email, "tenant_id": tenant_id}
        
    except JWTError as e:
        logger.warning(f"JWT validation failed: {e}")
        raise HTTPException(
            status_code=401,
            detail="Invalid or expired token"
        ) from e
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Unexpected error during token verification: {e}")
        raise HTTPException(
            status_code=500,
            detail="Token verification failed"
        ) from e


def derive_tenant_id(email: str) -> str:
    """Derive a stable tenant identifier from the authenticated user email."""
    domain = email.split("@", 1)[-1].lower()
    return domain.replace(".", "_")


def create_access_token(email: str, tenant_id: str | None = None) -> str:
    """
    Create a new JWT access token bound to a server-derived tenant_id.

    Args:
        email: User email to include in token
        tenant_id: Optional explicit tenant; derived from email domain if omitted

    Returns:
        str: Encoded JWT token
    """
    settings = get_settings()

    try:
        expire = datetime.now(UTC) + timedelta(minutes=settings.jwt_expires_minutes)
        resolved_tenant = tenant_id or derive_tenant_id(email)
        payload = {
            "sub": email,
            "tenant_id": resolved_tenant,
            "exp": expire,
            "iat": datetime.now(UTC),
            "type": "access_token",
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


async def get_current_user(authorization: str = Header(default="")) -> dict:
    """FastAPI dependency returning verified JWT claims."""
    return await verify_token(authorization)


async def get_current_user_email(authorization: str = Header(default="")) -> str:
    """FastAPI dependency returning authenticated user email."""
    claims = await verify_token(authorization)
    return claims["sub"]


async def get_current_tenant_id(authorization: str = Header(default="")) -> str:
    """FastAPI dependency returning server-bound tenant_id from JWT."""
    claims = await verify_token(authorization)
    return claims["tenant_id"]

