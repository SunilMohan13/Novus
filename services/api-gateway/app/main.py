"""
API Gateway service for the Novus platform.

This service provides authentication, authorization, and routing
for all client requests to backend microservices.
"""

import logging
import os
import time
import uuid
import asyncio
import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Dict, Any, Optional, List

import httpx
import yaml
from fastapi import FastAPI, Depends, HTTPException, Request, Response
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
from motor.motor_asyncio import AsyncIOMotorClient
from pydantic import BaseModel, Field

from .passwords import PasswordHasher

from .security import (
    verify_token,
    create_access_token,
    get_current_user,
    get_current_user_email,
    get_current_tenant_id,
)
from .settings import get_settings

# Import shared utilities
try:
    # Try importing as installed package (Docker/production)
    from novus_shared import (
        setup_logging, PrometheusMetrics, timed_operation,
        BaseServiceException, ValidationException, AuthenticationException
    )
except ImportError:
    # Fallback to relative import for development
    import sys
    sys.path.append(os.path.join(os.path.dirname(__file__), '../../shared'))
    from logging_config import setup_logging
    from prometheus_metrics import PrometheusMetrics, timed_operation
    from exceptions import BaseServiceException, ValidationException, AuthenticationException

try:
    from novus_shared.weaviate_auth import weaviate_auth_headers
except ImportError:
    from weaviate_auth import weaviate_auth_headers  # type: ignore

try:
    from novus_shared import setup_otel, instrument_fastapi, RedisRateLimiter
except ImportError:
    setup_otel = None  # type: ignore
    instrument_fastapi = None  # type: ignore
    RedisRateLimiter = None  # type: ignore

logger = logging.getLogger(__name__)

# Initialize global metrics instance
_global_metrics = None

def get_global_metrics():
    """Get or create global metrics instance for decorators."""
    global _global_metrics
    if _global_metrics is None:
        settings = get_settings()
        _global_metrics = PrometheusMetrics(settings.service_name, settings.service_version)
    return _global_metrics

# Pydantic models
class RegisterRequest(BaseModel):
    """User registration request model."""
    email: str = Field(..., description="User email address", pattern=r'^[^@]+@[^@]+\.[^@]+$')
    password: str = Field(..., description="User password", min_length=8)


class LoginRequest(BaseModel):
    """User login request model."""
    email: str = Field(..., description="User email address")
    password: str = Field(..., description="User password")


class TokenResponse(BaseModel):
    """JWT token response model."""
    access_token: str = Field(..., description="JWT access token")
    token_type: str = Field(default="Bearer", description="Token type")
    expires_in: int = Field(..., description="Token expiration time in seconds")


class UploadProxy(BaseModel):
    """Upload proxy request model."""
    tenant_id: str = Field(..., description="Tenant identifier")


class QueryProxy(BaseModel):
    """Query proxy request model."""
    query: str = Field(..., description="Search query")
    tenant_id: str = Field(..., description="Tenant identifier")
    filters: Optional[Dict[str, Any]] = Field(default=None, description="Search filters")
    top_k: int = Field(default=6, description="Number of results to return")


class HealthResponse(BaseModel):
    """Health check response model."""
    status: str = Field(..., description="Service health status")
    service: str = Field(..., description="Service name")
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    version: str = Field(..., description="Service version")


class QueryHistoryEntry(BaseModel):
    """Query history entry model."""
    query_id: str = Field(..., description="Unique query identifier")
    user_email: str = Field(..., description="User email who made the query")
    query_text: str = Field(..., description="The search query text")
    query_payload: Dict[str, Any] = Field(..., description="Full query request payload")
    response_data: Dict[str, Any] = Field(..., description="Query response data")
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    processing_time_ms: int = Field(..., description="Query processing time in milliseconds")
    result_count: int = Field(..., description="Number of results returned")


class QueryHistoryResponse(BaseModel):
    """Query history response model."""
    history: List[QueryHistoryEntry] = Field(..., description="List of query history entries")
    total_count: int = Field(..., description="Total number of history entries")
    page: int = Field(default=1, description="Current page number")
    page_size: int = Field(default=20, description="Number of entries per page")


class HealthResponse(BaseModel):
    """Health check response model."""
    status: str = Field(..., description="Service health status")
    service: str = Field(..., description="Service name")
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    version: str = Field(..., description="Service version")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Application lifespan manager.
    
    Handles startup and shutdown of application resources including
    database connections, HTTP clients, and monitoring.
    """
    settings = get_settings()
    
    # Setup logging
    setup_logging(
        service_name=settings.service_name,
        service_version=settings.service_version,
        log_level=settings.log_level,
        log_format=settings.log_format,
        enable_file_logging=settings.enable_file_logging,
        log_file_path=settings.log_file_path
    )
    
    logger.info(f"Starting {settings.service_name} v{settings.service_version}")
    
    # Initialize metrics - use global instance
    metrics = get_global_metrics()
    app.state.metrics = metrics
    
    # Initialize HTTP client
    timeout = httpx.Timeout(settings.request_timeout)
    http_client = httpx.AsyncClient(timeout=timeout)
    app.state.http_client = http_client
    
    # Initialize password context
    pwd_context = PasswordHasher()
    app.state.pwd_context = pwd_context
    
    # Initialize database connection
    db_client = AsyncIOMotorClient(
        settings.mongo_uri,
        maxPoolSize=settings.mongo_max_connections,
        serverSelectionTimeoutMS=settings.mongo_timeout * 1000
    )
    db = db_client[settings.mongo_db_name]
    app.state.db_client = db_client
    app.state.db = db
    app.state.users = db["users"]
    app.state.query_history = db["query_history"]

    # Redis rate limiter
    app.state.rate_limiter = None
    if settings.enable_rate_limiting and RedisRateLimiter is not None:
        try:
            import redis.asyncio as aioredis

            redis_client = aioredis.from_url(settings.redis_url, decode_responses=False)
            app.state.rate_limiter = RedisRateLimiter(
                redis_client,
                window_seconds=settings.rate_limit_window_seconds,
                max_requests=settings.rate_limit_max_requests,
            )
            logger.info("Redis rate limiter initialized")
        except Exception as exc:
            logger.warning("Rate limiter unavailable: %s", exc)
    
    # Test database connection
    try:
        await db_client.admin.command('ping')
        logger.info("Successfully connected to MongoDB")
    except Exception as e:
        logger.error(f"Failed to connect to MongoDB: {e}")
        raise
    
    yield
    
    # Shutdown
    logger.info("Shutting down API Gateway")
    await http_client.aclose()
    db_client.close()


def create_app() -> FastAPI:
    """
    Create and configure the FastAPI application.
    
    Returns:
        FastAPI: Configured application instance
    """
    settings = get_settings()
    
    # Load external OpenAPI if present
    openapi_schema = None
    docs_path = os.path.join(os.path.dirname(__file__), "..", "docs", "openapi.yaml")
    if os.path.exists(docs_path):
        try:
            with open(docs_path, "r") as f:
                openapi_schema = yaml.safe_load(f)
            logger.info("Loaded external OpenAPI schema")
        except Exception as e:
            logger.warning(f"Failed to load OpenAPI schema: {e}")
            openapi_schema = None

    # Create FastAPI application
    app = FastAPI(
        title="API Gateway",
        version=settings.service_version,
        description="Authentication and routing gateway for the Novus platform",
        lifespan=lifespan
    )

    if setup_otel is not None:
        setup_otel(settings.service_name)
        instrument_fastapi(app)

    @app.middleware("http")
    async def rate_limit_middleware(request: Request, call_next):
        limiter = getattr(request.app.state, "rate_limiter", None)
        if limiter and request.url.path not in ("/health", "/metrics"):
            client_ip = request.client.host if request.client else "unknown"
            allowed, retry_after = await limiter.is_allowed(client_ip)
            if not allowed:
                return Response(
                    content=json.dumps({"detail": "Rate limit exceeded"}),
                    status_code=429,
                    media_type="application/json",
                    headers={"Retry-After": str(retry_after or 60)},
                )
        return await call_next(request)

    # Add exception handlers
    @app.exception_handler(ValidationException)
    async def validation_exception_handler(request: Request, exc: ValidationException):
        """Handle validation exceptions with proper HTTP status code."""
        logger.warning(f"Validation error: {exc.message}")
        return Response(
            content=json.dumps({
                "detail": exc.message,
                "field": getattr(exc, 'field', None),
                "value": getattr(exc, 'value', None)
            }),
            status_code=400,
            media_type="application/json"
        )

    @app.exception_handler(AuthenticationException)
    async def authentication_exception_handler(request: Request, exc: AuthenticationException):
        """Handle authentication exceptions with proper HTTP status code."""
        logger.warning(f"Authentication error: {exc.message}")
        return Response(
            content=json.dumps({"detail": exc.message}),
            status_code=401,
            media_type="application/json"
        )

    # Add CORS middleware
    if settings.enable_cors:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=settings.cors_origins,
            allow_credentials=True,
            allow_methods=settings.cors_methods,
            allow_headers=settings.cors_headers,
        )
        logger.info("CORS middleware enabled")

    # Override OpenAPI if loaded
    if openapi_schema:
        app.openapi = lambda: openapi_schema

    # Health check endpoint
    @app.get("/health", response_model=HealthResponse)
    async def health_check() -> HealthResponse:
        """
        Health check endpoint.
        
        Returns:
            HealthResponse: Service health status
        """
        return HealthResponse(
            status="healthy",
            service=settings.service_name,
            version=settings.service_version
        )

    # Metrics endpoint
    @app.get("/metrics")
    async def metrics_endpoint():
        """
        Prometheus metrics endpoint.
        
        Returns:
            Response: Metrics in Prometheus format
        """
        if not settings.enable_metrics:
            raise HTTPException(status_code=404, detail="Metrics disabled")
        
        try:
            metrics_data = app.state.metrics.get_metrics()
            return Response(
                content=metrics_data,
                media_type="text/plain; version=0.0.4; charset=utf-8"
            )
        except Exception as e:
            logger.error(f"Failed to generate metrics: {e}")
            raise HTTPException(status_code=500, detail="Failed to generate metrics")

    # Authentication endpoints
    @app.post("/auth/register")
    @timed_operation(get_global_metrics(), "user_registration")
    async def register_user(req: RegisterRequest) -> Dict[str, str]:
        """
        Register a new user account.
        
        Args:
            req: User registration request
            
        Returns:
            Dict[str, str]: Registration confirmation message
            
        Raises:
            HTTPException: If user already exists or registration fails
        """
        start_time = time.time()
        
        try:
            users = app.state.users
            pwd_context = app.state.pwd_context
            metrics = app.state.metrics
            
            # Check if user already exists
            existing = await users.find_one({"email": req.email})
            if existing:
                metrics.record_error("user_already_exists", "registration")
                raise ValidationException(
                    message=f"User with email {req.email} already exists",
                    field="email",
                    value=req.email
                )
            
            # Hash password
            hashed_password = pwd_context.hash(req.password)
            
            # Create user record
            user_doc = {
                "email": req.email,
                "password_hash": hashed_password,
                "created_at": datetime.now(timezone.utc),
                "updated_at": datetime.now(timezone.utc),
                "is_active": True
            }
            
            # Insert user
            await users.insert_one(user_doc)
            
            # Record metrics
            duration = time.time() - start_time
            metrics.record_db_operation("insert", "users", duration, True)
            
            logger.info(f"Successfully registered user: {req.email}")
            return {"message": "User registered successfully"}
            
        except ValidationException:
            raise
        except Exception as e:
            duration = time.time() - start_time
            app.state.metrics.record_db_operation("insert", "users", duration, False)
            logger.error(f"Registration failed for {req.email}: {e}")
            raise HTTPException(status_code=500, detail="Registration failed")

    @app.post("/auth/login", response_model=TokenResponse)
    @timed_operation(get_global_metrics(), "user_login")
    async def login_user(req: LoginRequest) -> TokenResponse:
        """
        Authenticate user and return JWT token.
        
        Args:
            req: User login request
            
        Returns:
            TokenResponse: JWT token and metadata
            
        Raises:
            HTTPException: If authentication fails
        """
        start_time = time.time()
        
        try:
            users = app.state.users
            pwd_context = app.state.pwd_context
            metrics = app.state.metrics
            
            # Find user
            user = await users.find_one({"email": req.email})
            if not user:
                metrics.record_error("user_not_found", "authentication")
                raise AuthenticationException(f"User {req.email} not found")
            
            # Verify password
            if not pwd_context.verify(req.password, user.get("password_hash", "")):
                metrics.record_error("invalid_password", "authentication")
                raise AuthenticationException("Invalid password")
            
            # Check if user is active
            if not user.get("is_active", True):
                metrics.record_error("user_inactive", "authentication")
                raise AuthenticationException("User account is inactive")
            
            # Create access token
            token = create_access_token(req.email)
            
            # Update last login
            await users.update_one(
                {"email": req.email},
                {"$set": {"last_login": datetime.now(timezone.utc)}}
            )
            
            # Record metrics
            duration = time.time() - start_time
            metrics.record_db_operation("find", "users", duration, True)
            
            logger.info(f"Successfully authenticated user: {req.email}")
            
            return TokenResponse(
                access_token=token,
                token_type="Bearer",
                expires_in=settings.jwt_expires_minutes * 60
            )
            
        except (ValidationException, AuthenticationException):
            raise
        except Exception as e:
            duration = time.time() - start_time
            app.state.metrics.record_db_operation("find", "users", duration, False)
            logger.error(f"Login failed for {req.email}: {e}")
            raise HTTPException(status_code=500, detail="Login failed")

    # Proxy endpoints
    @app.post("/upload")
    @timed_operation(get_global_metrics(), "upload_proxy")
    async def proxy_upload(
        request: Request,
        user: dict = Depends(get_current_user),
    ) -> Dict[str, Any]:
        """
        Proxy upload requests to the upload service.
        
        Args:
            request: HTTP request with file upload
            user_email: Authenticated user email
            
        Returns:
            Dict[str, Any]: Upload response from upload service
            
        Raises:
            HTTPException: If upload fails or service is unavailable
        """
        start_time = time.time()
        
        try:
            http_client = app.state.http_client
            metrics = app.state.metrics
            
            # Parse form data
            form = await request.form()
            
            # Get the file and read its content
            upload_file = form.get("file")
            if upload_file and hasattr(upload_file, 'read'):
                file_content = await upload_file.read()
                file_name = getattr(upload_file, 'filename', 'uploaded_file')
                files = {"file": (file_name, file_content, upload_file.content_type)}
            else:
                files = None
                
            # Get other form data
            data = {k: v for k, v in form.items() if k != "file"}

            user_email = user["sub"]
            data["user_email"] = user_email
            data["tenant_id"] = user["tenant_id"]
            
            logger.info(f"Proxying upload request for user: {user_email}")
            
            # Make request to upload service
            response = await http_client.post(
                f"{settings.upload_service_url}/upload",
                files=files,
                data=data
            )
            
            # Record metrics
            duration = time.time() - start_time
            metrics.record_http_request("POST", "/upload", response.status_code, duration)
            
            if response.status_code != 200:
                logger.error(f"Upload service returned {response.status_code}: {response.text}")
                raise HTTPException(
                    status_code=response.status_code,
                    detail=f"Upload service error: {response.text}"
                )
            
            return response.json()
            
        except HTTPException:
            raise
        except Exception as e:
            duration = time.time() - start_time
            app.state.metrics.record_http_request("POST", "/upload", 500, duration)
            logger.error(f"Upload proxy failed: {e}")
            raise HTTPException(status_code=500, detail="Upload proxy failed")

    @app.post("/query")
    @timed_operation(get_global_metrics(), "query_proxy")
    async def proxy_query(
        request: Request,
        user: dict = Depends(get_current_user),
    ) -> Dict[str, Any]:
        """
        Proxy query requests to the query service.
        
        Args:
            request: HTTP request with query payload
            user_email: Authenticated user email
            
        Returns:
            Dict[str, Any]: Query response from query service
            
        Raises:
            HTTPException: If query fails or service is unavailable
        """
        start_time = time.time()
        
        try:
            http_client = app.state.http_client
            metrics = app.state.metrics
            
            # Parse JSON payload
            payload = await request.json()

            user_email = user["sub"]
            payload["user_email"] = user_email
            payload["tenant_id"] = user["tenant_id"]
            
            logger.info(f"Proxying query request for user: {user_email}")
            
            # Make request to query service.
            # Explicit timeout: the client default is tuned for fast proxy hops and is too
            # short for retrieval + rerank + synthesis.
            response = await http_client.post(
                f"{settings.query_service_url}/query",
                json=payload,
                timeout=settings.query_timeout,
            )
            
            # Record metrics
            duration = time.time() - start_time
            metrics.record_http_request("POST", "/query", response.status_code, duration)
            
            if response.status_code != 200:
                logger.error(f"Query service returned {response.status_code}: {response.text}")
                raise HTTPException(
                    status_code=response.status_code,
                    detail=f"Query service error: {response.text}"
                )
            
            # Get response data
            response_data = response.json()
            
            # Save query history
            try:
                query_history = app.state.query_history
                
                # Generate unique query ID
                query_id = str(uuid.uuid4())
                
                # Calculate processing time
                processing_time_ms = int((time.time() - start_time) * 1000)
                
                # Extract result count from response
                result_count = 0
                if 'results' in response_data:
                    result_count = len(response_data['results'])
                elif 'total_results' in response_data:
                    result_count = response_data['total_results']
                
                synthesis_content = response_data.get("synthesis", "")
                query_metadata = {
                    "processing_time_ms": response_data.get("processing_time_ms", processing_time_ms),
                    "result_count": result_count,
                    "tenant_id": payload.get("tenant_id", ""),
                    "synthesize": payload.get("synthesize", True),
                    "stream_mode": True
                }
                # Create history entry
                history_entry = {
                    "query_id": query_id,
                    "user_email": user_email,
                    "query_text": payload.get("query", ""),
                    "synthesis_result": synthesis_content,
                    "query_metadata": query_metadata,
                    "timestamp": datetime.now(timezone.utc),
                    "processing_time_ms": processing_time_ms,
                    "result_count": result_count
                }
                
                # Insert into history collection (non-blocking)
                await query_history.insert_one(history_entry)
                
                logger.info(f"Query history saved for user: {user_email}, query_id: {query_id}")
                
            except Exception as history_error:
                # Don't fail the request if history saving fails
                logger.error(f"Failed to save query history for {user_email}: {history_error}")
            
            return response_data
            
        except HTTPException:
            raise
        except Exception as e:
            duration = time.time() - start_time
            app.state.metrics.record_http_request("POST", "/query", 500, duration)
            logger.error(f"Query proxy failed: {e}")
            raise HTTPException(status_code=500, detail="Query proxy failed")

    @app.post("/query/stream")
    @timed_operation(get_global_metrics(), "query_stream")
    async def stream_query_synthesis(
        request: Request,
        user: dict = Depends(get_current_user),
    ):
        """
        Stream synthesis response from query service as Server-Sent Events.
        
        Args:
            request: HTTP request with query payload
            user_email: Authenticated user email
            
        Returns:
            StreamingResponse: SSE stream of synthesis chunks
            
        Raises:
            HTTPException: If query fails or service is unavailable
        """
        start_time = time.time()
        
        try:
            http_client = app.state.http_client
            metrics = app.state.metrics
            
            # Parse JSON payload
            payload = await request.json()

            user_email = user["sub"]
            payload["user_email"] = user_email
            payload["tenant_id"] = user["tenant_id"]
            payload["synthesize"] = True
            
            logger.info(f"Streaming query request for user: {user_email}")
            
            async def event_stream():
                stream_id = str(uuid.uuid4())[:8]
                logger.info(f"Starting stream {stream_id} for user: {user_email}")
                
                try:
                    # Make request to query service
                    logger.debug(f"Stream {stream_id}: Making request to query service")
                    response = await http_client.post(
                        f"{settings.query_service_url}/query",
                        json=payload,
                        timeout=settings.query_timeout,
                    )
                    
                    # Record metrics
                    duration = time.time() - start_time
                    metrics.record_http_request("POST", "/query/stream", response.status_code, duration)
                    
                    if response.status_code != 200:
                        logger.error(f"Stream {stream_id}: Query service returned {response.status_code}: {response.text}")
                        error_json = json.dumps({"error": f"Query service error: {response.text}"})
                        yield f"data: {error_json}\n\n"
                        return
                    
                    # Get response data
                    logger.debug(f"Stream {stream_id}: Parsing response data")
                    response_data = response.json()
                    
                    # Save query history (in background)
                    try:
                        query_history = app.state.query_history
                        
                        # Generate unique query ID
                        query_id = str(uuid.uuid4())
                        
                        # Calculate processing time
                        processing_time_ms = int((time.time() - start_time) * 1000)
                        
                        # Extract result count from response
                        result_count = 0
                        if 'results' in response_data:
                            result_count = len(response_data['results'])
                        elif 'total_results' in response_data:
                            result_count = response_data['total_results']
                        
                        # Extract only synthesis and key metadata (not full response)
                        synthesis_content = response_data.get("synthesis", "")
                        query_metadata = {
                            "processing_time_ms": response_data.get("processing_time_ms", processing_time_ms),
                            "result_count": result_count,
                            "tenant_id": payload.get("tenant_id", ""),
                            "synthesize": payload.get("synthesize", True),
                            "stream_mode": True
                        }
                        
                        # Create lightweight history entry
                        history_entry = {
                            "query_id": query_id,
                            "user_email": user_email,
                            "query_text": payload.get("query", ""),
                            "synthesis_result": synthesis_content,
                            "query_metadata": query_metadata,
                            "timestamp": datetime.now(timezone.utc),
                            "processing_time_ms": processing_time_ms,
                            "result_count": result_count
                        }
                        
                        # Insert into history collection (non-blocking)
                        await query_history.insert_one(history_entry)
                        
                        logger.info(f"Query history saved for user: {user_email}, query_id: {query_id}")
                        
                    except Exception as history_error:
                        # Don't fail the stream if history saving fails
                        logger.error(f"Failed to save query history for {user_email}: {history_error}")
                    
                    # Extract synthesis content
                    synthesis = response_data.get("synthesis", "")
                    
                    if not synthesis:
                        error_json = json.dumps({"error": "No synthesis content available"})
                        yield f"data: {error_json}\n\n"
                        return
                    
                    # Send start signal first to indicate streaming begins
                    start_data = {
                        "type": "start",
                        "stream_id": stream_id,
                        "timestamp": datetime.now(timezone.utc).isoformat()
                    }
                    start_json = json.dumps(start_data)
                    yield f"data: {start_json}\n\n"
                    
                    # Send metadata
                    metadata = {
                        "query": payload.get("query", ""),
                        "processing_time_ms": response_data.get("processing_time_ms", 0),
                        "result_count": len(response_data.get("results", []))
                    }
                    metadata_json = json.dumps({
                        "type": "metadata", 
                        "data": metadata,
                        "stream_id": stream_id
                    })
                    yield f"data: {metadata_json}\n\n"
                    
                    # Stream synthesis content with proper chunking
                    chunk_size = 50  # Increase chunk size for better performance
                    total_length = len(synthesis)
                    total_chunks = (total_length + chunk_size - 1) // chunk_size
                    
                    logger.info(f"Streaming synthesis: {total_length} chars in {total_chunks} chunks")
                    
                    for i in range(0, total_length, chunk_size):
                        chunk = synthesis[i:i + chunk_size]
                        chunk_index = i // chunk_size
                        
                        # Create chunk data with sequence info
                        chunk_data = {
                            "type": "synthesis", 
                            "chunk": chunk,
                            "sequence": chunk_index,
                            "total_chunks": total_chunks,
                            "is_final": (i + chunk_size >= total_length),
                            "stream_id": stream_id
                        }
                        
                        chunk_json = json.dumps(chunk_data, ensure_ascii=False)
                        yield f"data: {chunk_json}\n\n"
                        
                        # Reduce delay for faster streaming
                        await asyncio.sleep(0.02)
                    
                    # Send completion signal with summary
                    complete_data = {
                        "type": "complete",
                        "total_chars": total_length,
                        "total_chunks": total_chunks,
                        "stream_id": stream_id
                    }
                    complete_json = json.dumps(complete_data)
                    yield f"data: {complete_json}\n\n"
                    
                except Exception as stream_error:
                    # repr, not str: httpx timeout exceptions stringify to an empty
                    # message, which made this log say "Streaming error:" and nothing else.
                    logger.error(
                        f"Stream {stream_id}: Streaming error after "
                        f"{time.time() - start_time:.1f}s: {stream_error!r}",
                        exc_info=True,
                    )
                    detail = str(stream_error) or type(stream_error).__name__
                    if isinstance(stream_error, httpx.TimeoutException):
                        detail = (
                            f"the query took longer than {settings.query_timeout}s "
                            "to answer"
                        )
                    error_json = json.dumps({
                        "type": "error",
                        "error": f"Streaming failed: {detail}",
                        "stream_id": stream_id
                    })
                    yield f"data: {error_json}\n\n"
                finally:
                    logger.info(f"Stream {stream_id} completed")
            
            return StreamingResponse(
                event_stream(),
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-cache",
                    "Connection": "keep-alive",
                    "Access-Control-Allow-Origin": "*",
                    "Access-Control-Allow-Headers": "*",
                }
            )
            
        except HTTPException:
            raise
        except Exception as e:
            duration = time.time() - start_time
            app.state.metrics.record_http_request("POST", "/query/stream", 500, duration)
            logger.error(f"Query stream proxy failed: {e}")
            raise HTTPException(status_code=500, detail="Query stream proxy failed")

    # Weaviate inspection proxies
    @app.get("/weaviate/health")
    async def proxy_weaviate_health(user_email: str = Depends(get_current_user_email)) -> Dict[str, Any]:
        """Proxy Weaviate health check."""
        try:
            http_client = app.state.http_client
            response = await http_client.get(f"{settings.query_service_url}/weaviate/health")
            return response.json()
        except Exception as e:
            logger.error(f"Weaviate health proxy failed: {e}")
            raise HTTPException(status_code=500, detail="Weaviate health check failed")

    @app.get("/weaviate/status")
    async def proxy_weaviate_status(user_email: str = Depends(get_current_user_email)) -> Dict[str, Any]:
        """Proxy Weaviate status check."""
        try:
            http_client = app.state.http_client
            response = await http_client.get(f"{settings.query_service_url}/weaviate/status")
            return response.json()
        except Exception as e:
            logger.error(f"Weaviate status proxy failed: {e}")
            raise HTTPException(status_code=500, detail="Weaviate status check failed")

    # Status endpoints - proxy to upload service
    @app.get("/status")
    @timed_operation(get_global_metrics(), "status_proxy")
    async def proxy_status(user_email: str = Depends(get_current_user_email)) -> Dict[str, Any]:
        """
        Proxy status requests to the upload service.
        
        Args:
            user_email: Authenticated user email
            
        Returns:
            Dict[str, Any]: Status response from upload service
            
        Raises:
            HTTPException: If status check fails or service is unavailable
        """
        start_time = time.time()
        
        try:
            http_client = app.state.http_client
            metrics = app.state.metrics
            
            logger.info(f"Proxying status request for user: {user_email}")
            
            # Make request to upload service
            response = await http_client.get(f"{settings.upload_service_url}/status")
            
            # Record metrics
            duration = time.time() - start_time
            metrics.record_http_request("GET", "/status", response.status_code, duration)
            
            if response.status_code != 200:
                logger.error(f"Upload service status returned {response.status_code}: {response.text}")
                raise HTTPException(
                    status_code=response.status_code,
                    detail=f"Status service error: {response.text}"
                )
            
            return response.json()
            
        except HTTPException:
            raise
        except Exception as e:
            duration = time.time() - start_time
            app.state.metrics.record_http_request("GET", "/status", 500, duration)
            logger.error(f"Status proxy failed: {e}")
            raise HTTPException(status_code=500, detail="Status proxy failed")

    @app.get("/status/{event_id}")
    @timed_operation(get_global_metrics(), "status_detail_proxy")
    async def proxy_status_detail(event_id: str, user_email: str = Depends(get_current_user_email)) -> Dict[str, Any]:
        """
        Proxy status detail requests to the upload service.
        
        Args:
            event_id: Event ID to get details for
            user_email: Authenticated user email
            
        Returns:
            Dict[str, Any]: Status detail response from upload service
            
        Raises:
            HTTPException: If status check fails or service is unavailable
        """
        start_time = time.time()
        
        try:
            http_client = app.state.http_client
            metrics = app.state.metrics
            
            logger.info(f"Proxying status detail request for event {event_id}, user: {user_email}")
            
            # Make request to upload service
            response = await http_client.get(f"{settings.upload_service_url}/status/{event_id}")
            
            # Record metrics
            duration = time.time() - start_time
            metrics.record_http_request("GET", f"/status/{event_id}", response.status_code, duration)
            
            if response.status_code != 200:
                logger.error(f"Upload service status detail returned {response.status_code}: {response.text}")
                raise HTTPException(
                    status_code=response.status_code,
                    detail=f"Status detail service error: {response.text}"
                )
            
            return response.json()
            
        except HTTPException:
            raise
        except Exception as e:
            duration = time.time() - start_time
            app.state.metrics.record_http_request("GET", f"/status/{event_id}", 500, duration)
            logger.error(f"Status detail proxy failed: {e}")
            raise HTTPException(status_code=500, detail="Status detail proxy failed")

    @app.get("/datasources")
    @timed_operation(get_global_metrics(), "datasources_info")
    async def get_datasources_info(user_email: str = Depends(get_current_user_email)) -> Dict[str, Any]:
        """
        Get comprehensive information about all datasources (Weaviate and ArangoDB).
        
        Args:
            user_email: Authenticated user email
            
        Returns:
            Dict[str, Any]: Datasource information including collections and objects
            
        Raises:
            HTTPException: If datasource queries fail
        """
        start_time = time.time()
        
        try:
            http_client = app.state.http_client
            metrics = app.state.metrics
            
            logger.info(f"Fetching datasources info for user: {user_email}")
            
            # Initialize result structure
            result = {
                "datasources": {
                    "weaviate": {
                        "type": "vector_database",
                        "url": settings.weaviate_url,
                        "status": "unknown",
                        "collections": [],
                        "total_objects": 0,
                        "error": None
                    },
                    "arangodb": {
                        "type": "graph_database", 
                        "url": settings.arango_url,
                        "status": "unknown",
                        "collections": [],
                        "total_documents": 0,
                        "error": None
                    }
                },
                "summary": {
                    "total_datasources": 2,
                    "healthy_datasources": 0,
                    "total_collections": 0,
                    "total_objects": 0
                }
            }
            
            # Scoped to the Weaviate calls below; http_client is shared with
            # internal services that must not receive the Weaviate key.
            weaviate_headers = weaviate_auth_headers(settings.weaviate_api_key)

            # Fetch Weaviate information
            try:
                # Get Weaviate schema/collections
                weaviate_response = await http_client.get(
                    f"{settings.weaviate_url}/v1/schema",
                    headers=weaviate_headers,
                )
                if weaviate_response.status_code == 200:
                    schema_data = weaviate_response.json()
                    collections = schema_data.get("classes", [])
                    
                    result["datasources"]["weaviate"]["status"] = "healthy"
                    result["datasources"]["weaviate"]["collections"] = []
                    
                    # Get detailed info for each collection
                    for collection in collections:
                        collection_name = collection.get("class", "Unknown")
                        
                        # Get object count using GraphQL aggregate for accuracy
                        object_count = 0
                        try:
                            # Use GraphQL to get accurate count
                            graphql_query = {
                                "query": f"{{ Aggregate {{ {collection_name} {{ meta {{ count }} }} }} }}"
                            }
                            graphql_response = await http_client.post(
                                f"{settings.weaviate_url}/v1/graphql",
                                json=graphql_query,
                                headers=weaviate_headers,
                            )
                            if graphql_response.status_code == 200:
                                graphql_data = graphql_response.json()
                                aggregate_data = graphql_data.get("data", {}).get("Aggregate", {}).get(collection_name, [])
                                if aggregate_data:
                                    object_count = aggregate_data[0].get("meta", {}).get("count", 0)
                        except Exception as e:
                            logger.debug(f"Failed to get GraphQL count for {collection_name}: {e}")
                            # Fallback to REST API
                            try:
                                objects_response = await http_client.get(
                                    f"{settings.weaviate_url}/v1/objects",
                                    params={"class": collection_name, "limit": 1},
                                    headers=weaviate_headers,
                                )
                                if objects_response.status_code == 200:
                                    objects_data = objects_response.json()
                                    object_count = objects_data.get("totalResults", 0)
                            except:
                                object_count = 0
                        
                        # Get sample objects to understand data structure
                        sample_objects = []
                        try:
                            sample_response = await http_client.get(
                                f"{settings.weaviate_url}/v1/objects",
                                params={"class": collection_name, "limit": 3},
                                headers=weaviate_headers,
                            )
                            if sample_response.status_code == 200:
                                sample_data = sample_response.json()
                                sample_objects = sample_data.get("objects", [])
                        except:
                            sample_objects = []
                        
                        # Process properties with detailed information
                        property_details = []
                        for prop in collection.get("properties", []):
                            prop_info = {
                                "name": prop.get("name", ""),
                                "dataType": prop.get("dataType", []),
                                "description": prop.get("description", ""),
                                "tokenization": prop.get("tokenization", ""),
                                "indexFilterable": prop.get("indexFilterable", False),
                                "indexSearchable": prop.get("indexSearchable", False)
                            }
                            property_details.append(prop_info)
                        
                        # Get module configuration
                        module_config = collection.get("moduleConfig", {})
                        
                        collection_info = {
                            "name": collection_name,
                            "description": collection.get("description", ""),
                            "properties_count": len(collection.get("properties", [])),
                            "properties_details": property_details,
                            "vectorizer": collection.get("vectorizer", "none"),
                            "vector_index_type": collection.get("vectorIndexType", "hnsw"),
                            "vector_index_config": collection.get("vectorIndexConfig", {}),
                            "module_config": module_config,
                            "object_count": object_count,
                            "inverted_index_config": collection.get("invertedIndexConfig", {}),
                            "sharding_config": collection.get("shardingConfig", {}),
                            "replication_config": collection.get("replicationConfig", {}),
                            "sample_objects": [
                                {
                                    "id": obj.get("id", ""),
                                    "properties": {k: v for k, v in obj.get("properties", {}).items() if k in ["chunk_id", "tenant_id", "device", "pdf_name", "text"][:2]},  # Limit sample data
                                    "creation_time": obj.get("creationTimeUnix", "")
                                } for obj in sample_objects[:2]  # Limit to 2 samples
                            ]
                        }
                        
                        result["datasources"]["weaviate"]["collections"].append(collection_info)
                        result["datasources"]["weaviate"]["total_objects"] += object_count
                    
                    result["summary"]["healthy_datasources"] += 1
                else:
                    result["datasources"]["weaviate"]["status"] = "error"
                    result["datasources"]["weaviate"]["error"] = f"HTTP {weaviate_response.status_code}"
                    
            except Exception as e:
                result["datasources"]["weaviate"]["status"] = "error"
                result["datasources"]["weaviate"]["error"] = str(e)
                logger.error(f"Failed to fetch Weaviate info: {e}")
            
            # Fetch ArangoDB information
            try:
                # ArangoDB requires authentication, so we'll use basic auth
                import base64
                auth_str = f"{settings.arango_username}:{settings.arango_password}"
                auth_bytes = auth_str.encode('ascii')
                auth_b64 = base64.b64encode(auth_bytes).decode('ascii')
                
                headers = {"Authorization": f"Basic {auth_b64}"}
                
                # Get ArangoDB version/status first
                version_response = await http_client.get(
                    f"{settings.arango_url}/_api/version",
                    headers=headers
                )
                
                if version_response.status_code == 200:
                    version_info = version_response.json()
                    
                    # Get database information
                    database_response = await http_client.get(
                        f"{settings.arango_url}/_api/database/current",
                        headers=headers
                    )
                    
                    database_info = {}
                    if database_response.status_code == 200:
                        database_info = database_response.json().get("result", {})
                    
                    # Get collections in the current database
                    collections_response = await http_client.get(
                        f"{settings.arango_url}/_api/collection",
                        headers=headers,
                        params={"excludeSystem": "false"}  # Include system collections for complete view
                    )
                    
                    if collections_response.status_code == 200:
                        collections_data = collections_response.json()
                        collections = collections_data.get("result", [])
                        
                        result["datasources"]["arangodb"]["status"] = "healthy"
                        result["datasources"]["arangodb"]["collections"] = []
                        result["datasources"]["arangodb"]["version"] = version_info.get("version", "")
                        result["datasources"]["arangodb"]["server"] = version_info.get("server", "")
                        result["datasources"]["arangodb"]["database_info"] = database_info
                        
                        # Separate user and system collections
                        user_collections = []
                        system_collections = []
                        
                        # Get detailed info for each collection
                        for collection in collections:
                            collection_name = collection.get("name", "Unknown")
                            collection_type = collection.get("type", 2)
                            collection_type_str = "edge" if collection_type == 3 else "document"
                            is_system = collection.get("isSystem", False)
                            
                            # Get collection properties and figures
                            try:
                                properties_response = await http_client.get(
                                    f"{settings.arango_url}/_api/collection/{collection_name}/properties",
                                    headers=headers
                                )
                                properties_data = {}
                                if properties_response.status_code == 200:
                                    properties_data = properties_response.json()
                                
                                # Get collection figures (detailed stats)
                                figures_response = await http_client.get(
                                    f"{settings.arango_url}/_api/collection/{collection_name}/figures",
                                    headers=headers
                                )
                                figures_data = {}
                                if figures_response.status_code == 200:
                                    figures_data = figures_response.json().get("figures", {})
                                
                                # Get sample documents
                                sample_docs = []
                                try:
                                    sample_response = await http_client.post(
                                        f"{settings.arango_url}/_api/cursor",
                                        headers=headers,
                                        json={
                                            "query": f"FOR doc IN `{collection_name}` LIMIT 2 RETURN doc",
                                            "batchSize": 2
                                        }
                                    )
                                    if sample_response.status_code == 201:
                                        sample_data = sample_response.json()
                                        sample_docs = sample_data.get("result", [])
                                        # Limit the size of sample documents
                                        for doc in sample_docs:
                                            # Keep only a few key fields for sample
                                            if len(str(doc)) > 500:
                                                filtered_doc = {}
                                                for key, value in doc.items():
                                                    if key in ["_key", "_id", "_rev", "name", "type", "event_id", "tenant_id"]:
                                                        filtered_doc[key] = value
                                                    if len(str(filtered_doc)) > 300:
                                                        break
                                                doc.clear()
                                                doc.update(filtered_doc)
                                except Exception as e:
                                    logger.debug(f"Failed to get sample docs for {collection_name}: {e}")
                                
                                # Get index information
                                indexes_response = await http_client.get(
                                    f"{settings.arango_url}/_api/index",
                                    headers=headers,
                                    params={"collection": collection_name}
                                )
                                indexes_data = []
                                if indexes_response.status_code == 200:
                                    indexes_result = indexes_response.json()
                                    indexes_data = indexes_result.get("indexes", [])
                                
                            except Exception as e:
                                logger.debug(f"Failed to get detailed info for {collection_name}: {e}")
                                properties_data = {}
                                figures_data = {}
                                sample_docs = []
                                indexes_data = []
                            
                            # Extract key information
                            doc_count = figures_data.get("count", 0)
                            size_info = {
                                "count": figures_data.get("count", 0),
                                "size": figures_data.get("documentsSize", 0),
                                "alive_count": figures_data.get("alive", {}).get("count", 0),
                                "alive_size": figures_data.get("alive", {}).get("size", 0),
                                "dead_count": figures_data.get("dead", {}).get("count", 0),
                                "dead_size": figures_data.get("dead", {}).get("size", 0)
                            }
                            
                            # Collection configuration
                            config_info = {
                                "waitForSync": properties_data.get("waitForSync", False),
                                "keyOptions": properties_data.get("keyOptions", {}),
                                "numberOfShards": properties_data.get("numberOfShards", 1),
                                "shardKeys": properties_data.get("shardKeys", []),
                                "replicationFactor": properties_data.get("replicationFactor", 1),
                                "writeConcern": properties_data.get("writeConcern", 1),
                                "cacheEnabled": properties_data.get("cacheEnabled", False),
                                "schema": properties_data.get("schema", None)
                            }
                            
                            collection_info = {
                                "name": collection_name,
                                "type": collection_type_str,
                                "is_system": is_system,
                                "status": collection.get("status", 3),
                                "status_string": "loaded" if collection.get("status", 3) == 3 else "unloaded",
                                "globally_unique_id": collection.get("globallyUniqueId", ""),
                                "document_count": doc_count,
                                "size_info": size_info,
                                "configuration": config_info,
                                "indexes": [
                                    {
                                        "id": idx.get("id", ""),
                                        "type": idx.get("type", ""),
                                        "fields": idx.get("fields", []),
                                        "unique": idx.get("unique", False),
                                        "sparse": idx.get("sparse", False)
                                    } for idx in indexes_data
                                ],
                                "sample_documents": sample_docs
                            }
                            
                            if is_system:
                                system_collections.append(collection_info)
                            else:
                                user_collections.append(collection_info)
                                result["datasources"]["arangodb"]["total_documents"] += doc_count
                        
                        # Organize collections
                        result["datasources"]["arangodb"]["collections"] = {
                            "user_collections": user_collections,
                            "system_collections": system_collections,
                            "total_user_collections": len(user_collections),
                            "total_system_collections": len(system_collections)
                        }
                        
                        result["summary"]["healthy_datasources"] += 1
                    else:
                        result["datasources"]["arangodb"]["status"] = "error"
                        result["datasources"]["arangodb"]["error"] = f"Collections API error: HTTP {collections_response.status_code}"
                else:
                    result["datasources"]["arangodb"]["status"] = "error"
                    result["datasources"]["arangodb"]["error"] = f"Auth error: HTTP {version_response.status_code}"
                    
            except Exception as e:
                result["datasources"]["arangodb"]["status"] = "error"
                result["datasources"]["arangodb"]["error"] = str(e)
                logger.error(f"Failed to fetch ArangoDB info: {e}")
            
            # Update summary
            weaviate_collections_count = len(result["datasources"]["weaviate"]["collections"])
            arangodb_user_collections_count = 0
            arangodb_system_collections_count = 0
            
            if isinstance(result["datasources"]["arangodb"]["collections"], dict):
                arangodb_user_collections_count = result["datasources"]["arangodb"]["collections"].get("total_user_collections", 0)
                arangodb_system_collections_count = result["datasources"]["arangodb"]["collections"].get("total_system_collections", 0)
            else:
                # Fallback for simple list format
                arangodb_user_collections_count = len(result["datasources"]["arangodb"]["collections"])
            
            result["summary"]["total_collections"] = weaviate_collections_count + arangodb_user_collections_count
            result["summary"]["total_system_collections"] = arangodb_system_collections_count
            result["summary"]["total_objects"] = (
                result["datasources"]["weaviate"]["total_objects"] +
                result["datasources"]["arangodb"]["total_documents"]
            )
            result["summary"]["collections_breakdown"] = {
                "weaviate_collections": weaviate_collections_count,
                "arangodb_user_collections": arangodb_user_collections_count,
                "arangodb_system_collections": arangodb_system_collections_count
            }
            
            # Record metrics
            duration = time.time() - start_time
            metrics.record_http_request("GET", "/datasources", 200, duration)
            
            logger.info(f"Successfully fetched datasources info for user: {user_email}")
            return result
            
        except HTTPException:
            raise
        except Exception as e:
            duration = time.time() - start_time
            app.state.metrics.record_http_request("GET", "/datasources", 500, duration)
            logger.error(f"Datasources info failed: {e}")
            raise HTTPException(status_code=500, detail="Failed to fetch datasources information")

    @app.get("/weaviate/collections")
    async def proxy_weaviate_collections(user_email: str = Depends(get_current_user_email)) -> Dict[str, Any]:
        """Proxy Weaviate collections list."""
        try:
            http_client = app.state.http_client
            response = await http_client.get(f"{settings.query_service_url}/weaviate/collections")
            return response.json()
        except Exception as e:
            logger.error(f"Weaviate collections proxy failed: {e}")
            raise HTTPException(status_code=500, detail="Weaviate collections check failed")

    @app.get("/weaviate/collections/{name}")
    async def proxy_weaviate_collection(name: str, user_email: str = Depends(get_current_user_email)) -> Dict[str, Any]:
        """Proxy Weaviate collection details."""
        try:
            http_client = app.state.http_client
            response = await http_client.get(f"{settings.query_service_url}/weaviate/collections/{name}")
            return response.json()
        except Exception as e:
            logger.error(f"Weaviate collection proxy failed: {e}")
            raise HTTPException(status_code=500, detail="Weaviate collection check failed")

    # Query History endpoints
    @app.get("/history", response_model=QueryHistoryResponse)
    @timed_operation(get_global_metrics(), "get_query_history")
    async def get_query_history(
        user_email: str = Depends(get_current_user_email),
        page: int = 1,
        page_size: int = 20,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None
    ) -> QueryHistoryResponse:
        """
        Get query history for the authenticated user.
        
        Args:
            user_email: Authenticated user email
            page: Page number (1-based)
            page_size: Number of entries per page (max 100)
            start_date: Start date filter (ISO format)
            end_date: End date filter (ISO format)
            
        Returns:
            QueryHistoryResponse: Paginated query history
            
        Raises:
            HTTPException: If history retrieval fails
        """
        start_time = time.time()
        
        try:
            query_history = app.state.query_history
            metrics = app.state.metrics
            
            # Validate pagination parameters
            page = max(1, page)
            page_size = min(100, max(1, page_size))
            
            # Build query filter
            query_filter = {"user_email": user_email}
            
            # Add date filters if provided
            if start_date or end_date:
                date_filter = {}
                if start_date:
                    try:
                        start_dt = datetime.fromisoformat(start_date.replace('Z', '+00:00'))
                        date_filter["$gte"] = start_dt
                    except ValueError:
                        raise HTTPException(status_code=400, detail="Invalid start_date format. Use ISO format.")
                
                if end_date:
                    try:
                        end_dt = datetime.fromisoformat(end_date.replace('Z', '+00:00'))
                        date_filter["$lte"] = end_dt
                    except ValueError:
                        raise HTTPException(status_code=400, detail="Invalid end_date format. Use ISO format.")
                
                if date_filter:
                    query_filter["timestamp"] = date_filter
            
            # Calculate skip for pagination
            skip = (page - 1) * page_size
            
            # Get total count
            total_count = await query_history.count_documents(query_filter)
            
            # Get paginated results
            cursor = query_history.find(query_filter).sort("timestamp", -1).skip(skip).limit(page_size)
            history_docs = await cursor.to_list(length=page_size)
            
            # Convert to response format
            history_entries = []
            for doc in history_docs:
                # Handle both old and new data formats for backward compatibility
                if "synthesis_result" in doc and "query_metadata" in doc:
                    # New optimized format - reconstruct expected response format
                    query_payload = doc["query_metadata"]
                    response_data = {
                        "synthesis": doc["synthesis_result"],
                        "metadata": doc["query_metadata"]
                    }
                else:
                    # Old format - use existing fields
                    query_payload = doc.get("query_payload", {})
                    response_data = doc.get("response_data", {})
                
                entry = QueryHistoryEntry(
                    query_id=doc["query_id"],
                    user_email=doc["user_email"],
                    query_text=doc["query_text"],
                    query_payload=query_payload,
                    response_data=response_data,
                    timestamp=doc["timestamp"],
                    processing_time_ms=doc["processing_time_ms"],
                    result_count=doc["result_count"]
                )
                history_entries.append(entry)
            
            # Record metrics
            duration = time.time() - start_time
            metrics.record_db_operation("find", "query_history", duration, True)
            
            logger.info(f"Retrieved {len(history_entries)} history entries for user: {user_email}")
            
            return QueryHistoryResponse(
                history=history_entries,
                total_count=total_count,
                page=page,
                page_size=page_size
            )
            
        except HTTPException:
            raise
        except Exception as e:
            duration = time.time() - start_time
            app.state.metrics.record_db_operation("find", "query_history", duration, False)
            logger.error(f"Failed to retrieve query history for {user_email}: {e}")
            raise HTTPException(status_code=500, detail="Failed to retrieve query history")

    return app


# Create application instance
app = create_app()


if __name__ == "__main__":
    import uvicorn
    
    settings = get_settings()
    # Create the app instance here to avoid double initialization
    application = create_app()
    uvicorn.run(
        application,
        host="0.0.0.0",
        port=8000,
        log_level="info",
        reload=False
    )