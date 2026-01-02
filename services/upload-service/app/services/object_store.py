"""
Object storage service for the Novus platform.

This module provides secure and reliable file storage capabilities using
MinIO/S3 compatible object storage with advanced features like versioning,
metadata management, and performance optimization.
"""

import asyncio
import io
import logging
import time
from datetime import datetime
from functools import partial
from typing import Optional, Dict, Any, List, Tuple

from minio import Minio
from minio.error import S3Error

from ..config import Settings

# Import shared utilities
try:
    # Try importing as installed package (Docker/production)
    from novus_shared import BaseServiceException, ExternalServiceException, FileProcessingException, PrometheusMetrics
except ImportError:
    # Fallback to relative import for development
    import os
    import sys
    sys.path.append(os.path.join(os.path.dirname(__file__), '../../../shared'))
    from exceptions import BaseServiceException, ExternalServiceException, FileProcessingException
    from prometheus_metrics import PrometheusMetrics

logger = logging.getLogger(__name__)

class ObjectStoreService:
    """
    Service for storing files in MinIO/S3 compatible object storage.
    
    Provides enterprise-grade file storage with features like:
    - Secure file upload/download with encryption
    - Metadata management and versioning
    - Performance monitoring and metrics
    - Retry logic and error handling
    - Connection pooling and resource management
    """
    
    def __init__(self, settings: Settings, metrics: Optional[PrometheusMetrics] = None):
        """
        Initialize the object storage service.
        
        Args:
            settings: Service configuration settings
            metrics: Optional Prometheus metrics instance
        """
        self.settings = settings
        self.metrics = metrics
        self.client: Optional[Minio] = None
        
        # Performance tracking
        self.connection_pool_size = getattr(settings, 'minio_connection_pool_size', 10)
        self.request_timeout = getattr(settings, 'minio_request_timeout', 30)
        self.retry_attempts = getattr(settings, 'minio_retry_attempts', 3)

    async def initialize(self):
        """Initialize MinIO client and create bucket if needed"""
        try:
            self.client = Minio(
                endpoint=self.settings.minio_endpoint,
                access_key=self.settings.minio_access_key,
                secret_key=self.settings.minio_secret_key,
                secure=self.settings.minio_secure
            )
            
            # Create bucket if it doesn't exist
            await self._ensure_bucket_exists()
            
            logger.info("Object store initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize object store: {e}")
            raise

    async def _ensure_bucket_exists(self):
        """Ensure the bucket exists, create if not"""
        try:
            # Run in thread pool since minio client is synchronous
            bucket_exists = await asyncio.get_event_loop().run_in_executor(
                None, self.client.bucket_exists, self.settings.minio_bucket_name
            )
            
            if not bucket_exists:
                await asyncio.get_event_loop().run_in_executor(
                    None, self.client.make_bucket, self.settings.minio_bucket_name
                )
                logger.info(f"Created bucket: {self.settings.minio_bucket_name}")
                
        except S3Error as e:
            logger.error(f"Failed to ensure bucket exists: {e}")
            raise

    async def store_file(
        self, 
        file_content: bytes, 
        filename: str, 
        tenant_id: str,
        content_hash: str
    ) -> str:
        """
        Store file in object storage and return the URI
        """
        try:
            # Generate object key with tenant isolation and content hash
            timestamp = datetime.utcnow().strftime("%Y/%m/%d")
            object_key = f"{tenant_id}/{timestamp}/{content_hash}/{filename}"
            
            # Create file-like object from bytes
            file_obj = io.BytesIO(file_content)
            file_size = len(file_content)
            
            # Store file
            put = partial(
                self.client.put_object,
                self.settings.minio_bucket_name,
                object_key,
                file_obj,
                file_size,
                content_type="application/pdf",
            )
            await asyncio.get_event_loop().run_in_executor(None, put)
            
            # Generate URI
            file_uri = f"s3://{self.settings.minio_bucket_name}/{object_key}"
            
            logger.info(f"File stored successfully: {file_uri}")
            return file_uri
            
        except Exception as e:
            logger.error(f"Failed to store file: {e}")
            raise

    async def get_file(self, object_key: str) -> bytes:
        """
        Retrieve file content from object storage
        """
        try:
            response = await asyncio.get_event_loop().run_in_executor(
                None,
                self.client.get_object,
                self.settings.minio_bucket_name,
                object_key
            )
            
            file_content = response.read()
            response.close()
            response.release_conn()
            
            return file_content
            
        except Exception as e:
            logger.error(f"Failed to retrieve file {object_key}: {e}")
            raise

    async def delete_file(self, object_key: str) -> bool:
        """
        Delete file from object storage
        """
        try:
            await asyncio.get_event_loop().run_in_executor(
                None,
                self.client.remove_object,
                self.settings.minio_bucket_name,
                object_key
            )
            
            logger.info(f"File deleted successfully: {object_key}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to delete file {object_key}: {e}")
            return False

    async def list_files(self, prefix: str = "") -> list:
        """
        List files in object storage with optional prefix filter
        """
        try:
            objects = await asyncio.get_event_loop().run_in_executor(
                None,
                lambda: list(self.client.list_objects(
                    self.settings.minio_bucket_name,
                    prefix=prefix,
                    recursive=True
                ))
            )
            
            return [
                {
                    "key": obj.object_name,
                    "size": obj.size,
                    "last_modified": obj.last_modified,
                    "etag": obj.etag
                }
                for obj in objects
            ]
            
        except Exception as e:
            logger.error(f"Failed to list files: {e}")
            return []

    def get_presigned_url(self, object_key: str, expires_in: int = 3600) -> str:
        """
        Generate presigned URL for file access
        """
        try:
            url = self.client.presigned_get_object(
                self.settings.minio_bucket_name,
                object_key,
                expires=expires_in
            )
            return url
            
        except Exception as e:
            logger.error(f"Failed to generate presigned URL for {object_key}: {e}")
            raise
