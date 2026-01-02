import asyncio
import logging
from typing import Optional
from minio import Minio
from minio.error import S3Error
import io
from urllib.parse import urlparse

from ..config import OptimizedSettings as Settings

logger = logging.getLogger(__name__)

class ObjectStoreClient:
    """
    Client for accessing files from MinIO/S3 object storage
    """
    
    def __init__(self, settings: Settings):
        self.settings = settings
        self.client: Optional[Minio] = None

    async def initialize(self):
        """Initialize MinIO client"""
        try:
            self.client = Minio(
                endpoint=self.settings.minio_endpoint,
                access_key=self.settings.minio_access_key,
                secret_key=self.settings.minio_secret_key,
                secure=self.settings.minio_secure
            )
            
            logger.info("Object store client initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize object store client: {e}")
            raise

    async def get_file_content(self, file_uri: str) -> bytes:
        """
        Get file content from URI (e.g., s3://bucket/key)
        """
        try:
            # Parse URI to extract bucket and object key
            parsed_uri = urlparse(file_uri)
            
            if parsed_uri.scheme == 's3':
                bucket_name = parsed_uri.netloc
                object_key = parsed_uri.path.lstrip('/')
            else:
                # Assume it's a direct object key in the default bucket
                bucket_name = self.settings.minio_bucket_name
                object_key = file_uri
            
            # Get object from MinIO
            response = await asyncio.get_event_loop().run_in_executor(
                None,
                self.client.get_object,
                bucket_name,
                object_key
            )
            
            # Read content
            file_content = response.read()
            response.close()
            response.release_conn()
            
            logger.debug(f"Retrieved file: {file_uri} ({len(file_content)} bytes)")
            return file_content
            
        except S3Error as e:
            logger.error(f"S3 error retrieving file {file_uri}: {e}")
            raise
        except Exception as e:
            logger.error(f"Failed to retrieve file {file_uri}: {e}")
            raise

    async def file_exists(self, file_uri: str) -> bool:
        """
        Check if file exists in object storage
        """
        try:
            parsed_uri = urlparse(file_uri)
            
            if parsed_uri.scheme == 's3':
                bucket_name = parsed_uri.netloc
                object_key = parsed_uri.path.lstrip('/')
            else:
                bucket_name = self.settings.minio_bucket_name
                object_key = file_uri
            
            # Try to get object metadata
            await asyncio.get_event_loop().run_in_executor(
                None,
                self.client.stat_object,
                bucket_name,
                object_key
            )
            
            return True
            
        except S3Error as e:
            if e.code == 'NoSuchKey':
                return False
            logger.error(f"Error checking file existence {file_uri}: {e}")
            return False
        except Exception as e:
            logger.error(f"Error checking file existence {file_uri}: {e}")
            return False

    async def get_file_metadata(self, file_uri: str) -> dict:
        """
        Get file metadata from object storage
        """
        try:
            parsed_uri = urlparse(file_uri)
            
            if parsed_uri.scheme == 's3':
                bucket_name = parsed_uri.netloc
                object_key = parsed_uri.path.lstrip('/')
            else:
                bucket_name = self.settings.minio_bucket_name
                object_key = file_uri
            
            # Get object metadata
            stat_result = await asyncio.get_event_loop().run_in_executor(
                None,
                self.client.stat_object,
                bucket_name,
                object_key
            )
            
            return {
                "size": stat_result.size,
                "last_modified": stat_result.last_modified,
                "etag": stat_result.etag,
                "content_type": stat_result.content_type,
                "metadata": stat_result.metadata
            }
            
        except Exception as e:
            logger.error(f"Failed to get file metadata {file_uri}: {e}")
            return {}

    def is_healthy(self) -> bool:
        """Check if the object store client is healthy"""
        return self.client is not None
