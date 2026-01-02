"""
Configuration settings for the Memory Service.

This module provides comprehensive configuration management for the memory service,
including database connections, Kafka messaging, Redis caching, and service parameters.
"""

from typing import Optional
from pydantic import Field, validator
from pydantic_settings import BaseSettings

# Import shared base configuration
try:
    # Try importing as installed package (Docker/production)
    from novus_shared import BaseServiceConfig
except ImportError:
    # Fallback to relative import for development
    import os
    import sys
    sys.path.append(os.path.join(os.path.dirname(__file__), '../../shared'))
    from base_config import BaseServiceConfig


class Settings(BaseServiceConfig):
    """
    Memory Service configuration settings.
    
    Extends BaseServiceSettings with memory-specific configurations for
    feedback collection, conversation memory, and user interaction tracking.
    """
    
    # Service identification
    service_name: str = Field(default="memory-service", description="Name of the service")
    service_version: str = Field(default="1.0.0", description="Version of the service")
    
    # MongoDB Configuration
    mongo_uri: str = Field(..., description="MongoDB connection URI")
    mongo_db: str = Field(default="novus", description="MongoDB database name")
    mongo_connection_pool_size: int = Field(default=50, description="MongoDB connection pool size")
    mongo_timeout: int = Field(default=30, description="MongoDB operation timeout in seconds")
    
    # Collections
    feedback_collection: str = Field(default="feedback", description="Feedback collection name")
    conversation_collection: str = Field(default="conversations", description="Conversation history collection")
    user_preferences_collection: str = Field(default="user_preferences", description="User preferences collection")
    
    # Kafka Configuration
    kafka_bootstrap_servers: str = Field(..., description="Kafka bootstrap servers")
    kafka_status_topic: str = Field(default="status_updates", description="Kafka status topic")
    kafka_feedback_topic: str = Field(default="feedback_events", description="Kafka feedback topic")
    kafka_conversation_topic: str = Field(default="conversation_events", description="Kafka conversation topic")
    kafka_consumer_group: str = Field(default="memory-service", description="Kafka consumer group")
    kafka_batch_size: int = Field(default=100, description="Kafka batch processing size")
    kafka_timeout: int = Field(default=30, description="Kafka operation timeout in seconds")
    
    # Redis Configuration
    redis_url: str = Field(..., description="Redis connection URL")
    redis_password: Optional[str] = Field(default=None, description="Redis password")
    redis_db: int = Field(default=0, description="Redis database number")
    redis_connection_pool_size: int = Field(default=20, description="Redis connection pool size")
    redis_timeout: int = Field(default=10, description="Redis operation timeout in seconds")
    
    # Memory Management
    conversation_retention_days: int = Field(default=90, description="Days to retain conversation history")
    max_conversation_length: int = Field(default=1000, description="Maximum conversation length")
    feedback_retention_days: int = Field(default=365, description="Days to retain feedback data")
    
    # Processing Configuration
    batch_processing_size: int = Field(default=50, description="Batch processing size for memory operations")
    max_concurrent_operations: int = Field(default=10, description="Maximum concurrent memory operations")
    memory_cleanup_interval: int = Field(default=3600, description="Memory cleanup interval in seconds")
    
    # Performance Configuration
    enable_caching: bool = Field(default=True, description="Enable Redis caching")
    cache_ttl: int = Field(default=3600, description="Cache TTL in seconds")
    enable_compression: bool = Field(default=True, description="Enable data compression")
    
    @validator('mongo_connection_pool_size')
    def validate_mongo_pool_size(cls, v):
        """Validate MongoDB connection pool size."""
        if v < 1 or v > 200:
            raise ValueError('MongoDB connection pool size must be between 1 and 200')
        return v
    
    @validator('kafka_batch_size')
    def validate_kafka_batch_size(cls, v):
        """Validate Kafka batch size."""
        if v < 1 or v > 1000:
            raise ValueError('Kafka batch size must be between 1 and 1000')
        return v
    
    @validator('conversation_retention_days')
    def validate_retention_days(cls, v):
        """Validate conversation retention period."""
        if v < 1 or v > 3650:  # Max 10 years
            raise ValueError('Conversation retention days must be between 1 and 3650')
        return v

    class Config:
        env_file = ".env"
        case_sensitive = False
        validate_assignment = True
        extra = "ignore"  # Allow extra environment variables to be ignored


def get_settings() -> Settings:
    """
    Get configuration settings instance.
    
    Returns:
        Settings: Configured settings instance
    """
    return Settings()

