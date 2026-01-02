from pydantic import BaseModel, Field
from typing import Optional, Dict, Any, List
from datetime import datetime
from enum import Enum

class CollectionStatus(str, Enum):
    BUILDING = "building"
    ACTIVE = "active"
    DEPRECATED = "deprecated"
    FAILED = "failed"

class VersionStatus(str, Enum):
    BUILDING = "building"
    ACTIVE = "active"
    DEPRECATED = "deprecated"
    FAILED = "failed"

class CollectionInfo(BaseModel):
    """
    Information about a collection mapping
    """
    logical_name: str
    physical_collection: str
    tenant_id: str
    status: CollectionStatus
    metadata: Dict[str, Any] = Field(default_factory=dict)
    created_at: datetime
    updated_at: datetime
    size: int = 0
    last_indexed: Optional[datetime] = None
    active_version: Optional[str] = None
    total_versions: int = 0

class CollectionCreateRequest(BaseModel):
    """
    Request to create a new collection
    """
    logical_name: str
    tenant_id: str
    metadata: Dict[str, Any] = Field(default_factory=dict)
    physical_collection: Optional[str] = None

class CollectionUpdateRequest(BaseModel):
    """
    Request to update collection information
    """
    status: Optional[CollectionStatus] = None
    metadata: Optional[Dict[str, Any]] = None
    size: Optional[int] = None
    last_indexed: Optional[datetime] = None

class VersionInfo(BaseModel):
    """
    Information about a collection version
    """
    build_id: str
    logical_name: str
    version: str
    status: VersionStatus
    physical_collection: str
    metadata: Dict[str, Any] = Field(default_factory=dict)
    created_at: datetime
    activated_at: Optional[datetime] = None
    size: int = 0
    chunk_count: int = 0
    build_config: Dict[str, Any] = Field(default_factory=dict)

class CollectionResolution(BaseModel):
    """
    Result of resolving a logical collection name
    """
    logical_name: str
    physical_collection: str
    tenant_id: str
    status: CollectionStatus
    version: str
    metadata: Dict[str, Any]
    routing_info: Dict[str, Any] = Field(default_factory=dict)

class RegistryStats(BaseModel):
    """
    Registry statistics
    """
    total_collections: int
    active_collections: int
    deprecated_collections: int
    building_collections: int
    total_versions: int
    collections_by_tenant: Dict[str, int]
    collections_by_topic: Dict[str, int]
    average_collection_size: float
