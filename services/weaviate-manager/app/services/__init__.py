"""
Weaviate Manager Services Package.

This package contains the core services for the Weaviate Manager:
- WeaviateManager: Core Weaviate client and operations management
- CollectionResolver: Dynamic collection resolution and routing
- VectorIndexer: Vector indexing and batch processing operations

The services work together to provide a comprehensive vector storage
solution for the RAG system's document processing pipeline.
"""

from .collection_resolver import CollectionResolver
from .vector_indexer import VectorIndexer  
from .weaviate_client import WeaviateManager

__all__ = [
    "WeaviateManager",
    "CollectionResolver", 
    "VectorIndexer"
]
