"""
Weaviate Manager Application Package.

This package implements the Weaviate Manager microservice for the Novus platform.
It provides vector storage capabilities including:

- Vector indexing and batch processing
- Dynamic collection management and routing  
- Content-type aware storage optimization
- Comprehensive monitoring and metrics
- Kafka-based event processing

The service integrates with:
- Weaviate vector database for storage
- Kafka for event-driven processing
- Collection Registry for dynamic routing
- Prometheus for metrics collection

Entry points:
- worker.py: Main Kafka consumer worker for processing embedding batches
- monitoring.py: Prometheus metrics and logging configuration
"""

__version__ = "1.0.0"
__author__ = "Novus Platform Team"
