# Collection Registry Service - Comprehensive Documentation

## Service Overview

The Collection Registry Service is a centralized metadata management system for the Novus RAG platform that provides intelligent collection discovery, versioning, and routing capabilities. It abstracts the complexity of multi-tenant data organization by managing logical-to-physical collection mappings with sophisticated versioning and lifecycle management.

### Main Responsibilities
- **Collection Discovery**: Centralized registry for all collections across the RAG pipeline
- **Logical-Physical Mapping**: Abstraction layer between logical collection names and physical storage
- **Multi-Tenant Management**: Tenant-aware collection organization and isolation
- **Version Control**: Comprehensive versioning system with build tracking and activation management
- **Metadata Management**: Rich metadata storage and querying capabilities
- **Collection Lifecycle**: Complete lifecycle management from creation to deprecation
- **Performance Optimization**: High-performance caching and query optimization
- **API Gateway**: RESTful API for collection management and resolution

### Problem It Solves
Enterprise RAG systems require sophisticated data organization across multiple tenants, content types, and versions. This service addresses:
- **Collection Sprawl**: Centralized management of numerous collections across services
- **Multi-Tenancy**: Secure tenant isolation while maintaining operational efficiency
- **Version Management**: Complex versioning requirements for evolving document collections
- **Service Discovery**: Dynamic collection discovery for microservices architecture
- **Metadata Consistency**: Consistent metadata management across the entire pipeline
- **Performance Optimization**: Efficient collection resolution and caching

### Key Features
- **Dynamic Collection Creation**: Automatic collection creation with intelligent naming
- **Advanced Versioning**: Git-like versioning with build tracking and rollback capabilities
- **Multi-Tenant Architecture**: Comprehensive tenant isolation and management
- **High-Performance Caching**: Redis-based caching with intelligent invalidation
- **Metadata Enrichment**: Rich metadata storage with flexible querying
- **Collection Analytics**: Comprehensive statistics and usage analytics

## Architecture and Design

### Architecture Style
- **RESTful Microservice**: FastAPI-based service with comprehensive API endpoints
- **Registry Pattern**: Centralized registry with distributed caching for performance
- **Multi-Tenant SaaS**: Tenant-aware architecture with data isolation
- **Event-Driven Components**: Asynchronous processing with background tasks

### Key Components

#### 1. **FastAPI Application** (`main.py`)
- **RESTful API**: Comprehensive REST API with OpenAPI documentation
- **Request Validation**: Pydantic-based request/response validation
- **Error Handling**: Comprehensive error handling with proper HTTP status codes
- **Monitoring Integration**: Prometheus metrics and health monitoring
- **CORS Support**: Cross-origin resource sharing for web applications

#### 2. **RegistryManager** (`services/registry_manager.py`)
- **Collection Lifecycle**: Complete collection lifecycle management
- **Physical Name Generation**: Intelligent physical collection naming strategies
- **Database Operations**: MongoDB operations with connection pooling
- **Cache Management**: Redis caching with TTL and invalidation strategies
- **Background Cleanup**: Automated cleanup of deprecated collections and versions

#### 3. **VersionManager** (`services/version_manager.py`)
- **Version Control**: Git-like versioning with build tracking
- **Build Management**: Build lifecycle from creation to activation
- **Rollback Capabilities**: Safe rollback to previous versions
- **Version Analytics**: Version usage statistics and performance metrics
- **Activation Management**: Controlled version activation and deprecation

#### 4. **Data Models** (`models.py`)
- **Collection Models**: Comprehensive collection metadata models
- **Version Models**: Detailed version information and status tracking
- **Request/Response Models**: Validated API request and response schemas
- **Enum Definitions**: Status enums for collections and versions
- **Analytics Models**: Statistics and reporting data structures

### Technologies and Frameworks
```
Core Framework:
- FastAPI 0.116+ for high-performance async API
- Uvicorn for ASGI server with production optimizations
- Pydantic 2.11+ for data validation and serialization
- Python 3.11+ with asyncio for concurrent processing

Database Layer:
- MongoDB 7.0+ for flexible document storage and querying
- Motor 3.7+ for async MongoDB operations
- Redis 7.0+ for high-performance caching
- Advanced indexing for optimal query performance

Monitoring & Observability:
- Prometheus FastAPI Instrumentator for metrics
- OpenTelemetry for distributed tracing
- Structured logging with correlation IDs
- Health checks and performance monitoring
```

### Service Communication
- **Input**: RESTful API endpoints for collection management
- **Database**: MongoDB for persistent metadata storage
- **Cache**: Redis for high-performance collection resolution
- **Monitoring**: Prometheus metrics and health monitoring
- **Integration**: Service discovery for other microservices

## Sequence Flow

### Collection Creation and Management Flow

![Collection Creation and Management Flow](diagrams/collection_creation_and_management_flow.svg)

### Collection Resolution Flow

![Collection Resolution Flow](diagrams/collection_resolution_flow.svg)

### Version Management Flow

![Version Management Flow](diagrams/version_management_flow.svg)

## Flowcharts and Diagrams

### Complete Service Architecture

![Complete Service Architecture](diagrams/complete_service_architecture.svg)

### Collection Lifecycle Management

![Collection Lifecycle Management](diagrams/collection_lifecycle_management.svg)

### Multi-Tenant Collection Resolution

![Multi-Tenant Collection Resolution](diagrams/multi_tenant_collection_resolution.svg)

## Setup and Running Instructions

### Prerequisites
```bash
# System Requirements
- Python 3.11+
- Docker and Docker Compose
- MongoDB database instance
- Redis server
- 2GB+ RAM for optimal performance

# External Dependencies
- MongoDB 7.0+ (document database)
- Redis 7.0+ (caching layer)
```

### Environment Configuration

Create `.env` file:
```env
# Service Configuration
SERVICE_NAME=collection-registry
SERVICE_VERSION=1.0.0
ENVIRONMENT=production
LOG_LEVEL=INFO

# MongoDB Configuration
MONGO_URI=mongodb://mongodb:27017/novus
MONGO_DATABASE=novus
MONGO_COLLECTIONS_COLLECTION=collections
MONGO_VERSIONS_COLLECTION=versions
MONGO_MAX_CONNECTIONS=100
MONGO_TIMEOUT=30

# Redis Configuration
REDIS_URL=redis://redis:6379/0
REDIS_MAX_CONNECTIONS=20
REDIS_TIMEOUT=5
REDIS_CACHE_TTL=3600

# Collection Management
MAX_VERSIONS_PER_COLLECTION=10
DEFAULT_RETENTION_DAYS=30
ENABLE_AUTOMATIC_CLEANUP=true
CLEANUP_INTERVAL_HOURS=24

# Physical Collection Naming
PHYSICAL_COLLECTION_PREFIX=novus_
USE_UUID_IN_PHYSICAL_NAMES=true

# Weaviate Integration
WEAVIATE_URL=http://weaviate:8080
DEFAULT_WEAVIATE_CLASS=DocChunk
ENABLE_DYNAMIC_CLASSES=false

# Monitoring
ENABLE_METRICS=true
METRICS_PORT=8003
```

### Local Development Setup

```bash
# 1. Clone and setup
git clone <repository>
cd services/collection-registry

# 2. Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\\Scripts\\activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Install shared dependencies
pip install -e ../shared

# 5. Setup environment
cp .env.example .env
# Edit .env with your configuration

# 6. Start dependencies
docker-compose up -d mongodb redis

# 7. Initialize database
python scripts/init_database.py

# 8. Run the service
python -m app.main
```

### Docker Deployment

```bash
# Build the service
docker build -t collection-registry .

# Run with docker-compose
docker-compose up -d collection-registry

# View logs
docker-compose logs -f collection-registry

# Scale the service
docker-compose up -d --scale collection-registry=2
```

### API Testing and Validation

```bash
# Health check
curl http://localhost:8003/health

# Create a collection
curl -X POST http://localhost:8003/collections \\
  -H "Content-Type: application/json" \\
  -d '{
    "logical_name": "bgp_docs",
    "tenant_id": "novus",
    "metadata": {
      "topic": "networking",
      "device": "8000",
      "version": "v1.0",
      "description": "BGP routing documentation"
    }
  }'

# List collections
curl http://localhost:8003/collections

# Get specific collection
curl http://localhost:8003/collections/bgp_docs

# Resolve collection for routing
curl http://localhost:8003/collections/bgp_docs/resolve

# Create a version
curl -X POST http://localhost:8003/collections/bgp_docs/versions \\
  -H "Content-Type: application/json" \\
  -d '{
    "version": "v1.1",
    "metadata": {
      "build_type": "incremental",
      "source": "updated_docs"
    }
  }'

# Activate a version
curl -X PUT http://localhost:8003/versions/{build_id}/activate

# Get registry statistics
curl http://localhost:8003/stats

# Metrics endpoint
curl http://localhost:8003/metrics
```

### Database Setup and Validation

```bash
# Connect to MongoDB and verify setup
docker exec -it mongodb mongosh novus

# Check collections
db.collections.find().pretty()

# Check versions
db.versions.find().pretty()

# Verify indexes
db.collections.getIndexes()
db.versions.getIndexes()

# Check Redis cache
docker exec -it redis redis-cli
KEYS collection:*
GET collection:bgp_docs
```

## Additional Details

### Error Handling Approach

#### Comprehensive Error Management
- **Validation Errors**: Pydantic validation with detailed error messages
- **Database Errors**: MongoDB connection and operation error handling
- **Cache Errors**: Redis operation failures with fallback to database
- **Concurrency Errors**: Optimistic locking for concurrent updates

#### Error Classification and Recovery
```python
# Client Errors (4xx)
- Invalid Collection Name: Return 400 with validation details
- Collection Not Found: Return 404 with suggestions
- Unauthorized Access: Return 403 with tenant validation
- Conflict Errors: Return 409 for duplicate collections

# Server Errors (5xx)
- Database Unavailable: Return 503 with retry information
- Cache Failures: Fallback to database, return 200
- Internal Errors: Return 500 with correlation ID
- Timeout Errors: Return 504 with partial results
```

### Security Considerations

#### Data Security
- **Multi-Tenant Isolation**: Strict tenant data separation
- **Input Validation**: Comprehensive input sanitization
- **Access Control**: Role-based access control for collections
- **Audit Logging**: Comprehensive operation logging

#### API Security
- **Request Validation**: Pydantic schema validation
- **Rate Limiting**: API rate limiting and throttling
- **Authentication**: Integration with authentication services
- **HTTPS Only**: TLS encryption for all communications

### Performance Considerations

#### Optimization Strategies
- **Intelligent Caching**: Multi-level caching with TTL management
- **Database Indexing**: Optimized indexes for frequent queries
- **Connection Pooling**: Efficient database connection management
- **Async Operations**: Non-blocking I/O for all operations

#### Scalability Features
- **Horizontal Scaling**: Stateless design for multiple instances
- **Load Balancing**: Request distribution across instances
- **Database Sharding**: Support for MongoDB sharding
- **Cache Clustering**: Redis clustering for high availability

#### Performance Metrics
- **API Latency**: P50/P95/P99 response times for all endpoints
- **Cache Performance**: Hit rates and cache effectiveness
- **Database Performance**: Query execution times and optimization
- **Throughput**: Requests processed per second
- **Resource Utilization**: CPU, memory, and storage usage

### Advanced Features

#### Dynamic Collection Management
- **Auto-Discovery**: Automatic collection discovery and registration
- **Smart Naming**: Intelligent physical collection naming strategies
- **Metadata Enrichment**: Automatic metadata extraction and enhancement
- **Collection Templates**: Predefined collection templates for common use cases

#### Version Control System
- **Git-Like Versioning**: Branch-like version management
- **Build Tracking**: Comprehensive build lifecycle tracking
- **Rollback Capabilities**: Safe rollback to previous versions
- **Version Analytics**: Detailed version usage and performance analytics

#### Multi-Tenant Features
- **Tenant Isolation**: Complete data isolation between tenants
- **Tenant Quotas**: Resource limits and usage tracking per tenant
- **Tenant Analytics**: Per-tenant usage statistics and insights
- **Custom Configurations**: Tenant-specific configuration management

### Limitations and Constraints

#### Technical Limitations
- **Collection Limits**: Practical limit of ~10,000 collections per instance
- **Version Limits**: Maximum 10 versions per collection (configurable)
- **Metadata Size**: Maximum 16MB metadata per collection (MongoDB limit)
- **Cache Size**: Redis memory limits affect cache capacity

#### MongoDB Constraints
- **Document Size**: 16MB maximum document size
- **Index Limits**: Maximum 64 indexes per collection
- **Query Complexity**: Complex queries may impact performance
- **Sharding Considerations**: Sharding key selection affects performance

#### Performance Constraints
- **Cache Dependencies**: Performance degradation when cache is unavailable
- **Database Load**: High query load may impact response times
- **Network Latency**: Performance affected by network latency
- **Concurrent Writes**: Write-heavy workloads may cause contention

### Future Improvements

#### Planned Enhancements
- **GraphQL API**: GraphQL interface for flexible querying
- **Real-time Updates**: WebSocket support for real-time collection updates
- **Advanced Analytics**: Machine learning-powered usage analytics
- **Collection Recommendations**: AI-powered collection optimization recommendations

#### Performance Optimizations
- **Advanced Caching**: Semantic caching with embedding similarity
- **Database Optimization**: Advanced indexing and query optimization
- **Async Processing**: Background processing for heavy operations
- **CDN Integration**: Global content delivery for metadata

#### Integration Improvements
- **Webhook Support**: Event-driven webhooks for collection changes
- **Backup Solutions**: Automated backup and disaster recovery
- **Migration Tools**: Tools for migrating between registry versions
- **Monitoring Enhancements**: Advanced monitoring and alerting

### Monitoring and Observability

#### Key Metrics
- **API Performance**: Request latency, throughput, and error rates
- **Collection Operations**: Creation, resolution, and update performance
- **Version Management**: Version creation, activation, and rollback metrics
- **Cache Performance**: Hit rates, miss rates, and cache efficiency
- **Database Performance**: Query performance and connection health

#### Advanced Monitoring
- **Business Metrics**: Collection usage patterns and tenant analytics
- **Performance Profiling**: Detailed operation profiling and optimization
- **Error Tracking**: Comprehensive error analysis and resolution
- **Capacity Planning**: Resource usage trends and capacity recommendations

#### Alerting and Diagnostics
- **Health Dashboards**: Real-time service health visualization
- **Performance Alerts**: Automated alerting for performance degradation
- **Error Monitoring**: Real-time error tracking and notification
- **Capacity Alerts**: Storage and performance capacity monitoring

This comprehensive documentation provides complete coverage of the Collection Registry Service architecture, functionality, and operational considerations for the Novus RAG platform.
