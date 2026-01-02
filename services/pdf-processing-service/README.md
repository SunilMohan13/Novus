# PDF Processing Service

## Overview

The PDF Processing Service is a critical component in the Novus RAG pipeline that handles intelligent document processing, text extraction, and semantic chunking using advanced PDF parsing technologies including Docling for high-quality document understanding.

### Key Capabilities
- **Streaming PDF Processing**: Memory-efficient processing of large PDF documents (>1GB)
- **Advanced Text Extraction**: Using Docling for superior document structure understanding
- **Semantic Chunking**: Intelligent text segmentation with content-aware boundaries
- **Table & Image Extraction**: Structured data extraction from complex documents
- **OCR Integration**: Text extraction from scanned documents and images
- **Parallel Processing**: Multi-worker processing with intelligent load balancing
- **Event-Driven Architecture**: Kafka-based asynchronous processing
- **Real-Time Monitoring**: Comprehensive metrics and correlation tracking

### Performance Characteristics

| PDF Size | Processing Time | Throughput |
|----------|----------------|------------|
| Small (<20 pages) | 8-30s | 20-35 pages/min |
| Medium (20-100 pages) | 30-120s | 25-45 pages/min |
| Large (100+ pages) | 90-300s | 15-38 pages/min |

## Architecture

### Core Components

```
app/
├── services/
│   ├── pdf_processor.py           # Core PDF processing logic
│   ├── optimized_pdf_processor.py # Enhanced processor with parallel processing
│   └── object_store_client.py     # MinIO/S3 integration
├── worker.py                       # Standard Kafka consumer worker
├── optimized_worker.py             # Enhanced worker with auto-tuning
├── config.py                       # Configuration management
├── optimized_config.py             # Auto-tuning configuration
├── monitoring.py                   # Basic metrics
└── enhanced_monitoring.py          # Detailed metrics (45+ indicators)
```

### Technology Stack
- **Docling**: Advanced PDF processing and document understanding
- **PyMuPDF**: Fallback PDF processing library
- **Kafka**: Event streaming and message processing
- **MinIO**: Object storage for file access
- **Redis**: Status tracking and caching
- **EasyOCR**: Optical Character Recognition
- **Transformers**: NLP processing and tokenization

### Service Integration
- **Consumes**: `upload_events` from upload service
- **Publishes**: `chunk_events` and `status_updates` to downstream services
- **Storage**: Retrieves PDFs from MinIO/S3
- **State**: Tracks processing status in Redis

## Quick Start

### Prerequisites
- Python 3.9 or higher
- Kafka cluster
- MinIO/S3 object storage
- Redis server
- Sufficient memory (4GB+ recommended)

### Local Development

```bash
# Navigate to service directory
cd services/pdf-processing-service

# Create and activate virtual environment
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Configure environment
cp .env.example .env
# Edit .env with your configuration

# Run the service
python -m app.worker
```

### Docker Deployment

```bash
# Build image
docker build -t novus-pdf-processing .

# Run container
docker run -d \
  --name pdf-processing-service \
  --env-file .env \
  novus-pdf-processing

# Or use docker-compose from project root
docker-compose up -d pdf-processing-service
```

## Configuration

### Essential Environment Variables

```bash
# Service Configuration
SERVICE_NAME=pdf-processing-service
ENVIRONMENT=production

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
KAFKA_UPLOAD_TOPIC=upload_events
KAFKA_CHUNK_TOPIC=chunk_events
KAFKA_STATUS_TOPIC=status_updates
KAFKA_CONSUMER_GROUP=pdf-processing-workers

# MinIO Configuration
MINIO_ENDPOINT=minio:9000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin123
MINIO_BUCKET_NAME=documents

# Redis Configuration
REDIS_URL=redis://redis:6379/0
```

### Processing Configuration

```bash
# Chunking Settings
CHUNK_SIZE_TOKENS=1500
CHUNK_OVERLAP_TOKENS=200
MIN_CHUNK_SIZE=800
MAX_CHUNK_SIZE=3000

# Performance Settings
ENABLE_PARALLEL_PROCESSING=true
MAX_WORKERS=4                    # 0 = auto-detect
DOCLING_PROCESS_WORKERS=4        # 0 = auto-detect
PROCESSING_TIMEOUT=3600

# Feature Flags
ENABLE_SEMANTIC_CHUNKING=true
ENABLE_TABLE_EXTRACTION=false
ENABLE_IMAGE_EXTRACTION=false
ENABLE_DEDUPLICATION=true
ENABLE_OCR=false

# Optimization (Optimized Version)
PROCESSING_MODE=adaptive         # adaptive, parallel, sequential
ENABLE_MEMORY_OPTIMIZATION=true
ENABLE_CPU_OPTIMIZATION=true
ENABLE_DETAILED_METRICS=true
```

## Advanced Features

### Intelligent Processing Strategy
The service automatically selects the optimal processing strategy based on:
- Document size and page count
- Complexity score (tables, images, layout)
- Available system resources (CPU, memory)
- Historical performance patterns

### Memory Optimization
- **Streaming Processing**: Process documents without loading entirely into memory
- **Automatic Cleanup**: Proactive cleanup of temporary files and resources
- **Resource Limits**: Per-worker memory limits with automatic scaling
- **Memory Monitoring**: Real-time memory usage tracking

### Parallel Processing
- **Adaptive Threading**: Optimal thread allocation based on system resources
- **Load Balancing**: Even distribution of work across available cores
- **Resource Management**: Automatic worker count adjustment based on load
- **Error Recovery**: Multi-level fallback strategies

### Enhanced Monitoring
The service provides comprehensive observability:
- **Performance Metrics**: Pages/sec, chunks/sec, processing duration
- **Quality Metrics**: Chunk coherence scores, extraction success rates
- **Resource Metrics**: CPU, memory, I/O patterns
- **Correlation Tracking**: End-to-end request tracing with unique IDs

Access metrics at: `http://localhost:8002/metrics` (standard) or `http://localhost:8004/metrics` (enhanced)

## Performance Tuning

### For Speed
```bash
ENABLE_PARALLEL_PROCESSING=true
MAX_WORKERS=8
DOCLING_PROCESS_WORKERS=8
ENABLE_OCR=false
PROCESSING_MODE=parallel
```

### For Quality
```bash
ENABLE_SEMANTIC_CHUNKING=true
ENABLE_TABLE_EXTRACTION=true
MIN_CHUNK_SIZE=800
ENABLE_QUALITY_FILTERING=true
```

### For Memory Efficiency
```bash
MEMORY_LIMIT_MB=2048
DOCLING_PAGES_PER_CHUNK=25
MAX_WORKERS=2
ENABLE_MEMORY_OPTIMIZATION=true
```

## Troubleshooting

### Common Issues

#### Memory Issues
```bash
# Symptoms: OutOfMemoryError, slow processing
# Solutions:
MEMORY_LIMIT_MB=8192
DOCLING_PAGES_PER_CHUNK=25
MAX_WORKERS=2
```

#### Processing Timeouts
```bash
# Symptoms: Consumer rebalancing, incomplete processing
# Solutions:
PROCESSING_TIMEOUT=7200
MAX_POLL_INTERVAL_MS=3600000
SESSION_TIMEOUT_MS=60000
```

#### Quality Issues
```bash
# Symptoms: Poor chunk quality, missing content
# Solutions:
ENABLE_SEMANTIC_CHUNKING=true
MIN_CHUNK_SIZE=800
ENABLE_TABLE_EXTRACTION=true
```

### Debug Commands

```bash
# Check service logs
docker logs pdf-processing-service --tail 100

# Monitor resource usage
docker stats pdf-processing-service

# Check metrics
curl http://localhost:8002/metrics

# Search logs by correlation ID
docker logs pdf-processing-service | grep "correlation-id-here"
```

### Performance Monitoring

Monitor these key indicators:
- **Processing Rate**: Documents per hour
- **Error Rate**: Failed processing percentage
- **Memory Usage**: Peak memory consumption
- **Queue Lag**: Consumer lag in Kafka
- **Worker Utilization**: CPU and worker efficiency

## Optimization Options

The service includes two versions:

### Standard Version (`app.worker`)
- Stable, production-tested implementation
- Basic monitoring with 12 core metrics
- Manual configuration and tuning
- Recommended for stability-critical deployments

### Optimized Version (`app.optimized_worker`)
- Enhanced performance (30-70% improvement for large PDFs)
- Advanced monitoring with 45+ detailed metrics
- Auto-tuning configuration with intelligent defaults
- Correlation ID tracking for end-to-end tracing
- Recommended for performance-critical deployments

Both versions are fully compatible and can be deployed side-by-side for gradual migration.

## Development

### Running Tests
```bash
# Run unit tests
pytest tests/

# Run integration tests
pytest tests/integration/

# Run performance benchmarks
python -m app.benchmarks
```

### Local Development Tips
- Use `LOG_LEVEL=DEBUG` for detailed logging
- Monitor metrics endpoint during development
- Test with various document sizes and types
- Use correlation IDs to trace request flow

## Documentation

- **Configuration**: See `app/config.py` and `app/optimized_config.py`
- **Monitoring**: Metrics available at `/metrics` endpoint
- **Architecture Diagrams**: Available in `diagrams/` directory
- **Environment Variables**: See `.env.example` for complete reference

## Support and Maintenance

### Health Checks
The service automatically reports health status through:
- Kafka consumer heartbeats
- Prometheus metrics endpoint
- Redis status updates

### Scaling Guidelines
- **Horizontal**: Add more worker instances (increase replica count)
- **Vertical**: Increase memory and CPU allocation per instance
- **Auto-scaling**: Monitor queue lag and processing time for scaling triggers

---

**Service Version**: 2.0.0  
**Compatibility**: Fully backward compatible with v1.x  
**Production Ready**: ✅ Yes  
**Monitoring**: Prometheus metrics on port 8002 (standard) or 8004 (enhanced)
