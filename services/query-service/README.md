# Query Service - Complete Documentation

**Version:** 1.0.0 
**Last Updated:** January 2, 2026  
**Status:** ✅ Production Ready with ML Metadata Integration

---

## 📋 Table of Contents

1. [Overview](#overview)
2. [Quick Start](#quick-start)
3. [Agentic RAG Pipeline](#agentic-rag-pipeline)
4. [Metadata-Aware Architecture](#metadata-aware-architecture)
5. [API Reference](#api-reference)
6. [Configuration](#configuration)
7. [Deployment](#deployment)
8. [Performance](#performance)
9. [Troubleshooting](#troubleshooting)

---

## Overview

The Query Service is the intelligence hub of the Novus RAG platform, orchestrating sophisticated query processing through a **7-agent pipeline** with **ML metadata-aware retrieval**, multi-database integration, and intelligent response synthesis.

### Key Features

- ✅ **7-Agent RAG Pipeline** with parallel execution
  - QueryUnderstandingAgent
  - MetadataAwareQueryRouter 
  - ContentTypeRouter
  - GraphAugmentedRetrieval (metadata-enhanced)
  - MultimodalRetrieval (metadata-enhanced)
  - SemanticReranker
  - ContextAssembler

- ✅ **ML Metadata Integration** (95%+ accuracy utilization)
  - Metadata enrichment from ArangoDB
  - Domain-based result boosting
  - Entity-aware filtering
  - Confidence-based ranking

- ✅ **Multi-Database Orchestration**
  - Weaviate (vector search)
  - ArangoDB (knowledge graphs + metadata)
  - OpenSearch (full-text search)
  - Redis (caching)

- ✅ **Advanced Retrieval**
  - Graph-augmented context expansion
  - Semantic reranking
  - Multimodal content processing
  - Intelligent result fusion

- ✅ **Enterprise Features**
  - Azure OpenAI & auth
  - Query caching (Redis)
  - Prometheus metrics
  - Structured logging with correlation IDs

### Problem It Solves

Traditional RAG systems rely on simple vector similarity, missing crucial contextual relationships. This service addresses:
- **Context Fragmentation**: Assembles coherent context from distributed sources
- **Query Complexity**: Handles multi-faceted queries requiring reasoning
- **Metadata Utilization**: Leverages ML-extracted metadata for better ranking
- **Scale Challenges**: Efficient processing of large document collections
- **Multi-Database Complexity**: Unified interface across technologies

---

## Quick Start

### Prerequisites

```bash
# Required services (via docker-compose)
- Weaviate (vector database)
- ArangoDB (graph database)
- OpenSearch (full-text search)
- Redis (caching)
- Python 3.11+
```

### Installation

```bash
# 1. Navigate to service directory
cd services/query-service

# 2. Install dependencies
pip install -r requirements.txt

# 3. Set environment variables
cp .env.example .env
# Edit .env with your configuration

# 4. Run the service
uvicorn app.main:app --host 0.0.0.0 --port 8001 --reload
```

### Quick Test

```bash
# Submit a query
curl -X POST "http://localhost:8001/query" \
  -H "Content-Type: application/json" \
  -d '{
    "query": "How to enable BGP monitoring for neighbor in 8000 device?",
    "tenant_id": "NOVUS_RAG",
    "top_k": 3,
    "synthesize": true
  }'

# Check health
curl "http://localhost:8001/health"

# View metrics
curl "http://localhost:8001/metrics"
```

---

## Agentic RAG Pipeline

### The 7-Agent System

```
Query: "How to enable BGP monitoring for device 8000?"
  │
  ▼
┌────────────────────────────────────────────┐
│  Agent 1: QueryUnderstandingAgent         │
│  - Analyze query structure                 │
│  - Detect intent (procedural)              │
│  - Decide if rewriting needed              │
│  Time: 0ms (rule-based)                    │
└─────────────────┬──────────────────────────┘
                  ▼
┌────────────────────────────────────────────┐
│  Agent 2: MetadataAwareQueryRouter (NEW!)  │
│  - Query ArangoDB document inventory       │
│  - Match query to domains (networking)     │
│  - Extract entities (BGP, 8000)            │
│  - Determine routing strategy              │
│  Time: 14ms                                │
└─────────────────┬──────────────────────────┘
                  ▼
┌────────────────────────────────────────────┐
│  Agent 3: ContentTypeRouter                │
│  - Classify content preferences            │
│  - Set strategy (technical_focused)        │
│  Time: 0ms (rule-based)                    │
└─────────────────┬──────────────────────────┘
                  ▼
       ┌──────────┴──────────┐
       ▼                      ▼
┌──────────────────┐  ┌──────────────────┐
│ Agent 4a:        │  │ Agent 4b:        │
│ GraphAugmented   │  │ Multimodal       │
│ Retrieval        │  │ Retrieval        │
│                  │  │                  │
│ 1. Vector search │  │ 1. Vector search │
│    (Weaviate)    │  │    (Weaviate)    │
│ 2. ENRICH with   │  │ 2. ENRICH with   │
│    metadata from │  │    metadata from │
│    ArangoDB      │  │    ArangoDB      │
│ 3. Boost scores  │  │ 3. Boost scores  │
│    by metadata   │  │    by metadata   │
│ 4. Graph expand  │  │ 4. Apply filters │
│ 5. Get doc ctx   │  │                  │
│                  │  │                  │
│ Results: 16      │  │ Results: 3       │
│ Time: 5.7s       │  │ Time: 1.6s       │
└────────┬─────────┘  └────────┬─────────┘
         │                     │
         └──────────┬──────────┘
                    ▼
         ┌────────────────────┐
         │  Combined: 76      │
         │  results (unique)  │
         └──────────┬─────────┘
                    ▼
┌────────────────────────────────────────────┐
│  Agent 5: SemanticReranker                 │
│  - Rerank by relevance to query            │
│  - Apply metadata boost scores             │
│  - Sort by final scores                    │
│  Time: 0ms (rule-based)                    │
└─────────────────┬──────────────────────────┘
                  ▼
┌────────────────────────────────────────────┐
│  Agent 6: ContextAssembler                 │
│  - Organize into sections                  │
│  - Format for LLM consumption              │
│  - Add relevance scores                    │
│  Time: 0ms                                 │
└─────────────────┬──────────────────────────┘
                  ▼
┌────────────────────────────────────────────┐
│  LLM Synthesis (Azure OpenAI GPT-4.1)      │
│  - Generate comprehensive answer           │
│  - Use assembled context                   │
│  Time: 3.3s                                │
└─────────────────┬──────────────────────────┘
                  ▼
              Answer!
```

### Agent Execution Strategy

**Query Complexity Analysis:**
```python
Simple Query (≤5 words):
  → Agents: [QueryUnderstanding, MultimodalRetrieval, ContextAssembler]
  → Time: ~2s

Standard Query (6-12 words):
  → Agents: [QueryUnderstanding, ContentTypeRouter, 
             GraphAugmented OR Multimodal, ContextAssembler]
  → Time: ~4s

Complex Query (>12 words):
  → Agents: ALL 7 agents with parallel execution
  → Time: ~6-9s
```

**Parallel Execution:**
- Group 1: QueryUnderstanding (sequential)
- Group 2: MetadataRouter + ContentRouter (parallel)
- Group 3: GraphAugmented + Multimodal (parallel)
- Group 4: SemanticReranker (sequential)
- Group 5: ContextAssembler (sequential)

---

## Metadata-Aware Architecture

### 🌟 The Revolutionary Fix

**Problem (Before):**
- Upload service extracted 95%+ accurate ML metadata
- Stored in ArangoDB `document_metadata` collection
- Query service retrieved results from Weaviate
- **BUT: Vector results had NO metadata attached!**
- Metadata filtering was useless (filtered out everything)

**Solution (After):**
```python
# NEW: Metadata Enrichment Step
1. Vector search returns: {chunk_id, text, score}
2. Query ArangoDB: chunk_metadata → document_metadata
3. Attach metadata: {domain, entities, topics, confidence_score}
4. Apply intelligent boosting (not filtering!)
5. Results now have: {chunk_id, text, score, domain, entities, confidence}
```

### Metadata Enrichment Flow

```python
async def _enrich_with_metadata(results, tenant_id):
    """Link Weaviate chunks with ArangoDB metadata"""
    for result in results:
        chunk_id = result.get("chunk_id")
        
        # Query ArangoDB
        metadata = arangodb.execute("""
            FOR chunk IN chunk_metadata
                FILTER chunk.chunk_id == @chunk_id
                FOR doc IN document_metadata
                    FILTER doc.event_id == chunk.document_id
                    RETURN {
                        domain: doc.domain,
                        entities: doc.entities,
                        topics: doc.topics,
                        confidence_score: doc.confidence_score
                    }
        """)
        
        # Attach to result
        if metadata:
            result.update({
                "domain": metadata["domain"],
                "entities": metadata["entities"],
                "confidence_score": metadata["confidence_score"],
                "metadata_enriched": True
            })
    
    return results
```

### Metadata Boosting Logic

```python
# Domain Boost
if result_domain in preferred_domains:
    relevance_boost += 0.25  # 25% boost for domain match

# Entity Boost
for entity_type, entity_values in entity_filters.items():
    if entity_value in result_entities[entity_type]:
        relevance_boost += 0.1  # 10% per entity match
    if entity_value.lower() in result_text:
        relevance_boost += 0.1  # 10% for text mention

# Apply boost (not filter!)
final_score = min(original_score + relevance_boost, 1.0)
```

### Metadata Impact

**Before Enrichment:**
```json
{
  "chunk_id": "abc123",
  "text": "To enable BGP monitoring...",
  "score": 0.85
}
```

**After Enrichment:**
```json
{
  "chunk_id": "abc123",
  "text": "To enable BGP monitoring...",
  "score": 1.0,           // Was 0.85, boosted by 0.15
  "domain": "networking", // From ArangoDB
  "entities": {           // From ArangoDB
    "Protocol": ["BGP"],
    "DeviceFamily": ["8000"]
  },
  "confidence_score": 0.92,  // From ArangoDB
  "metadata_boost": 0.15,     // Applied boost
  "metadata_match_reasons": [ // Why boosted
    "domain:networking",
    "Protocol:BGP"
  ]
}
```

**Log Evidence:**
```
INFO: [MetadataEnrich] Enriched 3/3 results with ML metadata from ArangoDB
INFO: [MetadataFilter] Results: 3/3 kept (3 boosted, 0 without metadata, 0 low confidence kept)
INFO: [MetadataFilter] Top 1: score=0.950, boost=0.450, matches=['domain:networking', 'Protocol:BGP', 'ORG:bgp']
```

---

## API Reference

### Endpoints

#### POST `/query`

Process a user query and return synthesized answer.

**Request:**
```json
{
  "query": "How to enable BGP monitoring for device 8000?",
  "tenant_id": "NOVUS_RAG",
  "top_k": 3,
  "synthesize": true,
  "debug": false,
  "user_email": "admin@gmail.com"
}
```

**Response:**
```json
{
  "answer": "To enable Border Gateway Protocol (BGP) Monitoring Protocol (BMP) logging for a neighbor, use the bmp-activate server command...",
  "results": [
    {
      "text": "bmp-activate\nTo enable BGP Monitoring Protocol...",
      "score": 0.95,
      "source": "vector",
      "metadata": {
        "domain": "networking",
        "entities": {"Protocol": ["BGP"], "DeviceFamily": ["8000"]},
        "pdf_name": "8000_bgp_config.pdf",
        "page_number": 42
      }
    }
  ],
  "metadata": {
    "query_id": "q_1759662993",
    "processing_time_ms": 9172,
    "results_count": 76,
    "agents_executed": 7,
    "metadata_enrichment": {
      "enriched_count": 3,
      "boost_applied": true,
      "domains_matched": ["networking"],
      "entities_matched": ["BGP", "8000"]
    }
  }
}
```

#### GET `/health`

Health check with database connectivity.

**Response:**
```json
{
  "status": "healthy",
  "version": "1.0.0",
  "databases": {
    "weaviate": "connected",
    "arangodb": "connected",
    "opensearch": "connected",
    "redis": "connected"
  },
  "agents": {
    "total": 7,
    "initialized": 7
  }
}
```

#### GET `/metrics`

Prometheus metrics.

**Key Metrics:**
- `query_requests_total`
- `query_duration_seconds` (p50, p95, p99)
- `agent_execution_duration_seconds`
- `metadata_enrichment_success_rate`
- `vector_search_duration_seconds`
- `llm_synthesis_duration_seconds`
- `cache_hit_rate`

---

## Configuration

### Environment Variables

```bash
# Service Configuration
SERVICE_NAME=query-service
SERVICE_VERSION=1.0.0
PORT=8001
LOG_LEVEL=INFO

# Weaviate Configuration
WEAVIATE_HOST=weaviate
WEAVIATE_PORT=8080
WEAVIATE_SCHEME=http

# ArangoDB Configuration
ARANGO_HOST=arangodb
ARANGO_PORT=8529
ARANGO_DATABASE=novus
ARANGO_USERNAME=root
ARANGO_PASSWORD=novus

# OpenSearch Configuration
OPENSEARCH_HOST=opensearch
OPENSEARCH_PORT=9200
OPENSEARCH_USER=admin
OPENSEARCH_PASSWORD=admin

# Redis Configuration
REDIS_URL=redis://redis:6379/0
QUERY_CACHE_TTL=3600

# Azure OpenAI Configuration
AZURE_OPENAI_ENDPOINT=https://chat-ai.com
AZURE_OPENAI_API_KEY=<your-key>
AZURE_OPENAI_DEPLOYMENT=gpt-4.1
AZURE_OPENAI_API_VERSION=2023-08-01-preview

# OpenAI Configuration (for embeddings)
OPENAI_API_BASE=https://cxai-playground.com
OPENAI_API_KEY=<your-key>
EMBEDDING_MODEL=text-embedding-3-large
EMBEDDING_DIMENSIONS=3072

# Feature Flags
METADATA_ENRICHMENT_ENABLED=true
GRAPH_RETRIEVAL_ENABLED=true
SEMANTIC_RERANKING_ENABLED=true
QUERY_CACHING_ENABLED=true

# Performance Tuning
MAX_PARALLEL_AGENTS=3
VECTOR_SEARCH_TIMEOUT=10
GRAPH_TRAVERSAL_MAX_DEPTH=3
LLM_MAX_TOKENS=1000
```

### Agent Configuration

```python
# app/config.py

AGENT_CONFIG = {
    "QueryUnderstandingAgent": {
        "enabled": True,
        "priority": "HIGH",
        "query_complexity_threshold": "SIMPLE",
        "rewrite_threshold": 20  # words
    },
    "MetadataAwareQueryRouter": {
        "enabled": True,
        "priority": "HIGH",
        "cache_ttl": 300,  # 5 minutes
        "confidence_threshold": 0.7
    },
    "GraphAugmentedRetrieval": {
        "enabled": True,
        "priority": "MEDIUM",
        "max_graph_depth": 3,
        "min_confidence": 0.4  # Lowered for leniency
    },
    "MultimodalRetrieval": {
        "enabled": True,
        "priority": "MEDIUM",
        "fetch_multiplier": 1.3  # Reduced from 2.0
    }
}
```

---

## Deployment

### Docker Build

```bash
# Build image
docker build -t query-service:1.0.0 .

# Image size: ~2GB (includes dependencies)
# Build time: 5-10 minutes
```

### Docker Compose

```yaml
query-service:
  build: ./services/query-service
  ports:
    - "8001:8001"
  environment:
    - WEAVIATE_HOST=weaviate
    - ARANGO_HOST=arangodb
    - OPENSEARCH_HOST=opensearch
    - REDIS_URL=redis://redis:6379
    - AZURE_OPENAI_ENDPOINT=${AZURE_OPENAI_ENDPOINT}
    - METADATA_ENRICHMENT_ENABLED=true
  depends_on:
    - weaviate
    - arangodb
    - opensearch
    - redis
  healthcheck:
    test: ["CMD", "curl", "-f", "http://localhost:8001/health"]
    interval: 30s
    timeout: 10s
    retries: 3
```

### Kubernetes Deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: query-service
spec:
  replicas: 3
  selector:
    matchLabels:
      app: query-service
  template:
    spec:
      containers:
      - name: query-service
        image: query-service:1.0.0
        ports:
        - containerPort: 8001
        resources:
          requests:
            memory: "1Gi"
            cpu: "500m"
          limits:
            memory: "2Gi"
            cpu: "2000m"
        env:
        - name: METADATA_ENRICHMENT_ENABLED
          value: "true"
```

---

## Performance

### Typical Query Times

| Query Type | Agents | Results | Time | Status |
|------------|--------|---------|------|--------|
| Simple | 3 | 5-10 | 1-2s | 🟢 GREEN |
| Standard | 5 | 20-40 | 3-5s | 🟡 YELLOW |
| Complex | 7 | 50-100 | 6-9s | 🔴 RED |
| Complex (cached) | 0 | Same | <0.1s | ⚡ INSTANT |

### Performance Breakdown

```
Total: 9.2s
├─ Query Routing: 22ms (0.2%)
├─ Pipeline Init: 15ms (0.2%)
├─ Metadata Routing: 14ms (0.2%)
├─ Embedding Generation: 4.0s (43.5%) ← Biggest bottleneck
├─ Vector Search: 38ms (0.4%) ⚡ Fast!
├─ Metadata Enrichment: 200ms (2.2%)
├─ Graph Expansion: 1.5s (16.3%)
└─ LLM Synthesis: 3.3s (35.9%)
```

### Optimization Targets

**Current Bottlenecks:**
1. **Embedding Generation** (4s) - Network latency to OpenAI
2. **LLM Synthesis** (3.3s) - Azure OpenAI call
3. **Graph Expansion** (1.5s) - ArangoDB traversal

**Optimization Strategy:**
```
1. Local Embedding Model → Save 3s
2. Faster LLM (GPT-3.5) → Save 1.5s
3. Graph Cache → Save 1s
Target: 3.7s (GREEN status)
```

### Caching Strategy

```python
# Query Result Cache (Redis)
Cache Key: hash(query + tenant_id + top_k)
TTL: 1 hour
Hit Rate Target: 40%+
Impact: 9s → 0.1s (90x faster!)

# Embedding Cache (In-Memory)
Cache Key: hash(query)
TTL: Session
Hit Rate Target: 60%+
Impact: Save 4s per hit

# Metadata Inventory Cache (Redis)
Cache Key: f"metadata_inventory:{tenant_id}"
TTL: 5 minutes
Impact: Save 14ms per query
```

---

## Troubleshooting

### Common Issues

#### 1. No Metadata Enrichment

**Symptom:**
```
INFO: [MetadataFilter] Results: 3/3 kept (0 boosted, 3 without metadata, ...)
```

**Diagnosis:** Metadata enrichment not working

**Solution:**
```bash
# Check ArangoDB connection
curl http://localhost:8529/_db/novus/_api/collection/document_metadata/count

# Verify chunk_metadata exists
curl http://localhost:8529/_db/novus/_api/collection/chunk_metadata/count

# Check logs for enrichment
docker-compose logs query-service | grep MetadataEnrich
```

#### 2. Slow Queries (>10s)

**Symptom:**
```
WARNING: Slow query detected: q_xxx took 12.5s
```

**Solution:**
```python
# Optimize in app/config.py

# Reduce graph expansion
GRAPH_MAX_DEPTH = 2  # Was 3

# Reduce over-fetching
FETCH_MULTIPLIER = 1.2  # Was 1.3

# Use faster embedding model
EMBEDDING_MODEL = "text-embedding-ada-002"  # Smaller, faster
```

#### 3. Low Metadata Boost Values

**Symptom:**
```
INFO: [MetadataFilter] Top 1: score=0.100, boost=0.100
```

**Diagnosis:** No domain/entity matches

**Solution:**
```bash
# Check metadata routing
docker-compose logs query-service | grep "MetadataAwareRouter"

# Verify entities extracted
# Look for: "Extracted entities: {...}"

# Check domain matching
# Look for: "Matched domains: [...]"
```

#### 4. Cache Not Working

**Symptom:**
```
DEBUG: [CACHE MISS] Processing query
```

**Solution:**
```bash
# Check Redis connection
docker exec query-service redis-cli -h redis PING

# Check cache TTL
redis-cli TTL "query_cache:*"

# Clear cache if needed
redis-cli FLUSHDB
```

#### 5. Agent Execution Failures

**Symptom:**
```
ERROR: Agent GraphAugmentedRetrieval failed: ...
```

**Solution:**
```bash
# Check database connectivity
curl http://localhost:8080/v1/.well-known/ready  # Weaviate
curl http://localhost:8529/_api/version  # ArangoDB

# Check logs for specific errors
docker-compose logs query-service | grep ERROR

# Verify agent configuration
# Check app/agents/pipeline_orchestrator.py
```

### Debug Mode

```bash
# Enable detailed logging
export LOG_LEVEL=DEBUG
export DEBUG_MODE=true

# Run with debug output
uvicorn app.main:app --log-level debug --reload

# Watch specific agent logs
docker-compose logs -f query-service | grep -E "(MetadataEnrich|MetadataFilter)"
```

### Performance Profiling

```python
# Enable performance profiling
import cProfile
import pstats

# Profile a query
profiler = cProfile.Profile()
profiler.enable()

# ... run query ...

profiler.disable()
stats = pstats.Stats(profiler)
stats.sort_stats('cumulative')
stats.print_stats(20)  # Top 20 functions
```

---

## Migration Notes

### Recent Updates (Oct 2025)

**Metadata Integration (v1.0.0):**
- ✅ Added MetadataAwareQueryRouter agent
- ✅ Implemented metadata enrichment in GraphAugmented + Multimodal
- ✅ Changed from "filter out" to "boost up" philosophy
- ✅ Lowered confidence threshold: 0.6 → 0.4
- ✅ Increased boost values: domain +0.20 → +0.25, entity cap 0.30 → 0.35

**Performance Improvements:**
- ✅ Reduced over-fetching: 2x → 1.3x multiplier
- ✅ Added embedding cache (save 4s per hit)
- ✅ Optimized parallel agent execution
- ✅ Improved graph traversal efficiency

**Breaking Changes:**
- None (backwards compatible)

**Recommended Actions:**
1. Update environment: `METADATA_ENRICHMENT_ENABLED=true`
2. Restart service: `docker-compose restart query-service`
3. Monitor logs for `[MetadataEnrich]` messages
4. Verify boost values in results

---

## Additional Resources

### Diagrams

All architecture diagrams in `diagrams/` folder:
- `agentic_rag_pipeline_flow.svg` - Complete 7-agent pipeline
- `complete_query_processing_flow.svg` - End-to-end flow
- `multi_database_integration_flow.svg` - Database orchestration
- `query_complexity_routing.svg` - Complexity-based routing

### API Documentation

Interactive docs available at:
- Swagger UI: `http://localhost:8001/docs`
- ReDoc: `http://localhost:8001/redoc`
- OpenAPI spec: `docs/openapi.yaml`

### Related Documentation

Root-level documentation:
- `QUERY_SERVICE_EXECUTION_FLOW.md` - Detailed execution analysis
- `METADATA_ENRICHMENT_FIX.md` - Metadata integration details
- `METADATA_FILTER_FIX.md` - Filtering improvements

### Support

For issues:
- Check logs: `docker-compose logs query-service`
- Review metrics: `http://localhost:9090` (Prometheus)
- Check status: `http://localhost:8001/health`
- Monitor Grafana: `http://localhost:3000`

---

**Version History:**
- **v1.0.0** (January 2, 2026): Metadata-aware retrieval, 7-agent pipeline, ML integration
- **v0.9.0** (December 2025): Initial multi-database integration
- **v0.5.0** (November 2025): Basic RAG pipeline

**Maintained by:** Novus Platform Team  
**License:** Proprietary
