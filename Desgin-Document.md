# Novus Enterprise RAG System - Software Design Document

**Document Version:** 1.0  
**Last Updated:** January 2, 2026
**Status:** Implementation Complete  
**Architecture:** Event-Driven Microservices with Agentic RAG Pipeline

---

## Document Purpose

This Software Design Document (SDD) describes the implemented architecture, design decisions, and technical specifications of the Novus Enterprise RAG System. It serves as the authoritative reference for understanding the system's design, components, and operational characteristics.

---

## Table of Contents

1. [System Overview](#1-system-overview)
2. [Architecture Principles & Design Decisions](#2-architecture-principles--design-decisions)
3. [Microservices Architecture](#3-microservices-architecture)
4. [Data Models & Schemas](#4-data-models--schemas)
5. [Processing Pipelines](#5-processing-pipelines)
6. [Query Processing Architecture](#6-query-processing-architecture)
7. [Storage Layer Design](#7-storage-layer-design)
8. [Security & Multi-Tenancy](#8-security--multi-tenancy)
9. [Observability & Monitoring](#9-observability--monitoring)
10. [Performance & Scalability](#10-performance--scalability)
11. [Implementation Details](#11-implementation-details)
12. [Deployment Architecture](#12-deployment-architecture)

---

# 1. System Overview

## 1.1 Purpose and Goals

Novus is a **production-grade, multi-tenant Retrieval-Augmented Generation (RAG) platform** designed for enterprise document intelligence. The system transforms PDF documents into queryable knowledge through intelligent processing, semantic understanding, and knowledge graph construction.

### Primary Goals
- **Enterprise-Scale Document Processing**: Handle documents from 1MB to 1GB+ with streaming architecture
- **High-Quality Retrieval**: Combine vector similarity, full-text search, and knowledge graphs for optimal results
- **Multi-Tenant Isolation**: Complete data isolation with tenant-aware routing and security
- **Production Reliability**: Built-in monitoring, fault tolerance, and graceful degradation
- **ML-Powered Intelligence**: 95%+ accuracy metadata extraction and agentic query processing

## 1.2 System Architecture Overview

```
Client Layer
    ↓
API Gateway (Authentication, Rate Limiting, Routing)
    ↓
┌─────────────────────────┬───────────────────────────┐
│ Ingestion Pipeline      │    Query Pipeline         │
│                         │                           │
│ Upload Service          │  Query Service            │
│       ↓                 │       ↓                   │
│ PDF Processing          │  LangGraph Pipeline       │
│       ↓                 │       ↓                   │
│ Embedding Service       │  Hybrid Retrieval         │
│       ↓                 │       ↓                   │
│ Weaviate Manager        │  Synthesis → Verify →     │
│       ↓                 │  Critic (bounded loop)    │
│ ArangoDB Updater        │                           │
│       ↓                 │                           │
│ Knowledge Compiler      │                           │
│       ↓                 │                           │
│ Knowledge Validator     │                           │
│       ↓                 │                           │
│ Knowledge Freshness     │                           │
└─────────────────────────┴───────────────────────────┘
              ↓                        ↓
      AI Platform (LiteLLM gateway, Langfuse observability + prompt registry)
              ↓
      Storage Layer (Weaviate, ArangoDB, MongoDB, Redis, MinIO)
              ↓
      Monitoring Layer (Prometheus, Grafana, Loki, Jaeger)
```

### Key Components
1. **API Gateway**: Single entry point with JWT authentication
2. **Upload Service**: ML-powered metadata extraction and file management
3. **PDF Processing Service**: Streaming text extraction with DocLing
4. **Embedding Service**: Multi-model vector generation with caching
5. **Weaviate Manager**: Vector database operations and indexing
6. **ArangoDB Updater**: Knowledge graph construction
7. **Knowledge Compiler**: Compiles extracted facts into the unified graph schema
8. **Knowledge Validator**: Validates compiled knowledge before it becomes queryable
9. **Community Detector**: Periodic graph community detection and community summaries
10. **Knowledge Freshness**: Decays knowledge confidence over time and emits staleness events
11. **Query Service**: LangGraph orchestration (plan → retrieve → synthesize → verify → critique)
12. **Collection Registry**: Dynamic collection and version management
13. **Memory Service**: User interaction tracking and analytics

### Data Flow
- **Ingestion**: Client → API Gateway → Upload → Kafka → PDF Processing → Kafka → Embedding → Kafka → (Weaviate Manager + ArangoDB Updater) → Knowledge Compiler → Knowledge Validator → Knowledge Freshness
- **Query**: Client → API Gateway → Query Service → (Weaviate dense + Weaviate BM25 + ArangoDB) → LiteLLM synthesis → verification/critic loop → Response

## 1.3 Technology Stack

### Core Technologies
- **Microservices Framework**: FastAPI (Python 3.9+)
- **Message Queue**: Apache Kafka 3.5+ with ZooKeeper
- **Container Orchestration**: Docker Compose (development), Kubernetes-ready
- **API Gateway**: Custom FastAPI with JWT middleware

### Storage Systems
- **Vector Database**: Weaviate 1.21+ (HNSW indexing, multi-tenancy enabled)
- **Knowledge Graph**: ArangoDB 3.11+ (multi-model graph database)
- **Full-Text Search**: Weaviate native BM25 — see
  [ADR-004](docs/adr/ADR-004-sparse-retriever-abstraction.md)
- **Metadata Store**: MongoDB 6.0+ (user data, collections, conversations)
- **Caching Layer**: Redis 7.0+ (query cache, semantic cache, session management)
- **Object Storage**: MinIO (S3-compatible, PDF storage)

### AI/ML Stack
- **Orchestration**: LangGraph (stateful query graph) — see [ADR-002](docs/adr/ADR-002-langgraph-orchestration.md)
- **LLM Gateway**: LiteLLM proxy (model routing, fallbacks, spend tracking)
- **Prompt Management**: Langfuse prompt registry with bundled local defaults (`services/shared/prompt_registry.py`)
- **Embeddings**: OpenAI text-embedding-3-large, sentence-transformers (fallback). Dimension is
  resolved from one source of truth in `services/shared/embedding_config.py` — see
  [ADR-005](docs/adr/ADR-005-embedding-dimension-single-source.md)
- **LLM**: OpenAI GPT-4o-mini (synthesis), configurable fallbacks via LiteLLM
- **NER**: spaCy en_core_web_lg (entity extraction)
- **Classification**: BART zero-shot (topic classification)
- **Reranking**: cross-encoder/ms-marco-MiniLM-L-6-v2
- **PDF Processing**: DocLing, PyMuPDF
- **Evaluation**: Ragas against `evals/golden_dataset.json`

### Monitoring & Observability
- **Metrics**: Prometheus (15s scrape interval)
- **Visualization**: Grafana with custom dashboards, including LLM cost & usage
- **Logging**: Loki with structured JSON logs
- **Tracing**: OpenTelemetry → Jaeger (correlation IDs)
- **LLM Observability**: Langfuse (traces, prompt versions, evaluations)

---

# 2. Architecture Principles & Design Decisions

## 2.1 Foundational Principles

### Event-Driven Microservices
**Principle**: Services communicate asynchronously via Kafka message queues, not direct API calls.

**Rationale**:
- **Loose Coupling**: Services can be developed, deployed, and scaled independently
- **Fault Isolation**: Individual service failures don't cascade through the system
- **Scalability**: Message queues buffer load spikes and enable independent scaling
- **Async Processing**: Long-running operations don't block user requests

**Implementation**: 
- All processing pipelines use Kafka topics (upload_events, chunk_events, embedding_events)
- Services consume and produce events asynchronously
- Status tracking via Redis for client polling

### Multi-Database Strategy (Polyglot Persistence)
**Principle**: Use the right database for each specific data model and access pattern.

**Databases and Use Cases**:
1. **Weaviate**: Vector similarity search (semantic retrieval) and native BM25 (exact term matching)
2. **ArangoDB**: Graph relationships (knowledge graph traversal)
3. **MongoDB**: Document metadata (user data, collections)
4. **Redis**: Caching and sessions (performance optimization)
5. **MinIO**: Object storage (PDF file storage)

**Rationale**: No single database excels at all use cases. Combining specialized databases provides optimal performance for each access pattern.

### ML-First Design
**Principle**: Leverage machine learning throughout the pipeline, not just at query time.

**ML Integration Points**:
1. **Metadata Extraction**: spaCy NER + BART classification (95%+ accuracy)
2. **Semantic Embeddings**: OpenAI text-embedding-3-large (3072 dimensions)
3. **Query Understanding**: LLM-powered intent classification and entity extraction
4. **Reranking**: Cross-encoder models for precision ranking
5. **Synthesis**: GPT-4o-mini for natural language response generation

**Rationale**: ML at every stage improves quality and enables intelligent automation.

## 2.2 Key Design Decisions

### Decision 1: Weaviate Collection Strategy
**Chosen Approach**: Single stable `DocChunk` class with rich metadata filtering

**Alternatives Considered**:
- **Dynamic Classes**: One class per `{topic}_{device}_{version}` 
  - Pros: Complete isolation, smaller indexes
  - Cons: Management overhead, schema explosion at scale
  
- **Hybrid Approach** (Chosen):
  - Single `DocChunk` class with metadata fields (topic, device, version, tenant_id)
  - Metadata filtering for tenant isolation
  - Collection Registry for logical-to-physical mapping
  - Dynamic class creation only for major partitions (if needed)

**Rationale**: Avoids Weaviate schema explosion while maintaining retrieval speed through metadata filtering. Achieves tenant isolation without operational complexity.

### Decision 2: Streaming PDF Processing
**Chosen Approach**: Page-by-page streaming with parallel worker processing

**Implementation**:
- Stream PDFs page-by-page (avoid loading full file in memory)
- Intelligent worker allocation based on file size
- Parallel DocLing processing (2-16 workers)
- Batch processing for chunks (50-200 chunks per batch)

**Rationale**: 
- Handles files >1GB without memory constraints
- Parallel processing improves throughput (15-45 pages/min)
- Maintains consistent chunk boundaries for deterministic results

### Decision 3: Metadata-Aware Routing
**Chosen Approach**: ML-extracted metadata used for query routing and result boosting

**Implementation**:
- Extract metadata during upload (entities, domains, topics)
- Store in ArangoDB document nodes
- Query service matches query entities to document metadata
- Boost scores for metadata matches (1.5x for entity match)

**Rationale**: Improves retrieval precision by 15-25% through domain-specific routing.

### Decision 4: Version Management Strategy
**Chosen Approach**: Blue-green deployment with atomic switching

**Implementation**:
- New version writes to `version=v2` with `status=building`
- After indexing complete, Collection Registry atomically switches `active` pointer
- Old version marked `deprecated`, retained for rollback
- Automated cleanup after retention period (30 days default)

**Rationale**: Zero-downtime updates with instant rollback capability.

### Decision 5: Embedding Generation Strategy
**Chosen Approach**: Multi-model architecture with intelligent caching

**Models**:
- **Primary**: OpenAI text-embedding-3-large (3072d, high quality)
- **Fallback**: sentence-transformers/all-mpnet-base-v2 (768d, local)
- **Cache**: Redis with 7-day TTL (15-25% hit rate)

**Rationale**: 
- High-quality embeddings for production
- Cost optimization through caching (saves $50-200/month)
- Fallback ensures reliability if API unavailable

### Decision 6: Query Caching Strategy
**Chosen Approach**: Redis-based query result caching with tenant isolation

**Implementation**:
- Cache key: `query:{tenant_id}:{query_hash}`
- TTL: 1 hour (configurable)
- Invalidation: On new document uploads for tenant
- Cache hit rate: 15-25%

**Rationale**: 
- Reduces query latency from 6s to 50ms for cached queries
- Lowers LLM API costs
- Improves user experience for common queries

### Decision 7: 7-Agent RAG Pipeline
**Chosen Approach**: Multi-agent orchestration with specialized agents

**Agents**:
1. Query Understanding Agent
2. Metadata-Aware Router Agent
3. Content Type Router Agent
4. Graph-Augmented Retrieval Agent
5. Multimodal Retrieval Agent
6. Semantic Reranker Agent
7. Context Assembler Agent

**Rationale**: 
- Modular design allows independent optimization
- Each agent focuses on specific responsibility
- Parallel execution where possible (Agents 4-5)
- Clear separation of concerns

## 2.3 Trade-offs and Constraints

### Trade-off 1: Cost vs Quality
**Decision**: Use premium OpenAI models with intelligent caching

**Cost Implications**:
- Embedding: ~$0.13 per 1M tokens
- LLM Synthesis: ~$0.15 per 1M input tokens
- Mitigation: Redis caching, batch processing, optional local models

**Quality Impact**: 95%+ metadata accuracy, superior retrieval precision

### Trade-off 2: Latency vs Accuracy
**Decision**: Optimize for accuracy with acceptable latency (6-8s full pipeline)

**Latency Breakdown**:
- Retrieval: 1.5-2.5s
- Reranking: 0.2-0.5s
- Synthesis: 3-5s
- Cache hit: 50ms

**Mitigation**: Query caching for common queries, optional synthesis disable

### Trade-off 3: Storage vs Performance
**Decision**: Store embeddings redundantly (Weaviate + cache) for performance

**Storage Cost**: ~3KB per chunk (vector + metadata)
**Performance Benefit**: Sub-second vector retrieval vs. on-demand generation (seconds)

### Trade-off 4: Complexity vs Flexibility
**Decision**: Multi-database architecture with orchestration complexity

**Complexity**: Manage 6 databases + Kafka + monitoring
**Flexibility**: Optimize each data model for its access pattern
**Mitigation**: Docker Compose for easy local development, comprehensive monitoring

---

# 3. Microservices Architecture

## 3.1 Service Catalog

### 1. API Gateway Service
**Port**: 8000  
**Technology**: FastAPI, JWT, MongoDB  
**Repository**: `services/api-gateway/`

**Responsibilities**:
- JWT-based authentication and token validation
- User registration and login management
- Request routing to backend services
- Query history tracking
- CORS handling and rate limiting

**Key Components**:
- **Authentication Module**: JWT token creation/validation, password hashing (bcrypt)
- **Route Handlers**: Proxying to Upload (8001), Query (8002), Collection Registry (8003)
- **User Management**: MongoDB-based user storage
- **Query History**: Track all queries with metadata

**Dependencies**:
- MongoDB: User data, query history
- Downstream services: Upload, Query, Collection Registry

**Performance**:
- Token validation: 5-10ms
- User registration: 200-250ms (bcrypt hashing)
- User login: 145ms

---

### 2. Upload Service
**Port**: 8001  
**Technology**: FastAPI, MinIO, Kafka, Redis, spaCy, Transformers  
**Repository**: `services/upload-service/`

**Responsibilities**:
- PDF file validation and storage
- ML-powered metadata extraction (9-step pipeline)
- Idempotency checking
- Event publishing to Kafka
- Processing status tracking

**Key Components**:
- **File Validator**: PDF format, size limits, content hash (SHA-256)
- **Metadata Extractor (V3)**: 
  - Step 1: Filename pattern analysis (regex)
  - Step 2: PDF content parsing (PyMuPDF)
  - Step 3: Named Entity Recognition (spaCy en_core_web_lg)
  - Step 4: Topic classification (BART zero-shot)
  - Step 5: Domain detection (schema-driven)
  - Steps 6-9: Entity consolidation, confidence scoring, validation, assembly
- **Object Store Client**: MinIO integration for PDF storage
- **Idempotency Service**: Redis-based duplicate detection
- **Status Tracker**: Redis-based processing stage tracking

**Dependencies**:
- MinIO: PDF file storage (bucket: `novus-documents`)
- Kafka: Publish `upload_events`
- Redis: Idempotency keys, status tracking
- ML Models: spaCy (384d), BART (zero-shot)

**Performance**:
- File validation: 50-200ms
- Metadata extraction: 3-6s
- MinIO upload: 100ms-2s
- Total: 8-10s (synchronous response)

---

### 3. PDF Processing Service
**Technology**: Python, DocLing, PyMuPDF, Kafka  
**Repository**: `services/pdf-processing-service/`

**Responsibilities**:
- Streaming PDF text extraction
- Intelligent document chunking
- Parallel worker processing
- Table and structure extraction
- Chunk metadata enrichment

**Key Components**:
- **PDF Processor**: 4-stage processing pipeline
  - Stage 1: PDF analysis and strategy determination
  - Stage 2: PDF preparation and worker allocation
  - Stage 3: DocLing parallel processing
  - Stage 4: Post-processing and chunk optimization
- **Intelligent Chunker**: 
  - Hierarchy-aware splitting (sections, paragraphs)
  - Token-based chunking (1500 tokens max, 150 overlap)
  - Sentence boundary preservation
- **Parallel Workers**: 2-16 workers based on file size

**Dependencies**:
- Kafka: Consume `upload_events`, publish `chunk_events`
- MinIO: Download PDF files
- Redis: Status tracking

**Performance**:
- Small PDFs (<20 pages): 8-30s, 20-35 pages/min
- Medium PDFs (20-100 pages): 30-120s, 25-45 pages/min
- Large PDFs (100+ pages): 90-300s, 15-38 pages/min

---

### 4. Embedding Service
**Technology**: Python, OpenAI API, Transformers, Redis, Kafka  
**Repository**: `services/embedding-service/`

**Responsibilities**:
- Vector embedding generation
- Multi-model support and fallback
- Redis-based embedding caching
- Batch processing optimization
- Quality validation

**Key Components**:
- **Embedding Generator**:
  - Primary: OpenAI text-embedding-3-large (3072d)
  - Fallback: sentence-transformers/all-mpnet-base-v2 (768d)
- **Content-Type Aware Processing**: Different models for code, text, technical content
- **Batch Processor**: Deduplication, batch optimization (100-200 chunks/batch)
- **Embedding Cache**: Redis with 7-day TTL, 15-25% hit rate
- **Quality Validator**: Dimension, magnitude, finite value checks

**Dependencies**:
- Kafka: Consume `chunk_events`, publish `embedding_events`
- OpenAI API: Embedding generation
- Redis: Embedding cache
- Local Models: Fallback embedding generation

**Performance**:
- OpenAI throughput: 500-1000 chunks/min
- Cache hit: 10-20ms
- Cache miss: 100-500ms (API call)
- Batch processing: 15-60s for 150 chunks

---

### 5. Weaviate Manager Service
**Technology**: Python, Weaviate Client, Kafka, Redis  
**Repository**: `services/weaviate-manager/`

**Responsibilities**:
- Vector database operations
- Collection resolution and routing
- Batch vector indexing
- Schema management
- Collection metadata tracking

**Key Components**:
- **Weaviate Manager**: Connection pooling, schema operations, health checks
- **Collection Resolver**: 
  - Redis-cached collection mappings
  - Query Collection Registry for resolution
  - 80-90% cache hit rate
- **Vector Indexer**:
  - Batch insertion (100 objects optimal)
  - Parallel batch execution (3-5 concurrent)
  - HNSW index configuration
- **Dynamic Schema Creator**: On-demand schema evolution

**Dependencies**:
- Kafka: Consume `embedding_events`
- Weaviate: Vector storage and retrieval
- Redis: Collection mapping cache
- Collection Registry: Logical-to-physical mappings

**Performance**:
- Batch size: 100 objects (optimal)
- Throughput: 100-200 objects/second
- Indexing time: 3-15s per batch

---

### 6. ArangoDB Updater Service
**Technology**: Python, ArangoDB Driver, Kafka  
**Repository**: `services/arangodb-updater/`

**Responsibilities**:
- Knowledge graph construction
- Entity extraction and canonicalization
- Relationship mapping
- Semantic similarity linking
- Document and chunk node creation

**Key Components**:
- **KG Updater**: 5-phase graph construction
  - Phase 1: Document node creation
  - Phase 2: Chunk relationship mapping
  - Phase 3: Semantic similarity linking
  - Phase 4: Entity extraction and linking
  - Phase 5: Legacy triple generation
- **Entity Extractor**: Domain-specific patterns (TechCorp, networking, protocols)
- **ArangoDB Service**: Graph operations, upsert logic, dynamic collection creation

**Dependencies**:
- Kafka: Consume `embedding_events`
- ArangoDB: Graph storage
- ML Metadata: From upload service

**Performance**:
- Entity extraction: 50-200ms per chunk
- Graph construction: 12-20s for 150 chunks
- Entities per chunk: 5-20 average

---

### 7. Query Service
**Port**: 8002  
**Technology**: FastAPI, LangChain, OpenAI, Redis  
**Repository**: `services/query-service/`

**Responsibilities**:
- 7-agent RAG pipeline orchestration
- Multi-database retrieval coordination
- Metadata-aware query routing
- LLM synthesis
- Query result caching

**Key Components**:
> The LangGraph execution engine in `services/query-service/app/graph/` is now the default path
> (`ENABLE_LANGGRAPH=true`). The 7-agent pipeline below remains as the fallback when
> `ENABLE_LANGGRAPH=false`. See [ADR-002](docs/adr/ADR-002-langgraph-orchestration.md).

- **Query Router**: Intent classification, entity extraction, plan generation
- **7-Agent Pipeline**:
  1. Query Understanding Agent (0.1-0.3s)
  2. Metadata-Aware Router Agent (0.05-0.15s)
  3. Content Type Router Agent (0.02s)
  4. Graph-Augmented Retrieval Agent (0.5-2s)
  5. Multimodal Retrieval Agent (0.3-1s)
  6. Semantic Reranker Agent (0.2-0.5s)
  7. Context Assembler Agent (0.1-0.2s)
- **LLM Provider**: GPT-4o-mini synthesis, GPT-3.5-turbo fallback
- **Query Cache**: Redis with 1-hour TTL

**Dependencies**:
- Weaviate: Vector search and BM25 sparse retrieval
- ArangoDB: Graph traversal, metadata enrichment
- Redis: Query caching and semantic cache
- LiteLLM: LLM synthesis (routing, fallbacks, spend tracking)
- Langfuse *(optional)*: Prompt registry and LLM traces

**Performance**:
- Cache hit: 50ms
- Retrieval only: 2.8s
- Full pipeline with synthesis: 6-8s

---

### 8. Collection Registry Service
**Port**: 8003  
**Technology**: FastAPI, MongoDB, Redis  
**Repository**: `services/collection-registry/`

**Responsibilities**:
- Collection lifecycle management
- Logical-to-physical mapping
- Version control
- Collection metadata storage
- Redis-based mapping cache

**Key Components**:
- **Registry Manager**: MongoDB-based registry, Redis caching
- **Collection Mapping**: Logical name to physical collection resolution
- **Version Management**: Blue-green deployment support, atomic switching
- **Caching Layer**: 85-95% cache hit rate, 1-hour TTL

**Dependencies**:
- MongoDB: Collection metadata storage
- Redis: Mapping cache
- Weaviate: Schema validation

**Performance**:
- Collection creation: 600ms
- Resolution (cache hit): 15ms
- Resolution (cache miss): 75ms

---

### 9. Memory Service
**Technology**: FastAPI, MongoDB, Redis, Kafka  
**Repository**: `services/memory-service/`

**Responsibilities**:
- User interaction tracking
- Feedback collection and analysis
- Conversation history management
- User preference learning
- Analytics and reporting

**Key Components**:
- **Memory Worker**: Kafka event processor
- **Feedback Manager**: Multi-dimensional feedback capture, sentiment analysis
- **Conversation Manager**: Session management, context compression
- **Analytics Engine**: Performance metrics, user satisfaction tracking

**Dependencies**:
- Kafka: Consume `query_events`, `feedback_events`, `conversation_events`
- MongoDB: Persistent storage (feedback, conversations, preferences)
- Redis: Session cache, TTL management

**Performance**:
- Feedback processing: 250ms per event
- Conversation processing: 200ms per event
- Event throughput: 100-500 events/second

## 3.2 Service Communication Patterns

### Synchronous Communication (HTTP/REST)
- Client → API Gateway → Backend Services
- Query Service → Collection Registry (collection resolution)
- Services → Monitoring (health checks)

### Asynchronous Communication (Kafka)
- Upload Service → PDF Processing Service
- PDF Processing Service → Embedding Service
- Embedding Service → Weaviate Manager + ArangoDB Updater
- Query Service → Memory Service

### Data Access
- Read-heavy: Redis caching (collection mappings, query results, embeddings)
- Write-heavy: Kafka buffering for ingestion pipeline
- Mixed: MongoDB for metadata and user data

---

# 4. Data Models & Schemas

## 4.1 Weaviate Schema (Implemented)

### DocChunk Class (Primary Vector Storage)

**Implementation Status**: ✅ Deployed

**Schema Definition**:

```json
{
  "class": "DocChunk",
  "vectorizer": "none",           // if using external embeddings; or "text2vec-..." if using internal
  "properties": [
    {"name":"chunk_id","dataType":["string"]},
    {"name":"text","dataType":["text"]},
    {"name":"summary","dataType":["text"]},
    {"name":"chunk_type","dataType":["string"]},     // paragraph, table, procedure, log
    {"name":"topic","dataType":["string"]},          // Device/NSO/Troubleshooting etc.
    {"name":"device","dataType":["string"]},
    {"name":"version","dataType":["string"]},
    {"name":"version_range","dataType":["string"]},
    {"name":"class","dataType":["string"]},          // e.g. BGP, routing, ip-addrs
    {"name":"pdf_name","dataType":["string"]},
    {"name":"tenant_id","dataType":["string"]},
    {"name":"acl_level","dataType":["string"]},
    {"name":"weaviate_collection","dataType":["string"]}, // optional physical collection/class name
    {"name":"kg_node_id","dataType":["string"]},      // pointer into ArangoDB
    {"name":"provenance_uri","dataType":["string"]},
    {"name":"meta_embedding_id","dataType":["string"]} // optional for GC-PROD
  ]
}
```

**Multi-vector strategy**:

* Store external vectors per-object in Weaviate (it supports one vector per object). If you need multiple vectors per chunk (title/body/steps/meta) use:

  * Option A: multiple objects referencing the same chunk\_id and with `vector_type` field.
  * Option B: compress multi-vector into the `meta_embedding` and store other vectors externally or use multi-vector features provided by DB (or store meta-embedding and use passage-level embedding for retrieval).
* Add `version` and `version_status` (`active`, `deprecated`) for lifecycle.

> If you must create dynamic classes per device/version, keep the same properties, but track logical mapping in a **Collection Registry** service (see below).

### 4.2 ArangoDB (graph collections)

Collections:

* `nodes` (document collection, typed documents with `type` attribute)
* `edges` (edge collection, typed edges)

Node document example:

```json
{
  "_key": "model_ASR1001-X",
  "type": "Model",
  "name": "ASR1001-X",
  "aliases": ["ASR-1001X", "ASR1001X"],
  "vendor": "TechCorp",
  "family": "ASR",
  "versions": ["17.3.3","17.3.4a"],
  "metadata": {...}
}
```

Edge example:

```json
{
  "_from": "nodes/model_ASR1001-X",
  "_to": "nodes/error_BGP_ADJCHANGE",
  "type": "fails_with",
  "confidence": 0.92,
  "provenance": { "doc":"...", "page":12 }
}
```

**AQL upsert pattern**: use `UPSERT` to avoid duplicates, with deterministic keys created from canonicalized entity strings.

---

# 5 — end-to-end dataflow (detailed)

### Upload → Ingest → Index (step-by-step)

1. **Upload Service**

   * Endpoint `POST /upload` accepts multipart/form-data.
   * Extracts metadata using filename conventions & lightweight NER: `topic`, `device`, `version`, `class`.
   * Compute idempotency key (hash of file + tenant id).
   * Store PDF to ObjectStore (local container path in dev; MinIO/S3 in prod).
   * Enqueue `upload_event` to MQ:

     ```json
     {
       "event_id":"uuid",
       "tenant_id":"t1",
       "pdf_uri":"s3://bucket/.../b-bgp-cr-techcorp8000-v1.pdf",
       "meta":{"topic":"Device","device":"TechCorp8000","version":"v1","class":"bgp"},
       "idempotency_key":"sha256(...)"
     }
     ```

2. **PDF Processing Service** (subscriber)

   * Streams PDF page-by-page. For each page:

     * OCR if needed (Tesseract or cloud OCR).
     * Structural parsing (headings, tables, lists).
     * Semantic chunker: heuristics + LLM-assisted split for natural section boundaries.
     * Generate chunk metadata: `chunk_id`, `page`, `anchor`.
   * Emit `chunk_event` per chunk or in chunk-batches to Embedding Service.

3. **Embedding Service**

   * Collect chunk-batches (e.g., 50–200 chunks); call embedding API or local model in parallel.
   * Compute: `body_embedding`, `title_embedding` or `procedure_embedding`.
   * Optionally compute `meta_embedding` via GC-PROD training model if available.
   * Emit `index_event` containing chunk payload + embeddings.

4. **Weaviate Manager (Vector DB Service)**

   * Reads `index_event`.
   * Calls `Collection Registry` to map logical `{topic, device, version}` → physical class or collection.

     * If physical class doesn't exist: create (or, if using recommended approach, skip and write to `DocChunk` with metadata).
   * If this is an updated version:

     * If `version_status=active` for older version, begin **blue-green indexing**:

       * Insert new data into new physical collection or bulk write with `version=v2`.
       * When write completes, update `alias_map` or `routing table` to point the query layer to `v2`.
       * Delete/mark old embeddings as `deprecated` and schedule for background garbage collection.
   * Insert objects into Weaviate (object + vector). Use bulk API for performance.
   * On success, produce `index_ack` event to MQ.

5. **ArangoDB Updater**

   * Use extracted entities (Device, ErrorCodes, Procedures) and create/upsert nodes & edges with provenance.
   * Create `Case` node for user uploads, link to `Procedure` nodes and chunk references.
   * Use transactions for consistency when updating related nodes/edges.

6. **Query Flow (runtime)** — described later in Section 8.

---

# 6 — dynamic collection & versioning strategy (detailed)

### Goals:

* Dynamically create collections so admins/developers don’t hardcode every device/version.
* Allow atomic switch from old → new version to prevent inconsistent reads.
* Avoid unbounded class explosion in Weaviate.

### Components:

1. **Collection Registry Service** (single-source-of-truth)

   * Stores mapping: `logical_name` (topic\_device\_version) → `physical_collection` (Weaviate class name or global `DocChunk` class).
   * Tracks `status` (`active`, `building`, `deprecated`), `created_at`, `size`, `last_indexed`.
   * Exposes atomic APIs:

     * `POST /collections/build` -> returns `build_id`.
     * `POST /collections/activate` -> switches alias atomically.

2. **Indexing modes**

   * **Blue-Green** (recommended for updates):

     1. New version ingestion writes to `collection_temp_{build_id}` or to `DocChunk` with `version=v2` but not activated.
     2. When ingestion & quality gates pass, `Collection Registry` sets the `active` pointer to `v2`.
     3. Queries consult the `Collection Registry` (or cached alias) to determine which physical collection or filter to use.
   * **In-place Update** (for small updates):

     * Identify chunks by deterministic `chunk_id` (e.g., `pdf_sha:page:section`), delete old objects and upsert new ones.
     * Use idempotency keys to ensure exactly-once behavior.

3. **Atomic swap pseudocode**:

```python
def activate_new_version(logical_name, build_id):
    # transaction-like swap:
    current = registry.get_active(logical_name)
    registry.set_status(build_id, "building")
    registry.set_active(logical_name, build_id)
    registry.set_status(current, "deprecated")
```

4. **Garbage collection & retention**

   * Keep last N versions (policy), or keep active + last if audit required.
   * Deletion flow: mark deprecated -> schedule background deletion -> remove vectors + KG edge marks.
   * Keep provenance records and immutable audit logs.

**Important trade-off**: creating thousands of physical classes in Weaviate is operationally heavy. If your enterprise will produce extremely many versions/devices, prefer the stable `DocChunk` + indexing + routing approach.

---

# 7 — large PDF ingestion (streaming, chunking, parallelism)

### Requirements:

* Avoid read-all-in-memory for >100MB or >1GB documents.
* Maintain chunk consistency and deterministic chunk IDs for update behaviors.

### Implementation details

**Streaming parser**:

* Read PDF in page-streaming mode (PyMuPDF supports reading page-by-page).
* For each page:

  * Extract text blocks and structural markers (headings, lists).
  * If a page contains large tables/images: extract separately (store binary reference).
* Chunk boundaries:

  * Use hierarchical chunking:

    1. Section-level (heading -> heading)
    2. Paragraph-level
    3. Sentence-level fallback
  * Typical chunk length: 200–700 tokens (with 50–150 token overlap).
* For very large sections, split at logical subheadings.

**Chunking pseudocode**:

```python
for page in pdf:
    blocks = extract_blocks(page)
    for block in blocks:
        if is_heading(block):
            start_new_section()
        accumulate_tokens(block)
        while tokens > CHUNK_SIZE:
            emit_chunk(tokens[:CHUNK_SIZE])
            tokens = tokens[CHUNK_SIZE - OVERLAP:]
```

**Batching embeddings**

* Group chunks into batch sizes that saturate embedding throughput without exceeding memory (e.g., 64–512 depending on model).
* Use asynchronous workers to call embedding API with retries and backoff.
* Persist intermediate chunk metadata in a local durable queue (e.g., Kafka topic `chunks_pending_index`).

**Parallel workers / distributed ingestion**

* Split very large PDFs into subfiles at upload time (e.g., every 100MB) and send multiple `upload_event` partitions processed by multiple workers.
* Use idempotency keys so if the same partition is reprocessed, duplicates are avoided.

**Quality & dedup**

* Per-chunk fingerprint (SimHash or MinHash) to detect near-duplicate chunks across documents, prevent index bloat. If duplicates detected, store pointer to canonical chunk (and maintain provenance).

---

# 8 — retrieval & agent orchestration runtime flow

### Agents & responsibilities

1. **Query Understanding Agent**

   * Rewrites, normalizes (NER), extracts `{topic, device, version, class, error_code, intent}`.
   * Decomposes multi-intent queries.

2. **Router Agent**

   * Decides retrieval recipe: which Weaviate collection(s), KG seeds, sparse queries to run.
   * Uses `Collection Registry` to map logical → physical collections, version constraints, or fallback rules (e.g., if exact version missing, use nearest version range).

3. **Retrieval Agents (parallel)**

   * **Vector retriever** (Weaviate): query with vector + metadata filters. Can search meta-embeddings for graph-aware recall first.
   * **Sparse retriever** (Weaviate BM25): exact error codes, CLI commands, bug IDs.
   * **Graph retriever** (ArangoDB): seed nodes (device, error code) and traverse 1–2 hops to collect candidate Procedures/Bugs/Cases (GraphRAG style).

4. **Fusion & Rerank**

   * Aggregate candidates, compute features:

     * vector\_score, bm25\_score, graph\_distance, version\_proximity, source\_trust, success\_rate (from memory), recency.
   * Apply LTR model / cross-encoder reranker (top 50 → top 5).

5. **Synthesis Agent**

   * LLM generates final answer with explicit provenance.
   * Provide variants (firmware-specific) and step variants.
   * If low confidence, include an explicit "confidence" block and human-review options.

6. **Critic / Guard**

   * PII filtering, policy enforcement, safety checks.
   * If flagged, block or degrade answer and create review task.

7. **Feedback**

   * If user marks successful resolution, Learning/Memory Agent stores case trajectory (for trajectory embeddings) and signals LTR model to train.

---

# 9 — knowledge graph update & multi-hop retrieval

### KG population

* From chunk extraction: triples (Procedure resolves Symptom), (Model has Version), (Bug fixed\_in Version).
* Use information extraction pipeline:

  * Rule-based mapping for commands and error code regexes.
  * Relation extraction using an LLM or trained extractor to produce triples + confidence.
* Upsert into ArangoDB using deterministic keys.

### Using KG at runtime

* Query seed nodes: from query entities, locate canonical nodes in ArangoDB (use entity resolution). Expand neighbors by 1–2 hops to fetch Procedures and Cases. Use graph distance as a reranking signal.
* For multi-hop reasoning: optionally run a graph-augmented LLM prompt that includes a small subgraph context (limit size to \~10 nodes).

### Synchronization with Weaviate

* On KG node creation, add `kg_node_id` to relevant DocChunk metadata in Weaviate to enable pointer-based navigation from retrieved chunks to graph nodes and vice versa.

---

# 10 — research features & practical recipes

### 10.1 Graph-Conditioned Progressive Distillation (GC-PROD) — actionable recipe

**Objective:** produce `meta_embedding` per chunk encoding textual semantics + graph neighborhood info for fast ANN graph-aware retrieval.

**Training pipeline:**

1. Teacher\_1: large text encoder (T\_bert) → text\_embedding.
2. Teacher\_2: GNN readout over node’s 1–2 hop neighborhood → graph\_embedding.
3. Student: small encoder that takes text + optional neighbor text concatenation as input and is trained to approximate combined teacher embeddings.
4. Progressive schedule:

   * Phase 0: distill from text\_teacher only for stability.
   * Phase 1: add 1-hop graph info.
   * Phase 2: add 2-hop / cluster centroid info.
5. Loss: MSE between student embedding and concatenated weighted teacher vector; add contrastive loss to improve nearest-neighbor discrimination.

**Operationalization:**

* Compute `meta_embedding` offline and store in Weaviate as `meta_embedding_id` (or embed directly as Weaviate object vector if using single-vector-per-object).
* At query time, first search on `meta_embedding` ANN space for a compact, graph-aware recall; then expand on KG neighbors for precise multi-hop context.

### 10.2 Trajectory / action-sequence embeddings for troubleshooting

**Design:**

* Represent a case as a sequence: `[(state0, action1, outcome1), (state1, action2, outcome2), ...]`.
* Encode with a Transformer that ingests tokens with type tags (STATE|ACTION|OUTCOME) and outputs a fixed-length vector (trajectory embedding).

**Use cases:**

* Case similarity (retrieve similar historical troubleshooting sequences).
* Suggest next action via nearest-neighbor trajectory continuation.

**Implementation notes:**

* Normalize actions (map to canonical CLI commands or standardized action IDs).
* Train using self-supervised contrastive tasks: positive pairs are subsequences from same case; negatives are similar-looking sequences from different resolutions.

---

# 11 — security, PDS, governance & compliance

### Tenant isolation

* **Authentication & authorization:** OAuth/OIDC with role-based access control.
* **Per-tenant namespace:** tenant\_id field + enforcement at API level. Optionally, per-tenant Weaviate classes.
* **Fine-grained ACL:** attribute-level control (mask fields in results if tenant lacks permission).

### PDS & embedding privacy

* For privacy-sensitive customers:

  * Support **client-side embedding**: customers compute embeddings locally and send to server (Weaviate supports sending vectors instead of raw text).
  * Alternatively, server-side redaction pipeline: detect & remove PII prior to embedding.

### Data residency & encryption

* Encrypt at rest (SSE) and in transit (TLS). Use KMS for key management.

### Audit & provenance

* Every answer must carry `provenance_uri`, `doc_hash`, `version`, `retriever_scores`, and `KG nodes used`.
* Write immutable audit logs for every ingestion and major update (retention policy per regulation).

### Right to be forgotten

* When deletion is requested, remove embeddings, graph references, and ensure no cached references remain. Use tombstone + asynchronous pruning.

---

# 12 — scalability & performance tuning

### Weaviate

* Use HNSW for low-latency interactive queries on hot data.
* For massive historic corpora use IVF-PQ (for storage saving). Maintain HNSW indices for active datasets.
* Tune `ef_construction`, `ef_search`, and `M` per workload (test).
* Shard by vendor/tenant/device\_family when required.

### ArangoDB

* Use SmartGraphs for scale across multiple servers.
* Cache frequent traversal results for high-traffic queries.
* Keep small neighborhood traversals (1–2 hops) in runtime; heavy graph path-finding offline.

### Reranker & LLM

* Host cross-encoder on GPU clusters (Triton/TorchServe).
* For interactive latency, reranker should only run on top-50 candidates.
* Use dynamic k: increase retrieval depth only if confidence low.

### Throughput patterns

* Ingest: scale embedding workers horizontally; use batch sizes tuned for the model.
* Query: scale Weaviate read replicas; use caching (Redis) for hot queries and result memoization.

---

# 13 — observability, testing, CI/CD

### Key metrics

* Ingestion latency (upload -> indexed)
* Embedding throughput (chunks/sec)
* Query p95 / p99 latency
* Accuracy: nDCG\@k, MRR on golden set
* Resolution rate (user reported success)
* Error rates and retry counts
* Index size & storage utilization

### Traces & logs

* Use correlation IDs across services; instrument with OpenTelemetry.
* Store structured logs (JSON) for analysis.

### Testing

* Unit tests for parsers, entity resolution, and registry logic.
* Integration tests: sample PDFs → full pipeline → query results.
* Load testing for ingestion & query (k6 or Locust).
* Regression tests on golden QA sets for reranker/LLM.
