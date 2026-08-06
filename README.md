# Novus Enterprise RAG System

A **production-grade, multi-tenant Retrieval-Augmented Generation (RAG) platform** built on a **microservices architecture**. The system integrates:

- **Weaviate** for scalable vector storage, similarity search, and native BM25 sparse retrieval.  
- **ArangoDB** for managing and querying **knowledge graphs**, enabling rich semantic relationships and context-aware retrieval.  
- **LangGraph agentic orchestration** for coordinating planning, retrieval, synthesis, verification, and self-correction across services and tenants.  
- **LiteLLM** as the LLM gateway (model routing, fallback, cost tracking) and **Langfuse** for LLM tracing and the prompt registry.  

The architecture ensures **isolation and scalability for multiple tenants**, supports **domain-specific customization**, and is designed for **high availability, observability, and extensibility** in enterprise environments.


## 📚 Documentation

### Video Demo
- **[Watch Novus System Demo on YouTube](https://youtu.be/sjq4elkLkjI)** - Complete walkthrough of the Novus Enterprise RAG System features and capabilities

### Slide Deck & Presentations
- **[Novus RAG Factory Presentation](monitoring/docs/Novus%20RAG%20Factory.pptx)** - Comprehensive slide deck covering the Novus RAG system architecture, features, and implementation details

### Technical Documentation
- **[Novus System Documentation (PDF)](monitoring/docs/Novus.pdf)** - Complete technical documentation for the Novus Enterprise RAG System

### Additional Resources
- **[Services Documentation](SERVICES_DOCUMENTATION.md)** - Detailed documentation for all microservices
- **[System Scripts Guide](SYSTEM_SCRIPTS.md)** - Complete guide for system management scripts
- **[Design Document](Desgin-Document.md)** - Architectural design and technical specifications
- **[Monitoring Guide](monitoring/README.md)** - Observability and monitoring setup
- **[Architecture Decision Records](docs/adr/)** - Accepted and proposed architecture decisions
- **[PDF Processing Redesign](docs/design/PDF_PROCESSING_REDESIGN.md)** - How ingestion works, and how to operate it
- **[Evaluation Harnesses](evals/README.md)** - Measuring extraction integrity and retrieval quality

### Architecture Decision Records
Significant architecture choices are recorded as ADRs in [`docs/adr/`](docs/adr/). Read these before
changing datastores, orchestration, or the retrieval path:

| ADR | Decision | Status |
|-----|----------|--------|
| [ADR-001](docs/adr/ADR-001-track-a-datastore.md) | Track A datastore strategy — Weaviate + ArangoDB, retire standalone OpenSearch | Accepted |
| [ADR-002](docs/adr/ADR-002-langgraph-orchestration.md) | LangGraph `StateGraph` for dynamic query orchestration | Proposed (migration in progress) |
| [ADR-003](docs/adr/ADR-003-tenant-jwt-binding.md) | `tenant_id` bound to JWT claims at the API gateway | Accepted |
| [ADR-004](docs/adr/ADR-004-sparse-retriever-abstraction.md) | `SparseRetriever` protocol over Weaviate native BM25 | Accepted |
| [ADR-005](docs/adr/ADR-005-embedding-dimension-single-source.md) | `EMBEDDING_DIMENSION` as the single source of truth for vector width | Accepted |
| [ADR-006](docs/adr/ADR-006-docling-single-pass-chunking.md) | Single-pass Docling conversion with structure-preserving chunking | Accepted |

New architecture decisions should be added as `docs/adr/ADR-NNN-short-title.md` following the same
Status / Context / Decision / Consequences structure.

## 🏗️ Novus Architecture Overview

![Novus Architecture Overview](monitoring/diagrams/Novus%20Pipeline%20Architecture.png)

## Novus RAG Architecture Overview

![Novus RAG Architecture Overview](monitoring/diagrams/Novus%20RAG%20pipeline.png)

## ✨ Key Features

### 🔄 Microservices Architecture
- **Event-driven communication** via Kafka
- **Independent scaling** for each service
- **Fault isolation** and resilience
- **Blue-green deployments** with zero downtime

### 📄 Advanced PDF Processing
- **Streaming processing** for large files (>1GB)
- **Semantic chunking** with hierarchical structure
- **Table extraction** and OCR support
- **Content classification** and entity extraction

### 🧠 Intelligent Embeddings
- **Multi-model support** (OpenAI + local models)
- **GC-PROD meta embeddings** for graph-aware retrieval
- **Progressive distillation** framework
- **Automatic fallback** and quality validation

### 🗃️ Dynamic Collection Management
- **Version-aware routing** with atomic switching
- **Dynamic Weaviate collections** based on content type
- **Blue-green indexing** for updates
- **Automatic cleanup** and retention policies

### 🔍 Multi-Modal Retrieval
- **Vector search** (dense embeddings)
- **Sparse retrieval** — Weaviate native BM25
- **Knowledge graph** traversal
- **Cross-encoder reranking**
- **LLM synthesis** with provenance

### 🧭 LangGraph Query Pipeline
The query-service runs a LangGraph `StateGraph` (`services/query-service/app/graph/`) instead of a
hand-rolled DAG. Nodes execute in this order, with a conditional self-correction loop:

```
analyze → plan → retrieve → rerank → synthesize → verify ─┬─▶ END
                   ▲                                      │
                   └──────────── critic ◀─────────────────┘
```

| Module | Role |
|--------|------|
| `execution_engine.py` | `DynamicExecutionEngine` — builds and compiles the graph, owns node wiring and the critic loop |
| `state.py` | `QueryState` and the Pydantic `ExecutionPlan` shared across nodes |
| `query_augmentation.py` | HyDE document generation and query decomposition into sub-queries |
| `planner.py` | `IntelligentRetrievalPlanner` — decides vector/sparse/graph usage, `top_k`, and target collections |
| `hybrid_engine.py` | Parallel dense + sparse + graph retrieval, fused with Reciprocal Rank Fusion |
| `verifier.py` | Grounding check of the synthesis against retrieved context |
| `critic.py` | Turns verification failures into replan suggestions |
| `semantic_cache.py` | Multi-level cache (exact → semantic → retrieval plan) backed by Redis |

The engine is enabled by `ENABLE_LANGGRAPH=true` (default) and bounded by `MAX_CRITIC_ITERATIONS`
(default `2`, hard limit `5`). When disabled, the service falls back to the legacy orchestrator path.

### 🧾 Prompt Registry
Prompts are resolved by name through `services/shared/prompt_registry.py` rather than being
hardcoded in call sites. The registry fetches a named, versioned prompt from Langfuse when
`LANGFUSE_HOST`, `LANGFUSE_PUBLIC_KEY`, and `LANGFUSE_SECRET_KEY` are set, caches it in-process, and
falls back to a bundled local default when Langfuse is unavailable — so the system works offline.

```python
from novus_shared.prompt_registry import PROMPT_QUERY_SYNTHESIS, get_prompt

prompt = get_prompt(PROMPT_QUERY_SYNTHESIS, variables={"context": context, "query": query})
```

### 📊 Production-Ready Observability
- **Prometheus metrics** for all services with per-service resource monitoring
- **Grafana dashboards** for visualization with pre-built production dashboards
- **LLM cost and usage dashboard** — spend per model, token throughput, LLM latency, cache hit rate
- **Langfuse** for LLM tracing, prompt versioning, and per-tenant cost attribution
- **Distributed tracing** with Jaeger and OpenTelemetry integration
- **Centralized logging** with Loki and trace correlation
- **Pushgateway** for Kafka worker metrics
- **Real-time monitoring** of CPU, memory, disk I/O, and network I/O per service
- **Query stage breakdown** for performance optimization (vector DB, embedding, LLM)
- **Health checks** and automated incident detection

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose
- 16GB+ RAM recommended (8GB minimum)
- 50GB free disk space for data and metrics storage
- Python 3.11+ and [uv](https://docs.astral.sh/uv/) for local development, tests, and evals
- OpenAI API key (optional, for best performance)

### 1. Clone and Configure
`docker-compose.yaml` no longer carries insecure defaults: several variables are declared with
`${VAR:?...}` and Compose refuses to start if they are missing. Create a `.env` from the template
before the first run.

```bash
git clone <repository-url>
cd Novus
cp env.example .env
# Edit .env and fill in at minimum the required secrets listed below
```

**Required in `.env`** (Compose fails fast without them):

| Variable | Used by |
|----------|---------|
| `JWT_SECRET` | api-gateway |
| `MONGO_URI`, `MONGO_INITDB_ROOT_USERNAME`, `MONGO_INITDB_ROOT_PASSWORD` | api-gateway, collection-registry, memory-service, mongo |
| `ARANGO_ROOT_PASSWORD`, `ARANGO_PASSWORD` | arangodb and every graph consumer |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY` | minio, upload-service, pdf-processing-service |
| `WEAVIATE_API_KEY` | weaviate (anonymous access is disabled) |
| `LITELLM_MASTER_KEY` | litellm |
| `GRAFANA_ADMIN_PASSWORD` | grafana |

Never commit `.env`; it is git-ignored.

### 2. Create Data Directories
Create persistent storage directories for the bind-mounted volumes:

```bash
# Create all data directories for services and monitoring
mkdir -p data/{weaviate,arangodb,arangodb-apps,redis,mongo,minio,upload-temp,prometheus,grafana,loki}

# Set appropriate permissions
chmod -R 777 data/
```

**Data Directory Structure:**
- `data/weaviate` - Vector database storage
- `data/arangodb` - Knowledge graph database
- `data/arangodb-apps` - ArangoDB applications
- `data/redis` - Cache and session data
- `data/mongo` - User data and metadata
- `data/minio` - Object storage for PDFs
- `data/upload-temp` - Temporary upload files
- `data/prometheus` - Metrics time-series data
- `data/grafana` - Dashboards and visualizations
- `data/loki` - Log aggregation storage

Model caches (`model_cache`) and the Langfuse database (`langfuse_db_data`) use named Docker
volumes and need no directory setup.

### 3. Start the System

#### Quick Start
```bash
# Start with existing images
./start-system.sh

# Or rebuild and start (first time or after code changes)
./start-system.sh --build

# Clean rebuild (fresh start, removes all data)
./start-system.sh --clean --build
```

#### Start Options
- `--build` - Force rebuild all Docker images
- `--clean` - Clean all volumes and data (WARNING: destructive)
- `--no-monitoring` - Skip monitoring stack (Prometheus, Grafana, etc.)
- `--no-chat` - Skip chat UI
- `--dev` - Development mode (verbose logging)
- `--help` - Show help message

#### What Gets Started
Services start in dependency order:

**Infrastructure** (started first):
- Zookeeper & Kafka (Message Queue)
- Redis (Cache) + Redis Exporter
- MongoDB (Auth & Metadata)
- MinIO (Object Storage)
- Weaviate (Vector Database — also serves sparse BM25)
- ArangoDB (Graph Database)

**Core Services**:
- API Gateway (Port 8000)
- Upload Service (Port 8001)
- Query Service (Port 8002)
- Collection Registry (Port 8003)
- PDF Processing Service (Port 8004, metrics)
- Embedding Service (Kafka worker, no exposed port)
- Weaviate Manager (Kafka worker, no exposed port)
- ArangoDB Updater (Kafka worker, no exposed port)
- Knowledge Compiler (Kafka worker — LLM entity/relation extraction)
- Knowledge Validator (Kafka worker — graph consistency checks)
- Community Detector (periodic worker — graph community detection and summaries; built from the
  knowledge-compiler image, entrypoint `app.community_job`)
- Knowledge Freshness (Kafka worker — TTL/half-life decay, emits staleness events)
- Memory Service (Kafka worker, no exposed port)

**AI Platform**:
- LiteLLM proxy (Port 4000)
- Langfuse (Port 3001) + Langfuse Postgres

**Monitoring**:
- Prometheus (Port 9090)
- Grafana (Port 3000)
- Jaeger (Port 16686)
- Pushgateway (Port 9091), Loki (Port 3100), Promtail

**UI**:
- Novus Chat (Port 4200)

> **Note:** `start-system.sh` still lists `cadvisor` in its startup sequence, but cAdvisor
> is not defined in `docker-compose.yaml`, so that step is a no-op; use `docker compose up -d`
> directly if you want the default stack exactly as defined.

### 4. System Management

#### Check System Status
```bash
# Quick status overview
./system-status.sh

# Detailed health checks
./system-status.sh --health

# View resource usage
./system-status.sh --metrics

# View logs for a specific service
./system-status.sh --logs api-gateway
```

#### Stop the System
```bash
# Graceful shutdown
./stop-system.sh

# Force stop
./stop-system.sh --force

# Stop and remove all data
./stop-system.sh --clean
```

#### Scale PDF Workers
```bash
# Scale to 3 workers for faster processing
./scale-pdf-workers.sh 3

# Scale back to 1 worker
./scale-pdf-workers.sh 1
```

#### Common Operations
```bash
# Restart a specific service
docker-compose restart api-gateway

# View logs for all services
docker-compose logs -f

# View logs for specific service
docker-compose logs -f embedding-service

# Check running containers
docker-compose ps

# Execute command in container
docker exec -it api-gateway bash
```

### 5. Access the System
- **Chat UI**: http://localhost:4200
- **API Gateway**: http://localhost:8000
- **Upload Service**: http://localhost:8001
- **Query Service**: http://localhost:8002
- **Collection Registry**: http://localhost:8003
- **LiteLLM Proxy**: http://localhost:4000
- **Langfuse**: http://localhost:3001
- **Grafana Monitoring**: http://localhost:3000 (user `admin`, password `GRAFANA_ADMIN_PASSWORD` from `.env`)
- **Prometheus Metrics**: http://localhost:9090
- **Jaeger Tracing**: http://localhost:16686
- **Loki**: http://localhost:3100

### 6. Upload Documents
```bash
curl -X POST "http://localhost:8001/upload" \
  -F "file=@your-document.pdf" \
  -F "tenant_id=demo" \
  -F "topic=Device" \
  -F "device=TechCorp8000"
```

## 🔧 Configuration

### Environment Variables
All configuration lives in a single root `.env` file, created from `env.example` and mounted
read-only into the services that need it. Docker Compose reads it automatically; there is no
per-service `.env`.

```bash
cp env.example .env
```

Beyond the required secrets listed in [Quick Start](#1-clone-and-configure), the settings you are
most likely to change:

```bash
# LLM & embeddings
LLM_PROVIDER=openai                # azure | openai | local
EMBEDDING_PROVIDER=openai          # openai | local | hybrid
OPENAI_API_KEY=sk-...
OPENAI_API_URL=https://api.openai.com/v1
OPENAI_MODEL=gpt-4o-mini
PRIMARY_EMBEDDING_MODEL=text-embedding-3-small

# Single source of truth for vector width (1536=small, 3072=large)
# Enforced at startup by services/shared/embedding_config.py — see ADR-005
EMBEDDING_DIMENSION=1536

# LangGraph intelligent query engine
ENABLE_LANGGRAPH=true
MAX_CRITIC_ITERATIONS=2

# Retrieval backend — see ADR-004
SPARSE_RETRIEVER_BACKEND=weaviate  # weaviate is the only supported value

# Knowledge pipeline (Phase 3)
USE_UNIFIED_GRAPH_SCHEMA=false
ENABLE_NATIVE_MULTI_TENANCY=false
ENTITY_CONFIDENCE_THRESHOLD=0.6
GRAPH_LLM_MODEL=gpt-4

# AI platform
LITELLM_PROXY_URL=http://litellm:4000
LANGFUSE_HOST=http://langfuse:3000
LANGFUSE_PUBLIC_KEY=               # from the Langfuse UI; empty = offline prompt defaults
LANGFUSE_SECRET_KEY=

# Service URLs (defaults already point at the Docker network)
WEAVIATE_URL=http://weaviate:8080
ARANGO_URL=http://arangodb:8529
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
```

> `env.example` currently declares `SPARSE_RETRIEVER_BACKEND` and `JWT_SECRET` twice. Later
> definitions win, so keep a single definition of each in your own `.env`.

### Service Configuration
Each service has its own configuration file:
- Upload Service: `services/upload-service/app/config.py`
- PDF Processing: `services/pdf-processing-service/app/config.py`
- Embedding Service: `services/embedding-service/app/config.py`
- Query Service: `services/query-service/app/config.py`
- Knowledge Compiler / Validator / Freshness: `services/knowledge-compiler/app/config.py`, `services/knowledge-validator/app/config.py`, `services/knowledge-freshness/app/config.py`
- And so on...

Cross-cutting helpers (logging, metrics, caching, rate limiting, fusion, sparse retrieval, prompt
registry, OTel) live in `services/shared/` and are mounted into each container at `/app/shared`.

## 📈 Monitoring & Observability

### Enhanced Observability Stack
The Novus system includes a comprehensive three-pillar observability solution:

1. **Metrics** (Prometheus) - Quantitative system measurements
2. **Traces** (Jaeger) - Request flow through distributed services  
3. **Logs** (Loki) - Detailed event records with trace correlation

### Grafana Dashboards
Access Grafana at http://localhost:3000 (user `admin`, password from `GRAFANA_ADMIN_PASSWORD`).
Everything in `monitoring/grafana/dashboards/` is provisioned automatically into the
**Novus Monitoring** folder:
- **Novus Essential Dashboard**: Key metrics and health indicators (set as the default home dashboard)
- **Novus Comprehensive Dashboard**: Detailed system monitoring
- **Metrics Overview**: System-wide request rates, latency, and error rates
- **Novus LLM Cost & Usage**: Spend and burn rate per model, input/output/total tokens, request
  volume and error rate per model, p50/p95/p99 LLM latency, and cache hit rate
- **Logs Overview / Advanced Analysis / Realtime Troubleshooting**: Loki-backed log dashboards

The LLM cost dashboard reads LiteLLM's Prometheus exporter alongside the query-service metrics.
LiteLLM only serves `/metrics` when started with `litellm_settings: callbacks: ["prometheus"]`;
see [`monitoring/README.md`](monitoring/README.md) for details.

### Prometheus Metrics
Access Prometheus at http://localhost:9090. Scrape targets are defined in
`monitoring/prometheus.yml`:
- API Gateway, Upload Service, Query Service, and Collection Registry `/metrics` endpoints
- LiteLLM proxy (`litellm:4000/metrics`) for LLM spend, tokens, and latency
- ArangoDB (`/_admin/metrics`) and Redis (via `redis-exporter`)
- Kafka worker metrics via Pushgateway

Weaviate, MinIO, MongoDB, node-exporter, and cAdvisor jobs are present but commented
out because the corresponding exporters are not deployed.

### Distributed Tracing
Access Jaeger at http://localhost:16686:
- Trace complete request flows across all services
- Identify performance bottlenecks
- Correlate traces with metrics and logs via trace_id
- Analyze query stage latencies in detail

### Log Management
```bash
# View all service logs
docker-compose logs -f

# View specific service logs
docker-compose logs -f query-service

# Search logs with trace correlation in Loki
# Access via Grafana → Explore → Loki
# Query: {service_name="query-service"} |= "trace:"

# Follow processing pipeline
docker-compose logs -f pdf-processing-service embedding-service weaviate-manager
```

### Alerting
Alerting rules are not shipped yet. `monitoring/prometheus.yml` has an empty `rule_files:` block —
add rule files there and mount them into the Prometheus container to enable alerts.

### Monitoring Documentation
- **Monitoring Guide**: [`monitoring/README.md`](monitoring/README.md) - Stack layout, dashboards, and configuration
- **Slide deck**: `monitoring/docs/Novus RAG Factory.pptx`
- **System documentation (PDF)**: `monitoring/docs/Novus.pdf`

### Scaling Services
```bash
# Scale processing services for high load
docker-compose up -d --scale pdf-processing-service=3
docker-compose up -d --scale embedding-service=5

# Monitor resource utilization in Grafana to guide scaling decisions
```

## 🔍 API Documentation

> **Tenant isolation:** requests routed through the API Gateway have `tenant_id` overwritten with the
> value from the caller's verified JWT claims. A client-supplied `tenant_id` is ignored, so it cannot
> be used to reach another tenant's data. See [ADR-003](docs/adr/ADR-003-tenant-jwt-binding.md).

### Upload API
```bash
POST /upload
Content-Type: multipart/form-data

Parameters:
- file: PDF file
- tenant_id: Tenant identifier (set from JWT when going through the gateway)
- topic: Document topic (optional)
- device: Device type (optional)
- version: Version (optional)
```

### Query API
```bash
POST /query
Content-Type: application/json

{
  "query": "How to configure BGP on TechCorp 8000?",
  "filters": {
    "device": "TechCorp8000",
    "topic": "Configuration"
  },
  "debug": false
}
```

With the LangGraph engine enabled, the response includes `pipeline_type: "langgraph"`, the resolved
`execution_plan`, `verification` (grounding score and unsupported claims), `iteration_count` from the
critic loop, and — when `debug: true` — a per-node `trace`. Setting `debug: true` also bypasses the
semantic cache.

### Collection Management
```bash
# List collections
GET /collections?tenant_id=demo

# Get collection info
GET /collections/{logical_name}

# Resolve collection
GET /resolve/{logical_name}
```

## 🏗️ Development

### uv Workspace
The repository is a [uv](https://docs.astral.sh/uv/) workspace. The root `pyproject.toml` declares
the `dev` dependency group and lists each service under `[tool.uv.workspace]`
(`services/shared`, `api-gateway`, `query-service`, `embedding-service`, `pdf-processing-service`,
`weaviate-manager`, `arangodb-updater`, `memory-service`, `upload-service`). Each member has its own
`pyproject.toml`, and `services/shared` is published as the `novus-shared` package.

```bash
# Install the workspace plus dev tooling (creates .venv/)
uv sync --group dev

# Run any tool inside the workspace environment
uv run pytest tests/ -v
uv run ruff check .
```

Docker builds do not use uv; containers still install from each service's `requirements.txt`.

### Running Tests
Pytest is configured in the root `pyproject.toml` with `testpaths = ["tests"]`, `asyncio_mode = "auto"`,
and `services/shared` + `services/api-gateway` on `pythonpath` (so tests import shared modules
directly, e.g. `from prompt_registry import get_prompt`).

```bash
# Everything
uv run pytest tests/ -q

# Unit tests only
uv run pytest tests/unit -v

# Integration contract tests (mocked infrastructure — no running stack needed)
uv run pytest tests/integration -v

# Without uv
python3 -m pytest tests/ -q
```

Lint with the shared config in `ruff.toml`:

```bash
uv run ruff check tests/ evals/ services/shared
```

CI (`.github/workflows/ci.yml`) runs ruff, pytest, the offline Ragas gate, and — as non-blocking
jobs — Bandit and pip-audit.

### Running the Ragas Evals
`evals/ragas_eval.py` scores answer quality against `evals/golden_dataset.json`.

```bash
# Offline heuristic scoring — no API key, used as the CI quality gate
uv run python evals/ragas_eval.py --offline

# Full Ragas faithfulness + answer_relevancy (requires OPENAI_API_KEY)
OPENAI_API_KEY=sk-... uv run python evals/ragas_eval.py

# Score a different dataset
uv run python evals/ragas_eval.py --dataset path/to/dataset.json
```

The harness prints JSON scores and exits non-zero when `faithfulness` or `answer_relevancy` drops
below the 0.7 SLO target. Without `OPENAI_API_KEY` it automatically falls back to offline mode.

### Adding New Services
1. Create service directory in `services/`
2. Implement with FastAPI or async worker pattern
3. Add to `docker-compose.yaml`
4. Add the service to `[tool.uv.workspace]` in the root `pyproject.toml`
5. Add a scrape target to `monitoring/prometheus.yml`

### Adding a Prompt
1. Add the canonical name and local default text to `LOCAL_PROMPTS` in `services/shared/prompt_registry.py`
2. Export the name constant from `services/shared/__init__.py`
3. Resolve it at the call site with `get_prompt(NAME, variables={...})`
4. Register the identical text in Langfuse under the same name so the remote and local copies agree

### Custom Embedding Models
1. Add model configuration to `embedding-service/app/config.py`
2. Implement model loader in `embedding_generator.py`
3. Update dimension mappings

### Extending Knowledge Graph
1. Add entity extractors in `arangodb-updater/`
2. Define new node/edge types
3. Update graph traversal queries

## 🔒 Security & Compliance

### Authentication
- JWT-based authentication via API Gateway
- Tenant isolation at all levels
- Role-based access control (RBAC)

### Data Privacy
- Client-side embedding option for sensitive data
- PII detection and redaction
- Data residency controls

### Audit & Compliance
- Immutable audit logs for all operations
- Provenance tracking for all answers
- Right-to-be-forgotten support

## 📊 Performance Tuning

### Vector Search Optimization
- HNSW index tuning: `ef_construction`, `ef_search`, `max_connections`
- Batch size optimization for embeddings
- Collection sharding strategies

### Knowledge Graph Performance
- ArangoDB SmartGraphs for large datasets
- Query optimization with indexes
- Caching frequent traversals

### Processing Pipeline
- Parallel PDF processing workers
- Embedding batch size tuning
- Memory management for large documents

### Health Checks
```bash
# Check all service health
curl http://localhost:8000/health
curl http://localhost:8001/health
curl http://localhost:8002/health
curl http://localhost:8003/health
```

## 🙏 Acknowledgments

- Built on top of excellent open-source projects:
  - [Weaviate](https://weaviate.io/) - Vector database
  - [ArangoDB](https://arangodb.com/) - Multi-model database
  - [LangChain](https://langchain.com/) - LLM framework
  - [LangGraph](https://langchain-ai.github.io/langgraph/) - Stateful agent orchestration
  - [LiteLLM](https://litellm.ai/) - LLM gateway and cost tracking
  - [Langfuse](https://langfuse.com/) - LLM observability and prompt registry
  - [Ragas](https://docs.ragas.io/) - RAG evaluation
  - [FastAPI](https://fastapi.tiangolo.com/) - Web framework
  - [Apache Kafka](https://kafka.apache.org/) - Message streaming
  - [uv](https://docs.astral.sh/uv/) - Python packaging and workspaces

---