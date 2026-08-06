# Novus Hybrid Agentic RAG Platform — Architecture Review 2026

**Document Version:** 1.1  
**Review Date:** August 4, 2026  
**Reviewer Role:** Principal AI Architect / Distinguished Software Engineer  
**Scope:** Complete architectural review — no code changes  
**Deployment Constraint:** Docker Compose single-host (primary); Kubernetes appendix for scale-out  
**Target Vision:** Enterprise Hybrid Agentic RAG Tool (not an AI Platform or Agent Development Platform)  
**Datastore Strategy:** Track A — Weaviate + ArangoDB (evolutionary optimization)  
**Repository:** `/Users/sunil/Documents/AI/Novus`

---

## Executive Summary

Novus is a **well-intentioned, ambitiously documented enterprise RAG platform** built on event-driven microservices with Weaviate (vectors), ArangoDB (graph), OpenSearch (sparse), MongoDB (metadata/auth), Redis (cache), and MinIO (object storage). At ~1 year old, it reflects solid 2024–2025 thinking: Kafka pipelines, Docling chunking, multi-tenant metadata, blue-green collection versioning, and a seven-agent query pipeline.

**Critical finding:** There is a significant **documentation–implementation gap**. The design document, README, and service docs describe capabilities—LangGraph orchestration, hybrid retrieval (vector + BM25 + graph), cross-encoder reranking, 95%+ ML accuracy, OpenTelemetry tracing, rate limiting, Redis query caching, GC-PROD meta-embeddings, streaming PDF processing, and OCR—that are **partially or entirely absent in running code**.

The platform's **architectural skeleton is sound** (event-driven ingestion, separation of concerns, observability stack deployed), but the **intelligence layer is under-delivered**: query-service uses a hand-rolled asyncio DAG (not LangGraph), retrieval is effectively **vector-only**, reranking is heuristic (not cross-encoder), graph edges are regex-derived with mocked semantic similarity, and **zero automated tests** exist.

### Top 5 Recommendations (Priority Order)

| # | Recommendation | Impact | Effort | Timeline |
|---|----------------|--------|--------|----------|
| 1 | **Fix the retrieval gap**: enable hybrid paths, implement RRF fusion, deploy real cross-encoder reranking | High | Medium | 3–4 weeks |
| 2 | **Replace fixed agent DAG with Intelligent Retrieval Planning Engine + Dynamic Execution Engine** (LangGraph) | High | High | 6–8 weeks |
| 3 | **Optimize Weaviate + ArangoDB (Track A)**: enable Weaviate hybrid search, eliminate OpenSearch, LLM-powered graph extraction, native multi-tenancy | High | Medium | 4–6 weeks |
| 4 | **Add eval harness + CI**: Ragas/promptfoo golden datasets, production Retrieval Evaluation Engine | High | Medium | 2–3 weeks |
| 5 | **Harden security & tenancy**: bind tenant_id to JWT claims, enforce at gateway, pin image digests, remove default credentials | Critical | Low | 1–2 weeks |

### Verdict

**Do not rewrite.** Evolve Novus from a Hybrid Agentic RAG implementation into an **Enterprise Intelligent Knowledge Retrieval Tool** — purpose-built for enterprise knowledge retrieval over complex technical documentation and knowledge graphs, not a generic agent framework or application development platform. Evolve through phased migration that (a) closes the doc–code gap, (b) introduces an Intelligent Retrieval Planning Engine with dynamic execution graphs, and (c) optimizes the Weaviate + ArangoDB datastore layer (Track A). The existing Kafka ingestion pipeline and Docling chunking foundation are worth preserving.

---

## Overall Architecture Assessment

### Maturity Scorecard (1–5, 5 = production-ready)

| Dimension | Score | Notes |
|-----------|-------|-------|
| Architecture design | 4 | Sound microservice boundaries, event-driven ingestion |
| Implementation fidelity | 2 | Many documented features not implemented |
| AI/RAG quality | 2 | Vector-only retrieval, no eval, heuristic reranking |
| Security | 2 | CORS `*`, client-supplied tenant_id, default credentials |
| Observability | 3 | Stack deployed; apps not instrumented with OTel |
| Testing | 1 | Zero pytest suites, no golden datasets |
| Operational readiness | 2 | No CI/CD, floating `:latest` tags, no health-gated startup |
| Developer experience | 3 | Good README/scripts; per-service requirements.txt drift |
| Scalability (single-host) | 3 | Kafka fan-out works; 6 DBs compete for RAM |
| Maintainability | 2 | Dead code, duplicate routers, config drift |

**Overall: 2.3 / 5** — Strong prototype / demo platform; not yet enterprise production without significant hardening.

---

## Current Architecture Diagram (Explained)

```mermaid
flowchart TB
    subgraph client [Client Layer]
        UI[Novus Chat Angular 19]
        API[External API Clients]
    end

    subgraph gateway [API Gateway :8000]
        JWT[JWT Auth bcrypt]
        Proxy[httpx Proxy]
        SSE[Pseudo-SSE Stream]
    end

    subgraph ingest [Ingestion Pipeline Kafka]
        UP[upload-service :8001]
        PDF[pdf-processing-service]
        EMB[embedding-service]
        WM[weaviate-manager]
        AR[arangodb-updater]
    end

    subgraph query [Query Pipeline]
        QS[query-service :8002]
        DAG[Custom Asyncio Agent DAG]
        LLM[llm-service library mount]
    end

    subgraph storage [Storage Layer 6 Systems]
        WV[(Weaviate vectors)]
        AG[(ArangoDB graph)]
        OS[(OpenSearch BM25)]
        MG[(MongoDB auth/registry)]
        RD[(Redis cache/status)]
        MN[(MinIO PDFs)]
    end

    subgraph obs [Observability Deployed Not Wired]
        PR[Prometheus]
        GR[Grafana]
        LK[Loki/Promtail]
        JG[Jaeger unused]
    end

    UI --> gateway
    API --> gateway
    gateway --> UP
    gateway --> QS
    UP -->|upload_events| PDF
    PDF -->|chunk_events| EMB
    EMB -->|embedding_events| WM
    EMB -->|embedding_events| AR
    QS --> DAG
    DAG --> WV
    DAG --> AG
    DAG -.->|disabled by default| OS
    DAG --> LLM
    WM --> WV
    AR --> AG
    UP --> MN
    UP --> RD
    CR[collection-registry :8003] --> MG
    MEM[memory-service Kafka worker] --> MG
```

### Data Flow Narrative

**Ingestion:** Client uploads PDF → API Gateway proxies to upload-service → SHA-256 dedup via Redis → MinIO storage → 8-stage metadata extraction (spaCy + LLM) → Kafka `upload_events` → pdf-processing-service (Docling HybridChunker) → Kafka `chunk_events` → embedding-service (OpenAI + local fallback) → Kafka `embedding_events` → **parallel fan-out** to weaviate-manager (vector index) and arangodb-updater (graph metadata).

**Query:** Client POST `/query` → query-service → custom 7-agent pipeline (QueryUnderstanding → MetadataRouter → ContentTypeRouter → GraphAugmentedRetrieval + MultimodalRetrieval in parallel → SemanticReranker → ContextAssembler) → sync LLM synthesis → response with provenance metadata.

**Gap:** OpenSearch sparse and ArangoDB graph parallel paths exist in `retrieval_optimizer.py` but are gated on `plan["use_sparse"]` / `plan["use_graph"]` which the active router never sets. **Production path is Weaviate dense search only.**

---

## Strengths

1. **Event-driven ingestion pipeline** — Kafka decoupling enables independent scaling of PDF workers, embedding workers, and indexers. Manual commit on most consumers provides at-least-once semantics.

2. **Docling HybridChunker foundation** — Modern document parsing with structural/title-aware chunking (BGE tokenizer, overlap tokens). Better than naive fixed-size splitting.

3. **Rich metadata extraction pipeline** — upload-service's 8-stage extractor (spaCy NER, LLM enhancement, domain classification) provides a strong foundation for metadata-aware retrieval once wired correctly.

4. **Blue-green collection versioning** — collection-registry with MongoDB transactions for atomic version activation is a production pattern rarely seen in RAG platforms at this maturity level.

5. **Comprehensive observability stack deployed** — Prometheus, Grafana (7 dashboards), Loki, Promtail, Jaeger containers exist. Infrastructure is ready for instrumentation.

6. **Multi-tenant metadata model** — tenant_id propagated through Kafka events, Weaviate properties, and ArangoDB collections. Logical isolation design is present.

7. **Shared library pattern** — `novus-shared` package with logging, metrics, config base classes, and status tracker reduces duplication.

8. **Operational scripts** — `start-system.sh`, `stop-system.sh`, `system-status.sh`, `test-system.sh`, `scale-pdf-workers.sh` provide good DX for single-host deployment.

9. **Security primitives present** — JWT auth, bcrypt password hashing, input validation in query-service, PII redaction hooks in design.

10. **llm-service abstraction** — Multi-provider LLM factory (Azure OAuth2, OpenAI, local) with embedding cache and dimension projection is the right pattern (once fully wired).

---

## Weaknesses

1. **Documentation–implementation gap is severe** — Design doc claims cross-encoder reranking, LangGraph, 95% accuracy, OpenTelemetry tracing, rate limiting, streaming PDF processing. Code contradicts most of these.

2. **Hybrid retrieval disabled in practice** — Sparse and graph parallel retrieval paths exist but are never activated. Fusion is weighted heuristics, not RRF.

3. **Fake agentic layer** — `langgraph==0.6.7` pinned but never imported. Seven "agents" are Python classes in a hand-rolled DAG with no planner, critic, verifier, or reflection.

4. **GraphRAG is metadata enrichment, not true GraphRAG** — Entity extraction is 51 lines of regex. Semantic similarity edges use page proximity, not embedding cosine. No community detection, no hierarchical summaries.

5. **Zero test coverage** — No pytest, no integration tests, no eval harness, no golden datasets. Cannot measure regression.

6. **Sync blocking in async handlers** — `llm.invoke()`, `arango.aql.execute()`, `weaviate near_vector()`, `opensearch.search()` block the event loop throughout query-service.

7. **Security holes** — CORS `*`, tenant_id from client payload (not JWT-bound), no rate limiting, hardcoded credentials in docker-compose, JWT in sessionStorage, Weaviate anonymous access enabled.

8. **Six datastores on one host** — Weaviate + ArangoDB + OpenSearch + MongoDB + Redis + MinIO compete for RAM/CPU on a single Docker Compose host. Operational burden is high.

9. **Config drift** — weaviate-manager defaults 3072 dimensions; embedding-service defaults 1536. Kafka library versions differ across services (`kafka-python-ng` 2.2.2 vs 2.2.3 vs root `kafka-python` 2.0.2).

10. **No CI/CD** — No GitHub Actions, no automated builds, no dependency scanning, no image signing.

11. **Dead code and duplication** — `RouterAgent` never called; `router.py` and `router_v2.py` are near-duplicates; `RateLimiter` class exists but is unused; Redis declared but not used in query-service.

12. **GC-PROD meta-embeddings are a stub** — Disabled by default; graph features are one-hot device flags; training is `asyncio.sleep(0.1)`.

---

## Technical Debt

| Debt Item | Severity | Location | Remediation |
|-----------|----------|----------|-------------|
| LangGraph declared, custom DAG used | High | query-service | Adopt LangGraph or remove dep |
| Hybrid retrieval paths disabled | Critical | query-service/router | Wire RouterAgent or set plan flags |
| Cross-encoder in docs, heuristic in code | High | query-service/agents | Implement or remove from docs |
| Sync LLM/DB in async handlers | High | query-service, memory-service | `asyncio.to_thread` or async clients |
| Config dimension mismatch 3072 vs 1536 | Critical | weaviate-manager, embedding-service | Single source of truth |
| No tests anywhere | Critical | entire repo | pytest + eval harness |
| OTel deps, no instrumentation | Medium | all services | Wire FastAPIInstrumentor |
| Rate limiter class unused | Medium | query-service/security | Implement at gateway |
| Redis unused in query-service | Low | query-service | Wire or remove dep |
| Duplicate router files | Low | query-service/services | Delete router_v2, router_bckup |
| arangodb-updater no shared lib | Low | arangodb-updater/Dockerfile | Install novus-shared |
| llm-service not a compose service | Medium | docker-compose.yaml | Promote or document as library-only |
| Floating `:latest` image tags | High | docker-compose.yaml | Pin digests |
| Hardcoded compose credentials | Critical | docker-compose.yaml | Env/secrets only |
| Full-file upload buffering | Medium | upload-service/main.py | Streaming upload |
| max_file_size not enforced | Medium | upload-service | Enforce in handler |
| OCR disabled in code | Low | pdf-processing-service | Enable or remove from docs |
| Kafka auto_commit=True in arangodb-updater | Medium | arangodb-updater/worker.py | Manual commit |
| No DLQ despite docs | Medium | all Kafka consumers | Implement dead-letter topic |
| Pseudo-SSE streaming | Medium | api-gateway/main.py | True upstream streaming |
| JWT in sessionStorage | Medium | novus-chatbot | HttpOnly cookie or secure storage |

---

## Service-by-Service Review

### 1. api-gateway

| Attribute | Detail |
|-----------|--------|
| **Current responsibilities** | Single entry point; JWT auth (register/login); proxy to upload, query, status, weaviate, datasources, history; pseudo-SSE streaming; MongoDB user store |
| **Architecture issues** | No service mesh; static URL config; pseudo-streaming buffers full response then chunks locally; tenant_id forwarded from client, not bound to JWT |
| **Code quality** | Clean FastAPI structure; good Pydantic models for auth; 732 lines main.py is manageable |
| **Performance bottlenecks** | Full response buffering for SSE; no connection pooling config on httpx client |
| **Scalability** | Single instance; no horizontal scaling config in compose |
| **Dependency problems** | redis in requirements but unused; motor 3.6.0 vs 3.7.1 elsewhere |
| **Security concerns** | CORS `*`; no rate limiting; JWT secret defaults in compose; tenant not enforced |
| **Possible simplifications** | Merge history endpoint into query-service; remove unused weaviate proxy |
| **Modern replacements** | Kong/Traefik for routing (future); keep FastAPI for now on single-host |
| **Suggested redesign** | Add tenant claim to JWT; enforce tenant binding; implement Redis rate limiting; true SSE passthrough; require auth on /upload and /query |
| **New libraries** | slowapi (rate limiting), opentelemetry-instrumentation-fastapi |
| **Migration complexity** | Low |
| **Priority** | P0 (security) |

### 2. upload-service

| Attribute | Detail |
|-----------|--------|
| **Current responsibilities** | PDF upload; SHA-256 dedup; MinIO storage; 8-stage ML metadata extraction; Kafka publish; Redis idempotency |
| **Architecture issues** | Full-file memory read; max_file_size configured but not enforced; CORS `*`; no auth middleware |
| **Code quality** | metadata_extractor.py is 2117 lines — needs decomposition; otherwise well-structured |
| **Performance bottlenecks** | LLM calls in upload path (30-60s per doc); full buffer read |
| **Scalability** | Stateless HTTP; scales horizontally; metadata extraction is CPU/GPU bound |
| **Dependency problems** | Heavy ML stack (torch, transformers, spacy) in upload path; redis 6.4.0 vs 5.2.1 elsewhere |
| **Security concerns** | Extension-only validation; no magic-byte check; no auth; open CORS |
| **Possible simplifications** | Move metadata extraction to async Kafka worker (decouple upload latency from ML) |
| **Modern replacements** | Docling 2.x (already used in pdf-processing); consider LlamaIndex/LlamaParse for complex docs |
| **Suggested redesign** | Accept upload → store → publish event → return 202; metadata extraction as separate Kafka consumer |
| **New libraries** | python-magic (file type validation) |
| **Migration complexity** | Medium |
| **Priority** | P1 |

### 3. pdf-processing-service

| Attribute | Detail |
|-----------|--------|
| **Current responsibilities** | Kafka consumer; MinIO download; Docling HybridChunker; page-range parallelization; chunk dedup; Kafka publish |
| **Architecture issues** | OCR hard-disabled; "streaming" is page-chunk temp files not I/O streaming; MinIO full buffer download |
| **Code quality** | Good strategy pattern for chunking; 879 lines pdf_processor.py is well-organized |
| **Performance bottlenecks** | Docling is CPU-heavy; only pdf-processing has resource limits (6G/4CPU) |
| **Scalability** | Horizontally scalable via Kafka consumer groups; scale-pdf-workers.sh provided |
| **Dependency problems** | torch 2.8.0 + docling 2.51.0 + easyocr (unused) = large image |
| **Security concerns** | Processes untrusted PDFs; no sandboxing |
| **Possible simplifications** | Remove unused easyocr/pypdf deps if not planned |
| **Modern replacements** | Docling 2.x (current); consider Marker for complex layouts; surya OCR for 2026 |
| **Suggested redesign** | Enable OCR path; add contextual chunk enrichment (Anthropic-style prepend); parent-child chunk linking |
| **New libraries** | None required; enable existing Docling OCR |
| **Migration complexity** | Low–Medium |
| **Priority** | P1 |

### 4. embedding-service

| Attribute | Detail |
|-----------|--------|
| **Current responsibilities** | Kafka consumer; OpenAI embedding generation; local SentenceTransformer fallback; Redis cache; dimension projection; optional GC-PROD meta-embeddings |
| **Architecture issues** | GC-PROD disabled and stubbed; content-type routing uses fallback model for tables; no batch API optimization |
| **Code quality** | 1400 lines embedding_generator.py — complex but functional; good fallback chain |
| **Performance bottlenecks** | OpenAI API latency; local model cold start; no GPU utilization in main path |
| **Scalability** | Horizontally scalable; Redis cache shared across workers |
| **Dependency problems** | torch 2.8.0 for GC-PROD stub; celery declared but unused |
| **Security concerns** | API keys via env; no key rotation |
| **Possible simplifications** | Remove GC-PROD until real implementation; remove celery dep |
| **Modern replacements** | OpenAI text-embedding-3-large (3072d) or voyage-3; BGE-M3 for multilingual; Cohere embed-v4 |
| **Suggested redesign** | Upgrade to text-embedding-3-large; add late-interaction ColBERT vectors; batch API; embedding version tracking |
| **New libraries** | voyageai SDK (optional) |
| **Migration complexity** | Medium (dimension migration) |
| **Priority** | P1 |

### 5. weaviate-manager

| Attribute | Detail |
|-----------|--------|
| **Current responsibilities** | Kafka consumer; Weaviate v4 client; schema management; vector indexing; collection resolution via registry |
| **Architecture issues** | Default 3072d vs 1536d embedding config; property-based multi-tenancy not native Weaviate MT; no quantization |
| **Code quality** | Clean client wrapper; good error handling |
| **Performance bottlenecks** | Single Weaviate instance; HNSW efConstruction=200 may be high for dev |
| **Scalability** | Weaviate horizontal scaling requires cluster mode (not in compose) |
| **Dependency problems** | weaviate-client 4.16.9 (current) |
| **Security concerns** | Weaviate anonymous access enabled in compose |
| **Possible simplifications** | Single DocChunk class with metadata filtering (already design decision) |
| **Modern replacements** | Weaviate 1.27+ with native multi-tenancy; Qdrant as alternative |
| **Suggested redesign** | Enable Weaviate native multi-tenancy; add BM25 hybrid inside Weaviate; pin Weaviate version |
| **Migration complexity** | Medium |
| **Priority** | P1 |

### 6. arangodb-updater

| Attribute | Detail |
|-----------|--------|
| **Current responsibilities** | Kafka consumer; graph node/edge creation; metadata collections; regex entity extraction |
| **Architecture issues** | Entity extraction is 51-line regex; semantic similarity is mocked; dual graph models (enhanced + legacy); auto_commit=True |
| **Code quality** | db.py is 713 lines — needs refactoring; kg_updater.py is clean |
| **Performance bottlenecks** | Sync ArangoDB writes; no batch upsert |
| **Scalability** | Single consumer group; parallel with weaviate-manager on same topic |
| **Dependency problems** | Does not install novus-shared; networkx declared but minimal use |
| **Security concerns** | Default password in compose |
| **Possible simplifications** | Consolidate dual graph models into single schema |
| **Modern replacements** | LLM entity/relation extraction via Knowledge Compiler; community detection (Leiden) |
| **Suggested redesign** | LLM-powered entity extraction; real embedding-based similarity edges; provenance graph; temporal versioning |
| **New libraries** | None; use existing llm-service for extraction |
| **Migration complexity** | High |
| **Priority** | P2 |

### 7. collection-registry

| Attribute | Detail |
|-----------|--------|
| **Current responsibilities** | Logical→physical collection mapping; blue-green version activation; MongoDB + Redis cache; REST API |
| **Architecture issues** | None significant — well-designed |
| **Code quality** | Clean; good separation (registry_manager, version_manager) |
| **Performance bottlenecks** | MongoDB single instance |
| **Scalability** | Stateless HTTP; Redis cache reduces DB load |
| **Dependency problems** | None |
| **Security concerns** | No auth on registry endpoints |
| **Possible simplifications** | Could merge into api-gateway or upload-service (not recommended — keep separate) |
| **Modern replacements** | N/A — pattern is sound |
| **Suggested redesign** | Add auth; expose via gateway only |
| **Migration complexity** | Low |
| **Priority** | P2 |

### 8. query-service (Agentic Retrieval Engine)

| Attribute | Detail |
|-----------|--------|
| **Current responsibilities** | Query API; 7-agent pipeline; Weaviate dense retrieval; ArangoDB metadata enrichment; LLM synthesis; input validation |
| **Architecture issues** | Not LangGraph; hybrid paths disabled; sync blocking; in-memory cache not Redis; dead RouterAgent |
| **Code quality** | 6900 lines; well-structured agents but over-engineered for what's delivered |
| **Performance bottlenecks** | Sync LLM invoke; sync DB calls; no connection pool usage; no timeout enforcement |
| **Scalability** | Stateless but blocking limits concurrency |
| **Dependency problems** | langgraph, sentence-transformers, transformers, redis, tenacity, scikit-learn all unused |
| **Security concerns** | Input validator exists but tenant isolation relies on client-supplied tenant_id |
| **Possible simplifications** | Remove unused deps; delete dead router files; wire or remove RouterAgent |
| **Modern replacements** | LangGraph with checkpointing; Pydantic AI; OpenAI Agents SDK |
| **Suggested redesign** | Intelligent Retrieval Planning Engine + Dynamic Execution Engine + Hybrid Intelligence Engine — see Next-Generation Architecture |
| **New libraries** | langgraph (actually use it), langfuse, ragas |
| **Migration complexity** | High |
| **Priority** | P0 |

### 9. memory-service

| Attribute | Detail |
|-----------|--------|
| **Current responsibilities** | Kafka worker; store conversations, feedback, user preferences in MongoDB; TTL cleanup |
| **Architecture issues** | No summarization despite README claims; no semantic/episodic memory; sync Kafka poll in async loop |
| **Code quality** | Simple and clean (512 lines total) |
| **Performance bottlenecks** | Sync Kafka consumer |
| **Scalability** | Single consumer; no partitioning strategy |
| **Dependency problems** | scikit-learn declared but unused |
| **Security concerns** | No encryption at rest for conversations |
| **Possible simplifications** | Could be a module in query-service (not recommended for separation) |
| **Modern replacements** | Mem0, Zep, or custom vector-backed memory |
| **Suggested redesign** | Add conversation summarization; semantic memory retrieval; integrate with query pipeline |
| **Migration complexity** | Medium |
| **Priority** | P2 |

### 10. llm-service (Library)

| Attribute | Detail |
|-----------|--------|
| **Current responsibilities** | Multi-provider LLM factory; embedding provider; cache manager; dimension projector; token manager |
| **Architecture issues** | Not a standalone compose service; volume-mounted into consumers; Python 3.10 vs 3.12 elsewhere |
| **Code quality** | Clean provider pattern; good abstraction |
| **Performance bottlenecks** | Sync invoke path; no streaming wrapper |
| **Scalability** | Library — scales with consumer |
| **Dependency problems** | langchain-openai version mismatch across services |
| **Security concerns** | API keys in env |
| **Possible simplifications** | Promote to HTTP service with LiteLLM proxy |
| **Modern replacements** | LiteLLM gateway; Portkey; OpenRouter |
| **Suggested redesign** | Deploy as LiteLLM proxy service; add model routing, fallback, cost tracking |
| **Migration complexity** | Medium |
| **Priority** | P1 |

### 11. novus-shared (Library)

| Attribute | Detail |
|-----------|--------|
| **Current responsibilities** | Logging, Prometheus metrics, base config, exceptions, status tracker |
| **Architecture issues** | Kafka config defined but no Kafka helpers; not all services install it |
| **Code quality** | Clean, minimal |
| **Suggested redesign** | Expand to include OTel setup, Kafka helpers, shared Pydantic models, tenant middleware |
| **Migration complexity** | Low |
| **Priority** | P1 |

### 12. novus-chatbot (Angular 19 UI)

| Attribute | Detail |
|-----------|--------|
| **Current responsibilities** | Chat UI; auth (login/register); SSE streaming via fetch-event-source; ag-grid data views |
| **Architecture issues** | Hardcoded tenant_id "NOVUS_RAG"; JWT in sessionStorage; demo login bypass; no API proxy in nginx |
| **Code quality** | Modern Angular 19; clean service layer |
| **Security concerns** | sessionStorage XSS risk; demo credentials |
| **Suggested redesign** | Dynamic tenant from JWT; HttpOnly cookie auth; remove demo bypass in production |
| **Migration complexity** | Low |
| **Priority** | P2 |

---

## Library Review

Every significant dependency across the platform, with maintenance status and replacement recommendations.

### Core Framework

| Library | Version(s) | Maintained? | Used? | Recommendation |
|---------|-----------|-------------|-------|----------------|
| **fastapi** | 0.118.0 | Yes (active) | Yes | **Keep** — current, well-maintained |
| **uvicorn** | 0.37.0 | Yes | Yes | **Keep** |
| **pydantic** | 2.11.10 | Yes | Yes | **Keep** — v2 is standard |
| **pydantic-settings** | 2.11.0 | Yes | Yes | **Keep** |
| **gunicorn** | 23.0.0 | Yes | Root only | **Keep** for production WSGI |

### AI/ML Stack

| Library | Version(s) | Maintained? | Used? | Recommendation |
|---------|-----------|-------------|-------|----------------|
| **langchain** | 0.3.27 | Yes (rapid churn) | Partially | **Replace with targeted libs** — use langchain-core + langchain-openai only |
| **langgraph** | 0.6.7 | Yes | **No (query-service)** | **Use it or remove** — pinned but never imported |
| **langchain-openai** | 0.2.14 / 0.3.0 | Yes | Yes | **Pin single version** across all services |
| **langchain-community** | 0.3.29 | Yes | Minimal | **Remove** if unused |
| **openai** | 1.107.0 | Yes | Yes | **Keep** — or route through LiteLLM |
| **sentence-transformers** | 5.1.0 | Yes | embedding-service only | **Keep** for local fallback; remove from query-service |
| **transformers** | 4.56.1 / >=4.35 | Yes | upload, embedding | **Pin single version** |
| **torch** | 2.8.0 / >=2.1 | Yes | upload, embedding, pdf | **Consider CPU-only** build for non-GPU hosts |
| **docling** | 2.51.0 | Yes (IBM) | pdf-processing | **Keep and upgrade** |
| **spacy** | >=3.7,<3.8 | Yes | upload-service | **Keep** for NER |
| **scikit-learn** | 1.7.2 | Yes | **Unused** in query, memory | **Remove** unused deps |
| **tiktoken** | 0.11.0 | Yes | Yes | **Keep** |

### Database Clients

| Library | Version(s) | Maintained? | Used? | Recommendation |
|---------|-----------|-------------|-------|----------------|
| **weaviate-client** | 4.16.9 | Yes | query, weaviate-manager | **Keep** — primary vector + hybrid search |
| **python-arango** | 8.2.2 | Yes | query, arangodb-updater | **Keep** — primary knowledge graph |
| **opensearch-py** | 2.7.1 | Yes | query-service | **Deprecate** — replace with Weaviate native hybrid |
| **motor/pymongo** | 3.6.0/3.7.1, 4.14.1 | Yes | gateway, registry, memory | **Keep** — auth, registry, memory |
| **redis** | 5.2.1 / 6.4.0 | Yes | Multiple | **Pin single version** (6.x) |

### Messaging

| Library | Version(s) | Maintained? | Used? | Recommendation |
|---------|-----------|-------------|-------|----------------|
| **kafka-python-ng** | 2.2.2 / 2.2.3 | Yes (fork) | All workers | **Keep** but pin 2.2.3 everywhere |
| **kafka-python** | 2.0.2 | Stale (root) | Root only | **Remove** from root requirements |
| **celery** | 5.5.3 | Yes | **Unused** | **Remove** — Kafka handles async |
| **confluent-kafka** | — | Yes | Not used | **Consider** for production (librdkafka) |

### Observability

| Library | Version(s) | Maintained? | Used? | Recommendation |
|---------|-----------|-------------|-------|----------------|
| **prometheus-fastapi-instrumentator** | 7.1.0 | Yes | upload, registry | **Add to all HTTP services** |
| **prometheus-client** | 0.22.1 | Yes | workers | **Keep** |
| **opentelemetry-api/sdk** | 1.24.0 | Yes | **Not wired** | **Wire instrumentation** in all services |
| **opentelemetry-instrumentation-fastapi** | 0.45b0 | Yes | **Not wired** | **Add** |

### Missing Libraries (Recommended Additions)

| Library | Purpose | Why |
|---------|---------|-----|
| **litellm** | LLM gateway/proxy | Unified model routing, fallback, cost tracking |
| **langfuse** | LLM observability | Prompt tracing, eval, cost per tenant |
| **ragas** | RAG evaluation | Automated retrieval/generation quality metrics |
| **promptfoo** | Prompt testing | Regression testing for prompts |
| **slowapi** | Rate limiting | FastAPI-native rate limiting |
| **uv** | Package manager | 10-100x faster than pip; workspace monorepo support |
| **ruff** | Linter/formatter | Replace black+flake8; 10-100x faster |
| **rerankers** | Late interaction | Production reranking beyond cross-encoder |

---

## Database Review

### Current State: Six Datastores on One Host

| Database | Role | Version in Compose | RAM Estimate | Issues |
|----------|------|-------------------|--------------|--------|
| Weaviate | Vector search | `:latest` (floating) | 2–4 GB | Anonymous access; no native MT; dimension drift |
| ArangoDB | Knowledge graph | `:latest` (floating) | 1–2 GB | Regex entities; dual schema models |
| OpenSearch | BM25 sparse | 2.11.1 (pinned) | 1–2 GB | Security disabled; path unused in query |
| MongoDB | Auth, registry, memory | 8.0.13 (pinned) | 0.5–1 GB | Default credentials |
| Redis | Cache, status, idempotency | `:latest` (floating) | 0.2–0.5 GB | Underutilized in query-service |
| MinIO | Object storage | `:latest` (floating) | 0.2 GB | Default credentials |

**Total estimated RAM for storage alone: 5–10 GB** on a single host requiring 16 GB minimum.

### Comparison Matrix (2026)

| Criterion | Weaviate | ArangoDB | Qdrant | Milvus | pgvector | OpenSearch | Neo4j | Pinecone |
|-----------|----------|----------|--------|--------|----------|------------|-------|----------|
| **Vector perf** | Excellent | Good | Excellent | Excellent | Good (pgvectorscale) | Good | N/A | Excellent |
| **Graph capability** | Limited | Excellent | None | None | AGE extension | None | Excellent | None |
| **Hybrid search** | Native BM25+vector | Filter+vector | Native sparse+dense | Sparse+dense | tsvector+vector | Native BM25 | N/A | Metadata filter |
| **Multi-tenancy** | Native (1.24+) | Collection-level | Native partitions | Partitions | Schema/RLS | Index-level | Database-level | Native |
| **Horizontal scaling** | Cluster mode | SmartGraphs | Cluster | Distributed | Read replicas | Cluster | Causal cluster | Managed |
| **Single-host Compose** | Good | Good | Excellent | Heavy | Excellent | Moderate | Moderate | N/A (cloud) |
| **Ops complexity** | Medium | Medium | Low | High | Low | Medium | Medium | None (managed) |
| **Cost (self-hosted)** | Free OSS | Free OSS | Free OSS | Free OSS | Free OSS | Free OSS | Free (CE) | $$$$ |
| **GraphRAG fit** | Low | High | Low | Low | Medium (AGE) | Low | Highest | Low |
| **Filtering** | Excellent | Good | Excellent | Good | SQL (best) | Good | Cypher | Good |
| **2026 maturity** | Production | Production | Production | Production | Production | Production | Production | Production |

### Track A: Weaviate + ArangoDB (Selected Strategy)

Novus will **retain and optimize** its dual-database architecture. Weaviate remains the vector and hybrid search engine; ArangoDB remains the knowledge graph store. OpenSearch will be eliminated once Weaviate native hybrid search is verified. MongoDB, Redis, and MinIO retain their current roles.

**What changes:**
- Enable Weaviate native hybrid search (BM25 + vector) → **eliminate OpenSearch**
- Enable Weaviate native multi-tenancy → proper tenant isolation
- Pin Weaviate to 1.27.x, ArangoDB to 3.12.x with digests
- Fix dimension config to single source of truth (1536 or 3072)
- Wire hybrid retrieval paths in query-service via Hybrid Intelligence Engine
- Upgrade entity extraction to LLM-powered Knowledge Compiler output (keep ArangoDB)
- Enable Weaviate and ArangoDB authentication
- Consolidate dual ArangoDB graph schemas into single canonical model
- Store entity embedding references in ArangoDB (cross-ref to Weaviate chunk IDs)

**Pros:** Minimal migration risk; preserves existing data and graph investments; ArangoDB excels at multi-hop GraphRAG; Weaviate excels at vector + hybrid filtering; no datastore rewrite.

**Cons:** Still 5 datastore containers (Weaviate, ArangoDB, MongoDB, Redis, MinIO); dual-database sync via Kafka fan-out must remain reliable.

**Estimated effort:** 4–6 weeks | **Risk:** Low–Medium

### Recommendation

**Track A (Weaviate + ArangoDB) is the selected datastore strategy.** Novus is graph-heavy by design — enterprise technical documentation, device/configuration entities, bug IDs, and multi-hop troubleshooting queries require ArangoDB's native graph traversal. Weaviate provides best-in-class vector search with native hybrid BM25 fusion, eliminating the need for a separate OpenSearch container.

**Optimization priorities:**
1. Eliminate OpenSearch → Weaviate hybrid (saves ~1–2 GB RAM)
2. Enable Weaviate native multi-tenancy
3. Unify ArangoDB graph schema (retire legacy dynamic collections)
4. Cross-link Weaviate chunk IDs ↔ ArangoDB chunk_metadata nodes

The comparison matrix above remains useful for understanding why alternatives (Qdrant, pgvector, Neo4j, Pinecone) were evaluated but not selected for this platform's graph-heavy enterprise retrieval use case.

---

## GraphRAG Review

### Current Graph Architecture

```
ArangoDB Collections:
├── document_metadata, chunk_metadata, summary_metadata, relationship_metadata
├── nodes_{topic}_{device}_{version}  (legacy dynamic graph)
└── edges_{topic}_{device}_{version}  (legacy dynamic graph)
```

**Entity extraction:** 51-line regex — device patterns, error codes, protocol keywords.

**Relationships:** Heuristic triples + mocked semantic similarity (page proximity, NOT embedding cosine).

**Embeddings in graph:** NOT stored — only weaviate_id references.

### Recommended GraphRAG Redesign (Hierarchical — Track A)

Aligned with **Hierarchical GraphRAG** (Next-Generation Architecture §4) and **Knowledge Compiler** (§5):

1. **LLM entity extraction** via Knowledge Compiler — replaces 51-line regex; structured Pydantic output stored in ArangoDB
2. **Community detection** — Leiden algorithm; LLM summaries per community in ArangoDB `community_summary` collection
3. **Hierarchical retrieval levels** — Enterprise → Domain → Community → Entity → Chunk; Intelligent Retrieval Planning Engine selects level per query type
4. **Dual-mode retrieval** — local (entity subgraph in ArangoDB) + global (community/enterprise summaries in ArangoDB)
5. **Cross-store linking** — ArangoDB nodes store `weaviate_id` for drill-down from summary to vector chunk
6. **Agent-driven traversal** — Hybrid Intelligence Engine executes planner-directed multi-hop AQL
7. **Provenance graph** — citation traces: answer → chunk (Weaviate) → entity (ArangoDB) → document → upload
8. **Temporal support** — Knowledge Freshness Engine metadata on edges/nodes; filter by version and approval status
9. **Unified graph schema** — retire legacy dynamic collections; single canonical schema with tenant_id partitioning

```mermaid
flowchart TB
    subgraph ingest [Knowledge Compiler Graph Build]
        DOC[Document] --> CHUNK[Chunks Weaviate]
        CHUNK --> KC[Knowledge Compiler]
        KC --> ENTITY[Entity Nodes ArangoDB]
        KC --> REL[Typed Relations]
        ENTITY --> COMMUNITY[Community Detection Leiden]
        COMMUNITY --> SUMMARY[Hierarchical Summaries]
    end

    subgraph query [Hierarchical GraphRAG Query]
        Q[User Query] --> IRP[Intelligent Retrieval Planning Engine]
        IRP --> LEVEL{Retrieval Level}
        LEVEL -->|factual| ENTITY
        LEVEL -->|troubleshooting| CHUNK
        LEVEL -->|architecture| COMMUNITY
        LEVEL -->|executive| SUMMARY
        ENTITY --> TRAVERSE[Multi-hop ArangoDB]
        CHUNK --> DENSE[Weaviate Dense]
        COMMUNITY --> GLOBAL[Community Summary]
        TRAVERSE --> FUSION[RRF Fusion]
        DENSE --> FUSION
        GLOBAL --> FUSION
        FUSION --> SYNTH[LLM Synthesis with citations]
    end
```

---

## Agentic Query System Review

### Current vs Target Architecture

The current seven-agent fixed DAG (`AgentPipelineManager`) should be **replaced entirely** by the **Intelligent Retrieval Planning Engine + Dynamic Execution Engine** pattern (see Next-Generation Architecture Recommendations). Individual "agents" become **executors** invoked dynamically per query — not a fixed pipeline.

| Capability | Current | Target (2026+) | Priority |
|------------|---------|----------------|----------|
| **Query analysis** | QueryUnderstandingAgent (regex + optional LLM rewrite) | Intent Analysis → Intelligent Retrieval Planning Engine | P0 |
| **Retrieval orchestration** | GraphAugmentedRetrieval + MultimodalRetrieval (Weaviate dense only) | Hybrid Intelligence Engine (Weaviate + ArangoDB per plan) | P0 |
| **Execution model** | Fixed 7-agent DAG with complexity thresholds | Dynamic Execution Graph (LangGraph, runtime-built) | P0 |
| **Graph reasoning** | Partial AQL; disabled by default | ArangoDB hierarchical traversal via plan | P1 |
| **Fusion** | Weighted heuristic dedup | RRF Fusion Engine | P0 |
| **Reranking** | SemanticReranker (7-factor heuristic) | Cross-encoder rerank | P0 |
| **Reasoning** | Direct LLM synthesis | Reasoning Engine with CoT | P1 |
| **Verification** | None | Verification Engine (NLI grounding) | P0 |
| **Self-correction** | None | Critic Agent → re-plan (max 2 loops) | P1 |
| **Citations** | Basic provenance metadata | Citation Generator with inline references | P1 |
| **Memory** | memory-service (conversation store only) | Retrieval Memory (learns paths, feeds planner) | P2 |
| **Evaluation** | RAG status monitor only | Retrieval Evaluation Engine (production metrics) | P0 |
| **Freshness** | None | Knowledge Freshness Engine | P2 |
| **Caching** | In-memory dict | Multi-Level Semantic Cache (Redis) | P1 |

### Orchestration: LangGraph Dynamic Execution Engine (Recommended)

Already pinned at 0.6.7 but unused. LangGraph provides dynamic graph construction, checkpointing, conditional edges driven by ExecutionPlan, streaming, and LangGraph Studio for debugging.

**Replace:** `pipeline_orchestrator.py` AgentPipelineManager, dead `RouterAgent`, duplicate router files.

**Target flow:** Intent Analysis → Planning Engine → Dynamic Execution Graph → Hybrid Intelligence Engine → RRF Fusion → Cross-encoder Rerank → Reasoning → Verification → (Pass: Citation | Fail: Critic → re-plan) → Retrieval Memory

---

## RAG Improvements

### Ingestion Modernization

| Stage | Current | Recommended | Impact |
|-------|---------|-------------|--------|
| Chunking | Docling HybridChunker | + Contextual enrichment; parent-child linking | High |
| Chunking | Fixed max_tokens | + Adaptive by content type; late chunking | Medium |
| Metadata | spaCy NER | + LLM structured entity/relation extraction | High |
| Embedding | Single vector per chunk | + Multi-vector (ColBERT + dense summary) | High |
| Versioning | Blue-green collections | + Incremental diff-based re-indexing | Medium |

### Retrieval Modernization

| Stage | Current | Recommended | Impact |
|-------|---------|-------------|--------|
| Query transform | Optional LLM rewrite | HyDE + query decomposition | High |
| Dense | Weaviate near_vector | Multi-vector ColBERT late interaction | High |
| Sparse | OpenSearch (disabled) | Weaviate BM25 hybrid or SPLADE | High |
| Graph | Fixed AQL | Agent-planned multi-hop traversal | High |
| Fusion | Weighted dedup | Reciprocal Rank Fusion (k=60) | High |
| Reranking | Heuristic 7-factor | Cross-encoder or Cohere rerank-v3 | Critical |
| Context | Top-N truncation | Small-to-big + LLM compression | High |
| Verification | None | NLI grounding check | Critical |
| Self-RAG | None | Retrieval grading → re-retrieval | High |
| Evaluation | None | Ragas + golden dataset regression | Critical |

### Target Retrieval Pipeline

```
Query → Planner → Query Transform (HyDE)
      → Parallel: Dense (top-50) + Sparse (top-50) + Graph (top-20)
      → RRF Fusion (top-30) → Cross-encoder Rerank (top-10)
      → Small-to-big Expansion → Context Compression
      → Reasoner (CoT) → Verifier → Citation Agent → Response
                                    ↓ (fail)
                              Critic → re-retrieve (max 2 loops)
```

---

## Security Improvements

| Area | Current | Risk | Recommendation | Priority |
|------|---------|------|----------------|----------|
| Secrets | Default credentials in compose | Critical | Remove defaults; Docker secrets | P0 |
| Tenant isolation | Client-supplied tenant_id | Critical | Bind to JWT claim at gateway | P0 |
| CORS | `allow_origins=["*"]` | High | Restrict to known origins | P0 |
| Rate limiting | Not implemented | High | Redis-backed slowapi at gateway | P0 |
| Weaviate | Anonymous access | High | Enable API key auth | P0 |
| Data leakage | No cross-tenant validation | Critical | Enforce tenant filter in ALL DB queries | P0 |
| Prompt injection | Basic validator | Medium | NeMo Guardrails or LlamaGuard | P1 |
| JWT storage | sessionStorage | Medium | HttpOnly Secure cookie | P1 |
| OpenSearch | Security disabled | High | Enable or remove | P1 |
| Supply chain | No scanning | Medium | pip-audit + trivy in CI | P1 |
| Audit logs | Not implemented | Medium | Immutable audit log for data access | P2 |

---

## Scalability Improvements

**Single-host constraints:** 27 containers, 6 DBs, Kafka single broker, no resource limits on most services.

| Improvement | Impact | Effort |
|-------------|--------|--------|
| Pin all image digests | Stability | Low |
| Add healthchecks to all compose services | Reliability | Low |
| Set memory limits on all services | Prevent OOM | Low |
| Eliminate OpenSearch (Weaviate hybrid) | 1–2 GB RAM saved | Low |
| Scale PDF/embedding workers | Throughput | Low |
| Wire connection pooling | Query concurrency | Medium |
| Replace sync Kafka with aiokafka | Worker throughput | Medium |

**Scale-out appendix (future):** Kubernetes + Helm, Redpanda, Weaviate/Qdrant cluster, HPA for stateless services.

---

## Performance Improvements

| Bottleneck | Fix | Expected Gain |
|------------|-----|---------------|
| Sync LLM in async handler | `llm.ainvoke()` or `asyncio.to_thread()` | 3-5x concurrency |
| Sync DB calls | Async clients or thread pool | 2-3x concurrency |
| No connection pooling | Wire `db_pool.py` | 30% latency reduction |
| In-memory cache (not Redis) | Redis with tenant-scoped keys | Shared cache across replicas |
| Full-file upload buffer | Streaming upload to MinIO | Memory proportional to chunk |
| No batch embedding API | OpenAI batch API for ingestion | 50% embedding cost |
| No query timeout | `asyncio.wait_for()` 30s | Prevent hung queries |
| Worker metrics commented out | Enable Pushgateway | Observability |

---

## AI Improvements

### Embedding Strategy

| Aspect | Current | Recommended |
|--------|---------|-------------|
| Primary | text-embedding-3-small (1536d) | text-embedding-3-large (3072d) or voyage-3 |
| Fallback | all-mpnet-base-v2 (768d) | BGE-M3 (multilingual, 1024d) |
| Reranker | Heuristic / stub | Cohere rerank-v3 or ms-marco-MiniLM-L-6-v2 |
| Late interaction | None | ColBERT v2 token-level |
| Caching | Redis in embedding only | Shared Redis across query + embedding |
| Versioning | None | Model version in metadata; re-embed on change |

### LLM Strategy

| Aspect | Current | Recommended |
|--------|---------|-------------|
| Abstraction | llm-service library | LiteLLM proxy service |
| Routing | Single model | Route by complexity: mini → 4o → o3 |
| Fallback | Failure → None | Azure → OpenAI → local chain |
| Prompt mgmt | Hardcoded strings | Langfuse prompt registry |
| Structured output | None | Pydantic via `with_structured_output()` |
| Streaming | Disabled | LangGraph streaming + SSE passthrough |
| Cost | None | Token budgeting per tenant via LiteLLM |

---

## Code Quality Improvements

| Area | Current | Recommendation |
|------|---------|----------------|
| Packaging | Per-service requirements.txt | uv workspace with pyproject.toml |
| Python | 3.12 / 3.10 mixed | Standardize 3.12+ |
| Typing | Partial Dict[str, Any] | TypedDict for agent state |
| Linting | None | ruff in pre-commit |
| Dead code | RouterAgent, router_v2, unused deps | Delete in cleanup sprint |
| Async | Sync in async functions | Audit + enforce via ruff |
| File size | 2117-line metadata_extractor.py | Decompose to <500 lines each |

---

## Infrastructure Improvements

| Area | Current | Recommended |
|------|---------|-------------|
| Image tags | 6 floating `:latest` | Pin versions + SHA256 digests |
| Healthchecks | Dockerfile only | Compose healthchecks + service_healthy |
| Resource limits | pdf-processing only | Limits on all services |
| Non-root | arangodb-updater, llm-service missing | Add to all Dockerfiles |
| Multi-stage builds | chatbot only | Add to Python services (40-60% smaller) |
| Secrets | Hardcoded in compose | Docker secrets or validated env_file |

---

## Deployment Improvements

| Area | Current | Recommended |
|------|---------|-------------|
| CI/CD | None | GitHub Actions: lint → test → build → scan → push |
| Startup | depends_on: service_started | depends_on: service_healthy |
| Backup | Manual | Automated to MinIO on schedule |
| DR | None | Runbook: restore from MinIO + Kafka offset reset |

**CI/CD pipeline:** Push → ruff → pytest → pip-audit → trivy → build → Ragas eval gate → deploy

---

## Observability Improvements

| Pillar | Gap | Recommendation |
|--------|-----|----------------|
| Metrics | Workers not scraped | Pushgateway for Kafka workers |
| Tracing | Zero app instrumentation | OTel SDK → Jaeger via OTLP |
| Logging | Unstructured in some services | JSON structured + trace_id |
| LLM obs | None | Langfuse for prompt/cost/eval tracing |
| Eval | None | Ragas offline + promptfoo regression |

---

## Cost Optimization

| Area | Optimization | Savings |
|------|-------------|---------|
| Embeddings | Batch API + cache | 40-60% |
| LLM | Route simple to cached/mini | 30-50% |
| Infrastructure | Eliminate OpenSearch; Weaviate hybrid | 1–2 GB RAM |
| Upload LLM | Batch metadata extraction | 50% |
| Images | Multi-stage CPU-only torch | 30% storage |
| Kafka | Redpanda for single-host | 50% Kafka RAM |


## Recommended Future Architecture

Novus evolves into an **Enterprise Hybrid Agentic RAG Tool** — the most intelligent enterprise knowledge retrieval engine possible, purpose-built for accurate, explainable, scalable retrieval over complex technical documentation and knowledge graphs. It is **not** an AI Platform, Agent Development Platform, or generic agent framework.

### Target Architecture Overview

```mermaid
flowchart TB
    subgraph client [Client Layer]
        UI[Novus Chat Angular 19]
        API[External API Clients]
    end

    subgraph gateway [API Gateway :8000]
        AUTH[JWT + Tenant Binding]
        RL[Redis Rate Limiter]
        PROXY[httpx Proxy + True SSE]
    end

    subgraph ingest [Knowledge Ingestion]
        UP[upload-service]
        PDF[pdf-processing-service]
        KC[Knowledge Compiler]
        EMB[embedding-service Adaptive]
        WM[weaviate-manager]
        AR[arangodb-updater]
        KV[Knowledge Validator]
    end

    subgraph query [Intelligent Query Engine]
        IRP[Intelligent Retrieval Planning Engine]
        DEE[Dynamic Execution Engine]
        HIE[Hybrid Intelligence Engine]
        VER[Verification Engine]
        CITE[Citation Generator]
    end

    subgraph llm [AI Optimization Layer]
        OPT[LLM Optimization Layer]
        LITELLM[LiteLLM Proxy]
        LANGFUSE[Langfuse Tracing]
    end

    subgraph storage [Storage Layer Track A]
        WV[(Weaviate Hybrid Vector)]
        AG[(ArangoDB Knowledge Graph)]
        MG[(MongoDB Auth Registry Memory)]
        RD[(Redis Multi-Level Cache)]
        MN[(MinIO Documents)]
    end

    subgraph bus [Knowledge Event Bus]
        KAFKA[Kafka Extended Events]
    end

    subgraph obs [Observability]
        REE[Retrieval Evaluation Engine]
        OTEL[OpenTelemetry]
        PR[Prometheus Grafana]
        LF[Langfuse]
    end

    UI --> gateway
    API --> gateway
    gateway --> UP
    gateway --> IRP
    UP --> PDF --> KC
    KC --> EMB
    EMB --> WM
    EMB --> AR
    WM --> WV
    AR --> AG
    KC --> KV
    IRP --> DEE
    DEE --> HIE
    HIE --> WV
    HIE --> AG
    HIE --> VER
    VER --> CITE
    IRP --> OPT
    OPT --> LITELLM
    LITELLM --> LANGFUSE
    UP --> MN
    ingest --> KAFKA
    query --> KAFKA
    REE --> PR
    OTEL --> PR
```

**Key architectural shifts (Track A — Weaviate + ArangoDB):**
1. **Fixed agent pipeline → Intelligent Retrieval Planning Engine** with per-query dynamic execution graphs
2. **Chunk-only storage → Multi-Layer Enterprise Knowledge Architecture** (documents → chunks → entities → communities → summaries)
3. **Ingestion pipeline → Knowledge Compiler** producing structured enterprise knowledge before indexing
4. **OpenSearch eliminated** — Weaviate native hybrid BM25 + vector search
5. **Conversation memory → Retrieval Memory** that learns successful retrieval paths
6. **Offline-only eval → Production Retrieval Evaluation Engine** with continuous quality metrics
7. **Single embedding model → Adaptive Embedding Strategy** by content type
8. **Direct LLM calls → AI Optimization Layer** (routing, budgeting, prompt optimization)
9. **Ingestion Kafka → Knowledge Event Bus** for full knowledge lifecycle events
10. **Custom DAG → Dynamic Execution Engine** built on LangGraph with runtime-generated execution graphs

---

## Next-Generation Architecture Recommendations (2026+)

This chapter defines the unified vision for evolving Novus beyond incremental fixes. These recommendations complement the existing review conclusions and should be read as **one cohesive architecture**, not independent ideas.

### Vision

Novus should evolve from a **Hybrid Agentic RAG implementation** into an **Enterprise Intelligent Knowledge Retrieval Tool** capable of dynamically selecting the optimal retrieval and reasoning strategy for every query.

Rather than executing a fixed sequence of retrieval agents, the system should build an **adaptive execution plan** that determines how information should be retrieved, fused, validated, and synthesized.

The objective is **not** to become an Agent Development Platform, but to become the most intelligent enterprise knowledge retrieval engine possible.

---

### 1. Intelligent Retrieval Planning Engine

The current design recommends Planner, Retriever, Graph Agent, Verifier, and Critic agents. This can be significantly improved.

**Current:**
```text
Query → Planner → Retriever → (fixed steps)
```

**Recommended:**
```text
User Query
    ↓
Intent Analysis
    ↓
Intelligent Retrieval Planning Engine
    ↓
Execution Plan (per-query, unique)
    ↓
Dynamic Execution Graph
```

The planner analyzes each query and dynamically constructs an execution strategy, determining:

- Whether vector search is required
- Whether graph traversal is required (ArangoDB)
- Whether metadata filtering is required
- Whether keyword/BM25 search is beneficial (Weaviate hybrid)
- Whether memory retrieval should participate
- Whether external tools are required (future)
- Whether multi-hop reasoning is necessary
- Whether query decomposition is required
- Whether verification should be enabled

**Example execution plan:**

```text
User: Show all SD-WAN edge devices affected by bug CSCxx12345.

Execution Plan:
  ✓ Metadata Search (device, bug ID filters)
  ✓ Graph Traversal (ArangoDB: bug → device → version)
  ✓ Version Filtering
  ✓ Dense Retrieval (Weaviate)
  ✓ Cross-Encoder Rerank
  ✓ Citation
  ✗ Memory Retrieval
  ✗ Internet Search
```

Each query generates its own execution strategy. Implementation: LangGraph with conditional edges driven by planner output schema (Pydantic `ExecutionPlan` model).

---

### 2. Dynamic Execution Engine

Rather than a fixed agent pipeline, the Query Service executes a **dynamically generated execution graph** at runtime.

**Current:**
```text
Planner → Retriever → Reasoner → Response
```

**Recommended:**
```text
Planner
    ↓
Execution Graph Builder
    ↓
Parallel Retrieval Executors
    ├── Dense Retrieval (Weaviate)
    ├── Sparse Retrieval (Weaviate BM25 hybrid)
    ├── Graph Traversal (ArangoDB)
    ├── Metadata Retrieval (Weaviate filters + ArangoDB inventory)
    ├── Memory Retrieval (Retrieval Memory)
    ├── SQL Retrieval (Future)
    └── Tool Execution (Future)
    ↓
Fusion Engine (RRF)
    ↓
Context Optimizer
    ↓
Reasoning Engine
    ↓
Verification Engine
    ↓
Citation Generator
    ↓
Response
```

The execution graph is created at runtime based on the Intelligent Retrieval Planning Engine output. LangGraph's `StateGraph` with dynamic node insertion supports this pattern. Replace the current hand-rolled `AgentPipelineManager` in `pipeline_orchestrator.py`.

---

### 3. Multi-Layer Enterprise Knowledge Architecture

Current architecture stores chunks in Weaviate and entities in ArangoDB as flat structures. Knowledge should be represented across **progressive semantic layers**:

```text
Raw Documents (MinIO)
    ↓
Chunks (Weaviate vectors)
    ↓
Entities (ArangoDB nodes)
    ↓
Relationships (ArangoDB edges)
    ↓
Communities (ArangoDB community nodes)
    ↓
Knowledge Summaries (ArangoDB summary nodes)
    ↓
Reasoning Knowledge (derived insights)
    ↓
Enterprise Knowledge (domain-level summaries)
```

Each layer represents progressively richer enterprise knowledge. The Retrieval Planning Engine selects the appropriate layer(s) for each query — factual queries hit chunks, architecture questions hit community summaries, executive queries hit enterprise summaries.

**Storage mapping (Track A):**
- Layers 1–2: Weaviate (`DocChunk` collections with metadata)
- Layers 3–8: ArangoDB (unified graph schema with typed node collections)

---

### 4. Hierarchical GraphRAG

Enhance Microsoft GraphRAG community detection with **hierarchical retrieval levels**:

```text
Enterprise
    ↓
Domain (e.g., SD-WAN, Routing, Security)
    ↓
Community (Leiden-detected entity clusters)
    ↓
Entity Cluster
    ↓
Entity
    ↓
Chunk (Weaviate)
    ↓
Paragraph
```

The Retrieval Planner determines the appropriate retrieval level:

| Query Type | Retrieval Level | Store |
|------------|----------------|-------|
| Simple factual ("What is BGP hold-time?") | Entity → Chunk | ArangoDB → Weaviate |
| Troubleshooting ("Device X failing after upgrade") | Chunk + Graph traversal | Weaviate + ArangoDB |
| Architecture ("How does SD-WAN overlay work?") | Community Summary | ArangoDB |
| Executive ("Summarize security posture") | Enterprise Summary | ArangoDB |

This significantly reduces unnecessary retrieval while improving reasoning quality. Community summaries stored in ArangoDB `community_summary` collection; linked to Weaviate chunk IDs for citation drill-down.

---

### 5. Knowledge Compiler

Replace the current linear ingestion path with a dedicated **Knowledge Compiler** that transforms raw documents into structured enterprise knowledge before indexing.

**Current:**
```text
PDF → Chunking → Embedding → Index
```

**Recommended:**
```text
Document (MinIO)
    ↓
Parser (Docling + OCR)
    ↓
Knowledge Compiler
    ├── Entity Extraction (LLM structured output)
    ├── Relationship Extraction
    ├── Procedure Extraction
    ├── Configuration Extraction
    ├── Command Extraction (CLI/API)
    ├── Policy Extraction
    └── Table/Schema Extraction
    ↓
Knowledge Graph (ArangoDB)
    ↓
Adaptive Embeddings (Weaviate)
    ↓
Knowledge Validation
    ↓
Knowledge Event Bus (Kafka)
```

Implement as an evolution of `arangodb-updater` + `upload-service/metadata_extractor.py`, orchestrated via Kafka between pdf-processing and embedding stages. The Knowledge Compiler is the single transformation stage that produces both graph nodes/edges and enriched chunk metadata.

---

### 6. Retrieval Memory

Extend beyond conversation history (current `memory-service`) to **Retrieval Memory** that continuously learns retrieval behavior:

**Store:**
- Successful retrieval paths (which strategies worked for similar queries)
- Retrieved chunks that led to positive feedback
- Frequently selected documents and entities
- Failed retrieval attempts and corrections
- Hallucination corrections from Verifier/Critic loops
- User feedback signals
- Retrieval confidence scores per query pattern

**Use:** The Intelligent Retrieval Planning Engine consults Retrieval Memory when constructing execution plans — similar past queries inform strategy selection. Store in MongoDB (`retrieval_memory` collection) with Redis hot cache; optional vector index in Weaviate for semantic similarity over past query patterns.

---

### 7. Knowledge Freshness Engine

Enterprise documentation changes continuously. Each indexed document maintains freshness metadata:

```text
Freshness Score        — computed from document age + update frequency
Confidence Score       — extraction/validation quality
Document Age           — time since last ingestion
Document Version       — semantic version from source
Superseded Flag        — replaced by newer version
Last Validation        — timestamp of last quality check
Source Reliability     — publisher trust tier
Approval Status        — draft / approved / deprecated
```

Store in ArangoDB `document_metadata` and Weaviate chunk properties. The Retrieval Planning Engine prioritizes fresh, trusted knowledge — boosting recent approved documents, penalizing superseded or deprecated content.

---

### 8. Multi-Level Semantic Cache

Replace process-local dict caching (current query-service) with layered Redis caching:

```text
Exact Cache          — hash(query + tenant_id) → full response
    ↓ miss
Semantic Cache       — embedding similarity > 0.95 → cached response
    ↓ miss
Retrieval Cache      — hash(query + plan) → fused retrieval results
    ↓ miss
Prompt Cache         — hash(context + prompt_template) → LLM response prefix
    ↓ miss
Response Cache       — full LLM response for repeat queries
```

Significantly reduces latency and LLM cost. Implement in `novus-shared` cache module; wire into query-service and LiteLLM proxy.

---

### 9. Retrieval Evaluation Engine

Beyond offline Ragas/promptfoo, introduce **continuous production evaluation**:

| Metric | Purpose |
|--------|---------|
| Recall@K, Precision@K | Retrieval quality |
| MRR, NDCG | Ranking quality |
| Faithfulness, Groundedness | Answer quality |
| Citation Accuracy | Explainability |
| Hallucination Rate | Safety |
| Retrieval Latency | Performance |
| Agent Success Rate | Pipeline reliability |
| Graph Usage Rate | GraphRAG adoption |
| Planner Accuracy | Plan vs. optimal strategy |
| Token Usage, Cost per Query | Cost optimization |

Surface through Grafana dashboards (extend existing 7 dashboards). Feed Retrieval Memory with failure signals. Ragas runs offline in CI; production engine runs sampling-based eval on live traffic.

---

### 10. Adaptive Embedding Strategy

Replace single embedding model per chunk with **content-type-specialized embeddings**:

| Content Type | Embedding Model | Store |
|-------------|----------------|-------|
| Document prose | text-embedding-3-large | Weaviate |
| Configuration snippets | text-embedding-3-large (or code-specialized) | Weaviate |
| CLI commands | Code-specialized (e.g., voyage-code-2) | Weaviate |
| Procedures/steps | text-embedding-3-large | Weaviate |
| Tables | Table-aware embedding | Weaviate |
| Images/diagrams | CLIP or multimodal embedding | Weaviate (future) |

The Retrieval Planning Engine selects the appropriate embedding space during retrieval. Implement in `embedding-service` with content-type routing (partially exists today but underutilized). Store `embedding_model` and `content_type` as Weaviate properties for filtered search.

---

### 11. AI Optimization Layer

Rather than invoking the LLM directly, introduce an optimization layer:

```text
Planner
    ↓
LLM Optimization Layer
    ├── Model Router (simple → mini, complex → 4o, reasoning → o3)
    ├── Budget Manager (per-tenant token limits)
    ├── Prompt Optimizer (template selection, context trimming)
    ├── Token Optimizer (context window management)
    └── LiteLLM Proxy
            ├── Retry strategies
            ├── Fallback models
            ├── Streaming
            └── Structured output handling
    ↓
LLM Provider
```

Evolve current `llm-service` library into a deployed LiteLLM compose service with Langfuse integration. Responsibilities: model routing, cost optimization, token budgeting, prompt optimization, retry/fallback, streaming, structured output.

---

### 12. Knowledge Event Bus

Extend existing Kafka ingestion topics into a **Knowledge Event Bus** broadcasting all knowledge lifecycle events:

| Event | Producer | Consumers |
|-------|----------|-----------|
| `document.added` | upload-service | pdf-processing, audit |
| `document.parsed` | pdf-processing | Knowledge Compiler |
| `chunk.created` | Knowledge Compiler | embedding-service |
| `embedding.generated` | embedding-service | weaviate-manager, arangodb-updater |
| `entity.extracted` | Knowledge Compiler | arangodb-updater |
| `relationship.created` | Knowledge Compiler | arangodb-updater |
| `graph.updated` | arangodb-updater | Retrieval Memory, eval |
| `knowledge.validated` | Knowledge Validator | index activation |
| `feedback.received` | memory-service | Retrieval Memory, eval |
| `memory.updated` | memory-service | query-service planner |
| `index.refreshed` | weaviate-manager | collection-registry |

Every service subscribes only to events relevant to its responsibility. Schema registry (Avro/JSON Schema) for event contracts. DLQ for failed events (currently missing).

---

### 13. Continuous Knowledge Validation

Automated validation stage after ingestion — only validated knowledge becomes searchable:

```text
Document
    ↓
Chunk Validation (size, encoding, dedup)
    ↓
Embedding Validation (dimension, NaN check)
    ↓
Entity Validation (schema, confidence threshold)
    ↓
Relationship Validation (orphan detection, type constraints)
    ↓
Duplicate Detection (cross-document entity dedup)
    ↓
Broken Graph Detection (dangling edges, missing nodes)
    ↓
Knowledge Quality Score (composite 0–1)
    ↓
Publish knowledge.validated OR quarantine
```

Implement as new Kafka consumer (`knowledge-validator-service`) or stage within arangodb-updater. Quarantined knowledge excluded from retrieval until manually reviewed or auto-remediated.

---

### 14. Hybrid Intelligence Engine

Replace independent retrieval mechanisms with a unified **Hybrid Intelligence Engine** orchestrating all capabilities:

**Supported retrieval strategies:**
- Dense Vector Search (Weaviate)
- Sparse/BM25 Search (Weaviate hybrid)
- Knowledge Graph Traversal (ArangoDB AQL/Cypher)
- Metadata Filtering (Weaviate properties + ArangoDB inventory)
- Memory Retrieval (Retrieval Memory)
- SQL/Structured Data Retrieval (future)
- External Tool Invocation (future)
- Deterministic Rule-Based Reasoning (regex patterns for known query types)

The Intelligent Retrieval Planning Engine dynamically selects which combination to execute. The Hybrid Intelligence Engine executes the plan via parallel executors and returns unified results to the Fusion Engine (RRF). Replace current `retrieval_optimizer.py` and disabled sparse/graph paths with this unified component.

---

### 15. Overall Architectural Vision

Novus evolves into an **Enterprise Hybrid Agentic RAG Tool** combining:

| Capability | Component |
|------------|-----------|
| Intelligent retrieval planning | Intelligent Retrieval Planning Engine |
| Adaptive execution | Dynamic Execution Engine (LangGraph) |
| Unified retrieval | Hybrid Intelligence Engine |
| Structured knowledge | Knowledge Compiler + Multi-Layer Architecture |
| Graph reasoning | Hierarchical GraphRAG (ArangoDB) |
| Vector search | Weaviate hybrid (dense + BM25) |
| Continuous learning | Retrieval Memory |
| Quality assurance | Knowledge Validation + Retrieval Evaluation Engine |
| Freshness | Knowledge Freshness Engine |
| Performance | Multi-Level Semantic Cache |
| Cost control | AI Optimization Layer (LiteLLM) |
| Event-driven lifecycle | Knowledge Event Bus (Kafka) |
| Explainability | Citation Generator + provenance graph |

**Positioning:** Novus remains purpose-built for enterprise knowledge retrieval — accurate, explainable, scalable, and production-grade — over complex technical documentation and knowledge graphs. It does not become a generic agent framework, LLM application platform, or multi-purpose AI development environment.

---

## Migration Roadmap

### Phase 0: Foundation (Weeks 1–2) — "Stop the Bleeding"

| Task | Priority | Effort | Impact | Risk |
|------|----------|--------|--------|------|
| Pin all Docker image versions and digests | P0 | 1 day | Stability | Low |
| Remove hardcoded credentials from compose | P0 | 1 day | Security | Low |
| Fix dimension config drift (1536 everywhere) | P0 | 1 day | Correctness | Low |
| Bind tenant_id to JWT claims at gateway | P0 | 2 days | Security | Low |
| Restrict CORS to known origins | P0 | 0.5 day | Security | Low |
| Enable Weaviate authentication | P0 | 1 day | Security | Low |
| Wire hybrid retrieval paths (enable sparse + graph) | P0 | 3 days | Quality | Medium |
| Delete dead code (router_v2, router_bckup, unused deps) | P1 | 2 days | Maintainability | Low |
| Add healthchecks to all compose services | P1 | 1 day | Reliability | Low |
| Set resource limits on all services | P1 | 1 day | Stability | Low |

**Phase 0 exit criteria:** Security baseline met; hybrid retrieval functional; no config drift.

### Phase 1: Quality & Observability (Weeks 3–6) — "Make It Real"

| Task | Priority | Effort | Impact | Risk |
|------|----------|--------|--------|------|
| Implement cross-encoder reranking (wire existing code) | P0 | 3 days | Quality | Low |
| Replace weighted fusion with RRF | P0 | 2 days | Quality | Low |
| Deploy LiteLLM as compose service | P1 | 3 days | LLM ops | Medium |
| Wire OpenTelemetry in all HTTP services | P1 | 5 days | Observability | Low |
| Deploy Langfuse for LLM tracing | P1 | 2 days | Observability | Low |
| Add Ragas eval harness + 50-query golden dataset | P0 | 5 days | Quality | Low |
| Implement Redis rate limiting at gateway | P0 | 2 days | Security | Low |
| Fix async blocking (to_thread for sync calls) | P1 | 5 days | Performance | Medium |
| Wire Redis cache in query-service | P1 | 2 days | Performance | Low |
| Add pytest unit tests for critical paths | P1 | 5 days | Quality | Low |
| Implement DLQ for Kafka consumers | P1 | 3 days | Reliability | Low |
| Enable Pushgateway for worker metrics | P2 | 2 days | Observability | Low |
| GitHub Actions CI pipeline | P1 | 3 days | DevOps | Low |

**Phase 1 exit criteria:** Ragas baseline established; OTel traces visible in Jaeger; CI running.

### Phase 2: Intelligent Query Engine (Weeks 7–14) — "Make It Intelligent"

| Task | Priority | Effort | Impact | Risk |
|------|----------|--------|--------|------|
| Migrate to LangGraph Dynamic Execution Engine | P0 | 15 days | Architecture | High |
| Implement Intelligent Retrieval Planning Engine | P0 | 10 days | Quality | Medium |
| Implement Hybrid Intelligence Engine (Weaviate + ArangoDB) | P0 | 8 days | Quality | Medium |
| Verification Engine + Critic Agent (corrective loop) | P0 | 8 days | Quality | Medium |
| LLM Knowledge Compiler (initial entity/relation extraction) | P1 | 5 days | GraphRAG | Medium |
| Contextual chunk enrichment in pdf-processing | P1 | 3 days | Quality | Low |
| Parent-child chunk linking | P1 | 5 days | Quality | Medium |
| HyDE + query decomposition | P1 | 3 days | Quality | Low |
| Self-RAG corrective loop (max 2 iterations) | P1 | 5 days | Quality | Medium |
| Multi-Level Semantic Cache (Redis) | P1 | 5 days | Performance | Low |
| Upgrade to text-embedding-3-large | P1 | 5 days | Quality | Medium |
| Deploy LiteLLM as AI Optimization Layer | P1 | 3 days | Cost | Medium |
| uv monorepo migration (pyproject.toml workspace) | P2 | 5 days | DX | Medium |

**Phase 2 exit criteria:** Dynamic Execution Engine in production; ExecutionPlan generated per query; Ragas scores improved ≥20% over Phase 0 baseline.

### Phase 3: Enterprise Knowledge Platform (Weeks 15–22) — "Weaviate + ArangoDB Optimization"

**Track A execution** — optimize existing datastore layer and introduce Knowledge Compiler.

| Task | Priority | Effort | Impact | Risk |
|------|----------|--------|--------|------|
| Enable Weaviate native multi-tenancy | P0 | 5 days | Security | Medium |
| Eliminate OpenSearch (Weaviate hybrid verified) | P0 | 3 days | Simplicity | Medium |
| LLM Knowledge Compiler in ingestion pipeline | P0 | 10 days | GraphRAG | Medium |
| Full GraphRAG: community detection + hierarchical summaries in ArangoDB | P1 | 10 days | GraphRAG | High |
| Weaviate + ArangoDB backup automation | P1 | 2 days | Reliability | Low |
| Unify ArangoDB graph schema (retire legacy dynamic collections) | P1 | 5 days | Maintainability | Medium |
| Knowledge Freshness Engine (freshness metadata on all documents) | P2 | 5 days | Quality | Low |
| Continuous Knowledge Validation pipeline | P2 | 8 days | Quality | Medium |
| Extend Kafka to Knowledge Event Bus | P2 | 5 days | Architecture | Medium |
| Multi-level semantic cache (exact → semantic → retrieval) | P2 | 5 days | Performance | Low |

**Phase 3 exit criteria:** OpenSearch container removed; Knowledge Compiler producing structured entities/relations in ArangoDB; hierarchical GraphRAG operational; 5 datastore containers (Weaviate, ArangoDB, MongoDB, Redis, MinIO).

### Phase 4: Production Hardening (Weeks 23–26) — "Enterprise Ready"

| Task | Priority | Effort | Impact | Risk |
|------|----------|--------|--------|------|
| Full integration test suite | P1 | 10 days | Quality | Low |
| Load testing (locust/k6) with SLO targets | P1 | 5 days | Performance | Low |
| Security penetration test | P1 | 5 days | Security | Medium |
| DR runbook + backup restore test | P1 | 3 days | Reliability | Low |
| ADR documentation for all major decisions | P2 | 3 days | Maintainability | Low |
| Align all READMEs/docs with implemented code | P1 | 5 days | DX | Low |
| Prompt registry in Langfuse (all prompts) | P1 | 3 days | Quality | Low |
| Multi-tenant cost tracking dashboard | P2 | 3 days | Cost | Low |

**Phase 4 exit criteria:** Production readiness checklist passed; Ragas regression gate in CI.

---

## Low Risk Improvements

Quick wins with minimal breaking change risk:

| Improvement | Effort | Impact | Time |
|-------------|--------|--------|------|
| Pin Docker image digests | 1 day | Stability | Week 1 |
| Remove hardcoded compose credentials | 1 day | Security | Week 1 |
| Fix 1536/3072 dimension drift | 1 day | Correctness | Week 1 |
| Delete dead code and unused deps | 2 days | Maintainability | Week 1 |
| Enable hybrid retrieval plan flags | 3 days | Quality | Week 1 |
| Add compose healthchecks | 1 day | Reliability | Week 1 |
| Set resource limits on all services | 1 day | Stability | Week 1 |
| Wire cross-encoder reranking (code exists) | 3 days | Quality | Week 3 |
| Replace fusion with RRF | 2 days | Quality | Week 3 |
| Enable Pushgateway for workers | 2 days | Observability | Week 4 |
| Contextual chunk enrichment | 3 days | Quality | Week 8 |
| Parent-child chunk linking | 5 days | Quality | Week 9 |

---

## Medium Risk Improvements

Meaningful changes requiring testing and rollback plans:

| Improvement | Effort | Impact | Risk | Time |
|-------------|--------|--------|------|------|
| Bind tenant_id to JWT at gateway | 2 days | Security | Med | Week 1 |
| LangGraph migration | 15 days | Architecture | Med | Weeks 7–9 |
| LiteLLM proxy deployment | 3 days | LLM ops | Med | Week 3 |
| Async blocking fixes (to_thread) | 5 days | Performance | Med | Week 4 |
| text-embedding-3-large upgrade | 5 days | Quality | Med | Week 10 |
| LLM entity extraction for graph | 5 days | GraphRAG | Med | Week 10 |
| Self-RAG corrective loop | 5 days | Quality | Med | Week 12 |
| uv monorepo migration | 5 days | DX | Med | Week 13 |
| Eliminate OpenSearch (Track A) | 3 days | Simplicity | Med | Week 15 |
| Intelligent Retrieval Planning Engine | 10 days | Architecture | Med | Weeks 15-17 |
| Knowledge Compiler ingestion | 10 days | GraphRAG | Med | Weeks 16-18 |

---

## High Impact Improvements

Changes that fundamentally transform platform capability:

| Improvement | Effort | Impact | ROI | Time |
|-------------|--------|--------|-----|------|
| LangGraph agentic pipeline with verifier/critic | 25 days | Transform query quality | 10x answer quality | Weeks 7–12 |
| Hybrid retrieval (dense+sparse+graph) with RRF | 5 days | Unlock documented capability | 3x retrieval recall | Week 1–3 |
| Cross-encoder reranking (real, not heuristic) | 3 days | Precision at top-k | 2x answer accuracy | Week 3 |
| Ragas eval harness + CI gate | 5 days | Prevent quality regression | Infinite (prevents drift) | Week 4 |
| GraphRAG with community summaries | 15 days | Complex multi-doc queries | 5x graph query quality | Weeks 10–14 |
| Intelligent Retrieval Planning Engine | 10 days | Adaptive query execution | 3x retrieval precision | Weeks 15–17 |
| Hybrid Intelligence Engine (unified retrieval orchestration) | 8 days | Unlock all retrieval modes | 3x recall | Weeks 7–9 |
| LiteLLM with model routing | 3 days | 30-50% LLM cost reduction | 2x cost efficiency | Week 3 |
| Security hardening (tenant, CORS, rate limit) | 5 days | Enterprise compliance | Blocker for production | Week 1–2 |

---

## Breaking Changes

Changes that require migration scripts, client updates, or downtime:

| Change | Breaks | Migration Strategy |
|--------|--------|-------------------|
| tenant_id in JWT (not client payload) | All API clients | Add tenant to JWT at registration; 2-week dual-mode |
| Embedding dimension change (1536→3072) | All Weaviate vectors | Blue-green re-embed via collection-registry |
| Eliminate OpenSearch | Sparse retrieval path | Weaviate hybrid must be verified first |
| LangGraph state schema | query-service API response shape | Version API (/v2/query); deprecate /query |
| Auth: remove demo login | novus-chatbot demo mode | Feature flag; remove in prod build |
| Weaviate anonymous→authenticated | All Weaviate clients | Add API key to all service configs |
| Kafka topic schema changes | All consumers | Schema registry; backward-compatible events |

## Suggested Technology Stack (2026)

### Application Layer

| Component | Technology | Rationale |
|-----------|-----------|-----------|
| Language | Python 3.12+ | Current codebase; async maturity |
| Package manager | uv | 10-100x faster; workspace monorepo |
| Web framework | FastAPI 0.118+ | Already in use; async native |
| Validation | Pydantic v2 | Already in use |
| Agent orchestration | LangGraph 0.6+ | Checkpointing, streaming, conditional routing |
| LLM gateway | LiteLLM | Multi-provider routing, fallback, cost tracking |
| LLM observability | Langfuse | Prompt tracing, eval, cost per tenant |
| RAG evaluation | Ragas + promptfoo | Automated quality metrics + prompt regression |

### AI/ML Layer

| Component | Technology | Rationale |
|-----------|-----------|-----------|
| Embeddings (primary) | OpenAI text-embedding-3-large (3072d) | Best quality/cost ratio |
| Embeddings (fallback) | BGE-M3 (1024d) | Multilingual; self-hosted |
| Reranking | Cohere rerank-v3 or ms-marco-MiniLM-L-6-v2 | Production-proven |
| Late interaction | ColBERT v2 (optional) | Token-level precision |
| LLM (fast) | gpt-4o-mini | Planning, verification, simple queries |
| LLM (quality) | gpt-4o | Complex synthesis |
| LLM (reasoning) | o3-mini | Multi-step reasoning |
| Document parsing | Docling 2.x | Best structural parsing |
| OCR | Docling OCR or Surya | Enable for scanned PDFs |
| NER | spaCy + LLM structured extraction | Hybrid: fast NER + deep LLM |

### Data Layer (Track A — Weaviate + ArangoDB)

| Component | Technology | Rationale |
|-----------|-----------|-----------|
| Vector + Hybrid Search | Weaviate 1.27+ with native MT + BM25 hybrid | Dense + sparse in one engine; eliminates OpenSearch |
| Knowledge Graph | ArangoDB 3.12+ | Multi-model graph; hierarchical GraphRAG; AQL traversal |
| Auth + Registry + Memory | MongoDB 8.0+ | Existing auth, collection-registry, conversation storage |
| Cache | Redis 7.x | Multi-level semantic cache, rate limiting, idempotency |
| Object Storage | MinIO | S3-compatible PDF/document storage |
| Message Queue | Kafka 3.7+ (Knowledge Event Bus) | Event-driven ingestion + knowledge lifecycle |

### Infrastructure Layer

| Component | Technology | Rationale |
|-----------|-----------|-----------|
| Containerization | Docker Compose | Single-host constraint |
| CI/CD | GitHub Actions | Lint, test, scan, build, deploy |
| Metrics | Prometheus + Grafana | Already deployed |
| Tracing | OpenTelemetry → Jaeger | Industry standard |
| Logging | Loki + Promtail | Already deployed |
| Container scanning | Trivy | Supply chain security |
| Dependency scanning | pip-audit | Python SCA |

---

## Suggested Folder Structure

```
Novus/
├── pyproject.toml              # uv workspace root
├── uv.lock                     # Lockfile
├── docker-compose.yaml         # Production compose (pinned digests)
├── docker-compose.dev.yaml     # Dev overrides (volume mounts)
├── .env.example                # Validated env template
├── ARCHITECTURE_REVIEW_2026.md # This document
├── README.md
├── docs/
│   ├── adr/                    # Architecture Decision Records
│   ├── runbooks/               # Operational runbooks
│   └── api/                    # OpenAPI specs
├── eval/
│   ├── golden_dataset.jsonl    # 50+ golden Q&A pairs
│   ├── ragas_config.yaml       # Eval configuration
│   └── benchmarks/             # Performance benchmarks
├── infra/
│   ├── compose/                # Compose files per environment
│   ├── monitoring/             # Prometheus, Grafana, Loki configs
│   └── scripts/                # start, stop, backup, restore
├── libs/
│   └── novus-shared/           # Shared library (installable)
│       ├── pyproject.toml
│       └── novus_shared/
│           ├── config.py       # Base settings
│           ├── logging.py      # Structured logging
│           ├── metrics.py      # Prometheus helpers
│           ├── otel.py         # OpenTelemetry setup
│           ├── kafka.py        # Kafka helpers
│           ├── models.py       # Shared Pydantic models
│           └── middleware.py   # Tenant, auth middleware
├── services/
│   ├── api-gateway/
│   ├── upload-service/
│   ├── pdf-processing-service/
│   ├── embedding-service/
│   ├── weaviate-manager/       # Weaviate indexing + hybrid search
│   ├── arangodb-updater/       # Knowledge Compiler output → graph
│   ├── knowledge-validator/    # Continuous knowledge validation (new)
│   ├── collection-registry/
│   ├── query-service/          # IRP + Dynamic Execution Engine
│   ├── memory-service/         # Conversation + Retrieval Memory
│   └── litellm-proxy/          # New: LLM gateway service
├── ui/
│   └── novus-chatbot/          # Angular 19
└── .github/
    └── workflows/
        ├── ci.yaml             # Lint, test, scan
        ├── eval.yaml           # Ragas regression gate
        └── deploy.yaml         # Build and deploy
```

---

## Suggested Service Responsibilities

| Service | Responsibility | Changes from Current |
|---------|---------------|---------------------|
| **api-gateway** | Auth, tenant enforcement, rate limiting, routing, true SSE | Add tenant binding, rate limiting |
| **upload-service** | File intake, validation, MinIO storage, event publish | Streaming upload; async metadata handoff |
| **pdf-processing-service** | Docling parsing, chunking, OCR, parent-child linking | Enable OCR; contextual enrichment |
| **knowledge-compiler** | LLM entity/relation/procedure/config extraction | Evolves upload metadata + arangodb-updater extraction |
| **embedding-service** | Adaptive embeddings by content type, caching, batch API | Multi-model routing; versioning |
| **weaviate-manager** | Weaviate indexing, hybrid BM25+vector search | Enable native MT; eliminate OpenSearch dependency |
| **arangodb-updater** | Graph construction, communities, hierarchical summaries | LLM extraction; unified schema; freshness metadata |
| **knowledge-validator** | Post-ingestion validation, quality scoring, quarantine | New service |
| **collection-registry** | Logical→physical mapping, blue-green versioning | Add auth |
| **query-service** | IRP + Dynamic Execution Engine + Hybrid Intelligence Engine | Full rewrite; LangGraph runtime |
| **memory-service** | Conversation + Retrieval Memory | Add retrieval path learning; planner integration |
| **litellm-proxy** | AI Optimization Layer: routing, fallback, cost tracking | New service (evolves llm-service) |
| **novus-shared** | Config, logging, metrics, OTel, Kafka, cache, middleware | Multi-level cache; Knowledge Event schemas |

---

## Suggested Database Architecture

### Track A: Weaviate + ArangoDB (Selected)

```mermaid
erDiagram
    TENANTS ||--o{ DOCUMENTS : owns
    DOCUMENTS ||--o{ CHUNKS : contains
    CHUNKS ||--|| WEAVIATE_VECTORS : indexed_in
    CHUNKS ||--o{ ENTITIES : mentions
    ENTITIES ||--o{ RELATIONS : connects
    ENTITIES ||--o{ COMMUNITIES : belongs_to
    COMMUNITIES ||--|| SUMMARIES : has
    DOCUMENTS ||--o{ FRESHNESS : has
    USERS ||--o{ CONVERSATIONS : has
    USERS ||--o{ RETRIEVAL_MEMORY : learns
    COLLECTIONS ||--o{ VERSIONS : has

    CHUNKS {
        uuid chunk_id PK
        uuid document_id FK
        text content
        text context_enriched
        uuid parent_chunk_id FK
        string weaviate_id
        string embedding_model
        string content_type
    }
    WEAVIATE_VECTORS {
        string weaviate_uuid PK
        vector embedding "3072d HNSW"
        string tenant_id
        json metadata
    }
    ENTITIES {
        string _key PK
        string name
        string type
        string tenant_id
        float confidence
    }
    RELATIONS {
        string _from FK
        string _to FK
        string type
        float confidence
        datetime valid_from
        datetime valid_to
    }
    COMMUNITIES {
        string _key PK
        string level "domain|community|cluster"
        text summary
        int entity_count
    }
    FRESHNESS {
        float freshness_score
        float confidence_score
        datetime document_age
        string version
        bool superseded
        string approval_status
    }
```

**Weaviate responsibilities:**
- Vector storage and hybrid search (dense + BM25)
- Native multi-tenancy for tenant isolation
- Metadata filtering (device, topic, version, content_type)
- Collection versioning via collection-registry blue-green

**ArangoDB responsibilities:**
- Entity and relationship graph (Knowledge Compiler output)
- Community detection nodes and hierarchical summaries
- Document/chunk metadata cross-references (weaviate_id links)
- Freshness and provenance metadata
- Graph traversal for multi-hop queries (AQL)

**MongoDB responsibilities (unchanged):**
- User authentication and JWT user store
- Collection registry (logical → physical mapping)
- Conversation history and user feedback
- Retrieval Memory (successful paths, corrections)

**Multi-tenancy:**
- Weaviate: native multi-tenancy (tenant per collection partition)
- ArangoDB: `tenant_id` property on all collections + AQL filter enforcement
- MongoDB: tenant-scoped collections/queries
- Gateway: tenant_id bound to JWT claim (never client-supplied)

**Hybrid search:** Weaviate native hybrid (BM25 + near_vector) with alpha tuning per query type. OpenSearch container removed after verification.

**Backup strategy:**
- Weaviate: S3/MinIO backup module
- ArangoDB: `arangodump` scheduled to MinIO
- MongoDB: `mongodump` scheduled to MinIO
- Unified restore runbook in `docs/runbooks/`

---

## Suggested Agent Architecture

The agent architecture is replaced by the **Intelligent Retrieval Planning Engine + Dynamic Execution Engine** pattern (see Next-Generation Architecture Recommendations). LangGraph provides the runtime; agents are executors invoked dynamically per execution plan.

```mermaid
stateDiagram-v2
    [*] --> IntentAnalysis: query + tenant_id

    IntentAnalysis --> PlanningEngine: classified intent

    PlanningEngine --> BuildGraph: ExecutionPlan generated

    BuildGraph --> ParallelExecutors: dynamic graph

    state ParallelExecutors {
        [*] --> DenseSearch
        [*] --> SparseSearch
        [*] --> GraphTraversal
        [*] --> MetadataFilter
        [*] --> MemoryLookup
    }

    ParallelExecutors --> RRF_Fusion: unified results

    RRF_Fusion --> CrossEncoderRerank: top-30
    CrossEncoderRerank --> ContextOptimizer: top-10
    ContextOptimizer --> ReasoningEngine: CoT synthesis

    ReasoningEngine --> VerificationEngine: answer + context

    VerificationEngine --> CitationGenerator: grounded
    VerificationEngine --> CriticAgent: not_grounded

    CriticAgent --> PlanningEngine: re_plan "iteration less than 2"
    CriticAgent --> ReasoningEngine: re_synthesize

    CitationGenerator --> RetrievalMemory: store path + feedback
    RetrievalMemory --> [*]: response + citations
```

**Key differences from current 7-agent fixed DAG:**
- **No fixed agent sequence** — executors invoked based on per-query ExecutionPlan
- **PlanningEngine replaces QueryUnderstandingAgent + MetadataAwareQueryRouter + ContentTypeRouter**
- **Hybrid Intelligence Engine replaces GraphAugmentedRetrieval + MultimodalRetrieval + retrieval_optimizer**
- **VerificationEngine + CriticAgent** implement corrective loop (currently absent)
- **RetrievalMemory** closes the learning loop (extends memory-service)

**State schema:** TypedDict `QueryState` with `execution_plan: ExecutionPlan`, `retrieval_results: dict[str, list]`, `confidence: float`, `iteration_count: int`.

**Checkpointing:** Redis-backed or MongoDB-backed LangGraph checkpointer for durable state across failures.

**Streaming:** LangGraph `stream_mode="messages"` for token-by-token response streaming through gateway SSE.

---

## Suggested Retrieval Pipeline

### Ingestion Pipeline (Knowledge Compiler)

```
PDF Upload → Validate (magic bytes, size) → MinIO Store
    → Kafka: document.added
    → Docling Parse (OCR enabled) → HybridChunker
    → Contextual Enrichment (prepend title/section)
    → Parent-Child Linking (small retrieval chunks + large context chunks)
    → Kafka: document.parsed
    → Knowledge Compiler:
        ├── Entity Extraction (LLM structured output)
        ├── Relationship Extraction
        ├── Procedure/Config/Command/Policy Extraction
        └── Freshness Metadata Assignment
    → Kafka: chunk.created, entity.extracted, relationship.created
    → Adaptive Embedding (content-type-specific models, batch API, Redis cache)
    → Kafka: embedding.generated
    → Parallel:
        ├── weaviate-manager → Weaviate (vectors + metadata)
        └── arangodb-updater → ArangoDB (graph + communities + summaries)
    → Knowledge Validator:
        ├── Chunk/Embedding/Entity/Relationship Validation
        ├── Duplicate Detection
        ├── Broken Graph Detection
        └── Knowledge Quality Score
    → Kafka: knowledge.validated → searchable
```

### Query Pipeline (Intelligent Retrieval)

```
User Query → Gateway (auth, tenant binding, rate limit, semantic cache check)
    → Query Service (LangGraph Dynamic Execution Engine)
        → Intent Analysis:
            - Classify intent (factual, procedural, troubleshooting, architecture, executive)
            - Extract entities (devices, bug IDs, protocols, versions)
            - Decompose compound queries
        → Intelligent Retrieval Planning Engine:
            - Consult Retrieval Memory (similar past queries)
            - Apply Knowledge Freshness rules
            - Generate ExecutionPlan (which strategies, which levels)
        → Query Transform (if plan requires):
            - HyDE (hypothetical document embedding)
            - Query expansion
        → Hybrid Intelligence Engine (parallel executors per plan):
            - Dense: Weaviate near_vector, top-50, tenant-filtered
            - Sparse: Weaviate BM25 hybrid, top-50, tenant-filtered
            - Graph: ArangoDB entity-match → multi-hop traversal, top-20
            - Metadata: Weaviate property filters + ArangoDB inventory
            - Memory: Retrieval Memory lookup
            - Hierarchical: community/enterprise summaries (ArangoDB)
        → RRF Fusion: merge rankings, top-30
        → Cross-encoder Rerank: top-10
        → Small-to-big: expand to parent context chunks
        → Context Optimizer: LLM selects relevant sentences
        → Reasoning Engine: CoT synthesis with inline citation markers
        → Verification Engine: NLI grounding check (answer ⊆ context)
            - Pass → Citation Generator → format response with provenance
            - Fail → Critic Agent → re-plan (max 2 loops)
        → Retrieval Memory: store path, chunks, confidence, feedback hook
        → Multi-Level Cache: store at retrieval + response layers
    → AI Optimization Layer (LiteLLM): model routing, cost tracking
    → Gateway (true SSE stream) → Client
    → Retrieval Evaluation Engine: sample metrics to Grafana
```

---

## Suggested Production Deployment

### Docker Compose Production Configuration

```yaml
# Key production hardening (conceptual — Track A)
services:
  weaviate:
    image: semitechnologies/weaviate:1.27.x@sha256:...
    deploy:
      resources:
        limits: { memory: 4G, cpus: "2" }
    healthcheck:
      test: ["CMD", "wget", "-q", "--spider", "http://localhost:8080/v1/.well-known/ready"]
      interval: 10s
      timeout: 5s
      retries: 5
    environment:
      AUTHENTICATION_APIKEY_ENABLED: "true"

  arangodb:
    image: arangodb/arangodb:3.12.x@sha256:...
    deploy:
      resources:
        limits: { memory: 2G, cpus: "1" }
    healthcheck:
      test: ["CMD", "arangosh", "--server.version"]
      interval: 10s
      timeout: 5s
      retries: 5

  query-service:
    depends_on:
      weaviate: { condition: service_healthy }
      arangodb: { condition: service_healthy }
      redis: { condition: service_healthy }
      litellm-proxy: { condition: service_healthy }
    deploy:
      resources:
        limits: { memory: 2G, cpus: "2" }
    environment:
      - OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4317
      - LANGFUSE_HOST=http://langfuse:3000
```

### Resource Budget (Single Host, 32 GB RAM — Track A)

| Component | RAM | CPU |
|-----------|-----|-----|
| Weaviate (hybrid vector) | 4 GB | 2 |
| ArangoDB (knowledge graph) | 2 GB | 1 |
| MongoDB (auth, registry, memory) | 1 GB | 0.5 |
| Redis (multi-level cache) | 0.5 GB | 0.5 |
| MinIO (documents) | 0.5 GB | 0.5 |
| Kafka | 1 GB | 1 |
| query-service | 2 GB | 2 |
| upload-service | 1 GB | 1 |
| pdf-processing-service (×2) | 6 GB | 4 |
| embedding-service (×2) | 4 GB | 2 |
| weaviate-manager | 1 GB | 1 |
| arangodb-updater / knowledge-compiler | 1 GB | 1 |
| knowledge-validator | 0.5 GB | 0.5 |
| api-gateway | 0.5 GB | 0.5 |
| LiteLLM + Langfuse | 1 GB | 1 |
| Monitoring stack | 2 GB | 1 |
| OS overhead | 2 GB | — |
| **Total** | **~30 GB** | **~19** |

**Minimum recommended: 32 GB RAM, 8 CPU cores.** Eliminating OpenSearch saves ~1–2 GB vs. current 6-datastore layout.

---

## Prioritized Action Plan

### Immediate (This Week)

| # | Action | Owner | Effort | Impact | Risk | ROI |
|---|--------|-------|--------|--------|------|-----|
| 1 | Pin all Docker image digests | DevOps | 4h | Stability | Low | High |
| 2 | Remove hardcoded credentials | Security | 4h | Security | Low | Critical |
| 3 | Fix dimension config (1536) | Backend | 4h | Correctness | Low | Critical |
| 4 | Enable hybrid retrieval paths | Backend | 2d | Quality | Med | High |
| 5 | Bind tenant_id to JWT | Security | 2d | Security | Med | Critical |

### Short-Term (Weeks 2–6)

| # | Action | Effort | Impact | Risk | Est. Time | Dependencies | ROI |
|---|--------|--------|--------|------|-----------|-------------|-----|
| 6 | Cross-encoder reranking | 3d | Quality | Low | Week 3 | #4 | 2x precision |
| 7 | RRF fusion | 2d | Quality | Low | Week 3 | #4 | 1.5x recall |
| 8 | Ragas eval + golden dataset | 5d | Quality | Low | Week 4 | None | Prevents regression |
| 9 | LiteLLM proxy | 3d | Cost/Ops | Med | Week 3 | None | 30-50% LLM cost |
| 10 | OTel instrumentation | 5d | Observability | Low | Week 4 | None | Debug time -80% |
| 11 | Langfuse deployment | 2d | LLM obs | Low | Week 4 | #9 | Prompt iteration 3x faster |
| 12 | Redis rate limiting | 2d | Security | Low | Week 2 | None | Abuse prevention |
| 13 | CI pipeline (GitHub Actions) | 3d | DevOps | Low | Week 5 | None | Deploy confidence |
| 14 | Async blocking fixes | 5d | Performance | Med | Week 5 | None | 3-5x concurrency |

### Medium-Term (Weeks 7–14)

| # | Action | Effort | Impact | Risk | Est. Time | Dependencies | ROI |
|---|--------|--------|--------|------|-----------|-------------|-----|
| 15 | LangGraph migration | 15d | Architecture | High | Weeks 7-9 | #6, #7 | 10x query quality |
| 16 | Planner + Verifier + Critic agents | 10d | Quality | Med | Weeks 9-11 | #15 | Self-correcting answers |
| 17 | LLM entity extraction | 5d | GraphRAG | Med | Week 10 | #15 | 5x graph quality |
| 18 | Contextual chunk enrichment | 3d | Quality | Low | Week 8 | None | 20% retrieval improvement |
| 19 | Parent-child retrieval | 5d | Quality | Med | Week 9 | #18 | 30% context quality |
| 20 | HyDE + query decomposition | 3d | Quality | Low | Week 11 | #15 | 15% recall improvement |
| 21 | text-embedding-3-large upgrade | 5d | Quality | Med | Week 10 | Blue-green | 25% retrieval quality |
| 22 | Self-RAG loop | 5d | Quality | Med | Week 12 | #15, #16 | Hallucination -60% |

### Long-Term (Weeks 15–26)

| # | Action | Effort | Impact | Risk | Est. Time | Dependencies | ROI |
|---|--------|--------|--------|------|-----------|-------------|-----|
| 23 | Weaviate native multi-tenancy + eliminate OpenSearch | 8d | Ops/Security | Med | Weeks 15-16 | Hybrid verified | 1-2 GB RAM saved |
| 24 | Knowledge Compiler (full LLM extraction pipeline) | 10d | GraphRAG | Med | Weeks 16-18 | #17 | Structured knowledge |
| 25 | Hierarchical GraphRAG (communities + summaries) | 15d | GraphRAG | High | Weeks 17-20 | #24 | Complex query support |
| 26 | Intelligent Retrieval Planning Engine | 10d | Architecture | Med | Weeks 18-20 | #15 | Adaptive execution |
| 27 | Hybrid Intelligence Engine | 8d | Retrieval | Med | Weeks 19-21 | #4, #6, #7 | Unified retrieval |
| 28 | Retrieval Memory + Multi-Level Semantic Cache | 8d | Performance | Low | Weeks 20-22 | #15 | Latency -50% |
| 29 | Knowledge Freshness Engine | 5d | Quality | Low | Week 21 | #24 | Fresh answers |
| 30 | Continuous Knowledge Validation service | 8d | Quality | Med | Weeks 22-24 | #24 | Trustworthy index |
| 31 | Knowledge Event Bus (extended Kafka schema) | 5d | Architecture | Med | Week 23 | DLQ | Event-driven lifecycle |
| 32 | Production Retrieval Evaluation Engine | 8d | Quality | Low | Weeks 24-25 | #8 | Continuous optimization |
| 33 | Full integration test suite + load testing | 15d | Quality | Low | Weeks 24-26 | All above | Deploy confidence |
| 34 | Security pen test + DR runbook | 8d | Security | Med | Week 26 | #5 | Compliance |

---

## Appendix A: Documentation vs Implementation Gap Analysis

| Claimed in Docs | Implemented? | Evidence |
|----------------|-------------|----------|
| LangGraph orchestration | **No** | langgraph pinned but zero imports; target: Dynamic Execution Engine |
| Intelligent Retrieval Planning | **No** | Fixed 7-agent DAG; no per-query ExecutionPlan |
| Hybrid Intelligence Engine | **Partial** | Paths exist but disabled; vector-only in production |
| Cross-encoder reranking | **Partial** | Code in embedding-service; query-service uses heuristic |
| 95%+ ML accuracy | **Unverified** | No eval harness to measure |
| OpenTelemetry tracing | **No** | Deps declared; zero instrumentation code |
| Rate limiting | **No** | Documented in OpenAPI; no implementation |
| Redis query caching | **No** | redis pinned; in-memory dict used instead |
| GC-PROD meta-embeddings | **Stub** | Disabled; training is sleep(0.1) |
| Streaming PDF processing | **Partial** | Page-chunk parallelism, not I/O streaming |
| OCR support | **No** | do_ocr=False hardcoded |
| DLQ for Kafka | **No** | Mentioned in README; not implemented |
| BART classification | **Unclear** | In upload-service deps; usage unverified |
| SPLADE sparse retrieval | **No** | Not in deps or code |
| Blue-green zero-downtime deploy | **Partial** | Collection-level only; not service-level |
| 50+ alert rules | **Deployed** | alerting-rules.yml exists; not validated against metrics |

---

## Appendix B: When to Leave Single-Host (Kubernetes Path)

This review assumes Docker Compose single-host deployment. Migrate to Kubernetes when:

- Corpus exceeds **10M chunks** (single Weaviate instance insufficient — migrate to Weaviate cluster mode)
- Query throughput exceeds **100 QPS** sustained
- Ingestion exceeds **1000 documents/day** with <1 hour indexing SLA
- Multi-region deployment required
- Team size exceeds **5 engineers** needing independent service deployment

**Kubernetes migration checklist:**
- Helm charts for each service
- CloudNativePG operator for MongoDB HA (if registry/auth scaling needed)
- Weaviate cluster mode (not Postgres/Qdrant — Track A retention)
- Redpanda or Strimzi Kafka operator
- External Secrets Operator
- Horizontal Pod Autoscaler for stateless services
- Ingress with cert-manager for TLS

---

## Appendix C: Glossary

| Term | Definition |
|------|-----------|
| **GraphRAG** | Retrieval using knowledge graph structure + community summaries (Microsoft pattern) |
| **RRF** | Reciprocal Rank Fusion — merge ranked lists without score normalization |
| **HyDE** | Hypothetical Document Embedding — generate fake answer, embed it, use for retrieval |
| **Self-RAG** | Model evaluates its own retrieval quality and triggers re-retrieval if insufficient |
| **Corrective RAG** | Detect retrieval failures and fall back to web search or alternative sources |
| **Small-to-big** | Retrieve small precise chunks, expand to larger parent context for synthesis |
| **Late chunking** | Embed full document first, then chunk based on embedding boundaries |
| **Contextual enrichment** | Prepend document/section context to each chunk before embedding (Anthropic pattern) |
| **ColBERT** | Late interaction model using token-level embeddings for fine-grained matching |
| **Hybrid Intelligence Engine** | Unified orchestration of Weaviate + ArangoDB retrieval strategies |
| **Knowledge Compiler** | LLM-powered structured knowledge extraction during ingestion |
| **Retrieval Memory** | Learning from successful/failed retrieval paths to improve planning |
| **Knowledge Freshness Engine** | Prioritizing fresh, trusted, approved knowledge during retrieval |
| **Knowledge Event Bus** | Extended Kafka schema for full knowledge lifecycle events |
| **Multi-Level Semantic Cache** | Layered Redis caching (exact → semantic → retrieval → response) |
| **Retrieval Evaluation Engine** | Continuous production quality metrics beyond offline Ragas |
| **AGE** | Apache AGE — Postgres graph extension (not used; Track A uses ArangoDB) |

---

*End of Architecture Review v1.1. Updated to adopt Track A (Weaviate + ArangoDB) as the sole datastore strategy and incorporate Next-Generation Architecture Recommendations (2026+) positioning Novus as an Enterprise Hybrid Agentic RAG Tool. No code changes were made during this review.*
