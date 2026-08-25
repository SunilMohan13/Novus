# ADR-002: LangGraph for Dynamic Query Orchestration

## Status

Proposed (migration in progress)

## Context

Query-service currently uses a hand-rolled asyncio DAG (`pipeline_orchestrator.py`) while LangGraph is already pinned as a dependency. The design document specifies an Intelligent Retrieval Planning Engine with runtime-built execution graphs.

## Decision

Migrate query orchestration to **LangGraph StateGraph** with:

- Planner node producing a Pydantic `ExecutionPlan`
- Conditional edges selecting retrieval, rerank, and synthesis nodes
- Checkpointing for resumable long-running queries
- SSE streaming passthrough at the gateway

## Consequences

- Aligns documentation with implementation
- Enables LangGraph Studio debugging and observability hooks
- High migration risk; requires parity tests against existing router v1/v2 behavior
- Interim: keep existing DAG until LangGraph path reaches feature parity

## References

- `services/query-service/app/agents/pipeline_orchestrator.py`
- `ARCHITECTURE_REVIEW_2026.md` — LangGraph recommendation
