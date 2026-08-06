# Disaster Recovery Runbook

## Purpose

Restore Novus platform availability after region-wide outage, datastore corruption, or catastrophic deployment failure.

## Scope

- Kafka event pipeline
- Weaviate vector store (Track A primary retrieval)
- ArangoDB knowledge graph
- MongoDB (status, memory, gateway metadata)
- Redis (cache and rate limiting)
- Object storage for uploaded PDFs

## Recovery Objectives

| Tier | RTO | RPO |
|------|-----|-----|
| Query path (read-only) | 60 min | 15 min |
| Ingestion pipeline | 120 min | 30 min |
| Full platform | 240 min | 60 min |

## Preconditions

- Latest encrypted backups verified within last 24 hours
- Runbook owner and incident commander assigned
- Maintenance window communicated if partial outage

## Detection

1. Confirm alert from Prometheus/Grafana (5xx rate, consumer lag, health checks).
2. Validate blast radius: gateway, query-service, workers, datastores.
3. Open incident channel and assign roles (IC, comms, ops, security).

## Failover Procedure

### 1. Stop write traffic

```bash
docker compose stop upload-service pdf-processing-service embedding-service
```

Scale query-service to read-only mode if configured, or block uploads at gateway.

### 2. Restore datastores (order matters)

1. **MongoDB** — restore latest snapshot; verify `novus` database ping.
2. **ArangoDB** — restore graph collections and indexes; run consistency check.
3. **Weaviate** — restore volume snapshot or reindex from chunk events if snapshot unavailable.
4. **Redis** — rebuild cache (acceptable loss); redeploy empty instance.
5. **Object storage** — restore PDF bucket from replicated backup.

### 3. Replay Kafka if needed

- If embedding events were lost, re-publish from chunk topic backlog.
- Monitor DLQ topics (`*.dlq`) for poison messages before replay.

### 4. Bring services up

```bash
docker compose up -d weaviate arangodb mongo redis kafka
docker compose up -d weaviate-manager arangodb-updater embedding-service pdf-processing-service
docker compose up -d query-service api-gateway upload-service memory-service
```

### 5. Validation

- `/health` on all services returns 200
- Sample authenticated query returns grounded answer
- Upload test document completes through pipeline
- Consumer lag < 1000 for 15 minutes
- Run `uv run pytest tests/ -q` against restored staging

## Rollback

If restore fails:

1. Revert to last known-good container image digests.
2. Fail back to secondary region backup if primary restore incomplete.
3. Escalate to vendor support for Weaviate/ArangoDB if data integrity uncertain.

## Post-Incident

- Root cause analysis within 48 hours
- Update backup retention and restore drill schedule
- File ADR or runbook amendments for gaps found

## Contacts

- Platform on-call: `#novus-oncall`
- Security: `#novus-security`
- Datastore owners: see `ARCHITECTURE_REVIEW_2026.md`
