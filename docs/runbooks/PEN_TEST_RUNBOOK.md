# Penetration Test Runbook

## Purpose

Define scope, safety controls, and validation steps for Novus penetration testing engagements.

## In-Scope Assets

- API Gateway (`/auth`, `/query`, `/upload`, admin routes)
- JWT tenant binding and authorization enforcement
- Kafka worker ingress (indirect via API-triggered events)
- MongoDB, Redis, Weaviate, ArangoDB network exposure
- Frontend (`novus-chatbot`) authentication flows
- CI/CD pipeline secrets handling

## Out of Scope (unless explicitly approved)

- Production customer data exfiltration beyond proof-of-concept
- Denial-of-service at scale
- Social engineering of employees
- Third-party SaaS (OpenAI, cloud provider control planes)

## Test Types

| Phase | Focus | Tools |
|-------|-------|-------|
| Recon | exposed ports, swagger, default creds | nmap, nuclei |
| AuthN/Z | JWT tampering, tenant bypass, IDOR | burp, jwt_tool |
| Injection | SQL/NoSQL, prompt injection, SSRF | burp, custom scripts |
| Data | tenant isolation, cache poisoning | manual + pytest security suite |

## Safety Controls

1. Use dedicated **pentest environment** mirroring production topology.
2. Issue short-lived JWT credentials; never share production secrets.
3. Rate-limit scanner traffic to avoid accidental DoS.
4. Coordinate window with on-call; maintain rollback snapshot.
5. Log all test accounts and actions for audit.

## Critical Test Cases

### Tenant isolation

- Attempt query/upload with valid JWT but swapped `tenant_id` in body — must be rejected or overridden by gateway claim.
- Verify Weaviate/ArangoDB queries always filter by server-bound tenant.

### Authentication

- Expired and alg-none JWT tokens rejected.
- Missing `tenant_id` claim rejected (see `tests/unit/test_security_tenant.py`).

### API abuse

- Rate limiting triggers 429 after configured threshold.
- Oversized payloads rejected at gateway.

### Worker resilience

- Poison Kafka message lands in DLQ topic, not infinite retry loop.
- DLQ payload includes source topic, offset, service name.

## Execution Checklist

- [ ] Scope letter signed
- [ ] Pentest environment deployed from pinned image digests
- [ ] Baseline `uv run pytest tests/ -q` green
- [ ] Monitoring dashboards shared with testers (read-only)
- [ ] Emergency contact list confirmed

## Evidence Collection

- HTTP transcripts (redact secrets)
- Screenshots of successful/failed exploit paths
- CVE references for dependency findings (`pip-audit`, `bandit` CI jobs)

## Remediation SLA

| Severity | Fix SLA |
|----------|---------|
| Critical | 7 days |
| High | 30 days |
| Medium | 90 days |
| Low | next quarterly release |

## Post-Test

1. Deactivate pentest accounts and rotate JWT signing secret if exposed.
2. Triage findings in issue tracker with severity labels.
3. Re-run targeted tests after fixes; attach results to closure ticket.
4. Update `tests/unit/test_security_tenant.py` for any new regression cases.

## References

- OWASP API Security Top 10
- Novus architecture review (`ARCHITECTURE_REVIEW_2026.md`)
- CI security jobs: `.github/workflows/ci.yml`
