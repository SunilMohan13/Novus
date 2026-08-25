# ADR-003: Tenant JWT Binding at Gateway

## Status

Accepted

## Context

Previously, `tenant_id` could be supplied by clients in request bodies, enabling cross-tenant data access if downstream services trusted the payload. Multi-tenant isolation is a P0 security requirement.

## Decision

Bind `tenant_id` to JWT claims at the API gateway:

1. `create_access_token()` derives `tenant_id` from email domain (or accepts explicit server-side value)
2. `verify_token()` rejects tokens missing `tenant_id`
3. Gateway forwards only server-verified tenant context to downstream services
4. Regression coverage in `tests/unit/test_security_tenant.py`

## Consequences

- Clients cannot impersonate another tenant via body parameters
- Existing tokens without `tenant_id` must be reissued
- Downstream services should treat gateway-propagated tenant headers as authoritative

## References

- `services/api-gateway/app/security.py`
- `tests/unit/test_security_tenant.py`
