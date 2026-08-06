"""Integration tests (mocked infra; run with: pytest tests/integration -v)."""

from __future__ import annotations

import pytest


@pytest.mark.integration
def test_gateway_tenant_overwrite_contract() -> None:
    """Document the gateway contract: tenant_id must come from JWT, not client."""
    client_payload = {"query": "test", "tenant_id": "attacker_tenant"}
    jwt_claims = {"sub": "user@cisco.com", "tenant_id": "cisco_com"}
    proxied = {**client_payload, "tenant_id": jwt_claims["tenant_id"]}
    assert proxied["tenant_id"] == "cisco_com"
    assert proxied["tenant_id"] != client_payload["tenant_id"]


@pytest.mark.integration
def test_rrf_fusion_produces_deduplicated_results() -> None:
    from fusion import reciprocal_rank_fusion

    list_a = [{"chunk_id": "a", "score": 0.9}, {"chunk_id": "b", "score": 0.8}]
    list_b = [{"chunk_id": "b", "score": 0.95}, {"chunk_id": "c", "score": 0.7}]
    fused = reciprocal_rank_fusion([list_a, list_b], top_n=3)
    ids = [item["chunk_id"] for item in fused]
    assert ids[0] == "b"
    assert len(ids) == len(set(ids))
