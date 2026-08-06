"""Unit tests for JWT tenant_id binding in the API gateway."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest
from app.security import (
    create_access_token,
    derive_tenant_id,
    get_current_tenant_id,
    verify_token,
)
from fastapi import HTTPException
from jose import jwt


@pytest.fixture
def jwt_settings() -> MagicMock:
    settings = MagicMock()
    settings.jwt_secret = "test-secret-key-for-unit-tests"
    settings.jwt_algorithm = "HS256"
    settings.jwt_expires_minutes = 60
    return settings


def test_derive_tenant_id_from_email() -> None:
    assert derive_tenant_id("alice@cisco.com") == "cisco_com"
    assert derive_tenant_id("bob@acme.io") == "acme_io"


def test_create_access_token_includes_tenant_id(jwt_settings: MagicMock) -> None:
    with patch("app.security.get_settings", return_value=jwt_settings):
        token = create_access_token("user@example.com")
    payload = jwt.decode(
        token,
        jwt_settings.jwt_secret,
        algorithms=[jwt_settings.jwt_algorithm],
    )
    assert payload["sub"] == "user@example.com"
    assert payload["tenant_id"] == "example_com"
    assert payload["type"] == "access_token"


def test_create_access_token_accepts_explicit_tenant(jwt_settings: MagicMock) -> None:
    with patch("app.security.get_settings", return_value=jwt_settings):
        token = create_access_token("user@example.com", tenant_id="custom_tenant")
    payload = jwt.get_unverified_claims(token)
    assert payload["tenant_id"] == "custom_tenant"


@pytest.mark.asyncio
async def test_verify_token_requires_tenant_id_claim(jwt_settings: MagicMock) -> None:
    expire = datetime.now(UTC) + timedelta(minutes=5)
    token = jwt.encode(
        {"sub": "user@example.com", "exp": expire},
        jwt_settings.jwt_secret,
        algorithm=jwt_settings.jwt_algorithm,
    )
    with (
        patch("app.security.get_settings", return_value=jwt_settings),
        pytest.raises(HTTPException) as exc,
    ):
        await verify_token(f"Bearer {token}")
    assert exc.value.status_code == 401
    assert "tenant_id" in exc.value.detail


@pytest.mark.asyncio
async def test_verify_token_returns_sub_and_tenant_id(jwt_settings: MagicMock) -> None:
    with patch("app.security.get_settings", return_value=jwt_settings):
        token = create_access_token("analyst@cisco.com")
        claims = await verify_token(f"Bearer {token}")
    assert claims == {"sub": "analyst@cisco.com", "tenant_id": "cisco_com"}


@pytest.mark.asyncio
async def test_get_current_tenant_id_dependency(jwt_settings: MagicMock) -> None:
    with patch("app.security.get_settings", return_value=jwt_settings):
        token = create_access_token("ops@novus.ai")
        tenant_id = await get_current_tenant_id(f"Bearer {token}")
    assert tenant_id == "novus_ai"


@pytest.mark.asyncio
async def test_verify_token_rejects_missing_bearer_prefix(jwt_settings: MagicMock) -> None:
    with (
        patch("app.security.get_settings", return_value=jwt_settings),
        pytest.raises(HTTPException) as exc,
    ):
        await verify_token("not-a-bearer-token")
    assert exc.value.status_code == 401
