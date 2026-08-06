"""Tests for Weaviate API key credential construction."""

import pytest

from services.shared.weaviate_auth import (
    WEAVIATE_API_KEY_ENV,
    get_weaviate_auth,
    weaviate_auth_headers,
)


@pytest.mark.parametrize("placeholder", ["", "   ", "None", "none", "null", "changeme"])
def test_placeholders_yield_no_credentials(placeholder):
    assert get_weaviate_auth(placeholder) is None
    assert weaviate_auth_headers(placeholder) == {}


def test_explicit_key_builds_bearer_header():
    assert weaviate_auth_headers("secret-key") == {"Authorization": "Bearer secret-key"}


def test_key_is_stripped():
    assert weaviate_auth_headers("  secret-key  ") == {"Authorization": "Bearer secret-key"}


def test_falls_back_to_environment(monkeypatch):
    monkeypatch.setenv(WEAVIATE_API_KEY_ENV, "env-key")
    assert weaviate_auth_headers() == {"Authorization": "Bearer env-key"}


def test_explicit_empty_string_does_not_fall_back_to_environment(monkeypatch):
    monkeypatch.setenv(WEAVIATE_API_KEY_ENV, "env-key")
    assert weaviate_auth_headers("") == {}


def test_missing_environment_yields_no_credentials(monkeypatch):
    monkeypatch.delenv(WEAVIATE_API_KEY_ENV, raising=False)
    assert get_weaviate_auth() is None
    assert weaviate_auth_headers() == {}


def test_real_key_builds_weaviate_auth_object(monkeypatch):
    monkeypatch.delenv(WEAVIATE_API_KEY_ENV, raising=False)
    auth = get_weaviate_auth("real-key")
    assert auth is not None
    assert auth.api_key == "real-key"
