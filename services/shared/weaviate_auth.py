"""
Weaviate authentication helpers.

Weaviate runs with AUTHENTICATION_APIKEY_ENABLED and anonymous access disabled
(see docker-compose.yaml), so every client must present the key published as
WEAVIATE_API_KEY. Pass the result of get_weaviate_auth() as the
auth_credentials argument of weaviate.connect_to_custom().
"""

import os
from typing import Any

WEAVIATE_API_KEY_ENV = "WEAVIATE_API_KEY"

# Historical placeholder values that must not be treated as a real credential.
_PLACEHOLDERS = frozenset({"none", "null", "changeme"})


def _resolve_key(api_key: str | None) -> str:
    raw = api_key if api_key is not None else os.getenv(WEAVIATE_API_KEY_ENV, "")
    key = (raw or "").strip()
    if not key or key.lower() in _PLACEHOLDERS:
        return ""
    return key


def get_weaviate_auth(api_key: str | None = None) -> Any | None:
    """
    Build Weaviate API key credentials.

    Args:
        api_key: Explicit key. Falls back to the WEAVIATE_API_KEY environment
            variable when omitted.

    Returns:
        An Auth credential, or None when no key is configured so that clients
        still work against a Weaviate with anonymous access enabled.
    """
    key = _resolve_key(api_key)
    if not key:
        return None

    from weaviate.classes.init import Auth

    return Auth.api_key(key)


def weaviate_auth_headers(api_key: str | None = None) -> dict[str, str]:
    """
    Build headers for direct REST calls to Weaviate endpoints that the Python
    client does not cover.
    """
    key = _resolve_key(api_key)
    return {"Authorization": f"Bearer {key}"} if key else {}
