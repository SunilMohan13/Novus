"""
Prompt registry for Novus services.

Resolves named, versioned prompts from Langfuse when it is configured and falls
back to bundled local defaults otherwise, so services keep working offline and
in environments where Langfuse is not deployed.
"""

from __future__ import annotations

import logging
import os
import re
import threading
from collections.abc import Mapping
from typing import Any

logger = logging.getLogger(__name__)

LANGFUSE_HOST_ENV = "LANGFUSE_HOST"
LANGFUSE_PUBLIC_KEY_ENV = "LANGFUSE_PUBLIC_KEY"
LANGFUSE_SECRET_KEY_ENV = "LANGFUSE_SECRET_KEY"

DEFAULT_PROMPT_LABEL = "production"

# Canonical prompt names. Callers should reference these constants rather than
# repeating string literals.
PROMPT_QUERY_SYNTHESIS = "novus/query-synthesis"
PROMPT_QUERY_AUGMENTATION_HYDE = "novus/query-augmentation-hyde"

# Bundled defaults. These are the authoritative offline copies and must stay
# byte-identical to the text registered in Langfuse under the same name.
LOCAL_PROMPTS: dict[str, str] = {
    PROMPT_QUERY_SYNTHESIS: (
        "Based on the following retrieved context, answer the user's question clearly. "
        "Use only information from the context. Do not mention sources or citations.\n\n"
        "Context:\n{{context}}\n\nQuestion: {{query}}\n\nAnswer:"
    ),
    PROMPT_QUERY_AUGMENTATION_HYDE: (
        "Write a concise factual paragraph that would answer the following question. "
        "Do not include disclaimers.\n\n"
        "Question: {{query}}\n\nParagraph:"
    ),
}

_VARIABLE_PATTERN = re.compile(r"\{\{\s*(\w+)\s*\}\}")


def compile_prompt(template: str, variables: Mapping[str, Any] | None = None) -> str:
    """Substitute ``{{name}}`` placeholders, matching Langfuse's compile semantics."""
    if not variables:
        return template

    def _replace(match: re.Match[str]) -> str:
        key = match.group(1)
        if key in variables:
            return str(variables[key])
        return match.group(0)

    return _VARIABLE_PATTERN.sub(_replace, template)


class PromptRegistry:
    """
    Resolve prompts by name from Langfuse, with in-process caching.

    Resolution order for each ``(name, label, version)`` key:

    1. In-process cache
    2. Langfuse, when host + public key + secret key are configured
    3. Bundled local default from :data:`LOCAL_PROMPTS`
    """

    def __init__(
        self,
        *,
        host: str | None = None,
        public_key: str | None = None,
        secret_key: str | None = None,
        defaults: Mapping[str, str] | None = None,
        client: Any | None = None,
    ) -> None:
        self.host = host if host is not None else os.getenv(LANGFUSE_HOST_ENV, "")
        self.public_key = (
            public_key if public_key is not None else os.getenv(LANGFUSE_PUBLIC_KEY_ENV, "")
        )
        self.secret_key = (
            secret_key if secret_key is not None else os.getenv(LANGFUSE_SECRET_KEY_ENV, "")
        )
        self._defaults: dict[str, str] = dict(defaults or LOCAL_PROMPTS)
        self._cache: dict[tuple[str, str, int | None], str] = {}
        self._lock = threading.Lock()
        self._client = client
        self._client_resolved = client is not None

    @property
    def langfuse_configured(self) -> bool:
        """True when all Langfuse connection settings are present."""
        return bool(self.host and self.public_key and self.secret_key)

    def register_default(self, name: str, template: str) -> None:
        """Register or override a bundled local default."""
        with self._lock:
            self._defaults[name] = template
            self._cache = {k: v for k, v in self._cache.items() if k[0] != name}

    def clear_cache(self) -> None:
        """Drop cached prompt bodies (used by tests and hot reloads)."""
        with self._lock:
            self._cache.clear()

    def get(
        self,
        name: str,
        *,
        label: str = DEFAULT_PROMPT_LABEL,
        version: int | None = None,
        variables: Mapping[str, Any] | None = None,
    ) -> str:
        """
        Return the prompt body for ``name``, compiled with ``variables``.

        Raises:
            KeyError: if the prompt is unknown to Langfuse and has no local default.
        """
        cache_key = (name, label, version)
        with self._lock:
            cached = self._cache.get(cache_key)
        if cached is not None:
            return compile_prompt(cached, variables)

        template = self._fetch_remote(name, label=label, version=version)
        source = "langfuse"
        if template is None:
            template = self._defaults.get(name)
            source = "local"

        if template is None:
            raise KeyError(f"No prompt registered for '{name}' (label={label}, version={version})")

        with self._lock:
            self._cache[cache_key] = template
        logger.debug("Resolved prompt '%s' from %s", name, source)
        return compile_prompt(template, variables)

    def _fetch_remote(
        self,
        name: str,
        *,
        label: str,
        version: int | None,
    ) -> str | None:
        """Fetch a prompt body from Langfuse; return None to trigger local fallback."""
        client = self._get_client()
        if client is None:
            return None

        try:
            kwargs: dict[str, Any] = {}
            if version is not None:
                kwargs["version"] = version
            else:
                kwargs["label"] = label
            prompt = client.get_prompt(name, **kwargs)
        except Exception as exc:
            logger.warning("Langfuse prompt fetch failed for '%s': %s", name, exc)
            return None

        template = getattr(prompt, "prompt", None)
        if isinstance(template, str) and template:
            return template

        logger.warning("Langfuse returned an unusable prompt body for '%s'", name)
        return None

    def _get_client(self) -> Any | None:
        """Lazily build the Langfuse client; None means "use local defaults"."""
        if self._client_resolved:
            return self._client

        with self._lock:
            if self._client_resolved:
                return self._client
            self._client_resolved = True

            if not self.langfuse_configured:
                logger.info("Langfuse not configured; prompt registry using local defaults")
                self._client = None
                return None

            try:
                from langfuse import Langfuse
            except ImportError:
                logger.warning("langfuse package not installed; using local prompt defaults")
                self._client = None
                return None

            try:
                self._client = Langfuse(
                    host=self.host,
                    public_key=self.public_key,
                    secret_key=self.secret_key,
                )
            except Exception as exc:
                logger.warning("Langfuse client init failed: %s; using local prompt defaults", exc)
                self._client = None

            return self._client


_registry: PromptRegistry | None = None
_registry_lock = threading.Lock()


def get_prompt_registry() -> PromptRegistry:
    """Return the process-wide prompt registry."""
    global _registry
    if _registry is None:
        with _registry_lock:
            if _registry is None:
                _registry = PromptRegistry()
    return _registry


def reset_prompt_registry() -> None:
    """Discard the process-wide registry (used by tests and config reloads)."""
    global _registry
    with _registry_lock:
        _registry = None


def get_prompt(
    name: str,
    *,
    label: str = DEFAULT_PROMPT_LABEL,
    version: int | None = None,
    variables: Mapping[str, Any] | None = None,
) -> str:
    """Convenience wrapper around :meth:`PromptRegistry.get`."""
    return get_prompt_registry().get(
        name,
        label=label,
        version=version,
        variables=variables,
    )
