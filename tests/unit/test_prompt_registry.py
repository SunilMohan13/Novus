"""Unit tests for the Langfuse-backed prompt registry."""

from __future__ import annotations

import builtins
import sys
from typing import Any
from unittest.mock import MagicMock

import pytest
from prompt_registry import (
    LANGFUSE_HOST_ENV,
    LANGFUSE_PUBLIC_KEY_ENV,
    LANGFUSE_SECRET_KEY_ENV,
    LOCAL_PROMPTS,
    PROMPT_QUERY_AUGMENTATION_HYDE,
    PROMPT_QUERY_SYNTHESIS,
    PromptRegistry,
    compile_prompt,
    get_prompt,
    get_prompt_registry,
    reset_prompt_registry,
)


@pytest.fixture(autouse=True)
def _clear_langfuse_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Registry must default to offline mode unless a test opts in."""
    for env in (LANGFUSE_HOST_ENV, LANGFUSE_PUBLIC_KEY_ENV, LANGFUSE_SECRET_KEY_ENV):
        monkeypatch.delenv(env, raising=False)
    reset_prompt_registry()
    yield
    reset_prompt_registry()


@pytest.fixture
def langfuse_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(LANGFUSE_HOST_ENV, "http://langfuse:3000")
    monkeypatch.setenv(LANGFUSE_PUBLIC_KEY_ENV, "pk-test")
    monkeypatch.setenv(LANGFUSE_SECRET_KEY_ENV, "sk-test")


def _fake_langfuse_module(body: str) -> tuple[MagicMock, MagicMock]:
    """Build a stand-in `langfuse` module whose client returns `body`."""
    client = MagicMock()
    client.get_prompt = MagicMock(return_value=MagicMock(prompt=body))

    module = MagicMock()
    module.Langfuse = MagicMock(return_value=client)
    return module, client


def test_local_defaults_used_when_langfuse_unconfigured() -> None:
    registry = PromptRegistry()

    assert not registry.langfuse_configured
    assert registry.get(PROMPT_QUERY_SYNTHESIS) == LOCAL_PROMPTS[PROMPT_QUERY_SYNTHESIS]


def test_fallback_when_langfuse_package_missing(
    monkeypatch: pytest.MonkeyPatch,
    langfuse_env: None,
) -> None:
    monkeypatch.delitem(sys.modules, "langfuse", raising=False)
    real_import = builtins.__import__

    def _blocked_import(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "langfuse":
            raise ImportError("No module named 'langfuse'")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", _blocked_import)

    registry = PromptRegistry()
    assert registry.langfuse_configured
    assert registry.get(PROMPT_QUERY_SYNTHESIS) == LOCAL_PROMPTS[PROMPT_QUERY_SYNTHESIS]


def test_prompt_resolved_from_langfuse(
    monkeypatch: pytest.MonkeyPatch,
    langfuse_env: None,
) -> None:
    module, client = _fake_langfuse_module("Remote synthesis prompt for {{query}}")
    monkeypatch.setitem(sys.modules, "langfuse", module)

    registry = PromptRegistry()
    result = registry.get(PROMPT_QUERY_SYNTHESIS, variables={"query": "BGP timers"})

    assert result == "Remote synthesis prompt for BGP timers"
    module.Langfuse.assert_called_once_with(
        host="http://langfuse:3000",
        public_key="pk-test",
        secret_key="sk-test",
    )
    client.get_prompt.assert_called_once_with(PROMPT_QUERY_SYNTHESIS, label="production")


def test_explicit_version_requested_instead_of_label() -> None:
    module, client = _fake_langfuse_module("versioned body")
    registry = PromptRegistry(
        host="http://langfuse:3000",
        public_key="pk-test",
        secret_key="sk-test",
        client=module.Langfuse.return_value,
    )

    assert registry.get(PROMPT_QUERY_SYNTHESIS, version=7) == "versioned body"
    client.get_prompt.assert_called_once_with(PROMPT_QUERY_SYNTHESIS, version=7)


def test_resolved_prompt_is_cached_in_process() -> None:
    module, client = _fake_langfuse_module("cached body")
    registry = PromptRegistry(
        host="http://langfuse:3000",
        public_key="pk-test",
        secret_key="sk-test",
        client=module.Langfuse.return_value,
    )

    assert registry.get(PROMPT_QUERY_SYNTHESIS) == "cached body"
    assert registry.get(PROMPT_QUERY_SYNTHESIS) == "cached body"
    assert client.get_prompt.call_count == 1

    registry.clear_cache()
    assert registry.get(PROMPT_QUERY_SYNTHESIS) == "cached body"
    assert client.get_prompt.call_count == 2


def test_langfuse_fetch_error_falls_back_to_local() -> None:
    client = MagicMock()
    client.get_prompt = MagicMock(side_effect=RuntimeError("langfuse unreachable"))

    registry = PromptRegistry(
        host="http://langfuse:3000",
        public_key="pk-test",
        secret_key="sk-test",
        client=client,
    )

    assert registry.get(PROMPT_QUERY_SYNTHESIS) == LOCAL_PROMPTS[PROMPT_QUERY_SYNTHESIS]
    client.get_prompt.assert_called_once()


def test_empty_remote_body_falls_back_to_local() -> None:
    client = MagicMock()
    client.get_prompt = MagicMock(return_value=MagicMock(prompt=""))

    registry = PromptRegistry(
        host="http://langfuse:3000",
        public_key="pk-test",
        secret_key="sk-test",
        client=client,
    )

    assert registry.get(PROMPT_QUERY_AUGMENTATION_HYDE) == (
        LOCAL_PROMPTS[PROMPT_QUERY_AUGMENTATION_HYDE]
    )


def test_unknown_prompt_raises_key_error() -> None:
    registry = PromptRegistry()
    with pytest.raises(KeyError, match="novus/does-not-exist"):
        registry.get("novus/does-not-exist")


def test_register_default_overrides_and_invalidates_cache() -> None:
    registry = PromptRegistry()
    assert registry.get(PROMPT_QUERY_SYNTHESIS) == LOCAL_PROMPTS[PROMPT_QUERY_SYNTHESIS]

    registry.register_default(PROMPT_QUERY_SYNTHESIS, "override {{query}}")
    assert registry.get(PROMPT_QUERY_SYNTHESIS, variables={"query": "ospf"}) == "override ospf"


def test_synthesis_default_matches_prior_inline_prompt() -> None:
    """Migrated prompt must render exactly what execution_engine used to build."""
    context = "[1] chunk text"
    query = "How do I configure BGP?"
    expected = (
        "Based on the following retrieved context, answer the user's question clearly. "
        "Use only information from the context. Do not mention sources or citations.\n\n"
        f"Context:\n{context}\n\nQuestion: {query}\n\nAnswer:"
    )

    rendered = get_prompt(
        PROMPT_QUERY_SYNTHESIS,
        variables={"context": context, "query": query},
    )
    assert rendered == expected


def test_hyde_default_matches_prior_inline_prompt() -> None:
    query = "What is MPLS?"
    expected = (
        "Write a concise factual paragraph that would answer the following question. "
        "Do not include disclaimers.\n\n"
        f"Question: {query}\n\nParagraph:"
    )

    assert get_prompt(PROMPT_QUERY_AUGMENTATION_HYDE, variables={"query": query}) == expected


def test_compile_prompt_leaves_unknown_placeholders_intact() -> None:
    assert compile_prompt("{{a}}/{{b}}", {"a": "1"}) == "1/{{b}}"
    assert compile_prompt("{{ a }}", {"a": "spaced"}) == "spaced"
    assert compile_prompt("no vars", None) == "no vars"


def test_module_registry_is_a_singleton() -> None:
    assert get_prompt_registry() is get_prompt_registry()
    first = get_prompt_registry()
    reset_prompt_registry()
    assert get_prompt_registry() is not first
