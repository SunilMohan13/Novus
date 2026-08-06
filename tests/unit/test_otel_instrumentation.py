"""
Tests for OpenTelemetry setup degradation behavior.

The original implementation imported the core SDK and every per-library
instrumentor in one try/except. A single unpinned instrumentor therefore
disabled all tracing silently. These tests pin the corrected behavior:
missing optional instrumentors must cost only that library's spans.
"""

from __future__ import annotations

import builtins
import sys
from typing import Any
from unittest.mock import MagicMock, patch

import otel_instrumentation
import pytest


@pytest.fixture(autouse=True)
def _reset_instrumented_flag() -> Any:
    otel_instrumentation._INSTRUMENTED = False
    yield
    otel_instrumentation._INSTRUMENTED = False


def _blocking_importer(*blocked: str):
    """Return an __import__ replacement that raises for the given modules."""
    real_import = builtins.__import__

    def _fake(name: str, *args: Any, **kwargs: Any) -> Any:
        if any(name == b or name.startswith(b + ".") for b in blocked):
            raise ImportError(f"No module named {name!r}")
        return real_import(name, *args, **kwargs)

    return _fake


def test_disabled_by_env_var(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ENABLE_DISTRIBUTED_TRACING", "false")

    otel_instrumentation.setup_otel("test-service")

    assert otel_instrumentation._INSTRUMENTED is False


def test_missing_core_sdk_skips_instrumentation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ENABLE_DISTRIBUTED_TRACING", "true")

    with patch.object(
        builtins, "__import__", _blocking_importer("opentelemetry.sdk")
    ):
        otel_instrumentation.setup_otel("test-service")

    assert otel_instrumentation._INSTRUMENTED is False


def test_missing_httpx_instrumentor_still_enables_tracing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # This is the regression: httpx used to be imported alongside the SDK, so
    # its absence disabled tracing entirely instead of just untracing httpx.
    pytest.importorskip("opentelemetry.sdk", reason="opentelemetry SDK not installed")
    monkeypatch.setenv("ENABLE_DISTRIBUTED_TRACING", "true")

    with patch.object(
        builtins,
        "__import__",
        _blocking_importer("opentelemetry.instrumentation.httpx"),
    ):
        otel_instrumentation.setup_otel("test-service")

    assert otel_instrumentation._INSTRUMENTED is True


def test_setup_is_idempotent(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("opentelemetry.sdk", reason="opentelemetry SDK not installed")
    monkeypatch.setenv("ENABLE_DISTRIBUTED_TRACING", "true")

    otel_instrumentation.setup_otel("test-service")
    first = otel_instrumentation._INSTRUMENTED

    with patch("opentelemetry.sdk.trace.TracerProvider") as provider:
        otel_instrumentation.setup_otel("test-service")
        provider.assert_not_called()

    assert first is otel_instrumentation._INSTRUMENTED


def test_instrument_fastapi_noop_when_not_initialized() -> None:
    otel_instrumentation._INSTRUMENTED = False

    # Must not raise even though setup_otel was never called.
    otel_instrumentation.instrument_fastapi(MagicMock())


def test_instrument_fastapi_survives_missing_instrumentor() -> None:
    otel_instrumentation._INSTRUMENTED = True

    with patch.object(
        builtins,
        "__import__",
        _blocking_importer("opentelemetry.instrumentation.fastapi"),
    ):
        otel_instrumentation.instrument_fastapi(MagicMock())


def test_get_tracer_returns_none_without_opentelemetry() -> None:
    with (
        patch.dict(sys.modules, {"opentelemetry": None}),
        patch.object(builtins, "__import__", _blocking_importer("opentelemetry")),
    ):
        assert otel_instrumentation.get_tracer(__name__) is None
