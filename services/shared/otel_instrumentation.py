"""
OpenTelemetry instrumentation helpers for Novus microservices.
"""

from __future__ import annotations

import logging
import os

logger = logging.getLogger(__name__)

_INSTRUMENTED = False


def setup_otel(
    service_name: str,
    *,
    otlp_endpoint: str | None = None,
    sample_rate: float = 1.0,
) -> None:
    """
    Initialize OpenTelemetry tracing and metrics for a service.

    Safe to call multiple times; only instruments once per process.
    """
    global _INSTRUMENTED
    if _INSTRUMENTED:
        return

    if os.getenv("ENABLE_DISTRIBUTED_TRACING", "true").lower() not in (
        "1",
        "true",
        "yes",
    ):
        logger.info("OpenTelemetry disabled via ENABLE_DISTRIBUTED_TRACING")
        return

    # Core API/SDK/exporter are required for any tracing at all.
    try:
        from opentelemetry import trace
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import (
            OTLPSpanExporter,
        )
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
    except ImportError as exc:
        logger.warning(
            "OpenTelemetry core packages not installed (%s); skipping instrumentation",
            exc,
        )
        return

    endpoint = otlp_endpoint or os.getenv("JAEGER_ENDPOINT", "http://jaeger:4317")
    resource = Resource.create(
        {
            "service.name": service_name,
            "service.version": os.getenv("SERVICE_VERSION", "1.0.0"),
            "deployment.environment": os.getenv("ENVIRONMENT", "development"),
        }
    )
    provider = TracerProvider(resource=resource)
    exporter = OTLPSpanExporter(endpoint=endpoint, insecure=True)
    provider.add_span_processor(BatchSpanProcessor(exporter))
    trace.set_tracer_provider(provider)

    # Per-library instrumentors are optional. Importing them alongside the core
    # SDK would mean one unpinned package silently disables all tracing, so each
    # is isolated and a failure only costs that library's spans.
    try:
        from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor

        HTTPXClientInstrumentor().instrument()
    except ImportError:
        logger.info(
            "opentelemetry-instrumentation-httpx not installed; "
            "outbound HTTP calls will not be traced"
        )
    except Exception as exc:  # pragma: no cover
        logger.debug("HTTPX instrumentation skipped: %s", exc)

    _INSTRUMENTED = True
    logger.info("OpenTelemetry initialized for %s -> %s", service_name, endpoint)


def instrument_fastapi(app: object) -> None:
    """Instrument a FastAPI application if OTel is active."""
    if not _INSTRUMENTED:
        return
    try:
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

        FastAPIInstrumentor.instrument_app(app)  # type: ignore[arg-type]
    except ImportError:
        logger.warning(
            "opentelemetry-instrumentation-fastapi not installed; "
            "HTTP request spans will not be recorded"
        )
    except Exception as exc:  # pragma: no cover
        logger.debug("FastAPI instrumentation skipped: %s", exc)


def get_tracer(name: str):
    """Return a tracer for manual spans."""
    try:
        from opentelemetry import trace

        return trace.get_tracer(name)
    except ImportError:
        return None
