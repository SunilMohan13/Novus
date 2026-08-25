"""
Tests for service logging configuration.

query-service produced ~3900 log lines in 38 minutes, of which roughly 2600 were httpcore
transport DEBUG records and most of the remainder were duplicates of the service's own
lines. That made the logs unusable for diagnosis, which is a real operational failure even
though nothing was functionally broken.

These tests pin the three properties that caused it: chatty dependencies are capped, the
service logger does not double-emit through the root logger, and infrastructure polling is
kept out of the access log.
"""

from __future__ import annotations

import logging

import pytest
from logging_config import (
    HealthCheckFilter,
    NOISY_THIRD_PARTY_LOGGERS,
    quiet_noisy_loggers,
    setup_logging,
)


@pytest.fixture(autouse=True)
def _restore_logging():
    """Snapshot and restore global logging state, which setup_logging mutates."""
    root = logging.getLogger()
    saved_level = root.level
    saved_levels = {
        name: logging.getLogger(name).level
        for name in (*NOISY_THIRD_PARTY_LOGGERS, "uvicorn", "uvicorn.access", "uvicorn.error")
    }
    yield
    root.setLevel(saved_level)
    for name, level in saved_levels.items():
        logging.getLogger(name).setLevel(level)
        logging.getLogger(name).handlers.clear()


def test_service_logger_does_not_propagate() -> None:
    """
    Propagation to the root logger is what duplicated every line.

    The service logger has its own handler; if it also propagates, any root handler
    installed by a dependency prints a second copy in a different format.
    """
    logger = setup_logging("test-svc", log_level="INFO")
    
    assert logger.propagate is False
    assert len(logger.handlers) == 1


def test_httpcore_is_capped_even_at_debug() -> None:
    """
    httpcore was the single largest source of noise and was previously uncapped.

    Silencing httpx alone did nothing, because httpcore is a separate logger that sits
    underneath it and emits ~10 DEBUG records per HTTP request.
    """
    setup_logging("test-svc", log_level="DEBUG")
    
    assert logging.getLogger("httpcore").level >= logging.WARNING
    assert logging.getLogger("httpx").level >= logging.WARNING
    assert logging.getLogger("openai").level >= logging.WARNING


def test_debug_level_does_not_leak_to_the_root_logger() -> None:
    """
    Requesting DEBUG for a service must not turn on DEBUG globally.

    query-service set the root logger to its own level, which enabled DEBUG for every
    installed library at once.
    """
    setup_logging("test-svc", log_level="DEBUG")
    
    assert logging.getLogger("test-svc").level == logging.DEBUG
    for name in NOISY_THIRD_PARTY_LOGGERS:
        assert logging.getLogger(name).level >= logging.WARNING, name


def test_quiet_noisy_loggers_is_idempotent() -> None:
    quiet_noisy_loggers()
    quiet_noisy_loggers()
    
    assert logging.getLogger("httpcore").level == logging.WARNING


@pytest.mark.parametrize(
    "message",
    [
        '127.0.0.1:54046 - "GET /health HTTP/1.1" 200',
        '172.18.0.15:40492 - "GET /metrics HTTP/1.1" 200',
    ],
)
def test_health_and_metrics_access_logs_are_dropped(message: str) -> None:
    """Docker health checks and Prometheus scrapes must not fill the log."""
    record = logging.LogRecord(
        name="uvicorn.access",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg=message,
        args=(),
        exc_info=None,
    )
    
    assert HealthCheckFilter().filter(record) is False


def test_real_requests_still_appear_in_access_logs() -> None:
    """The filter must not swallow the requests that matter."""
    record = logging.LogRecord(
        name="uvicorn.access",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg='192.168.65.1:59211 - "POST /query/stream HTTP/1.1" 200',
        args=(),
        exc_info=None,
    )
    
    assert HealthCheckFilter().filter(record) is True


def test_uvicorn_loggers_get_exactly_one_handler() -> None:
    """
    Access logs were emitted twice: uvicorn's own handler plus the added service handler.

    The previous code added the service handler without clearing uvicorn's or disabling
    propagation.
    """
    setup_logging("test-svc", log_level="INFO")
    
    for name in ("uvicorn", "uvicorn.access", "uvicorn.error"):
        uvicorn_logger = logging.getLogger(name)
        assert len(uvicorn_logger.handlers) == 1, name
        assert uvicorn_logger.propagate is False, name
