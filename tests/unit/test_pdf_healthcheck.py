"""
Tests for the PDF worker container healthcheck.

The old checks were both wrong in the same direction: one reported healthy for any
live process, and the compose one curled a path prometheus_client never serves, so
it reported unhealthy forever. These tests pin down that the new check
distinguishes "still loading models", "wedged", and "working".
"""

from __future__ import annotations

import time
from unittest.mock import patch

from tests.conftest import load_service_module

healthcheck = load_service_module("pdf-processing-service", "healthcheck")


def _body(ready: float | None, heartbeat_age: float | None) -> str:
    lines = [
        "# HELP pdf_processing_queue_size Current processing queue size",
        "# TYPE pdf_processing_queue_size gauge",
        "pdf_processing_queue_size 0.0",
    ]
    if ready is not None:
        lines.append(f"{healthcheck.READY_METRIC} {ready}")
    if heartbeat_age is not None:
        lines.append(f"{healthcheck.HEARTBEAT_METRIC} {time.time() - heartbeat_age}")
    return "\n".join(lines) + "\n"


def _check(body: str, max_age: float = 90.0):
    with patch.object(healthcheck, "_read_metrics", return_value=body):
        return healthcheck.check("http://127.0.0.1:8004/", max_age)


class TestParsing:
    def test_an_unlabelled_gauge_is_read(self):
        assert healthcheck._parse_metric("some_metric 4.0\n", "some_metric") == 4.0

    def test_comments_are_ignored(self):
        body = "# TYPE some_metric gauge\nsome_metric 1.0\n"
        assert healthcheck._parse_metric(body, "some_metric") == 1.0

    def test_a_suffixed_metric_is_not_mistaken_for_the_one_asked_for(self):
        """
        prometheus_client emits companion series such as `_created`. Matching on a
        bare prefix would read the wrong number and, for a timestamp gauge, that
        wrong number is a plausible-looking unix time.
        """
        body = "some_metric_created 1700000000.0\n"
        assert healthcheck._parse_metric(body, "some_metric") is None

    def test_a_missing_metric_reads_as_absent(self):
        assert healthcheck._parse_metric("other 1.0\n", "some_metric") is None


class TestHealthDecision:
    def test_a_warm_worker_with_a_fresh_heartbeat_is_healthy(self):
        healthy, reason = _check(_body(ready=1.0, heartbeat_age=5))
        assert healthy is True
        assert "ready" in reason

    def test_a_worker_still_loading_models_is_not_yet_healthy(self):
        healthy, reason = _check(_body(ready=0.0, heartbeat_age=1))
        assert healthy is False
        assert "initialis" in reason

    def test_a_wedged_poll_loop_is_unhealthy(self):
        healthy, reason = _check(_body(ready=1.0, heartbeat_age=600))
        assert healthy is False
        assert "poll loop" in reason

    def test_a_long_document_does_not_make_the_worker_look_unhealthy(self):
        """
        The heartbeat is a separate task, so it keeps ticking through a 20-minute
        conversion. If it did not, the container would be restarted mid-document
        and the work thrown away.
        """
        healthy, _ = _check(_body(ready=1.0, heartbeat_age=11))
        assert healthy is True

    def test_metrics_present_but_heartbeat_missing_is_unhealthy(self):
        healthy, reason = _check(_body(ready=1.0, heartbeat_age=None))
        assert healthy is False
        assert healthcheck.HEARTBEAT_METRIC in reason

    def test_an_unreachable_endpoint_is_unhealthy(self):
        with patch.object(healthcheck, "_read_metrics", side_effect=OSError("connection refused")):
            healthy, reason = healthcheck.check("http://127.0.0.1:8004/", 90.0)
        assert healthy is False
        assert "unreachable" in reason
