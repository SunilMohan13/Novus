"""
Container healthcheck for the PDF processing worker.

The previous check looked for a process whose command line contained
``worker.py``, which reports healthy for a worker that has been detached from its
consumer group or whose poll loop is wedged: the process is still there, it is
just not doing anything. The compose healthcheck instead curled
``/health`` on the metrics port, which prometheus_client does not serve, so it
failed permanently.

This scrapes the metrics endpoint the worker already exposes and checks two
things it cannot fake: that initialisation completed, and that the poll loop has
run recently.

Exit code 0 means healthy; 1 means unhealthy, with the reason on stderr.
"""

from __future__ import annotations

import os
import sys
import time
import urllib.error
import urllib.request

READY_METRIC = "pdf_processing_worker_ready"
HEARTBEAT_METRIC = "pdf_processing_worker_heartbeat_timestamp_seconds"

# The heartbeat loop ticks every 10s. Allowing 90s tolerates a slow tick and a
# GC pause without tolerating a wedged loop. It is independent of document
# processing time: the heartbeat is a separate task, so a 20-minute document does
# not stop it.
DEFAULT_MAX_HEARTBEAT_AGE = 90.0


def _parse_metric(body: str, name: str) -> float | None:
    """Pull a single unlabelled gauge value out of a Prometheus exposition body."""
    for line in body.splitlines():
        if not line or line.startswith("#"):
            continue
        if not line.startswith(name):
            continue
        remainder = line[len(name) :].lstrip()
        # Skip a labelled series of a same-prefixed metric, e.g. `_created`.
        if remainder.startswith(("{", "_")) or not remainder:
            continue
        try:
            return float(remainder.split()[0])
        except (ValueError, IndexError):
            return None
    return None


def _read_metrics(url: str) -> str:
    """Scrape the local metrics endpoint."""
    with urllib.request.urlopen(url, timeout=5) as response:  # noqa: S310 - fixed localhost URL
        return response.read().decode("utf-8", errors="replace")


def check(url: str, max_heartbeat_age: float) -> tuple[bool, str]:
    try:
        body = _read_metrics(url)
    except (urllib.error.URLError, OSError) as exc:
        return False, f"metrics endpoint {url} unreachable: {exc}"

    ready = _parse_metric(body, READY_METRIC)
    if ready is None:
        return False, f"{READY_METRIC} not exported yet"
    if ready < 1:
        return False, "worker has not finished initialising"

    heartbeat = _parse_metric(body, HEARTBEAT_METRIC)
    if heartbeat is None:
        return False, f"{HEARTBEAT_METRIC} not exported yet"

    age = time.time() - heartbeat
    if age > max_heartbeat_age:
        return False, f"poll loop last ran {age:.0f}s ago (limit {max_heartbeat_age:.0f}s)"

    return True, f"ready, heartbeat {age:.0f}s old"


def main() -> int:
    port = os.getenv("METRICS_PORT", "8004")
    url = f"http://127.0.0.1:{port}/"
    max_age = float(os.getenv("HEALTHCHECK_MAX_HEARTBEAT_AGE", DEFAULT_MAX_HEARTBEAT_AGE))

    healthy, reason = check(url, max_age)
    stream = sys.stdout if healthy else sys.stderr
    print(reason, file=stream)
    return 0 if healthy else 1


if __name__ == "__main__":
    sys.exit(main())
