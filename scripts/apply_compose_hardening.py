#!/usr/bin/env python3
"""
Idempotently add healthchecks and resource limits to docker-compose.yaml.

Runs as a text transform rather than a YAML round-trip so that comments,
key ordering and formatting in the hand-maintained compose file survive.

Healthcheck commands use only binaries known to ship in each base image.
Where a vendor documents a specific probe, that probe is used verbatim.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

COMPOSE = Path(__file__).resolve().parents[1] / "docker-compose.yaml"

# Python worker containers have no listening port. Checking for the live
# process in /proc avoids depending on procps/curl being installed.
WORKER_PROBE = (
    "python -c 'import os,sys;"
    'sys.exit(0 if any("{needle}" in open("/proc/"+p+"/cmdline").read() '
    "for p in os.listdir(\"/proc\") if p.isdigit()) else 1)'"
)


def http_probe(port: int, path: str = "/health") -> list[str]:
    return ["CMD", "curl", "-f", f"http://localhost:{port}{path}"]


def wget_probe(port: int, path: str) -> list[str]:
    return [
        "CMD",
        "wget",
        "--no-verbose",
        "--tries=1",
        "--spider",
        f"http://localhost:{port}{path}",
    ]


def worker_probe(needle: str) -> list[str]:
    return ["CMD-SHELL", WORKER_PROBE.format(needle=needle)]


# service -> (healthcheck test, interval, timeout, retries, start_period,
#             cpu limit, memory limit, memory reservation)
SPEC: dict[str, dict] = {
    "zookeeper": {
        "test": ["CMD-SHELL", "echo srvr | nc localhost 2181 || exit 1"],
        "start_period": "20s",
        "cpus": "0.50",
        "memory": "512M",
        "reservation": "256M",
    },
    "weaviate": {
        # Probe documented by Weaviate; the image ships wget, not curl.
        "test": wget_probe(8080, "/v1/.well-known/ready"),
        "start_period": "40s",
        "cpus": "2.00",
        "memory": "4G",
        "reservation": "1G",
    },
    "arangodb": {
        "test": http_probe(8529, "/_api/version"),
        "start_period": "40s",
        "cpus": "2.00",
        "memory": "2G",
        "reservation": "1G",
    },
    "minio": {
        # MinIO removed curl from its image; mc is bundled.
        "test": ["CMD", "mc", "ready", "local"],
        "start_period": "20s",
        "cpus": "1.00",
        "memory": "1G",
        "reservation": "256M",
    },
    "upload-service": {
        "test": http_probe(8001),
        "start_period": "20s",
        "cpus": "1.00",
        "memory": "1G",
        "reservation": "256M",
    },
    "pdf-processing-service": {
        "test": http_probe(8004),
        "start_period": "40s",
    },
    "collection-registry": {
        "test": http_probe(8003),
        "start_period": "20s",
        "cpus": "0.50",
        "memory": "512M",
        "reservation": "128M",
    },
    "embedding-service": {
        "test": worker_probe("worker"),
        "start_period": "60s",
        "cpus": "2.00",
        "memory": "4G",
        "reservation": "1G",
    },
    "weaviate-manager": {
        "test": worker_probe("worker"),
        "start_period": "30s",
        "cpus": "1.00",
        "memory": "1G",
        "reservation": "256M",
    },
    "arangodb-updater": {
        "test": worker_probe("worker"),
        "start_period": "30s",
        "cpus": "1.00",
        "memory": "1G",
        "reservation": "256M",
    },
    "knowledge-compiler": {
        "test": worker_probe("worker"),
        "start_period": "30s",
        "cpus": "1.00",
        "memory": "2G",
        "reservation": "512M",
    },
    "knowledge-validator": {
        "test": worker_probe("worker"),
        "start_period": "30s",
        "cpus": "1.00",
        "memory": "2G",
        "reservation": "512M",
    },
    "memory-service": {
        "test": worker_probe("worker"),
        "start_period": "30s",
        "cpus": "0.50",
        "memory": "512M",
        "reservation": "128M",
    },
    "litellm": {
        "cpus": "1.00",
        "memory": "1G",
        "reservation": "256M",
    },
    "langfuse": {
        "test": wget_probe(3000, "/api/public/health"),
        "start_period": "60s",
        "cpus": "1.00",
        "memory": "1G",
        "reservation": "256M",
    },
    "langfuse-db": {
        "test": ["CMD-SHELL", "pg_isready -U ${LANGFUSE_DB_USER:-langfuse}"],
        "start_period": "20s",
        "cpus": "1.00",
        "memory": "1G",
        "reservation": "256M",
    },
    "pushgateway": {
        "test": wget_probe(9091, "/-/healthy"),
        "start_period": "10s",
        "cpus": "0.25",
        "memory": "256M",
        "reservation": "64M",
    },
    "prometheus": {
        "test": wget_probe(9090, "/-/healthy"),
        "start_period": "20s",
        "cpus": "1.00",
        "memory": "2G",
        "reservation": "512M",
    },
    "grafana": {
        "test": http_probe(3000, "/api/health"),
        "start_period": "30s",
        "cpus": "0.50",
        "memory": "512M",
        "reservation": "128M",
    },
    "jaeger": {
        "test": wget_probe(14269, "/"),
        "start_period": "20s",
        "cpus": "0.50",
        "memory": "1G",
        "reservation": "256M",
    },
    "loki": {
        "test": wget_probe(3100, "/ready"),
        "start_period": "30s",
        "cpus": "0.50",
        "memory": "1G",
        "reservation": "256M",
    },
    "novus-chat": {
        "test": wget_probe(80, "/"),
        "start_period": "15s",
        "cpus": "0.50",
        "memory": "256M",
        "reservation": "64M",
    },
    # redis-exporter and promtail run from scratch/minimal images with no
    # shell or HTTP client, so a container-local probe is not possible.
    "redis-exporter": {
        "cpus": "0.25",
        "memory": "128M",
        "reservation": "32M",
    },
    "promtail": {
        "cpus": "0.25",
        "memory": "256M",
        "reservation": "64M",
    },
}

VOLUME_OR_NET = re.compile(r"^(volumes|networks):\s*$")
SERVICE_RE = re.compile(r"^  ([a-z0-9][a-z0-9_-]*):\s*$")


def yaml_dq(value: str) -> str:
    """Render a YAML double-quoted scalar, escaping backslashes and quotes."""
    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def render_test(test: list[str]) -> str:
    inner = ", ".join(yaml_dq(t) for t in test)
    return f"      test: [{inner}]"


def build_healthcheck(spec: dict) -> list[str]:
    return [
        "    healthcheck:",
        render_test(spec["test"]),
        f"      interval: {spec.get('interval', '30s')}",
        f"      timeout: {spec.get('timeout', '10s')}",
        f"      retries: {spec.get('retries', 5)}",
        f"      start_period: {spec.get('start_period', '30s')}",
    ]


def build_deploy(spec: dict) -> list[str]:
    return [
        "    deploy:",
        "      resources:",
        "        limits:",
        f"          cpus: '{spec['cpus']}'",
        f"          memory: {spec['memory']}",
        "        reservations:",
        f"          memory: {spec['reservation']}",
    ]


def parse_services(lines: list[str]) -> dict[str, dict]:
    """Map service name -> {start, end, has_healthcheck, has_deploy}."""
    found: dict[str, dict] = {}
    order: list[str] = []
    in_services = False
    cur: str | None = None

    for i, line in enumerate(lines):
        if line.startswith("services:"):
            in_services = True
            continue
        if not in_services:
            continue
        if VOLUME_OR_NET.match(line):
            if cur:
                found[cur]["end"] = i
            in_services = False
            cur = None
            continue

        m = SERVICE_RE.match(line)
        if m:
            if cur:
                found[cur]["end"] = i
            cur = m.group(1)
            order.append(cur)
            found[cur] = {
                "start": i,
                "end": len(lines),
                "has_healthcheck": False,
                "has_deploy": False,
            }
        elif cur:
            if line.startswith("    healthcheck:"):
                found[cur]["has_healthcheck"] = True
            elif line.startswith("    deploy:"):
                found[cur]["has_deploy"] = True

    if cur:
        found[cur]["end"] = len(lines)
    return found


def main() -> int:
    if not COMPOSE.exists():
        print(f"ERROR: {COMPOSE} not found", file=sys.stderr)
        return 1

    lines = COMPOSE.read_text().split("\n")
    services = parse_services(lines)

    insertions: dict[int, list[str]] = {}
    added_hc: list[str] = []
    added_dep: list[str] = []
    unknown: list[str] = []

    for name, spec in SPEC.items():
        if name not in services:
            unknown.append(name)
            continue

        meta = services[name]
        block: list[str] = []

        if "test" in spec and not meta["has_healthcheck"]:
            block.extend(build_healthcheck(spec))
            added_hc.append(name)
        if "cpus" in spec and not meta["has_deploy"]:
            block.extend(build_deploy(spec))
            added_dep.append(name)

        if not block:
            continue

        # Append at the end of the service block, skipping trailing blanks.
        idx = meta["end"]
        while idx > meta["start"] and lines[idx - 1].strip() == "":
            idx -= 1
        insertions.setdefault(idx, []).extend(block)

    if not insertions:
        print("docker-compose.yaml already hardened; nothing to do.")
        return 0

    out: list[str] = []
    for i, line in enumerate(lines):
        if i in insertions:
            out.extend(insertions[i])
        out.append(line)
    if len(lines) in insertions:
        out.extend(insertions[len(lines)])

    COMPOSE.write_text("\n".join(out))

    print(f"healthchecks added ({len(added_hc)}): {', '.join(sorted(added_hc))}")
    print(f"resource limits added ({len(added_dep)}): {', '.join(sorted(added_dep))}")
    if unknown:
        print(f"WARNING: not present in compose: {', '.join(sorted(unknown))}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
