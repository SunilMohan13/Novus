#!/usr/bin/env python3
"""
Keep OpenTelemetry pins consistent across every instrumented service.

services/shared/otel_instrumentation.py needs the core API/SDK/exporter to do
anything at all, plus per-library instrumentors for the spans a given service
can actually emit. A service that calls setup_otel() without those packages
installed logs a warning and silently produces no traces, so the pins and the
instrumentation code have to stay in step.

Usage:
    python scripts/sync_otel_requirements.py           # write missing pins
    python scripts/sync_otel_requirements.py --check   # CI gate
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SERVICES = ROOT / "services"

# Core version and instrumentation version move together per OTel release.
CORE_VERSION = "1.44.0"
INSTRUMENTATION_VERSION = "0.65b0"

CORE = [
    f"opentelemetry-api=={CORE_VERSION}",
    f"opentelemetry-sdk=={CORE_VERSION}",
    f"opentelemetry-exporter-otlp=={CORE_VERSION}",
]
HTTPX = f"opentelemetry-instrumentation-httpx=={INSTRUMENTATION_VERSION}"
FASTAPI = f"opentelemetry-instrumentation-fastapi=={INSTRUMENTATION_VERSION}"

MARKER = "# OpenTelemetry (managed by scripts/sync_otel_requirements.py)"


def instrumented_services() -> dict[str, bool]:
    """Return {service_name: serves_http} for services calling setup_otel."""
    found: dict[str, bool] = {}
    for service in sorted(p for p in SERVICES.iterdir() if p.is_dir()):
        app = service / "app"
        if not app.is_dir():
            continue

        calls_setup = any(
            "setup_otel" in path.read_text(encoding="utf-8", errors="ignore")
            for path in app.rglob("*.py")
        )
        if not calls_setup:
            continue

        main = app / "main.py"
        serves_http = main.exists() and "FastAPI(" in main.read_text(
            encoding="utf-8", errors="ignore"
        )
        found[service.name] = serves_http
    return found


def required_pins(serves_http: bool) -> list[str]:
    pins = [*CORE, HTTPX]
    if serves_http:
        pins.append(FASTAPI)
    return pins


def package_name(pin: str) -> str:
    return pin.split("==")[0]


def apply(path: Path, pins: list[str], write: bool) -> list[str]:
    """Add any missing pins. Returns the list of packages that were missing."""
    text = path.read_text() if path.exists() else ""
    lines = text.split("\n")
    present = {
        line.split("==")[0].strip()
        for line in lines
        if line.strip() and not line.strip().startswith("#")
    }

    missing = [p for p in pins if package_name(p) not in present]
    if not missing or not write:
        return missing

    while lines and lines[-1].strip() == "":
        lines.pop()
    if MARKER not in text:
        lines.append("")
        lines.append(MARKER)
    lines.extend(missing)
    lines.append("")
    path.write_text("\n".join(lines))
    return missing


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="exit non-zero if pins missing")
    args = parser.parse_args()

    services = instrumented_services()
    if not services:
        print("No instrumented services found.", file=sys.stderr)
        return 1

    problems: dict[str, list[str]] = {}
    changed: dict[str, list[str]] = {}

    for name, serves_http in services.items():
        req = SERVICES / name / "requirements.txt"
        if not req.exists():
            problems[name] = ["<missing requirements.txt>"]
            continue

        pins = required_pins(serves_http)
        missing = apply(req, pins, write=not args.check)
        if missing:
            (problems if args.check else changed)[name] = [package_name(p) for p in missing]

    if args.check:
        if problems:
            print("Instrumented services with missing OpenTelemetry pins:\n")
            for name, pkgs in sorted(problems.items()):
                print(f"  {name}: {', '.join(pkgs)}")
            print("\nRun: python scripts/sync_otel_requirements.py", file=sys.stderr)
            return 1
        print(f"All {len(services)} instrumented services have complete OTel pins.")
        return 0

    if changed:
        for name, pkgs in sorted(changed.items()):
            print(f"  {name}: added {', '.join(pkgs)}")
        print(f"\nUpdated {len(changed)} of {len(services)} instrumented services.")
    else:
        print(f"All {len(services)} instrumented services already pinned.")

    if problems:
        print(f"WARNING: no requirements.txt for: {', '.join(sorted(problems))}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
