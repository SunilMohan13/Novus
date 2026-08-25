#!/usr/bin/env python3
"""
Report and apply the latest PyPI releases for every pinned requirement.

Every service pins exact versions, which is what makes builds reproducible but
also what lets them drift silently. This resolves the newest non-prerelease,
non-yanked release for each pin that is compatible with the project's minimum
Python, so an upgrade pass is a reviewable diff rather than hand-editing 14 files.

Usage:
    python scripts/upgrade_requirements.py                 # report only
    python scripts/upgrade_requirements.py --apply         # rewrite pins
    python scripts/upgrade_requirements.py --apply --only langchain-core,openai
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MIN_PYTHON = (3, 11)

PIN_RE = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]*)(\[[^\]]+\])?==([^\s;#]+)\s*(.*)$")
PRERELEASE_RE = re.compile(r"(a|b|rc|dev|alpha|beta)\d*$", re.IGNORECASE)


def requirement_files() -> list[Path]:
    files = sorted((ROOT / "services").glob("*/requirements.txt"))
    root_req = ROOT / "requirements.txt"
    if root_req.exists():
        files.append(root_req)
    return files


def parse_version(version: str) -> tuple[int, ...]:
    parts: list[int] = []
    for chunk in version.split("."):
        match = re.match(r"^(\d+)", chunk)
        parts.append(int(match.group(1)) if match else 0)
    return tuple(parts)


def is_prerelease(version: str) -> bool:
    # 0.45b0 style instrumentation releases are prereleases by PEP 440 but are
    # the only releases OpenTelemetry publishes for those packages.
    return bool(PRERELEASE_RE.search(version.split(".")[-1]))


def python_ok(requires_python: str | None) -> bool:
    """True when the release supports the project's minimum Python."""
    if not requires_python:
        return True
    for clause in requires_python.split(","):
        clause = clause.strip()
        match = re.match(r"^(>=|>|<=|<|==|!=|~=)\s*(\d+)(?:\.(\d+))?", clause)
        if not match:
            continue
        op, major, minor = match.group(1), int(match.group(2)), match.group(3)
        bound = (major, int(minor) if minor else 0)
        if op in (">=", ">") and bound > MIN_PYTHON:
            return False
        if op in ("<=", "<") and bound < MIN_PYTHON:
            return False
    return True


def latest_version(package: str, allow_prerelease: bool) -> str | None:
    url = f"https://pypi.org/pypi/{package}/json"
    try:
        with urllib.request.urlopen(url, timeout=30) as response:
            data = json.load(response)
    except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError) as exc:
        print(f"  ! {package}: lookup failed ({exc})", file=sys.stderr)
        return None

    candidates: list[str] = []
    for version, files in data.get("releases", {}).items():
        if not files or all(f.get("yanked") for f in files):
            continue
        if is_prerelease(version) and not allow_prerelease:
            continue
        if not python_ok(files[0].get("requires_python")):
            continue
        candidates.append(version)

    if not candidates:
        return None
    return max(candidates, key=parse_version)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="rewrite the pins")
    parser.add_argument("--only", help="comma-separated package allow-list")
    args = parser.parse_args()

    only = {p.strip().lower() for p in args.only.split(",")} if args.only else None

    pins: dict[str, set[str]] = {}
    for path in requirement_files():
        for line in path.read_text().splitlines():
            match = PIN_RE.match(line.strip())
            if match:
                pins.setdefault(match.group(1), set()).add(match.group(3))

    targets = sorted(p for p in pins if not only or p.lower() in only)
    print(f"Resolving {len(targets)} packages from PyPI...\n")

    with ThreadPoolExecutor(max_workers=12) as pool:
        resolved = dict(
            zip(
                targets,
                pool.map(
                    lambda p: latest_version(p, allow_prerelease="opentelemetry" in p),
                    targets,
                ),
                strict=True,
            )
        )

    upgrades: dict[str, str] = {}
    for package in targets:
        latest = resolved.get(package)
        current = sorted(pins[package], key=parse_version)
        if not latest:
            continue
        newest_current = current[-1]
        if parse_version(latest) > parse_version(newest_current):
            upgrades[package] = latest
            spread = f" (pinned: {', '.join(current)})" if len(current) > 1 else ""
            print(f"  {package:45} {newest_current:14} -> {latest}{spread}")

    if not upgrades:
        print("Everything is already on the latest compatible release.")
        return 0

    print(f"\n{len(upgrades)} of {len(targets)} packages have newer releases.")

    if not args.apply:
        print("\nRe-run with --apply to rewrite the pins.")
        return 0

    changed_files = 0
    for path in requirement_files():
        lines = path.read_text().splitlines()
        out: list[str] = []
        touched = False
        for line in lines:
            match = PIN_RE.match(line.strip())
            if match and match.group(1) in upgrades:
                name, extras, _, trailing = match.groups()
                suffix = f"  {trailing}" if trailing else ""
                out.append(f"{name}{extras or ''}=={upgrades[name]}{suffix}")
                touched = True
            else:
                out.append(line)
        if touched:
            path.write_text("\n".join(out) + "\n")
            changed_files += 1
            print(f"  updated {path.relative_to(ROOT)}")

    print(f"\nRewrote {changed_files} requirements files.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
