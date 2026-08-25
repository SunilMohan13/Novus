#!/usr/bin/env python3
"""
Guard env.example against duplicate keys.

dotenv and docker-compose resolve a repeated key to its last occurrence, so an
appended block silently overrides earlier values. That has already caused
SPARSE_RETRIEVER_BACKEND to resolve to a retired backend and required secrets to
resolve to empty strings, both of which look correct on inspection of the first
definition.

Usage:
    python scripts/check_env_example.py
"""

from __future__ import annotations

import re
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ENV_EXAMPLE = ROOT / "env.example"

KEY_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)=(.*)$")


def main() -> int:
    if not ENV_EXAMPLE.exists():
        print(f"{ENV_EXAMPLE} not found", file=sys.stderr)
        return 1

    occurrences: dict[str, list[tuple[int, str]]] = defaultdict(list)
    for lineno, line in enumerate(ENV_EXAMPLE.read_text().splitlines(), start=1):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        match = KEY_RE.match(stripped)
        if match:
            occurrences[match.group(1)].append((lineno, match.group(2)))

    duplicates = {k: v for k, v in occurrences.items() if len(v) > 1}
    if not duplicates:
        print(f"env.example is clean: {len(occurrences)} unique keys.")
        return 0

    print("Duplicate keys in env.example (the last occurrence wins):\n")
    for key, entries in sorted(duplicates.items()):
        values = {value for _, value in entries}
        flag = "  <-- CONFLICTING VALUES" if len(values) > 1 else ""
        print(f"  {key}{flag}")
        for lineno, value in entries:
            print(f"      line {lineno}: {value!r}")
    print("\nKeep exactly one definition per key.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
