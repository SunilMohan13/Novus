#!/usr/bin/env python3
"""
Pin every docker-compose image to an immutable digest.

Tags are mutable: `weaviate:1.27.5` can be re-pushed and silently change what
runs in production. Resolving each tag to `tag@sha256:...` makes deployments
reproducible and gives supply-chain provenance a fixed anchor.

Usage:
    python scripts/pin_image_digests.py            # rewrite docker-compose.yaml
    python scripts/pin_image_digests.py --check    # CI gate: fail if unpinned
    python scripts/pin_image_digests.py --dry-run  # print resolutions only

Requires outbound network access to the relevant registries. Anonymous pull
tokens are used, so no credentials are needed for public images.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import urllib.error
import urllib.request
from pathlib import Path

COMPOSE = Path(__file__).resolve().parents[1] / "docker-compose.yaml"

IMAGE_RE = re.compile(r"^(\s*image:\s*)(\S+)\s*$")

ACCEPT = ", ".join(
    [
        "application/vnd.docker.distribution.manifest.v2+json",
        "application/vnd.docker.distribution.manifest.list.v2+json",
        "application/vnd.oci.image.manifest.v1+json",
        "application/vnd.oci.image.index.v1+json",
    ]
)

# Images built locally from this repo have no registry to resolve against.
LOCAL_IMAGES = {"novus-chat-ui"}


def split_reference(ref: str) -> tuple[str, str, str, str | None]:
    """Return (registry, repository, tag, digest) for an image reference."""
    digest = None
    if "@" in ref:
        ref, digest = ref.split("@", 1)

    tag = "latest"
    # A colon after the last slash is a tag, not a registry port.
    if ":" in ref.rsplit("/", 1)[-1]:
        ref, tag = ref.rsplit(":", 1)

    parts = ref.split("/")
    if len(parts) > 1 and ("." in parts[0] or ":" in parts[0] or parts[0] == "localhost"):
        registry, repository = parts[0], "/".join(parts[1:])
    else:
        registry, repository = "registry-1.docker.io", ref
        if "/" not in repository:
            repository = f"library/{repository}"

    return registry, repository, tag, digest


def get_token(registry: str, repository: str) -> str | None:
    if registry == "registry-1.docker.io":
        url = (
            "https://auth.docker.io/token?service=registry.docker.io"
            f"&scope=repository:{repository}:pull"
        )
    elif registry == "ghcr.io":
        url = f"https://ghcr.io/token?scope=repository:{repository}:pull"
    elif registry == "quay.io":
        return None
    else:
        url = f"https://{registry}/token?scope=repository:{repository}:pull"

    try:
        with urllib.request.urlopen(url, timeout=30) as resp:
            return json.loads(resp.read()).get("token")
    except (urllib.error.URLError, json.JSONDecodeError, OSError):
        return None


def resolve_digest(ref: str) -> str | None:
    registry, repository, tag, existing = split_reference(ref)
    if existing:
        return existing

    token = get_token(registry, repository)
    url = f"https://{registry}/v2/{repository}/manifests/{tag}"
    req = urllib.request.Request(url, method="HEAD")
    req.add_header("Accept", ACCEPT)
    if token:
        req.add_header("Authorization", f"Bearer {token}")

    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.headers.get("Docker-Content-Digest")
    except urllib.error.HTTPError as exc:
        print(f"  ! {ref}: HTTP {exc.code}", file=sys.stderr)
    except (urllib.error.URLError, OSError) as exc:
        print(f"  ! {ref}: {exc}", file=sys.stderr)
    return None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="exit non-zero if any image lacks a digest (for CI)",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="print resolutions without writing"
    )
    args = parser.parse_args()

    lines = COMPOSE.read_text().split("\n")

    unpinned = []
    for line in lines:
        m = IMAGE_RE.match(line)
        if m and "@sha256:" not in m.group(2):
            image = m.group(2)
            if image.split(":")[0].split("/")[-1] not in LOCAL_IMAGES:
                unpinned.append(image)

    if args.check:
        if unpinned:
            print("Images not pinned to a digest:")
            for image in sorted(set(unpinned)):
                print(f"  - {image}")
            print(
                "\nRun: python scripts/pin_image_digests.py",
                file=sys.stderr,
            )
            return 1
        print("All compose images are digest-pinned.")
        return 0

    if not unpinned:
        print("All compose images already digest-pinned; nothing to do.")
        return 0

    resolved: dict[str, str] = {}
    print(f"Resolving {len(set(unpinned))} image tags to digests...")
    for image in sorted(set(unpinned)):
        digest = resolve_digest(image)
        if digest:
            resolved[image] = f"{image}@{digest}"
            print(f"  {image}\n    -> {digest}")

    if not resolved:
        print("No digests resolved (network or registry unavailable).", file=sys.stderr)
        return 1

    out = []
    for line in lines:
        m = IMAGE_RE.match(line)
        if m and m.group(2) in resolved:
            out.append(f"{m.group(1)}{resolved[m.group(2)]}")
        else:
            out.append(line)

    if args.dry_run:
        print(f"\n[dry-run] would pin {len(resolved)} images")
        return 0

    COMPOSE.write_text("\n".join(out))
    print(f"\nPinned {len(resolved)} images in {COMPOSE.name}")

    unresolved = set(unpinned) - set(resolved)
    if unresolved:
        print(f"WARNING: unresolved: {', '.join(sorted(unresolved))}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
