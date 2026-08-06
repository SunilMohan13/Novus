#!/usr/bin/env python3
"""
Migration stub: enable Weaviate native multi-tenancy for existing DocChunk collections.

Phase 3 preparation script. Full migration requires:
  1. Backup existing Weaviate data (see scripts/backup_weaviate_arangodb.sh)
  2. Set ENABLE_NATIVE_MULTI_TENANCY=true in weaviate-manager
  3. Recreate or migrate collections with multiTenancyConfig enabled
  4. Re-index chunks partitioned by tenant_id

Usage:
  python scripts/migrate_weaviate_multitenancy.py [--dry-run] [--tenant TENANT_ID]

Environment:
  WEAVIATE_URL          Weaviate HTTP endpoint (default: http://localhost:8080)
  DEFAULT_CLASS_NAME    Collection to migrate (default: DocChunk)
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from typing import Any

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
logger = logging.getLogger("migrate_weaviate_multitenancy")

DEFAULT_WEAVIATE_URL = os.getenv("WEAVIATE_URL", "http://localhost:8080")
DEFAULT_CLASS = os.getenv("DEFAULT_CLASS_NAME", "DocChunk")


def fetch_schema(weaviate_url: str, class_name: str) -> dict[str, Any]:
    import urllib.request

    url = f"{weaviate_url.rstrip('/')}/v1/schema/{class_name}"
    with urllib.request.urlopen(url, timeout=30) as resp:
        return json.loads(resp.read().decode())


def list_tenant_ids_from_objects(weaviate_url: str, class_name: str, limit: int = 10000) -> list[str]:
    """Stub: scan objects for distinct tenant_id values."""
    import urllib.request

    graphql = {
        "query": f"""
        {{
          Get {{
            {class_name}(limit: {limit}) {{
              tenant_id
            }}
          }}
        }}
        """
    }
    url = f"{weaviate_url.rstrip('/')}/v1/graphql"
    req = urllib.request.Request(
        url,
        data=json.dumps(graphql).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            payload = json.loads(resp.read().decode())
        objects = payload.get("data", {}).get("Get", {}).get(class_name, []) or []
        tenants = sorted({o["tenant_id"] for o in objects if o.get("tenant_id")})
        return tenants
    except Exception as exc:
        logger.warning("Could not list tenant_ids via GraphQL: %s", exc)
        return []


def plan_migration(
    schema: dict[str, Any],
    tenant_ids: list[str],
    *,
    dry_run: bool,
) -> dict[str, Any]:
    mt_config = schema.get("multiTenancyConfig") or {}
    enabled = mt_config.get("enabled", False)

    plan = {
        "class": schema.get("class"),
        "multi_tenancy_enabled": enabled,
        "discovered_tenants": tenant_ids,
        "steps": [],
    }

    if not enabled:
        plan["steps"].append(
            "Enable multiTenancyConfig on collection (requires schema recreation — destructive)"
        )
        plan["steps"].append(
            "Set ENABLE_NATIVE_MULTI_TENANCY=true and redeploy weaviate-manager"
        )

    if tenant_ids:
        plan["steps"].append(f"Create Weaviate tenants: {', '.join(tenant_ids)}")
        plan["steps"].append("Re-index objects under respective tenants")
    else:
        plan["steps"].append("No tenant_id values found — migration may use default tenant only")

    plan["steps"].append("Verify BM25 search per tenant via SPARSE_RETRIEVER_BACKEND=weaviate")

    if dry_run:
        plan["mode"] = "dry-run"
        logger.info("DRY RUN — no changes applied")
    else:
        plan["mode"] = "stub"
        logger.info(
            "Migration stub complete. Implement destructive steps in a maintenance window."
        )

    return plan


def main() -> int:
    parser = argparse.ArgumentParser(description="Weaviate multi-tenancy migration stub")
    parser.add_argument("--dry-run", action="store_true", help="Plan only, no writes")
    parser.add_argument("--class-name", default=DEFAULT_CLASS, help="Weaviate class name")
    parser.add_argument("--weaviate-url", default=DEFAULT_WEAVIATE_URL, help="Weaviate URL")
    parser.add_argument("--tenant", action="append", dest="tenants", help="Explicit tenant IDs")
    args = parser.parse_args()

    try:
        schema = fetch_schema(args.weaviate_url, args.class_name)
    except Exception as exc:
        logger.error("Failed to fetch schema for %s: %s", args.class_name, exc)
        return 1

    tenant_ids = args.tenants or list_tenant_ids_from_objects(args.weaviate_url, args.class_name)
    plan = plan_migration(schema, tenant_ids, dry_run=args.dry_run)

    print(json.dumps(plan, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
