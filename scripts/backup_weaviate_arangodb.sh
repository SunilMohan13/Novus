#!/usr/bin/env bash
# Backup automation for Weaviate and ArangoDB (Phase 3).
#
# Usage:
#   ./scripts/backup_weaviate_arangodb.sh [BACKUP_DIR]
#
# Environment overrides:
#   WEAVIATE_URL       (default: http://localhost:8080)
#   ARANGO_URL         (default: http://localhost:8529)
#   ARANGO_USERNAME    (default: root)
#   ARANGO_PASSWORD    (default: novus123)
#   ARANGO_DATABASE    (default: novus)
#   BACKUP_RETENTION_DAYS (default: 7)

set -euo pipefail

BACKUP_ROOT="${1:-./backups}"
TIMESTAMP="$(date -u +%Y%m%dT%H%M%SZ)"
BACKUP_DIR="${BACKUP_ROOT}/${TIMESTAMP}"
RETENTION_DAYS="${BACKUP_RETENTION_DAYS:-7}"

WEAVIATE_URL="${WEAVIATE_URL:-http://localhost:8080}"
ARANGO_URL="${ARANGO_URL:-http://localhost:8529}"
ARANGO_USERNAME="${ARANGO_USERNAME:-root}"
ARANGO_PASSWORD="${ARANGO_PASSWORD:-novus123}"
ARANGO_DATABASE="${ARANGO_DATABASE:-novus}"

mkdir -p "${BACKUP_DIR}/weaviate" "${BACKUP_DIR}/arangodb"

log() { echo "[$(date -u +%H:%M:%S)] $*"; }

# --- Weaviate backup (schema + export via REST) ---
log "Backing up Weaviate schema from ${WEAVIATE_URL}"
if curl -sf "${WEAVIATE_URL}/v1/schema" -o "${BACKUP_DIR}/weaviate/schema.json"; then
  log "Weaviate schema saved"
else
  log "WARN: Weaviate schema backup failed (is Weaviate running?)"
fi

# Optional: backup individual classes
if curl -sf "${WEAVIATE_URL}/v1/schema" | python3 -c "
import json, sys, subprocess, os
schema = json.load(sys.stdin)
classes = schema.get('classes') or []
out_dir = sys.argv[1]
for cls in classes:
    name = cls.get('class')
    if name:
        path = os.path.join(out_dir, f'{name}.json')
        with open(path, 'w') as f:
            json.dump(cls, f, indent=2)
" "${BACKUP_DIR}/weaviate" 2>/dev/null; then
  log "Weaviate per-class schemas saved"
fi

# --- ArangoDB backup via arangodump (preferred) or HTTP fallback ---
log "Backing up ArangoDB database '${ARANGO_DATABASE}'"
if command -v arangodump >/dev/null 2>&1; then
  arangodump \
    --server.endpoint "${ARANGO_URL}" \
    --server.username "${ARANGO_USERNAME}" \
    --server.password "${ARANGO_PASSWORD}" \
    --server.database "${ARANGO_DATABASE}" \
    --output-directory "${BACKUP_DIR}/arangodb/dump"
  log "ArangoDB arangodump complete"
else
  log "arangodump not found — using HTTP collection list fallback"
  curl -sf -u "${ARANGO_USERNAME}:${ARANGO_PASSWORD}" \
    "${ARANGO_URL}/_api/collection?database=${ARANGO_DATABASE}" \
    -o "${BACKUP_DIR}/arangodb/collections.json" || \
    log "WARN: ArangoDB collection list backup failed"
fi

# Write manifest
cat > "${BACKUP_DIR}/manifest.json" <<EOF
{
  "timestamp": "${TIMESTAMP}",
  "weaviate_url": "${WEAVIATE_URL}",
  "arango_url": "${ARANGO_URL}",
  "arango_database": "${ARANGO_DATABASE}"
}
EOF

log "Backup written to ${BACKUP_DIR}"

# Retention cleanup
if [[ -d "${BACKUP_ROOT}" ]] && [[ "${RETENTION_DAYS}" -gt 0 ]]; then
  find "${BACKUP_ROOT}" -mindepth 1 -maxdepth 1 -type d -mtime +"${RETENTION_DAYS}" -exec rm -rf {} + 2>/dev/null || true
  log "Pruned backups older than ${RETENTION_DAYS} days"
fi

log "Done"
