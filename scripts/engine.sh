#!/usr/bin/env sh
# Starts rivetdev/engine on :6420 with admin token "dev", a "default" namespace and pool.
set -eu
IMAGE="${RIVET_ENGINE_IMAGE:-rivetdev/engine:3.1.1}"
NAME="${RIVET_ENGINE_NAME:-rivet-engine}"
docker rm -f "$NAME" >/dev/null 2>&1 || true
docker run -d --name "$NAME" -p 6420:6420 \
  -e RIVET__AUTH__ADMIN_TOKEN=dev \
  -e RIVET__STORAGE__LOG_DIRECTORY=/var/lib/rivet \
  -e RIVET__STORAGE__AUTO_PROVISION_PARTITIONS=true \
  -e RIVET__OBJECT_STORAGE__PRIMARY__FILE_SYSTEM__PATH=/var/lib/rivet/objects \
  -e RIVET__TELEMETRY__ENABLED=false \
  "$IMAGE" >/dev/null
api() { curl -s -H 'authorization: Bearer dev' -H 'content-type: application/json' "$@"; }
i=0
until curl -sf localhost:6420/health >/dev/null; do i=$((i + 1)); [ $i -lt 120 ] || { echo "engine did not start" >&2; exit 1; }; sleep 1; done
i=0
until api localhost:6420/namespaces | grep -q '"namespaces"'; do i=$((i + 1)); [ $i -lt 120 ] || { echo "engine storage not ready" >&2; exit 1; }; sleep 1; done
api -X POST localhost:6420/namespaces -d '{"name":"default"}' >/dev/null
api -X PUT 'localhost:6420/pools/default?namespace=default' -d '{}' | grep -q '"pool"' || { echo "pool not created" >&2; exit 1; }
echo "engine ready: RIVET_ENDPOINT=http://127.0.0.1:6420 RIVET_TOKEN=dev"
