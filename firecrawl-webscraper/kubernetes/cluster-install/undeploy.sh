#!/usr/bin/env bash
# undeploy.sh - safe teardown for Firecrawl manifests
set -euo pipefail

NAMESPACE="${NAMESPACE:-default}"

echo "--- Undeploy: namespace = ${NAMESPACE} ---"

# Helper to delete if file exists
delete_if_exists() {
  local f="$1"
  if [ -f "$f" ]; then
    echo "Deleting $f"
    kubectl delete -f "$f" -n "${NAMESPACE}" --ignore-not-found
  else
    echo "Skipping $f (file not found)"
  fi
}

# Delete application deployments / workers first (reverse dependency)
delete_if_exists "api.yaml"
delete_if_exists "firecrawl-api.yaml"
delete_if_exists "worker.yaml"
delete_if_exists "nuq-worker.yaml"
delete_if_exists "playwright-service.yaml"

# Delete stateful services / DBs
delete_if_exists "nuq-postgres.yaml"
delete_if_exists "redis.yaml"

# Delete config and secret
delete_if_exists "configmap.yaml"
delete_if_exists "secret.yaml"

# Delete canonical API service (firecrawl)
delete_if_exists "firecrawl-api-service.yaml"

# Also remove any stray legacy 'api' service if present
echo "Deleting any leftover legacy service 'api' (if exists)"
kubectl delete svc api -n "${NAMESPACE}" --ignore-not-found

sleep 3

echo ""
echo "=== Remaining resources in namespace: ${NAMESPACE} ==="
kubectl get all -n "${NAMESPACE}" || true

echo ""
echo "=== Undeploy complete ==="
echo "Note: PersistentVolumeClaims (PVCs) are NOT deleted by default. If you want PVC deletion too, run:"
echo "  kubectl delete pvc --all -n ${NAMESPACE}  # CAUTION: deletes data"
