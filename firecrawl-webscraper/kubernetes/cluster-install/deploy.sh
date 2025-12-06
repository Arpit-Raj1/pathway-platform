#!/usr/bin/env bash
# deploy.sh - idempotent deploy for Firecrawl manifests
set -euo pipefail

NAMESPACE="${NAMESPACE:-default}"
SLEEP_AFTER_APPLY="${SLEEP_AFTER_APPLY:-3}"

echo "--- Deploy: namespace = ${NAMESPACE} ---"
kubectl get ns "${NAMESPACE}" >/dev/null 2>&1 || kubectl create ns "${NAMESPACE}"

# Remove old ambiguous service name if present (avoid DNS conflicts)
echo "--- Removing old 'api' Service if it exists (to avoid DNS conflicts) ---"
kubectl delete svc api -n "${NAMESPACE}" --ignore-not-found

# Helper to apply if file exists
apply_if_exists() {
  local f="$1"
  if [ -f "$f" ]; then
    echo "Applying $f"
    kubectl apply -f "$f" -n "${NAMESPACE}"
    sleep "${SLEEP_AFTER_APPLY}"
  else
    echo "Skipping $f (file not found)"
  fi
}

# --- Apply core resources in dependency order ---
# 1) Ensure canonical API service exists first so DNS can resolve immediately
apply_if_exists "firecrawl-api-service.yaml"

# 2) Configs & secrets
apply_if_exists "configmap.yaml"
apply_if_exists "secret.yaml"

# 3) Databases / stateful services
apply_if_exists "redis.yaml"
apply_if_exists "nuq-postgres.yaml"

# 4) Supporting services
apply_if_exists "playwright-service.yaml"

# 5) Application Deployments and workers
apply_if_exists "api.yaml"           # your API deployment (if you prefer this file)
apply_if_exists "firecrawl-api.yaml" # in case you have a deployment file named this
apply_if_exists "worker.yaml"
apply_if_exists "nuq-worker.yaml"

# Wait for deployments to roll out (if present)
wait_for_deploy() {
  local name="$1"
  if kubectl get deployment "${name}" -n "${NAMESPACE}" >/dev/null 2>&1; then
    echo "Waiting rollout for deployment/${name}..."
    kubectl rollout status deployment/"${name}" -n "${NAMESPACE}" --timeout=120s || \
      echo "⚠️ rollout status timed out for ${name} (check logs)"
  else
    echo "Deployment ${name} not found; skipping rollout wait."
  fi
}

# Common deployment names (adjust or add as needed)
for dep in api firecrawl-api nuq-postgres redis playwright-service worker nuq-worker; do
  wait_for_deploy "$dep"
done

echo ""
echo "=== Pods (namespace: ${NAMESPACE}) ==="
kubectl get pods -n "${NAMESPACE}" -o wide

echo ""
echo "=== Services (namespace: ${NAMESPACE}) ==="
kubectl get svc -n "${NAMESPACE}" -o wide

echo ""
echo "=== Deploy complete ==="
