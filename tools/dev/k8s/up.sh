#!/usr/bin/env bash
# Starts Cowboy in a namespace of the cluster kubectl points at (README.md): the namespace, the s3-credentials secret (random keys, made
# once), then the manifests, and it waits until the cluster is bootstrapped and the gateway answers. Safe to run again: what is there
# stays. NAMESPACE (default cowboy) names the namespace; OVERLAY names a kustomization that has this directory as a base (a cluster
# with less to give changes the resources there), which is applied instead of the directory itself.
set -euo pipefail
cd "$(dirname "$0")"
ns=${NAMESPACE:-cowboy}
label=app.kubernetes.io/part-of=cowboy-dev

echo "cluster: $(kubectl config current-context)   namespace: $ns"

if kubectl get namespace "$ns" >/dev/null 2>&1; then
  # a namespace this script did not make is somebody's: it is not touched
  if [ "$(kubectl get namespace "$ns" -o jsonpath='{.metadata.labels.app\.kubernetes\.io/part-of}')" != cowboy-dev ]; then
    echo "namespace $ns exists and is not one of Cowboy's (no label $label): choose another with NAMESPACE=..." >&2
    exit 1
  fi
else
  kubectl create namespace "$ns"
  kubectl label namespace "$ns" "$label"
fi

if ! kubectl -n "$ns" get secret s3-credentials >/dev/null 2>&1; then
  kubectl -n "$ns" create secret generic s3-credentials \
    --from-literal=AWS_ACCESS_KEY_ID=cowboy \
    --from-literal=AWS_SECRET_ACCESS_KEY="$(openssl rand -hex 16)"
fi

kubectl -n "$ns" apply -k "${OVERLAY:-.}"

echo "waiting for the nodes to be provisioned and the gateway to be ready (the first time, the images are pulled)"
kubectl -n "$ns" wait --for=condition=complete job/cowboy-bootstrap --timeout=15m
kubectl -n "$ns" rollout status deployment/gateway --timeout=10m
kubectl -n "$ns" get pods
cat <<MSG

Cowboy is up. Push and query through the gateway:
  kubectl -n $ns port-forward svc/gateway 3100:3100
Load it from inside the cluster:
  NAMESPACE=$ns ./load.sh
MSG
