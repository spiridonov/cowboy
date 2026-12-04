#!/usr/bin/env bash
# Removes Cowboy from the cluster kubectl points at: deletes the namespace up.sh made, with everything in it (the nodes' volumes
# included, so the data is gone). It asks first; -y does not. NAMESPACE (default cowboy) names the namespace. A namespace that up.sh did not
# make is left alone.
set -euo pipefail
ns=${NAMESPACE:-cowboy}

echo "cluster: $(kubectl config current-context)   namespace: $ns"
if ! kubectl get namespace "$ns" >/dev/null 2>&1; then
  echo "no namespace $ns: nothing to do"
  exit 0
fi
if [ "$(kubectl get namespace "$ns" -o jsonpath='{.metadata.labels.app\.kubernetes\.io/part-of}')" != cowboy-dev ]; then
  echo "namespace $ns is not one of Cowboy's (up.sh labels its own app.kubernetes.io/part-of=cowboy-dev): not deleting it" >&2
  exit 1
fi
if [ "${1-}" != -y ]; then
  read -r -p "Delete namespace $ns and everything in it? [y/N] " answer
  [ "$answer" = y ] || { echo "left as it is"; exit 1; }
fi
kubectl delete namespace "$ns" --wait=true
