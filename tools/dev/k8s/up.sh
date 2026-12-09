#!/usr/bin/env bash
# Starts Cowboy in a namespace of the dev-us-east-0 cluster, the only one these scripts use (context.sh, README.md): the namespace, the
# cowboy-s3-credentials secret (random keys, made once), then the manifests, and it waits until the cluster is bootstrapped and the gateway
# answers. Safe to run again: what is there stays. NAMESPACE (default cowboy) names the namespace; OVERLAY names a kustomization that has
# this directory as a base (a cluster with less to give changes the resources there), which is applied instead of the directory itself.
#
# A namespace that was there before is used only with SHARED_NAMESPACE=1 (namespace.sh): Cowboy's objects are added to what it holds, and
# nothing that is in it is changed. If an object Cowboy would make exists and is not Cowboy's, nothing is made.
set -euo pipefail
cd "$(dirname "$0")"
# shellcheck source=context.sh
. ./context.sh
# shellcheck source=namespace.sh
. ./namespace.sh

resolve_namespace
echo "cluster: $context   namespace: $ns ($ns_mode)"
overlay=${OVERLAY:-.}
secret=cowboy-s3-credentials
clusterconfig=cowboy-cluster-config

case $ns_mode in
  new)
    kubectl create namespace "$ns"
    kubectl label namespace "$ns" "$label"
    ;;
  shared)
    echo "$ns was there before: Cowboy is added to it and nothing in it is changed. Cowboy's objects have the label $label; down.sh deletes those and not the namespace."
    ;;
esac

# every object that is about to be made or applied, and the secret: none of them may be somebody else's
# shellcheck disable=SC2046 # one object a line, no spaces in a name
refuse_foreign $(kubectl -n "$ns" apply --dry-run=client -k "$overlay" -o name) secret/$secret configmap/$clusterconfig

if [ -z "$(kubectl -n "$ns" get secret $secret --ignore-not-found -o name)" ]; then
  # the keys go from one command to the next and are not printed; the label is what makes the secret Cowboy's
  kubectl -n "$ns" create secret generic $secret \
    --from-literal=AWS_ACCESS_KEY_ID=cowboy \
    --from-literal=AWS_SECRET_ACCESS_KEY="$(openssl rand -hex 16)" \
    --dry-run=client -o yaml | kubectl label --local -f - "$label" -o yaml | kubectl -n "$ns" create -f -
fi

# The Monstera cluster config: the nodes and the shards of config.yaml, the replicas of the shards spread evenly over the nodes
# (cmd/cowboy-cluster-config; the config of the monstera command puts them on nodes chosen at random, and with more than three nodes a
# node can get twice the shards of another). It is made once and kept in a ConfigMap that the bootstrap job mounts, so that nothing
# can make a second config with replica ids of its own. It is made for the settings it was made with, and a change of them needs ./down.sh.
settings=$(kubectl kustomize "$overlay")
# setting KEY: the value of a key of the ConfigMap data, as kustomize prints it: a long value goes over several lines, indented
setting() {
  awk -v key="$1" '
    found && /^    / { sub(/^ +/, ""); val = val " " $0; next }
    found { exit }
    $0 ~ "^  " key ": " { found = 1; val = $0; sub("^  " key ": *", "", val) }
    END { gsub(/^"|"$/, "", val); print val }' <<<"$settings"
}
used="$(setting NODES) idservice=$(setting IDSERVICE_SHARDS) staging=$(setting STAGING_SHARDS) ingester=$(setting INGESTER_SHARDS) indexer=$(setting INDEXER_SHARDS)"
made=$(kubectl -n "$ns" get configmap $clusterconfig --ignore-not-found -o 'jsonpath={.metadata.annotations.settingsUsed}')
if [ -z "$made" ] && [ -z "$(kubectl -n "$ns" get configmap $clusterconfig --ignore-not-found -o name)" ]; then
  dir=$(mktemp -d)
  file=$dir/cluster_config.json # the extension says which format Monstera writes
  go run github.com/spiridonov/cowboy/cmd/cowboy-cluster-config -nodes "$(setting NODES)" \
    -app CowboyIdService="$(setting IDSERVICE_SHARDS)" -app CowboyStagingService="$(setting STAGING_SHARDS)" \
    -app CowboyIngester="$(setting INGESTER_SHARDS)" -app CowboyIndexer="$(setting INDEXER_SHARDS)" -o "$file"
  kubectl -n "$ns" create configmap $clusterconfig --from-file=cluster_config.json="$file" --dry-run=client -o yaml \
    | kubectl label --local -f - "$label" -o yaml | kubectl annotate --local -f - "settingsUsed=$used" -o yaml | kubectl -n "$ns" create -f -
  rm -rf "$dir"
elif [ "$made" != "$used" ]; then
  echo "the cluster config in $ns was made for other settings ($made); a change of the nodes or the shards needs ./down.sh first" >&2
  exit 1
fi

# An object store that is a bucket that holds other things (S3_SERVICE_ACCOUNT in the settings: k8s-overlays/five-gbps-loki-bucket) is
# checked before anything is started: the service account's role can write under the prefix, and on a start from nothing the prefix is
# empty (a run over the objects of another would mix them). A cluster that is there already is only checked for the first.
if [ -n "$(setting S3_SERVICE_ACCOUNT)" ]; then
  fresh=--expect-empty
  [ -z "$(kubectl -n "$ns" get statefulset cowboy-node --ignore-not-found -o name)" ] || fresh=
  S3_BUCKET=$(setting S3_BUCKET) S3_PREFIX=$(setting S3_PREFIX) S3_ENDPOINT=$(setting S3_ENDPOINT) S3_REGION=$(setting S3_REGION) \
    S3_INSECURE=$(setting S3_INSECURE) S3_SERVICE_ACCOUNT=$(setting S3_SERVICE_ACCOUNT) ./objstore.sh check ${fresh:+"$fresh"}
fi

# A Job's pod template cannot be changed, and the bootstrap job is done once it has run and does the same again on a cluster that is
# already provisioned (bootstrapping is idempotent, and the config is the one in the ConfigMap), so it is made again: it is Cowboy's, or
# refuse_foreign has stopped the script.
kubectl -n "$ns" delete job cowboy-bootstrap --ignore-not-found --wait=true
kubectl -n "$ns" apply -k "$overlay"

echo "waiting for the nodes to be provisioned and the gateway to be ready (the first time, the images are pulled)"
kubectl -n "$ns" wait --for=condition=complete job/cowboy-bootstrap --timeout=15m
kubectl -n "$ns" rollout status deployment/cowboy-gateway --timeout=10m
kubectl -n "$ns" rollout status statefulset/cowboy-node --timeout=15m
kubectl -n "$ns" get pods -l "$label"
cat <<MSG

Cowboy is up. Push and query through the gateway:
  kubectl --context $context -n $ns port-forward svc/cowboy-gateway 3100:3100
Load it from inside the cluster:
  NAMESPACE=$ns ${SHARED_NAMESPACE:+SHARED_NAMESPACE=1 }./load.sh
MSG
