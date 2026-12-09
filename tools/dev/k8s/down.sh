#!/usr/bin/env bash
# Removes Cowboy from the dev-us-east-0 cluster, the only one these scripts use (context.sh). It lists what it will delete and asks first;
# -y does not ask. NAMESPACE (default cowboy) names the namespace.
#
#   a namespace up.sh made: the namespace is deleted, with everything in it (the nodes' volumes included, so the data is gone)
#   a namespace that was there before (SHARED_NAMESPACE=1, as for up.sh): the namespace is never deleted, and neither is anything in it
#   that is not Cowboy's. Only the objects that have the label app.kubernetes.io/part-of=cowboy-dev go, and only if all of them are named
#   as Cowboy names its objects; one that is not stops the script.
# Any other namespace is left alone.
#
# An object store that is a bucket that holds other things (S3_SERVICE_ACCOUNT in the settings of the run: k8s-overlays/five-gbps-loki-bucket)
# is emptied of the run's objects first, with `cowboy objstore purge` (objstore.sh): what is under the run's prefix goes, and nothing
# outside it. It shows what it will delete when it asks, and a purge that fails stops the script before anything of the cluster is deleted.
set -euo pipefail
cd "$(dirname "$0")"
# shellcheck source=context.sh
. ./context.sh
# shellcheck source=namespace.sh
. ./namespace.sh

resolve_namespace
echo "cluster: $context   namespace: $ns ($ns_mode)"

# s3setting KEY: a value of the settings of the run, empty when there are none or the run has no such key
s3setting() { kubectl -n "$ns" get configmap cowboy-settings --ignore-not-found -o "jsonpath={.data.$1}"; }

# bucket_purge [--yes]: for a run whose object store is a bucket of somebody else's, shows (a dry run) or deletes the run's objects in it
bucket_purge() {
  [ -n "$(s3setting S3_SERVICE_ACCOUNT)" ] || return 0
  S3_BUCKET=$(s3setting S3_BUCKET) S3_PREFIX=$(s3setting S3_PREFIX) S3_ENDPOINT=$(s3setting S3_ENDPOINT) S3_REGION=$(s3setting S3_REGION) \
    S3_INSECURE=$(s3setting S3_INSECURE) S3_SERVICE_ACCOUNT=$(s3setting S3_SERVICE_ACCOUNT) ./objstore.sh purge "$@"
}

# bucket is not empty when the run has a bucket of somebody else's for its object store
bucket=
[ "$ns_mode" = new ] || bucket=$(s3setting S3_SERVICE_ACCOUNT)

confirm() {
  [ "${1-}" != -y ] || return 0
  read -r -p "$2 [y/N] " answer
  [ "$answer" = y ] || { echo "left as it is"; exit 1; }
}

case $ns_mode in
  new)
    echo "no namespace $ns: nothing to do"
    ;;
  own)
    bucket_purge
    confirm "${1-}" "Delete namespace $ns and everything in it${bucket:+ (and the objects of the run in the bucket)}?"
    bucket_purge --yes
    kubectl delete namespace "$ns" --wait=true
    ;;
  shared)
    objects=$(kubectl -n "$ns" get "$owned_kinds" -l "$label" -o name)
    if [ -z "$objects" ]; then
      echo "nothing of Cowboy's in $ns: nothing to do"
      exit 0
    fi
    # what has the label must be what Cowboy makes: its objects are named cowboy-*, and the volume claims of its nodes data-cowboy-node-*
    # (and raft-cowboy-node-*, with the raft-volume overlay, and d1-/d2-cowboy-s3-volume-*, the object store's with five-gbps-density)
    strange=$(grep -vE '/(cowboy-[a-z0-9-]+|(data|raft)-cowboy-node-[0-9]+|d[12]-cowboy-s3-volume-[0-9]+)$' <<<"$objects" || true)
    if [ -n "$strange" ]; then
      echo "these have the label $label and are not named as Cowboy names its objects, so nothing is deleted:" >&2
      echo "$strange" >&2
      exit 1
    fi
    echo "Cowboy's objects in $ns (the namespace and the rest of what is in it stay):"
    echo "$objects"
    bucket_purge
    confirm "${1-}" "Delete these (the nodes' volumes included, so the data is gone${bucket:+, and the objects of the run in the bucket})?"
    bucket_purge --yes
    kubectl -n "$ns" delete "$owned_kinds" -l "$label" --wait=true
    ;;
esac
