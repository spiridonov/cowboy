#!/usr/bin/env bash
# Removes Cowboy from the dev-us-east-0 cluster, the only one these scripts use (context.sh). It lists what it will delete and asks first;
# -y does not ask. NAMESPACE (default cowboy) names the namespace.
#
#   a namespace up.sh made: the namespace is deleted, with everything in it (the nodes' volumes included, so the data is gone)
#   a namespace that was there before (SHARED_NAMESPACE=1, as for up.sh): the namespace is never deleted, and neither is anything in it
#   that is not Cowboy's. Only the objects that have the label app.kubernetes.io/part-of=cowboy-dev go, and only if all of them are named
#   as Cowboy names its objects; one that is not stops the script.
# Any other namespace is left alone.
set -euo pipefail
cd "$(dirname "$0")"
# shellcheck source=context.sh
. ./context.sh
# shellcheck source=namespace.sh
. ./namespace.sh

resolve_namespace
echo "cluster: $context   namespace: $ns ($ns_mode)"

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
    confirm "${1-}" "Delete namespace $ns and everything in it?"
    kubectl delete namespace "$ns" --wait=true
    ;;
  shared)
    objects=$(kubectl -n "$ns" get "$owned_kinds" -l "$label" -o name)
    if [ -z "$objects" ]; then
      echo "nothing of Cowboy's in $ns: nothing to do"
      exit 0
    fi
    # what has the label must be what Cowboy makes: its objects are named cowboy-*, and the volume claims of its nodes data-cowboy-node-*
    strange=$(grep -vE '/(cowboy-[a-z0-9-]+|data-cowboy-node-[0-9]+)$' <<<"$objects" || true)
    if [ -n "$strange" ]; then
      echo "these have the label $label and are not named as Cowboy names its objects, so nothing is deleted:" >&2
      echo "$strange" >&2
      exit 1
    fi
    echo "Cowboy's objects in $ns (the namespace and the rest of what is in it stay):"
    echo "$objects"
    confirm "${1-}" "Delete these (the nodes' volumes included, so the data is gone)?"
    kubectl -n "$ns" delete "$owned_kinds" -l "$label" --wait=true
    ;;
esac
