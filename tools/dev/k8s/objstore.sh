#!/usr/bin/env bash
# Runs `cowboy objstore check` or `cowboy objstore purge` in a pod of the namespace, with the service account and the credentials the nodes
# have, against the S3 bucket the run uses. It is for a run whose object store is a bucket that holds other things (the data bucket of a Loki
# cell: k8s-overlays/five-gbps-loki-bucket), where up.sh checks that the bucket can be used, and down.sh takes the run's objects out of it.
#
#   S3_BUCKET=... S3_PREFIX=cowboy/five-gbps/ S3_SERVICE_ACCOUNT=loki [S3_ENDPOINT=... S3_REGION=... S3_INSECURE=true] ./objstore.sh MODE [ARGS]
#
#   check    writes, reads and deletes one object under the prefix; with --expect-empty it fails if anything is under the prefix already
#   purge    counts what is under the prefix (a dry run); with --yes it deletes it, at most 1,000 keys a second unless PURGE_RATE (100 to
#            5000) says more: a run of a flush age of 1 h leaves 5 to 6 million chunks, which take 1.5 hours at 1,000 a second
#
# The bucket is shared, so this refuses what is not a prefix of a run: cowboy/NAME/ (and cowboy NAME is letters, digits, dot, dash). Every
# value is checked before it goes into the pod's manifest. The pod is Cowboy's (name cowboy-s3-MODE, the label of the other objects) and goes
# when the command ends. NAMESPACE (default cowboy) and SHARED_NAMESPACE are those of up.sh.
set -euo pipefail
cd "$(dirname "$0")"
# shellcheck source=context.sh
. ./context.sh
# shellcheck source=namespace.sh
. ./namespace.sh

mode=${1:?usage: objstore.sh check|purge [--expect-empty|--yes]}
shift
case $mode in check | purge) ;; *)
  echo "objstore.sh: the mode is check or purge, not $mode" >&2
  exit 1
  ;;
esac
for arg in "$@"; do
  case $mode:$arg in check:--expect-empty | purge:--yes) ;; *)
    echo "objstore.sh: $mode does not take $arg" >&2
    exit 1
    ;;
  esac
done

bucket=${S3_BUCKET:?S3_BUCKET is not set}
prefix=${S3_PREFIX:?S3_PREFIX is not set}
account=${S3_SERVICE_ACCOUNT:?S3_SERVICE_ACCOUNT is not set}
endpoint=${S3_ENDPOINT-}
region=${S3_REGION-}
insecure=${S3_INSECURE-false}
[[ $bucket =~ ^[a-z0-9][a-z0-9.-]{2,62}$ ]] || { echo "objstore.sh: the bucket name $bucket is not one" >&2; exit 1; }
[[ $prefix =~ ^cowboy/[A-Za-z0-9][A-Za-z0-9._-]*/$ && $prefix != *..* ]] || {
  echo "objstore.sh: the prefix $prefix is not the prefix of a run (cowboy/NAME/): the bucket holds other things, so nothing is done" >&2
  exit 1
}
[[ $account =~ ^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$ ]] || { echo "objstore.sh: the service account name $account is not one" >&2; exit 1; }
[[ $endpoint =~ ^[A-Za-z0-9.:-]*$ ]] || { echo "objstore.sh: the endpoint $endpoint is not a host or host:port" >&2; exit 1; }
[[ $region =~ ^[a-z0-9-]*$ ]] || { echo "objstore.sh: the region $region is not one" >&2; exit 1; }
[[ $insecure == true || $insecure == false ]] || { echo "objstore.sh: S3_INSECURE is true or false" >&2; exit 1; }
rate=${PURGE_RATE-}
[[ -z $rate || ($rate =~ ^[0-9]{3,4}$ && $rate -ge 100 && $rate -le 5000) ]] || { echo "objstore.sh: PURGE_RATE is a number from 100 to 5000, not $rate" >&2; exit 1; }

resolve_namespace
[ "$ns_mode" != new ] || { echo "no namespace $ns" >&2; exit 1; }
pod=cowboy-s3-$mode
refuse_foreign "pod/$pod"
kubectl -n "$ns" delete "pod/$pod" --ignore-not-found --wait=true >/dev/null

args=(objstore "$mode" "--object-s3-bucket=$bucket" "--object-s3-prefix=$prefix" "$@")
[ -z "$endpoint" ] || args+=("--object-s3-endpoint=$endpoint")
[ -z "$region" ] || args+=("--object-s3-region=$region")
[ "$insecure" = false ] || args+=(--object-s3-insecure)
[ "$mode" != purge ] || [ -z "$rate" ] || args+=("--max-per-second=$rate")
argsyaml=""
for a in "${args[@]}"; do argsyaml+=", \"$a\""; done

echo "$mode of s3://$bucket/$prefix${endpoint:+ ($endpoint)} as service account $account in $ns: ${args[*]:2}"
kubectl -n "$ns" apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: $pod
  labels: {$label_key: $label_value}
spec:
  restartPolicy: Never
  serviceAccountName: $account
  securityContext: {runAsNonRoot: true, runAsUser: 10001}
  containers:
    - name: objstore
      image: spiridonov1/cowboy:dev
      imagePullPolicy: Always
      command: ["cowboy"]
      args: [${argsyaml#, }]
      resources: {requests: {cpu: 500m, memory: 512Mi}, limits: {memory: 2Gi}}
EOF

# what it prints is shown as it prints it (a purge of a run is minutes to an hour, and says how far it is), and the phase is the answer
phase=""
for _ in $(seq 1 600); do # an image pull is a minute
  phase=$(kubectl -n "$ns" get "pod/$pod" -o 'jsonpath={.status.phase}')
  [ "$phase" = Pending ] || break
  sleep 3
done
# A dropped connection ends `logs -f` while the pod goes on: it is attached again (for what it printed since) until the pod has ended, and the pod is
# never deleted while it runs. A pod that is gone, or an API that does not answer for a long time, ends the wait.
since=()
for _ in $(seq 1 2000); do
  kubectl -n "$ns" logs -f ${since[@]+"${since[@]}"} "pod/$pod" || true
  phase=$(kubectl -n "$ns" get "pod/$pod" -o 'jsonpath={.status.phase}' 2>/dev/null || echo unknown)
  case $phase in Succeeded | Failed | "" | unknown) break ;; esac
  since=(--since=30s)
  sleep 3
done
kubectl -n "$ns" delete "pod/$pod" --ignore-not-found --wait=false >/dev/null
[ "$phase" = Succeeded ] || { echo "objstore.sh: $mode ended as $phase" >&2; exit 1; }
