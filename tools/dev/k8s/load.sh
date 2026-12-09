#!/usr/bin/env bash
# Runs the k6 load test (../compose/load.js) as a Job in the cluster, pushing through the gateway's service, and follows its log. The
# settings are the environment variables at the top of load.js, the same as on compose (RATE and VUS are those of each pod); the others:
#
#   NAMESPACE    the namespace of Cowboy                                       cowboy
#   SHARED_NAMESPACE  1 when the namespace was there before up.sh, with other things in it (namespace.sh); the Job and the ConfigMap
#                of the run are Cowboy's, with its label, and an object of the same name that is not is not replaced
#   PARALLELISM  how many k6 pods run at once, each with the settings given     1
#   K6_CPU       the CPU a k6 pod asks for (k6 costs about 4 to 6 cores for 160 MB/s of lines)    4
#   K6_PULL      the image pull policy of the k6 pods (IfNotPresent for an image that was loaded into the cluster, not pushed)    Always
#   LOAD         realistic runs load-realistic.js instead (README.md, "The realistic load"): an indexed Job, one pod for each share of the
#                tenants' streams, GEN_PODS set to PARALLELISM; its settings (MBPS, TOTAL_STREAMS, TENANTS, SEED_RATE, ...) are those at
#                the top of that file
#
#   VUS=800 RATE=1600 INSTANCES=64 DURATION=5m ./load.sh
#   PARALLELISM=4 VUS=800 RATE=1600 INSTANCES=64 DURATION=5m ./load.sh      four times that
#   LOAD=realistic PARALLELISM=26 K6_CPU=4 VUS=1200 MBPS=77 TOTAL_STREAMS=2000000 DURATION=15m ./load.sh
#
# Pushes only, as the load tests are (load.js: READ_RATE is 0). A run that is still going is replaced.
set -euo pipefail
cd "$(dirname "$0")"
# shellcheck source=context.sh
. ./context.sh
# shellcheck source=namespace.sh
. ./namespace.sh
job=cowboy-k6-load
parallelism=${PARALLELISM:-1}
cpu=${K6_CPU:-4}
pull=${K6_PULL:-Always}

resolve_namespace
echo "cluster: $context   namespace: $ns ($ns_mode)"
if [ "$ns_mode" = new ]; then
  echo "no namespace $ns: ./up.sh first" >&2
  exit 1
fi
# the Job and the ConfigMap are Cowboy's, with the label, or they are not made: a run replaces its own, not somebody's
refuse_foreign job/$job configmap/cowboy-k6-load

script=../compose/load.js
names="TENANT VUS RATE DURATION STREAMS MIN_KB MAX_KB APPS NAMESPACES PODS INSTANCES PROTOBUF READ_RATE RANGE LIMIT"
indexed=""
if [ "${LOAD:-}" = realistic ]; then
  script=../compose/load-realistic.js
  names="MBPS CELL_MBPS STRUCTURED TOTAL_STREAMS TENANTS VUS DURATION SEED_RATE SEED_STREAMS SEED_SECONDS RAMP_SECONDS RUNGS RUNG_RAMP LIFETIME BURST SIGMA SEED"
  indexed="completionMode: Indexed" # each pod gets JOB_COMPLETION_INDEX: which share of the streams it makes
  export GEN_PODS=$parallelism
  names+=" GEN_PODS"
elif [ -n "${LOAD:-}" ]; then
  echo "LOAD is realistic or not set" >&2
  exit 1
fi
env=""
for name in $names; do
  [ -z "${!name-}" ] || env+="            - {name: $name, value: \"${!name}\"}"$'\n'
done

kubectl -n "$ns" create configmap cowboy-k6-load --from-file=load.js=$script --dry-run=client -o yaml \
  | kubectl label --local -f - "$label" -o yaml | kubectl -n "$ns" apply -f -
kubectl -n "$ns" delete job "$job" --ignore-not-found --wait=true

kubectl -n "$ns" apply -f - <<MANIFEST
apiVersion: batch/v1
kind: Job
metadata:
  name: $job
  labels: {$label_key: $label_value}
spec:
  parallelism: $parallelism
  completions: $parallelism
  ${indexed}
  backoffLimit: 0
  ttlSecondsAfterFinished: 86400
  template:
    metadata:
      labels: {app: cowboy-k6-load, $label_key: $label_value}
      annotations: {karpenter.sh/do-not-disrupt: "true"} # an evicted k6 pod ends the run (kustomization.yaml)
    spec:
      restartPolicy: Never
      containers:
        - name: k6
          image: spiridonov1/cowboy-k6:dev
          imagePullPolicy: $pull
          command: ["k6", "run", "/load/load.js"]
          env:
            - {name: URL, value: "http://cowboy-gateway:3100"}
${env}          resources:
            requests: {cpu: "$cpu", memory: 2Gi}
          volumeMounts:
            - {name: load, mountPath: /load}
      volumes:
        - name: load
          configMap: {name: cowboy-k6-load}
MANIFEST

echo "waiting for the k6 pods to start"
failing_since=0
while :; do
  # an image that cannot be pulled never starts: say so, not after minutes of retries. A pull that fails once is not that: 85 pods pull one image
  # at the same time, and some get ErrImagePull and are Running a minute later (the run of 2026-12-08 lost its load driver to one), so it is
  # an error when some pod has been failing to pull for two minutes in a row
  reasons=$(kubectl -n "$ns" get pods -l job-name=$job -o jsonpath='{range .items[*]}{.status.containerStatuses[*].state.waiting.reason}{"\n"}{end}')
  if grep -qE 'ImagePullBackOff|ErrImagePull|InvalidImageName|CreateContainerConfigError' <<<"$reasons"; then
    [ "$failing_since" -gt 0 ] || failing_since=$(date +%s)
    if [ $(($(date +%s) - failing_since)) -ge 120 ]; then
      echo "a k6 pod cannot start: $(grep -E 'ImagePull|InvalidImage|CreateContainer' <<<"$reasons" | head -1) (kubectl --context $context -n $ns describe pods -l job-name=$job; is spiridonov1/cowboy-k6:dev pushed?)" >&2
      exit 1
    fi
  else
    failing_since=0
  fi
  started=$(kubectl -n "$ns" get pods -l job-name=$job -o jsonpath='{range .items[*]}{.status.phase}{"\n"}{end}' | grep -vc -e Pending -e '^$' || true)
  [ "$started" -ge "$parallelism" ] && break
  sleep 2
done
kubectl -n "$ns" logs -f -l job-name=$job --prefix --max-log-requests=$((parallelism + 10)) --tail=-1 || true

# the log ends when the pods do; the Job then says whether the thresholds held (k6 exits 99 when they did not), a moment later
for _ in $(seq 1 60); do
  succeeded=$(kubectl -n "$ns" get job $job -o jsonpath='{.status.succeeded}')
  failed=$(kubectl -n "$ns" get job $job -o jsonpath='{.status.failed}')
  if [ "${succeeded:-0}" = "$parallelism" ]; then
    echo "load test passed"
    exit 0
  fi
  [ "${failed:-0}" = 0 ] || break
  sleep 2
done
echo "load test FAILED (kubectl --context $context -n $ns describe job $job)" >&2
exit 1
