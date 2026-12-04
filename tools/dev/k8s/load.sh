#!/usr/bin/env bash
# Runs the k6 load test (../compose/load.js) as a Job in the cluster, pushing through the gateway's service, and follows its log. The
# settings are the environment variables at the top of load.js, the same as on compose (RATE and VUS are those of each pod); the others:
#
#   NAMESPACE    the namespace of Cowboy                                       cowboy
#   PARALLELISM  how many k6 pods run at once, each with the settings given     1
#   K6_CPU       the CPU a k6 pod asks for (k6 costs about 4 to 6 cores for 160 MB/s of lines)    4
#   K6_PULL      the image pull policy of the k6 pods (IfNotPresent for an image that was loaded into the cluster, not pushed)    Always
#
#   VUS=800 RATE=1600 INSTANCES=64 DURATION=5m ./load.sh
#   PARALLELISM=4 VUS=800 RATE=1600 INSTANCES=64 DURATION=5m ./load.sh      four times that
#
# Pushes only, as the load tests are (load.js: READ_RATE is 0). A run that is still going is replaced.
set -euo pipefail
cd "$(dirname "$0")"
ns=${NAMESPACE:-cowboy}
job=k6-load
parallelism=${PARALLELISM:-1}
cpu=${K6_CPU:-4}
pull=${K6_PULL:-Always}

echo "cluster: $(kubectl config current-context)   namespace: $ns"

env=""
for name in TENANT VUS RATE DURATION STREAMS MIN_KB MAX_KB APPS NAMESPACES PODS INSTANCES PROTOBUF READ_RATE RANGE LIMIT; do
  [ -z "${!name-}" ] || env+="            - {name: $name, value: \"${!name}\"}"$'\n'
done

kubectl -n "$ns" create configmap k6-load --from-file=load.js=../compose/load.js --dry-run=client -o yaml | kubectl -n "$ns" apply -f -
kubectl -n "$ns" delete job "$job" --ignore-not-found --wait=true

kubectl -n "$ns" apply -f - <<MANIFEST
apiVersion: batch/v1
kind: Job
metadata:
  name: $job
spec:
  parallelism: $parallelism
  completions: $parallelism
  backoffLimit: 0
  ttlSecondsAfterFinished: 86400
  template:
    metadata:
      labels: {app: k6-load}
    spec:
      restartPolicy: Never
      containers:
        - name: k6
          image: spiridonov1/cowboy-k6:dev
          imagePullPolicy: $pull
          command: ["k6", "run", "/load/load.js"]
          env:
            - {name: URL, value: "http://gateway:3100"}
${env}          resources:
            requests: {cpu: "$cpu", memory: 2Gi}
          volumeMounts:
            - {name: load, mountPath: /load}
      volumes:
        - name: load
          configMap: {name: k6-load}
MANIFEST

echo "waiting for the k6 pods to start"
while :; do
  # an image that cannot be pulled never starts: say so, not after minutes of retries
  reasons=$(kubectl -n "$ns" get pods -l job-name=$job -o jsonpath='{range .items[*]}{.status.containerStatuses[*].state.waiting.reason}{"\n"}{end}')
  if grep -qE 'ImagePullBackOff|ErrImagePull|InvalidImageName|CreateContainerConfigError' <<<"$reasons"; then
    echo "a k6 pod cannot start: $(grep -E 'ImagePull|InvalidImage|CreateContainer' <<<"$reasons" | head -1) (kubectl -n $ns describe pods -l job-name=$job; is spiridonov1/cowboy-k6:dev pushed?)" >&2
    exit 1
  fi
  started=$(kubectl -n "$ns" get pods -l job-name=$job -o jsonpath='{range .items[*]}{.status.phase}{"\n"}{end}' | grep -vc -e Pending -e '^$' || true)
  [ "$started" -ge "$parallelism" ] && break
  sleep 2
done
kubectl -n "$ns" logs -f -l job-name=$job --prefix --max-log-requests=50 --tail=-1 || true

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
echo "load test FAILED (kubectl -n $ns describe job $job)" >&2
exit 1
