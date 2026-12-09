#!/usr/bin/env bash
# What a change of leader costs, in the cluster (../compose/failover.sh does the same on compose, and says what the report shows). Cowboy must be
# up (up.sh) with the settings it is to be measured with: FLUSH_MAX_AGE and LOCAL_RETAIN of config.yaml say how many unmerged segments a follower
# holds when it becomes the leader. The script starts the load (load.sh, with the environment it is given: LOAD=realistic PARALLELISM=... MBPS=...),
# samples the metrics of every node pod every SAMPLE seconds, waits until the replicas hold a full window, kills the pod that leads the most Ingester
# shards, and watches OBSERVE seconds. Then it waits for the load to end and for every shard to flush what is left, and prints the report.
#
#   LOAD=realistic PARALLELISM=2 MBPS=75 TOTAL_STREAMS=60000 SHARED_NAMESPACE=1 NAMESPACE=loki-dev-002 ./failover.sh
#   MODE=stop ...                     a graceful delete (the 30 s of terminationGracePeriod), not a delete with no grace
#   MODE=none ...                     no kill: a steady measurement of OBSERVE seconds, with the CPU, memory and segment writes for each GB/s
#   VICTIM=cowboy-node-3 ...          that pod, not the one that leads the most shards
#   REPORT=1 LABEL=failover-... ./failover.sh     only the report, of a run that was made
#
# The pod that is killed is a Cowboy pod (it has the label that every Cowboy object has) or the script stops. A StatefulSet makes the pod again; the
# script notes when it is Ready. Everything is in ../../../.bench/<label>/ (the repository ignores it).
#
# RUNGS (a ladder of rates, see load-realistic.js: it sets MODE=none and the window of the last 10 minutes of the last rung), MODE (kill, stop or none), VICTIM, FILL (seconds of full load before the kill: default FLUSH_MAX_AGE + LOCAL_RETAIN + 120), OBSERVE (seconds watched after
# the kill, default 300), SAMPLE (seconds between the end of a sample and the start of the next, default 1: a sample takes a second or two; a cluster of 100 pods is a `kubectl exec` a
# few times a second against the API server, so use 3 there, and GATEWAY_SAMPLE, which defaults to SAMPLE, of 10), PACE_ABORT=1 (stop the
# load, and go on to the drain and the report, when the flush has been behind for 3 minutes: pace-report.py --live, which prints a line a minute either way).
set -euo pipefail
cd "$(dirname "$0")"
# shellcheck source=context.sh
. ./context.sh
# shellcheck source=namespace.sh
. ./namespace.sh

LABEL=${LABEL:-failover-$(date +%H%M%S)}
OUT=$(cd ../../.. && pwd)/.bench/$LABEL
mkdir -p "$OUT"
SAMPLE=${SAMPLE:-1}

now() { perl -MTime::HiRes=time -e 'printf "%.3f\n", time'; }
seconds() { # 4m, 90s, 1h -> seconds
  case "$1" in
    *h) echo $((${1%h} * 3600)) ;;
    *m) echo $((${1%m} * 60)) ;;
    *s) echo "${1%s}" ;;
    *) echo "$1" ;;
  esac
}

if [ "${REPORT-}" != 1 ]; then
  resolve_namespace
  echo "cluster: $context   namespace: $ns ($ns_mode)"
  if [ "$ns_mode" = new ]; then
    echo "no namespace $ns: ./up.sh first" >&2
    exit 1
  fi
  MODE=${MODE:-kill}
  setting() { kubectl -n "$ns" get configmap cowboy-settings -o "jsonpath={.data.$1}"; }
  flush_age=$(setting FLUSH_MAX_AGE)
  retain=$(setting LOCAL_RETAIN)
  [ -n "$flush_age" ] && [ -n "$retain" ] || { echo "cowboy-settings has no FLUSH_MAX_AGE and LOCAL_RETAIN: is Cowboy up?" >&2; exit 1; }
  FILL=${FILL:-$(($(seconds "$flush_age") + $(seconds "$retain") + 120))}
  OBSERVE=${OBSERVE:-300}
  seed=${SEED_SECONDS:-100}
  ramp=${RAMP_SECONDS:-30}
  # RUNGS="0.36:25m,0.6:15m,1:20m": a ladder (load-realistic.js), each rung a fraction of the rate MBPS gives and how long it is held. It is a steady
  # measurement (MODE=none) whose window is the last 10 minutes of the last rung, and pace-report.py says, for each rung, whether the flush kept pace.
  if [ -n "${RUNGS-}" ]; then
    rr=${RUNG_RAMP:-120}
    rungs=0
    holds=0
    IFS=, read -ra rung_list <<<"$RUNGS"
    for r in "${rung_list[@]}"; do
      rungs=$((rungs + 1))
      holds=$((holds + $(seconds "${r#*:}")))
    done
    ladder=$(((ramp > rr ? ramp : rr) + holds + (rungs - 1) * rr))
    MODE=none
    OBSERVE=600
    FILL=$((ladder - ramp - OBSERVE))
    export RUNGS RUNG_RAMP=$rr
    echo "ladder of $rungs rungs, $ladder s after the seeding"
  fi
  export DURATION=${DURATION:-$((ramp + FILL + OBSERVE + 60))s}

  pods=$(kubectl -n "$ns" get pods -l "$label,app=cowboy-node" -o jsonpath='{.items[*].metadata.name}')
  gateways=$(kubectl -n "$ns" get pods -l "$label,app=cowboy-gateway" -o jsonpath='{.items[*].metadata.name}')
  [ -n "$pods" ] || { echo "no Cowboy node pods in $ns" >&2; exit 1; }
  {
    echo "namespace=$ns flush_max_age=$flush_age local_retain=$retain mode=$MODE fill=$FILL observe=$OBSERVE"
    echo "nodes=$(wc -w <<<"$pods") gateways=$(wc -w <<<"$gateways")"
    kubectl -n "$ns" get pods -l "$label" -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.spec.containers[0].image}{" "}{.status.containerStatuses[0].imageID}{"\n"}{end}' | sort | uniq | head -3
    env | grep -E '^(LOAD|PARALLELISM|MBPS|TOTAL_STREAMS|TENANTS|VUS|DURATION|SEED_|RAMP_SECONDS|RUNGS|RUNG_RAMP)' || true
    git -C ../../.. rev-parse --short HEAD 2>/dev/null || true
  } >"$OUT/settings.txt"
  : >"$OUT/events.txt"
  echo "== $LABEL: $(wc -w <<<"$pods") nodes, flush age $flush_age + retain $retain; $MODE after ${FILL}s of full load, watched ${OBSERVE}s"

  sample() { # pod file pattern [seconds between samples]: a sample of the pod's metrics, each in a file of its own (a file is written by one process)
    while true; do
      t=$(now)
      kubectl -n "$ns" exec "$1" -- sh -c "wget -qO- http://127.0.0.1:2112/metrics | grep -E '$3'" 2>/dev/null | sed "s/^/$t /" >>"$2" || true
      sleep "${4:-$SAMPLE}"
    done
  }
  samplers=()
  for p in $pods; do
    sample "$p" "$OUT/metrics-$p.log" '^(cowboy_(ingester|localstore|node)_|monstera_worker_(leaked|leadership|exits|stop)|process_cpu_seconds_total|process_resident_memory_bytes)' &
    samplers+=($!)
  done
  for g in $gateways; do
    sample "$g" "$OUT/metrics-gateway-$g.log" '^(cowboy_http_requests_total|cowboy_push_bytes_total|cowboy_distributor_(backpressure_total|buffer_bytes|cuts_in_flight|pushes_in_flight|cut_seconds_(sum|count)|cut_bytes_(sum|count))|process_cpu_seconds_total|process_resident_memory_bytes)' "${GATEWAY_SAMPLE:-$SAMPLE}" &
    samplers+=($!)
  done
  trap 'kill "${samplers[@]}" 2>/dev/null || true' EXIT

  ./load.sh >"$OUT/load.log" 2>&1 &
  loadpid=$!
  # the run starts when every k6 pod has started (each prints "execution: local"): the time that the machines of 85 pods take is not part of it, and
  # the windows and the rungs below are counted from here
  started=0
  for _ in $(seq 1 240); do
    started=$(grep -c 'execution: local' "$OUT/load.log" 2>/dev/null || true)
    [ "${started:-0}" -ge "${PARALLELISM:-1}" ] && break
    kill -0 "$loadpid" 2>/dev/null || break
    sleep 5
  done
  echo "$(now) load-start $started pods" >>"$OUT/events.txt"
  echo "[$(date +%T)] the load is running: $started k6 pods"
  # a pause that ends when the flush is found to be behind (PACE_ABORT=1): $OUT/aborted
  sleep_unless_aborted() {
    local n=$1
    while [ "$n" -gt 0 ] && [ ! -e "$OUT/aborted" ]; do
      sleep 5
      n=$((n - 5))
    done
  }
  # a line a minute, from the first flush wave on: how far behind the flush is (the lag of each shard should be about the flush age) and how
  # often the leaders change; three minutes of lag over 1.5 x the flush age stop the load with PACE_ABORT=1, where the rest of the run could not
  # say anything that this does not
  monitor() {
    local behind=0 l
    sleep $((seed + 15 + ramp + $(seconds "$flush_age") + 120))
    while [ ! -e "$OUT/aborted" ]; do
      l=$(python3 -I ./pace-report.py --live "$OUT" "$(seconds "$flush_age")" 2>&1 | tail -1)
      echo "[$(date +%T)] $l"
      case "$l" in *BEHIND*) behind=$((behind + 1)) ;; *) behind=0 ;; esac
      if [ "${PACE_ABORT-}" = 1 ] && [ "$behind" -ge 3 ]; then
        echo "[$(date +%T)] the flush has been behind for 3 minutes: stopping the load (PACE_ABORT=1)"
        echo "$(now) pace-abort" >>"$OUT/events.txt"
        touch "$OUT/aborted"
        kubectl -n "$ns" delete job cowboy-k6-load --wait=false >/dev/null 2>&1 || true
        return
      fi
      sleep 60
    done
  }
  monitor &
  samplers+=($!)
  # the load seeds its streams, then ramps up to its rate, and then the window fills
  sleep_unless_aborted $((seed + 15 + ramp + FILL))

  if [ "$MODE" = none ]; then
    # no kill: a steady measurement, of OBSERVE seconds (the report says what the processes used, for each GB/s received)
    echo "$(now) window-start" >>"$OUT/events.txt"
    echo "[$(date +%T)] measuring $OBSERVE s with no kill"
    sleep_unless_aborted "$OBSERVE"
    echo "$(now) window-end" >>"$OUT/events.txt"
  elif [ -e "$OUT/aborted" ]; then
    echo "[$(date +%T)] no kill: the load was stopped for the flush"
  else
    victim=${VICTIM-}
    if [ -z "$victim" ]; then
      best=0
      for p in $pods; do
        c=$(tail -n 600 "$OUT/metrics-$p.log" 2>/dev/null | grep '^[0-9.]* cowboy_ingester_leading' | awk '{last[$2]=$3} END {c=0; for (s in last) if (last[s]==1) c++; print c}')
        echo "$p leads $c shards" >>"$OUT/events.txt"
        if [ "${c:-0}" -gt "$best" ]; then best=$c victim=$p; fi
      done
    fi
    [ -n "$victim" ] || { echo "no node leads a shard: is the cluster up and the load running?" >&2; exit 1; }
    # only a Cowboy pod is killed
    kubectl -n "$ns" get pods -l "$label,app=cowboy-node" -o name | grep -qx "pod/$victim" || { echo "$victim is not a Cowboy node pod of $ns" >&2; exit 1; }

    echo "$(now) $MODE $victim" >>"$OUT/events.txt"
    echo "[$(date +%T)] $MODE $victim"
    if [ "$MODE" = stop ]; then
      kubectl -n "$ns" delete pod "$victim" --wait=false >/dev/null
    else
      kubectl -n "$ns" delete pod "$victim" --grace-period=0 --force --wait=false >/dev/null 2>&1
    fi
    echo "$(now) stopped $victim" >>"$OUT/events.txt"
    sleep 5
    kubectl -n "$ns" wait --for=condition=Ready "pod/$victim" --timeout=600s >/dev/null
    echo "$(now) start $victim" >>"$OUT/events.txt"
    echo "[$(date +%T)] $victim is Ready"
    sleep "$OBSERVE"
  fi
  wait "$loadpid" || echo "load.sh exited with $?"

  # every slice is finalized in the end: no shard lists a slice (a stuck run holds its slice for ever)
  drain_from=$(date +%s)
  limit=$(($(seconds "$flush_age") + $(seconds "$retain") + 300))
  while :; do
    left=0
    for p in $pods; do
      # (a pod with no slice listed makes grep fail, and pipefail fails the pipeline: awk has printed 0 by then, and an `|| echo 0` inside would print a second one)
      v=$(kubectl -n "$ns" exec "$p" -- sh -c "wget -qO- http://127.0.0.1:2112/metrics | grep '^cowboy_ingester_slices{.*state=\"listed\"'" 2>/dev/null | awk '{s+=$2} END {print s+0}') || v=0
      left=$((left + ${v%.*}))
    done
    [ "$left" -eq 0 ] && break
    if [ $(($(date +%s) - drain_from)) -gt "$limit" ]; then
      echo "DRAIN FAILED: the replicas still list $left slices after $(($(date +%s) - drain_from)) s" | tee -a "$OUT/events.txt"
      break
    fi
    sleep 10
  done
  echo "$(now) drained $(($(date +%s) - drain_from)) s after the load ended" >>"$OUT/events.txt"
  kill "${samplers[@]}" 2>/dev/null || true
  trap - EXIT
  { wait "${samplers[@]}"; } 2>/dev/null || true
  # evictions would spoil a run: the autoscaler removes pods that look underused
  kubectl -n "$ns" get events --field-selector reason=Evicted 2>/dev/null | grep -i cowboy | head -5 | tee "$OUT/evictions.txt" || true
fi

python3 -I ../compose/failover-report.py "$OUT" | tee "$OUT/report.txt"
# does the flush keep pace with the pushes, and what moved the leaders (DESIGN.md 11.3)
python3 -I ./pace-report.py "$OUT" | tee "$OUT/pace.txt"
