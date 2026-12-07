#!/usr/bin/env bash
# What a change of leader costs: a cluster made from nothing, the realistic load pushed at it (as bench.sh does), and, once the replicas hold a
# full window of records (flush age plus retain), the node that leads the most Ingester shards is killed. The metrics of the nodes and of the
# gateway are sampled every second from the start, and the report says, for each shard that lost its leader:
#   - how long until the new leader's worker started, polled, ticked and flushed (cowboy_ingester_leader_phase_timestamp_seconds),
#   - the gaps in what the shard adopted and what it flushed, and how many pushes the gateway refused,
#   - how far the finalized slices fell behind (the slices the core lists, the age of the oldest),
#   - the segments the new leader inherited from being a follower, how long it took to merge them, and what its flush read in the meantime
#     (blocks of segments read for each run: a stream in many unmerged segments costs a read for each).
# The report also says what the processes used in the two minutes before the kill, for each GB/s the gateways received. It is the check of DESIGN.md 5.5's claim that a flush resumes within seconds of a new leader and that the merges it did not do as a follower do not
# stop the flush. Everything is in ../../../.bench/<label>/ (the repository ignores it): metrics-*.log, events.txt, k6.log, report.txt.
#
#   ./failover.sh                                  30 MB/s, 5 min flush age + 1 min retain, kill the busiest leader node after the window is full
#   MODE=stop ./failover.sh                        a SIGTERM and the 30 s of grace the nodes have, not a SIGKILL
#   VICTIM=node-2 FLUSH_MAX_AGE=10m ./failover.sh  that node, a longer window (a bigger backlog for the new leader to merge)
#   REPORT=1 LABEL=failover-123456 ./failover.sh   only the report, of a run that was made
#
# Settings: MBPS, TOTAL_STREAMS, INGESTER_SHARDS, FLUSH_MAX_AGE, LOCAL_RETAIN as in bench.sh; MODE (kill or stop), VICTIM (default: the node that
# leads the most shards), FILL (seconds of full load before the kill, default flush age + retain + 30), OBSERVE (seconds watched after the kill,
# default 180), DOWN (seconds the node stays down before it is started again, default 60).
set -euo pipefail
cd "$(dirname "$0")"

LABEL=${LABEL:-failover-$(date +%H%M%S)}
OUT=$(cd ../../.. && pwd)/.bench/$LABEL
mkdir -p "$OUT"

now() { perl -MTime::HiRes=time -e 'printf "%.3f\n", time'; } # the host's date has no sub-seconds

seconds() { # 4m, 90s, 1h -> seconds
  case "$1" in
    *h) echo $((${1%h} * 3600)) ;;
    *m) echo $((${1%m} * 60)) ;;
    *s) echo "${1%s}" ;;
    *) echo "$1" ;;
  esac
}

if [ "${REPORT-}" != 1 ]; then
  export MBPS=${MBPS:-30}
  export TOTAL_STREAMS=${TOTAL_STREAMS:-48000}
  export TENANTS=${TENANTS:-3702}
  export SEED_SECONDS=${SEED_SECONDS:-100}
  export SEED_STREAMS=${SEED_STREAMS:-1500}
  export SEED_RATE=${SEED_RATE:-60}
  export RAMP_SECONDS=${RAMP_SECONDS:-30}
  export FLUSH_MAX_AGE=${FLUSH_MAX_AGE:-5m}
  export LOCAL_RETAIN=${LOCAL_RETAIN:-1m}
  export INGESTER_SHARDS=${INGESTER_SHARDS:-4}
  export IDSERVICE_SHARDS=${IDSERVICE_SHARDS:-4}
  export STAGING_SHARDS=${STAGING_SHARDS:-2}
  export INDEXER_SHARDS=${INDEXER_SHARDS:-2}
  export VUS=${VUS:-300}
  MODE=${MODE:-kill}
  FILL=${FILL:-$(($(seconds "$FLUSH_MAX_AGE") + $(seconds "$LOCAL_RETAIN") + 30))}
  OBSERVE=${OBSERVE:-180}
  DOWN=${DOWN:-60}
  export DURATION=$((SEED_SECONDS + 15 + RAMP_SECONDS + FILL + OBSERVE + 30))s

  docker compose --profile load down -v --remove-orphans >/dev/null 2>&1
  docker compose up -d --no-build >"$OUT/up.log" 2>&1
  until [ "$(docker inspect -f '{{.State.Health.Status}}' cowboy-gateway-1 2>/dev/null)" = healthy ]; do sleep 2; done
  sleep 5
  env | grep -E '^(MBPS|TOTAL_STREAMS|TENANTS|DURATION|SEED_|RAMP_SECONDS|FLUSH_MAX_AGE|LOCAL_RETAIN|INGESTER_SHARDS|IDSERVICE_SHARDS|STAGING_SHARDS|INDEXER_SHARDS)' >"$OUT/settings.txt"
  echo "mode=$MODE fill=$FILL observe=$OBSERVE down=$DOWN" >>"$OUT/settings.txt"
  git -C ../../.. rev-parse --short HEAD >>"$OUT/settings.txt" 2>/dev/null || true
  : >"$OUT/events.txt"
  echo "== $LABEL: ${MBPS} MB/s, ${TOTAL_STREAMS} streams, ${INGESTER_SHARDS} Ingester shards, flush age ${FLUSH_MAX_AGE} + retain ${LOCAL_RETAIN}; $MODE after ${FILL}s of full load, watched ${OBSERVE}s"

  # a sample of every node and of the gateway each second, each in a file of its own (a file is written by one process)
  sample() { # file port pattern
    while true; do
      t=$(now)
      curl -s --max-time 2 "http://localhost:$2/metrics" 2>/dev/null | grep -E "$3" | sed "s/^/$t /" >>"$1" || true
      sleep 1
    done
  }
  samplers=()
  for n in 1 2 3; do
    sample "$OUT/metrics-node-$n.log" "212$n" '^(cowboy_(ingester|localstore)_|process_cpu_seconds_total|process_resident_memory_bytes)' &
    samplers+=($!)
  done
  sample "$OUT/metrics-gateway.log" 2120 '^(cowboy_http_requests_total|cowboy_push_bytes_total|process_cpu_seconds_total|process_resident_memory_bytes)' &
  samplers+=($!)
  trap 'kill "${samplers[@]}" 2>/dev/null || true' EXIT

  # a container that dies or is killed for its memory is told here (the VM has little of it), with the time
  docker events --filter event=oom --filter event=die --format '{{.Time}} {{.Type}} {{.Action}} {{.Actor.Attributes.name}} {{.Actor.Attributes.exitCode}}' >"$OUT/docker-events.log" 2>/dev/null &
  samplers+=($!)
  docker compose --profile load run --rm --no-deps k6-realistic >"$OUT/k6.log" 2>&1 &
  k6pid=$!
  # the load is at its rate after the seeding, a quarter of a minute and the ramp; then the window fills
  sleep $((SEED_SECONDS + 15 + RAMP_SECONDS + FILL))

  victim=${VICTIM-}
  if [ -z "$victim" ]; then
    # the node that leads the most shards, from the last sample of each
    best=0
    for n in 1 2 3; do
      c=$(tail -n 400 "$OUT/metrics-node-$n.log" | grep '^[0-9.]* cowboy_ingester_leading' | awk '{last[$2]=$3} END {c=0; for (s in last) if (last[s]==1) c++; print c}')
      echo "node-$n leads $c shards" >>"$OUT/events.txt"
      if [ "$c" -gt "$best" ]; then best=$c victim=node-$n; fi
    done
  fi
  [ -n "$victim" ] || { echo "no node leads a shard: is the cluster up?" >&2; exit 1; }

  # a killed container would be started again by its restart policy: not while it is meant to be down
  container=cowboy-$victim-1
  docker update --restart=no "$container" >/dev/null
  echo "$(now) $MODE $victim" >>"$OUT/events.txt"
  echo "[$(date +%T)] $MODE $victim"
  if [ "$MODE" = stop ]; then docker compose stop "$victim" >/dev/null 2>&1; else docker compose kill "$victim" >/dev/null 2>&1; fi
  echo "$(now) stopped $victim" >>"$OUT/events.txt"
  sleep "$DOWN"
  docker update --restart=unless-stopped "$container" >/dev/null
  docker compose start "$victim" >/dev/null 2>&1
  echo "$(now) start $victim" >>"$OUT/events.txt"
  echo "[$(date +%T)] started $victim"
  sleep $((OBSERVE - DOWN))
  wait "$k6pid" || echo "k6 exited with $?"
  # once the load has stopped every slice must be finalized in the end (a stuck run holds its slice, and its staging object, for ever): the time
  # until no staging object is left is how long the shards took to flush what the load left, the kill included
  drain_from=$(date +%s)
  until [ "$(docker compose exec -T gateway sh -c 'find /objects/staging -type f 2>/dev/null | wc -l' | tr -d ' \r')" = 0 ]; do
    if [ $(($(date +%s) - drain_from)) -gt $(($(seconds "$FLUSH_MAX_AGE") + $(seconds "$LOCAL_RETAIN") + 180)) ]; then
      echo "DRAIN FAILED: staging objects are left after $(($(date +%s) - drain_from)) s" | tee -a "$OUT/events.txt"
      break
    fi
    sleep 5
  done
  echo "$(now) drained $(($(date +%s) - drain_from)) s after the load ended" >>"$OUT/events.txt"
  kill "${samplers[@]}" 2>/dev/null || true
  trap - EXIT
  { wait "${samplers[@]}"; } 2>/dev/null || true
fi

python3 -I failover-report.py "$OUT" | tee "$OUT/report.txt"
