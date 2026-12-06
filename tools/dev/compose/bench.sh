#!/usr/bin/env bash
# What the realistic load costs, on a fresh compose cluster: a cluster made from nothing, the load of load-realistic.js (tools/dev/loadgen: lines
# of real kinds, thousands of tenants, many streams) pushed from a container on its network, and, over a window in the middle of the push, the
# CPU, memory and disk the cluster spent, per GB/s of what was pushed. It is the measure the work on the cost per GB/s goes by (DESIGN.md, 8).
#
#   ./bench.sh                                           80 MB/s, 96k streams, 4 minutes, a fresh cluster
#   MBPS=150 TOTAL_STREAMS=180000 DURATION=8m ./bench.sh
#   FRESH=0 ./bench.sh                                   on the cluster that is up (its images are not rebuilt either)
#   BUILD=1 ./bench.sh                                   build the cowboy and k6 images first
#   LABEL=after-idservice ./bench.sh                     the name of the run: its files are in ../../../.bench/<label>/ (the repository ignores them)
#
# The settings of load-realistic.js (MBPS, TOTAL_STREAMS, TENANTS, VUS, DURATION, SEED_*, LIFETIME, BURST, SIGMA, SEED, RAMP_SECONDS, STRUCTURED) and
# of compose.yaml (INGESTER_SHARDS, IDSERVICE_SHARDS, ..., FLUSH_MAX_AGE, LOCAL_RETAIN) are the environment. WARM is the seconds after the
# load has reached its rate that are not measured (default 60). SAMPLE=30 writes the CPU and memory of every process every 30 s to series.csv (for
# a long run: does anything drift?), WINDOW the seconds that are (default: what is left of DURATION, less 30). PROFILE=0
# does not take the CPU profiles (30 s of each process in the middle of the window, in the run's directory).
#
# What it measures is the CPU of the processes (a container's PID 1: the user and system time), the resident memory, the bytes and calls the
# processes write (/proc/1/io), and the writes the virtual machine's disk completes, which is what a cloud volume would count as its IOPS.
# One machine runs the nodes, the gateway, the load generator and the object store (a directory), so the figures are per GB/s of what the
# cluster took, not of what the machine can carry; the generator's own CPU is not counted.
set -euo pipefail
cd "$(dirname "$0")"

LABEL=${LABEL:-$(date +%H%M%S)}
OUT=$(cd ../../.. && pwd)/.bench/$LABEL
mkdir -p "$OUT"

export MBPS=${MBPS:-80}
export TOTAL_STREAMS=${TOTAL_STREAMS:-96000}
export TENANTS=${TENANTS:-3702}
export DURATION=${DURATION:-4m}
export SEED_SECONDS=${SEED_SECONDS:-100}
export SEED_STREAMS=${SEED_STREAMS:-1500}
export SEED_RATE=${SEED_RATE:-60}
export RAMP_SECONDS=${RAMP_SECONDS:-30}
export FLUSH_MAX_AGE=${FLUSH_MAX_AGE:-90s}
export LOCAL_RETAIN=${LOCAL_RETAIN:-30s}
export INGESTER_SHARDS=${INGESTER_SHARDS:-4}
export IDSERVICE_SHARDS=${IDSERVICE_SHARDS:-4}
export STAGING_SHARDS=${STAGING_SHARDS:-2}
export INDEXER_SHARDS=${INDEXER_SHARDS:-2}
export STRUCTURED=${STRUCTURED:-}
export VUS=${VUS:-1000}
WARM=${WARM:-60}

seconds() { # 4m, 90s, 1h -> seconds
  case "$1" in
    *h) echo $((${1%h} * 3600)) ;;
    *m) echo $((${1%m} * 60)) ;;
    *s) echo "${1%s}" ;;
    *) echo "$1" ;;
  esac
}
DUR=$(seconds "$DURATION")
WINDOW=${WINDOW:-$((DUR - WARM - 30))}
[ "$WINDOW" -ge 30 ] || { echo "DURATION $DURATION leaves a window of $WINDOW s: give it more, or WARM less" >&2; exit 2; }

if [ "${BUILD-}" = 1 ]; then
  docker compose --profile load build 2>&1 | tail -3
fi

if [ "${FRESH-1}" = 1 ]; then
  docker compose --profile load down -v --remove-orphans >/dev/null 2>&1
  docker compose up -d --no-build >"$OUT/up.log" 2>&1
fi
until [ "$(docker inspect -f '{{.State.Health.Status}}' cowboy-gateway-1 2>/dev/null)" = healthy ]; do sleep 2; done
# the nodes provision a moment after the gateway answers /ready
sleep 5

containers=(cowboy-node-1-1 cowboy-node-2-1 cowboy-node-3-1 cowboy-gateway-1)

snap() { # name: one file per container, read in parallel
  local name=$1 c pids=()
  for c in "${containers[@]}"; do
    {
      echo "ts $(date +%s.%N)"
      docker exec "$c" sh -c '
        echo ===stat; cat /proc/1/stat; echo ===io; cat /proc/1/io; echo ===mem; grep -E "^(VmRSS|VmHWM)" /proc/1/status
        echo ===disk; grep -E " vda " /proc/diskstats; echo ===cg; grep "^254:0 " /sys/fs/cgroup/io.stat; echo ===df; df -k /data | tail -1
        echo ===metrics; wget -qO- http://localhost:2112/metrics 2>/dev/null | grep -E "^(cowboy_|monstera_raft_commits_total|go_memstats_heap_inuse_bytes|process_cpu)"'
    } >"$OUT/$name-$c.txt" 2>&1 &
    pids+=($!)
  done
  wait "${pids[@]}" # not a bare wait: k6 runs in the background too
}

echo "== $LABEL: ${MBPS} MB/s, ${TOTAL_STREAMS} streams, ${TENANTS} tenants, load ${DURATION} after seeding ${SEED_SECONDS}s; window ${WINDOW}s after ${WARM}s"
env | grep -E '^(MBPS|TOTAL_STREAMS|TENANTS|DURATION|SEED_|RAMP_SECONDS|FLUSH_MAX_AGE|LOCAL_RETAIN|INGESTER_SHARDS|IDSERVICE_SHARDS|STAGING_SHARDS|INDEXER_SHARDS|STRUCTURED)' >"$OUT/settings.txt"
git -C ../../.. rev-parse --short HEAD >>"$OUT/settings.txt" 2>/dev/null || true

docker compose --profile load run --rm --no-deps k6-realistic >"$OUT/k6.log" 2>&1 &
k6pid=$!
if [ -n "${SAMPLE-}" ]; then
  # a line every SAMPLE seconds, for the whole run: the CPU and the resident memory of each process, so that a run of many minutes shows whether
  # anything drifts (a leak, a backlog that grows, a stall)
  (
    echo "t_s,container,cpu_s,rss_mib" >"$OUT/series.csv"
    t0=$(date +%s)
    while true; do
      for c in "${containers[@]}"; do
        docker exec "$c" sh -c 'echo $(cut -d" " -f14,15 /proc/1/stat) $(grep VmRSS /proc/1/status | tr -s " " | cut -d" " -f2)' 2>/dev/null |
          awk -v t=$(($(date +%s) - t0)) -v c="$c" '{printf "%d,%s,%.2f,%.0f\n", t, c, ($1+$2)/100, $3/1024}' >>"$OUT/series.csv"
      done
      sleep "$SAMPLE"
    done
  ) &
  samplepid=$!
fi
start=$(date +%s)
# the load starts at SEED_SECONDS + 15 s, with a ramp of RAMP_SECONDS to the full rate
sleep $((SEED_SECONDS + 15 + RAMP_SECONDS + WARM))
snap s0
t0=$(date +%s)
if [ "${PROFILE-1}" = 1 ]; then
  # 30 s CPU profiles of the three nodes and the gateway, in the middle of the window
  (
    sleep $((WINDOW / 2 - 15))
    for p in "node1 6061" "node2 6062" "node3 6063" "gateway 6060"; do
      set -- $p
      curl -s "http://localhost:$2/debug/pprof/profile?seconds=30" -o "$OUT/$1.pprof" &
    done
    wait
  ) &
  profpid=$!
fi
sleep "$WINDOW"
snap s1
t1=$(date +%s)
wait "$k6pid" || echo "k6 exited with $?"
[ -z "${samplepid-}" ] || kill "$samplepid" 2>/dev/null || true
[ -z "${profpid-}" ] || wait "$profpid" || true
snap s2
echo "window $((t1 - t0)) s; the run took $(($(date +%s) - start)) s"

if [ "${PROFILE-1}" = 1 ]; then
  for f in node1 node2 node3 gateway; do
    [ -s "$OUT/$f.pprof" ] || continue
    go tool pprof -top -nodecount=60 "$OUT/$f.pprof" >"$OUT/$f.top.txt" 2>&1 || true
    go tool pprof -top -cum -nodecount=70 "$OUT/$f.pprof" >"$OUT/$f.cum.txt" 2>&1 || true
  done
fi

python3 - "$OUT" <<'EOF'
import re, sys, glob, os
out = sys.argv[1]
names = ["cowboy-node-1-1", "cowboy-node-2-1", "cowboy-node-3-1", "cowboy-gateway-1"]

def parse(path):
    sec, d = None, {"metrics": {}}
    for line in open(path):
        line = line.rstrip("\n")
        if line.startswith("ts "):
            d["ts"] = float(line[3:])
        elif line.startswith("==="):
            sec = line[3:]
        elif sec == "stat" and line:
            f = line.split(") ", 1)[1].split()
            d["cpu"] = (int(f[11]) + int(f[12])) / 100.0  # utime, stime in clock ticks
        elif sec == "io" and ":" in line:
            k, v = line.split(":")
            d["io_" + k.strip()] = int(v)
        elif sec == "mem" and ":" in line:
            k, v = line.split(":")
            d[k.strip()] = int(v.split()[0]) * 1024
        elif sec == "disk" and line.strip():
            f = line.split()
            d["disk_writes"], d["disk_sectors"] = int(f[7]), int(f[9])
        elif sec == "cg" and line.startswith("254:0 "):
            kv = dict(p.split("=") for p in line.split()[1:])
            d["cg_wios"], d["cg_wbytes"] = int(kv["wios"]), int(kv["wbytes"])
        elif sec == "df" and line.strip():
            d["du"] = int(line.split()[2]) * 1024
        elif sec == "metrics":
            m = re.match(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+(\S+)$', line)
            if m:
                try:
                    d["metrics"][m.group(1) + (m.group(2) or "")] = float(m.group(3))
                except ValueError:
                    pass
    return d

def snaps(name):
    return {c: parse(f"{out}/{name}-{c}.txt") for c in names}

a, b = snaps("s0"), snaps("s1")
dt = b[names[0]]["ts"] - a[names[0]]["ts"]

def msum(snap, cs, prefix, label=None):
    t = 0.0
    for c in cs:
        for k, v in snap[c]["metrics"].items():
            if k.startswith(prefix) and (label is None or label in k):
                t += v
    return t

nodes, gw = names[:3], names[3]
def delta(cs, key):
    return sum(b[c].get(key, 0) - a[c].get(key, 0) for c in cs)
def mdelta(cs, prefix, label=None):
    return msum(b, cs, prefix, label) - msum(a, cs, prefix, label)

pushed_lines = mdelta([gw], "cowboy_push_lines_total")
cut_bytes = mdelta([gw], "cowboy_distributor_cut_bytes_sum")
line_b = mdelta([gw], "cowboy_push_bytes_total", 'kind="lines"')
meta_b = mdelta([gw], "cowboy_push_bytes_total", 'kind="meta"')
if line_b:
    # what Loki's distributors count as received: the lines and their structured metadata
    lines_mb, meta_mb = line_b / 1e6 / dt, meta_b / 1e6 / dt
else:
    lines_mb, meta_mb = cut_bytes / 1e6 / dt, 0.0
pushed_mb = lines_mb + meta_mb
lines_ps = pushed_lines / dt
cpu_nodes, cpu_gw = delta(nodes, "cpu") / dt, delta([gw], "cpu") / dt
gbps = pushed_mb / 1000
print(f"\nwindow {dt:.0f} s: pushed {pushed_mb:.1f} MB/s ({lines_ps/1e3:.0f}k lines/s; {lines_mb:.1f} MB/s of lines, {lines_mb*1e6/max(lines_ps,1):.0f} B each, and {meta_mb:.1f} MB/s of structured metadata, {meta_mb*1e6/max(lines_ps,1):.0f} B a line)")
print(f"CPU   nodes {cpu_nodes:.2f} cores   gateway {cpu_gw:.2f}   total {cpu_nodes+cpu_gw:.2f}   ->  {cpu_nodes/gbps:.0f} + {cpu_gw/gbps:.0f} = {(cpu_nodes+cpu_gw)/gbps:.0f} cores per GB/s received" + (f" ({(cpu_nodes+cpu_gw)/(lines_mb/1000):.0f} per GB/s of lines alone)" if meta_mb else ""))
rss = sum(b[c].get("VmRSS", 0) for c in nodes) / 2**30
rssg = b[gw].get("VmRSS", 0) / 2**30
hwm = sum(b[c].get("VmHWM", 0) for c in names) / 2**30
print(f"RAM   nodes {rss:.2f} GiB resident   gateway {rssg:.2f}   -> {(rss+rssg)/gbps:.0f} GiB per GB/s (peaks, all together {hwm:.2f})")
wb = delta(nodes, "io_write_bytes") / dt / 1e6
sw = delta(nodes, "io_syscw") / dt
print(f"WRITE nodes' processes {wb:.0f} MB/s to storage ({wb/pushed_mb:.2f} per MB pushed), {sw:.0f} write calls/s")
dw = (b[nodes[0]]["disk_writes"] - a[nodes[0]]["disk_writes"]) / dt
ds = (b[nodes[0]]["disk_sectors"] - a[nodes[0]]["disk_sectors"]) * 512 / dt / 1e6
print(f"DISK  the VM's disk: {dw:.0f} writes/s completed (IOPS), {ds:.0f} MB/s written -> {dw/gbps:.0f} IOPS per GB/s, {ds/pushed_mb:.2f} MB written per MB pushed, {ds*1e6/max(dw,1)/1024:.0f} KiB a write")
plain = mdelta(nodes, "cowboy_localstore_appended_bytes_total", 'plain')
stored = mdelta(nodes, "cowboy_localstore_appended_bytes_total", 'stored')
if plain:
    print(f"STORE nodes append {plain/dt/1e6:.0f} MB/s plain, {stored/dt/1e6:.0f} MB/s stored (x{plain/max(stored,1):.1f}) = {plain/dt/1e6/pushed_mb:.2f} per MB pushed (3 replicas: 3.00)")
nw = delta(nodes, "cg_wios") / dt
nb = delta(nodes, "cg_wbytes") / dt / 1e6
gw_w = delta([gw], "cg_wios") / dt
gw_b = delta([gw], "cg_wbytes") / dt / 1e6
if nw:
    print(f"IO    block writes of each container's cgroup: the nodes {nw:.0f} a second ({nw/3:.0f} a node, {nb:.0f} MB/s, {nb*1024/max(nw,1):.0f} KiB each; with the chunks they put in the directory that stands for a bucket) and the gateway {gw_w:.0f} ({gw_b:.0f} MB/s: the staging objects)")
segs_seal = mdelta(nodes, "cowboy_localstore_segments_written_total", 'by="seal"')
segs_merge = mdelta(nodes, "cowboy_localstore_segments_written_total", 'by="merge"')
seg_mb = (mdelta(nodes, "cowboy_localstore_segment_bytes_total", 'by="seal"') + mdelta(nodes, "cowboy_localstore_segment_bytes_total", 'by="merge"')) / 1e6 / dt
commits = mdelta(nodes, "monstera_raft_commits_total")
print(f"LOCAL the nodes' own volumes: {(segs_seal+segs_merge)/dt:.1f} segments a second ({segs_seal/dt:.1f} sealed, {segs_merge/dt:.2f} merged; {seg_mb:.0f} MB/s: {seg_mb/pushed_mb:.2f} per MB pushed) and {commits/dt:.0f} Raft commits a second (each logged on 3 replicas: {commits*3/dt:.0f} log writes)")
du = b[nodes[0]].get("du", 0) / 2**30
print(f"DATA  the VM disk holds {du:.2f} GiB at the end of the window (all volumes, the object store included)")
# the push result: from the k6 log
log = open(f"{out}/k6.log", errors="replace").read()
m = re.search(r"http_req_failed\.+:\s+([\d.]+)%\s+(\d+) out of (\d+)", log) or re.search(r"http_req_failed\.+:\s+([\d.]+)%", log)
dropped = re.search(r"dropped_iterations\.+:\s+(\d+)", log)
print("PUSH  failed " + (m.group(1) + "%" if m else "?") + (f", dropped iterations {dropped.group(1)}" if dropped else ", dropped iterations 0") + " (the whole run, seeding included)")
for sc in ("write", "seed"):
    m = re.search(r"\{ scenario:%s \}\.+:\s+avg=(\S+)\s+min=\S+\s+med=(\S+)\s+p\(90\)=(\S+)\s+p\(95\)=(\S+)\s+p\(99\)=(\S+)" % sc, log)
    if m:
        print(f"      {sc} latency avg {m.group(1)}  med {m.group(2)}  p90 {m.group(3)}  p99 {m.group(5)}")
EOF
