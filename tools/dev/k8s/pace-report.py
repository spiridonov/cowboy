"""What the run says about two things (DESIGN.md 11.3), from the metrics-<pod>.log files that failover.sh samples:

  1. Does the flush keep pace with the pushes?  The lag of each Ingester shard (the age of its oldest slice that is not finalized: about the flush
     age when the flush is at pace), the backlog of slices, and how busy the flush of each shard is (the share of the time in a flush cycle: a shard
     near 1 has no room to catch up after a pause). The verdict is for the last 10 minutes of the load.
  2. What moves the leaders?  Every change of the leader of an Ingester shard, by node and by replica set, how many came with another on the same
     node (a stall of the node, and not of a shard), the length of the terms, and, with the node health metrics (pkg/nodehealth), what the node that
     lost the leadership saw in the seconds before: a stall of the process that its canary counted, pressure on its disk, page faults, TCP retransmits.

usage: pace-report.py RUN_DIR [FLUSH_AGE_SECONDS]
       pace-report.py --live RUN_DIR FLUSH_AGE_SECONDS     one line, from the tail of the logs: the lag of the shards now and the changes of the last 3 minutes
"""
import glob
import os
import re
import statistics
import sys
import time
from collections import defaultdict

line = re.compile(r"^(\d+\.\d+) (\w+)(?:\{(.*)\})? (\S+)$")
lab = re.compile(r'(\w+)="([^"]*)"')


def live(run, age_limit):
    """One line for the minute's check of failover.sh. It ends in BEHIND when a shard's lag is over 1.5 x the flush age."""
    now, lag, lost, series = 0.0, {}, 0, {}
    for f in glob.glob(run + "/metrics-*.log"):
        if "/metrics-gateway" in f:
            continue
        node = f.rsplit("metrics-", 1)[1]
        size = os.path.getsize(f)
        with open(f, "rb") as fh:
            fh.seek(max(0, size - 1_500_000))
            lines = fh.read().decode("utf-8", "ignore").split("\n")[1:]
        for l in lines:
            m = line.match(l.strip())
            if not m:
                continue
            t, name, ls, v = m.groups()
            if name not in ("cowboy_ingester_oldest_slice_age_seconds", "cowboy_ingester_leading"):
                continue
            sh = dict(lab.findall(ls or "")).get("shard")
            t, v = float(t), float(v)
            now = max(now, t)
            series.setdefault((name, node, sh), []).append((t, v))
    if not series:
        print("no samples yet")
        return
    for (name, node, sh), sr in series.items():
        if name == "cowboy_ingester_oldest_slice_age_seconds" and sr[-1][0] >= now - 20:
            lag[sh] = max(lag.get(sh, 0.0), sr[-1][1])
        if name == "cowboy_ingester_leading":
            lost += sum(1 for (t0, v0), (t1, v1) in zip(sr, sr[1:]) if v0 == 1 and v1 == 0 and t1 >= now - 180)
    if not lag:
        print("no lag samples yet")
        return
    limit = 1.5 * age_limit
    over = sum(1 for v in lag.values() if v > limit)
    vals = sorted(lag.values())
    print("flush lag: %d of %d shards over %.0f s (median %.0f s, worst %.0f s); leader changes in the last 3 minutes: %d%s" %
          (over, len(lag), limit, statistics.median(vals), vals[-1], lost, "  BEHIND" if over else ""))


if sys.argv[1] == "--live":
    live(sys.argv[2], float(sys.argv[3]))
    sys.exit(0)
out = sys.argv[1]


def seconds(s):
    m = re.fullmatch(r"(\d+)([smh]?)", s.strip())
    return int(m.group(1)) * {"": 1, "s": 1, "m": 60, "h": 3600}[m.group(2)] if m else None


flush_age = None
if len(sys.argv) > 2:
    flush_age = float(sys.argv[2])
else:
    try:
        m = re.search(r"flush_max_age=(\w+)", open(out + "/settings.txt").read())
        flush_age = seconds(m.group(1)) if m else None
    except OSError:
        pass
if not flush_age:
    flush_age = 600.0

# ---------------------------------------------------------------- load
S = defaultdict(list)  # (name, node, labels) -> [(t, v)]
for f in glob.glob(out + "/metrics-*.log"):
    if "/metrics-gateway" in f:
        continue
    node = re.search(r"metrics-(.+)\.log$", f).group(1)
    for l in open(f, errors="ignore"):
        m = line.match(l.strip())
        if m:
            t, name, ls, v = m.groups()
            try:
                S[(name, node, tuple(sorted(lab.findall(ls or ""))))].append((float(t), float(v)))
            except ValueError:
                pass
for sr in S.values():
    sr.sort()
G = defaultdict(list)  # gateway cowboy_push_bytes_total, by file and labels
for f in glob.glob(out + "/metrics-gateway*.log"):
    for l in open(f, errors="ignore"):
        m = line.match(l.strip())
        if m and m.group(2) == "cowboy_push_bytes_total":
            G[(f, m.group(3))].append((float(m.group(1)), float(m.group(4))))  # a series of its own for each kind of bytes
nodes = sorted({k[1] for k in S}, key=lambda n: int(re.search(r"(\d+)$", n).group(1)) if re.search(r"(\d+)$", n) else 0)
if not nodes:
    print("no node metrics in", out)
    sys.exit(0)


def L(k, name):
    return dict(k[2]).get(name)


def minute(t):
    return int(t // 60)


def hhmm(t):
    import datetime
    return datetime.datetime.fromtimestamp(t, datetime.timezone.utc).strftime("%H:%M")


# the load phase: the minutes in which the gateways received at least half of their peak rate
rate_by_min = defaultdict(float)
for sr in G.values():
    for (t0, v0), (t1, v1) in zip(sr, sr[1:]):
        if v1 >= v0 and t1 > t0:
            rate_by_min[minute(t1)] += (v1 - v0) / 60.0  # bytes a second, over the minute of the interval's end
if rate_by_min:
    peak = max(rate_by_min.values())
    full = sorted(m for m, r in rate_by_min.items() if r >= 0.5 * peak)
    load_start, load_end = full[0] * 60.0, (full[-1] + 1) * 60.0
else:
    ts = [t for sr in S.values() for t, _ in sr]
    load_start, load_end = min(ts), max(ts)
t_last10 = max(load_start, load_end - 600.0)
print("run %s: %d nodes, flush age %.0f s; load from %s to %s UTC (peak %.2f GB/s received by the gateways)" %
      (out.rstrip("/").split("/")[-1], len(nodes), flush_age, hhmm(load_start), hhmm(load_end), (max(rate_by_min.values()) / 1e9) if rate_by_min else 0))
print()

# ---------------------------------------------------------------- 1. the pace of the flush
shards = sorted({L(k, "shard") for k in S if k[0] == "cowboy_ingester_oldest_slice_age_seconds" and L(k, "shard")})


def per_shard_max(name, **want):
    """shard -> [(t rounded to the second, max over its replicas)]"""
    acc = defaultdict(dict)
    for k, sr in S.items():
        if k[0] != name or any(L(k, a) != b for a, b in want.items()):
            continue
        sh = L(k, "shard")
        for t, v in sr:
            tt = round(t)
            acc[sh][tt] = max(acc[sh].get(tt, 0.0), v)
    return {sh: sorted(d.items()) for sh, d in acc.items()}


def counter_increase(sr, a, b):
    pts = [(t, v) for t, v in sr if a <= t <= b]
    return sum((v1 - v0) if v1 >= v0 else v1 for (t0, v0), (t1, v1) in zip(pts, pts[1:]))


if shards:
    age = per_shard_max("cowboy_ingester_oldest_slice_age_seconds")
    listed = per_shard_max("cowboy_ingester_slices", state="listed")
    limit = 1.5 * flush_age
    print("1. DOES THE FLUSH KEEP PACE? (limit for the lag of a shard: 1.5 x the flush age = %.0f s)" % limit)
    print("   minute   shards with lag over the limit   median lag   worst lag   unfinalized slices (all shards)")
    for mi in range(minute(load_start), minute(load_end) + 1):
        a, b = mi * 60, mi * 60 + 60
        lag = [max([v for t, v in age[s] if a <= t < b] or [0]) for s in shards]
        sl = sum(max([v for t, v in listed.get(s, []) if a <= t < b] or [0]) for s in shards)
        if not any(lag):
            continue
        print("   %s      %3d of %d                         %5.0f s     %5.0f s     %8.0f" % (hhmm(a), sum(1 for x in lag if x > limit), len(shards), statistics.median(lag), max(lag), sl))
    def judge(a, b):
        """The verdict for [a, b]: the lag of the shards, the backlog of slices (its last minute against its first), and how busy each shard's flush was."""
        over = [s for s in shards if any(v > limit for t, v in age[s] if a <= t <= b)]
        first = sum(max([v for t, v in listed.get(s, []) if a <= t < a + 60] or [0]) for s in shards)
        last = sum(max([v for t, v in listed.get(s, []) if b - 60 <= t < b] or [0]) for s in shards)
        growth = last / first if first else 0
        busy = []
        for s in shards:
            inc = 0.0
            for k, sr in S.items():
                if k[0] == "cowboy_ingester_flush_seconds_total" and L(k, "shard") == s:
                    inc += counter_increase(sr, a, b)
            busy.append(inc / max(1.0, b - a))
        busy.sort()
        p90, worst = (busy[int(len(busy) * 0.9) - 1] if busy else 0), (busy[-1] if busy else 0)
        problems = []
        if over:
            problems.append("%d of %d shards had a lag over %.0f s" % (len(over), len(shards), limit))
        if growth > 1.15:
            problems.append("the unfinalized slices grew %.2fx in the window" % growth)
        if worst > 0.8 or p90 > 0.6:
            problems.append("the flush is busy %.0f%% of the time on the busiest shard and %.0f%% at the 90th percentile (no room to catch up)" % (100 * worst, 100 * p90))
        detail = ("shards over the limit %d; backlog (unfinalized slices) %.0f -> %.0f (x%.2f); flush busy: median %.0f%%, p90 %.0f%%, busiest %.0f%%" %
                  (len(over), first, last, growth, 100 * statistics.median(busy) if busy else 0, 100 * p90, 100 * worst))
        return detail, problems

    def received(a, b):
        return sum(counter_increase(sr, a, b) for sr in G.values()) / max(1.0, b - a)

    print()
    rungs = []  # (name, hold start, hold end) of a ladder (RUNGS of load-realistic.js), from the settings and the start of the writes
    try:
        cfg = open(out + "/settings.txt").read()
        spec = re.search(r"^RUNGS=(\S+)", cfg, re.M)
        rr = int(re.search(r"^RUNG_RAMP=(\d+)", cfg, re.M).group(1)) if re.search(r"^RUNG_RAMP=(\d+)", cfg, re.M) else 120
        ramp0 = int(re.search(r"^RAMP_SECONDS=(\d+)", cfg, re.M).group(1)) if re.search(r"^RAMP_SECONDS=(\d+)", cfg, re.M) else 0
        if spec and rate_by_min:
            # the writes start when the gateways first take a tenth of what they take at the end (the first stage starts at a tenth of the first rung)
            peak = max(rate_by_min.values())
            t = min(m for m, r in rate_by_min.items() if r >= 0.05 * peak) * 60.0
            cur = t + max(ramp0, rr)
            items = [x.split(":") for x in spec.group(1).split(",")]
            for i, (frac, hold) in enumerate(items):
                h = seconds(hold)
                rungs.append(("rung %d (%.0f%% of the rate, %s)" % (i + 1, 100 * float(frac), hold), cur, cur + h))
                cur += h + rr
    except (OSError, AttributeError, ValueError):
        rungs = []
    # a stream's first run ends one flush age after its first line: before that nothing can be flushed, and the backlog of slices can only grow
    first_push = min((m for m, r in rate_by_min.items() if r > 0), default=None)
    first_run_end = first_push * 60.0 + flush_age if first_push is not None else 0.0
    if rungs:
        print("   a ladder of %d rungs; the verdict of each is for the last 10 minutes of its hold (or all of it, if shorter), received is over that window" % len(rungs))
        best = None
        for name, a, b in rungs:
            a = max(a, b - 600.0)
            if b > load_end + 60:
                print("   %s: the run ended before it" % name)
                continue
            if b < first_run_end:
                print("   %s, %s to %s: received %.2f GB/s; NOT JUDGED: nothing can be flushed before %s (a stream's first run ends %.0f s after its first line), so its backlog can only grow" %
                      (name, hhmm(a), hhmm(b), received(a, b) / 1e9, hhmm(first_run_end), flush_age))
                continue
            detail, problems = judge(a, b)
            gbps = received(a, b) / 1e9
            print("   %s, %s to %s: received %.2f GB/s; %s" % (name, hhmm(a), hhmm(b), gbps, detail))
            print("      VERDICT: " + ("THE FLUSH KEEPS PACE" if not problems else "THE FLUSH DOES NOT KEEP PACE: " + "; ".join(problems)))
            if not problems:
                best = (name, gbps)
        print()
        print("   THE HIGHEST RUNG AT WHICH THE FLUSH KEPT PACE: " + ("%s, %.2f GB/s received" % best if best else "none"))
    else:
        detail, problems = judge(t_last10, load_end)
        print("   last 10 minutes of the load: " + detail)
        print("   VERDICT: " + ("THE FLUSH KEEPS PACE" if not problems else "THE FLUSH DOES NOT KEEP PACE: " + "; ".join(problems)))
    print()
else:
    print("1. no cowboy_ingester_oldest_slice_age_seconds in the run: nothing to say about the pace of the flush")
    print()

# ---------------------------------------------------------------- 2. what moves the leaders
lead = defaultdict(lambda: defaultdict(list))  # shard -> node -> [(t, v)]
for k, sr in S.items():
    if k[0] == "cowboy_ingester_leading" and L(k, "shard"):
        lead[L(k, "shard")][k[1]] = sr
losses, gains = [], []  # (t_prev, t, shard, node)
for sh, nd in lead.items():
    for n, sr in nd.items():
        for (t0, v0), (t1, v1) in zip(sr, sr[1:]):
            if v0 == 1 and v1 == 0:
                losses.append((t0, t1, sh, n))
            if v0 == 0 and v1 == 1:
                gains.append((t0, t1, sh, n))
losses.sort(key=lambda x: x[1])
losses = [x for x in losses if x[1] >= load_start]
print("2. WHAT MOVES THE LEADERS? %d changes of the leader of an Ingester shard from %s (%d shards, %.1f a minute)" %
      (len(losses), hhmm(load_start), len(shards), len(losses) / max(1.0, (load_end - load_start) / 60)))
if losses:
    # replica sets: the nodes that hold a shard
    hosts = {sh: tuple(sorted(nd, key=lambda n: int(re.search(r"(\d+)$", n).group(1)) if re.search(r"(\d+)$", n) else 0)) for sh, nd in lead.items()}
    per_set = defaultdict(int)
    per_node = defaultdict(int)
    for _, _, sh, n in losses:
        per_set[hosts[sh]] += 1
        per_node[n] += 1
    print("   by replica set: " + "  ".join("%s: %d" % (",".join(re.search(r"(\d+)$", x).group(1) for x in k), v) for k, v in sorted(per_set.items(), key=lambda kv: -kv[1])[:8]))
    # a loss that comes with another loss on the same node within 3 s: a stall of the node and not of one shard
    together = 0
    for i, (t0, t1, sh, n) in enumerate(losses):
        if any(abs(t1 - u1) <= 3 and m == n and s2 != sh for (u0, u1, s2, m) in losses):
            together += 1
    print("   %d of %d came with another on the same node within 3 s (a stall of the node; changes of single shards would not)" % (together, len(losses)))
    # the length of the terms
    terms = []
    for (t0, t1, sh, n) in losses:
        g = [x for x in gains if x[2] == sh and x[3] == n and x[1] <= t1]
        if g:
            terms.append(t1 - g[-1][1])
    if terms:
        terms.sort()
        print("   terms (a node gains a shard to it loses it): median %.0f s, p10 %.0f s, p90 %.0f s" % (statistics.median(terms), terms[len(terms) // 10], terms[len(terms) * 9 // 10]))

    # what each node saw: from the node health metrics, if the run has them
    have = any(k[0] == "cowboy_node_stalls_total" for k in S)
    if not have:
        print("   (no cowboy_node_* metrics in this run: the node health collector was not there)")
    else:
        def node_counter(name, n, a, b, **want):
            tot = 0.0
            for k, sr in S.items():
                if k[0] == name and k[1] == n and all(L(k, x) == y for x, y in want.items()):
                    tot += counter_increase(sr, a, b)
            return tot

        def stalls(n, a, b, over):
            return node_counter("cowboy_node_stalls_total", n, a, b, over=over)

        print()
        print("   what the node that lost a leadership saw in the sample interval before it (between two samples, 2 to 3 s):")
        rows = []
        for (t0, t1, sh, n) in losses:
            a, b = t0 - 2.5, t1  # one sample earlier too: the loss was somewhere in [t0, t1], and the stall before it
            rows.append((stalls(n, a, b, "0.5") > 0, stalls(n, a, b, "0.25") > 0, stalls(n, a, b, "0.1") > 0,
                         node_counter("cowboy_node_net", n, a, b, source="snmp", key="RetransSegs"),
                         node_counter("cowboy_node_pressure_seconds_total", n, a, b, resource="io", kind="full"),
                         node_counter("cowboy_node_cgroup", n, a, b, file="memory.stat", key="pgmajfault")))
        # the base rate: every interval of every node, at random
        base = [0, 0, 0, 0]
        for n in nodes:
            ts = sorted({t for k, sr in S.items() if k[0] == "cowboy_node_stalls_total" and k[1] == n for t, _ in sr})
            for a, b in zip(ts, ts[2:]):
                if a < load_start or b > load_end:
                    continue
                base[3] += 1
                for i, o in enumerate(("0.5", "0.25", "0.1")):
                    if stalls(n, a, b, o) > 0:
                        base[i] += 1
        nl = len(rows)
        for i, label in enumerate(("a stall of 0.5 s or more", "a stall of 0.25 s or more", "a stall of 0.1 s or more")):
            print("     %-28s in %3d of %d intervals with a loss (%2.0f%%);  in %2.0f%% of all intervals of all nodes" %
                  (label + " (canary)", sum(1 for r in rows if r[i]), nl, 100 * sum(1 for r in rows if r[i]) / nl, 100 * base[i] / max(1, base[3])))
        print("     TCP segments retransmitted: %.1f on average in the interval of a loss;  io pressure (full): %.2f s;  major page faults: %.0f" %
              (statistics.mean(r[3] for r in rows), statistics.mean(r[4] for r in rows), statistics.mean(r[5] for r in rows)))
        print()
        print("   by node, over the load: changes lost, stalls of 0.5 s or more the canary counted, seconds of io pressure (full) a minute, major page faults a second, TCP retransmits a minute")
        print("   node               changes   stalls>=0.5s   io full s/min   majflt/s   retrans/min   disk /data MB/s written   mean write ms")
        cnt = defaultdict(int)
        for (_, _, _, n) in losses:
            cnt[n] += 1
        for n in sorted(nodes, key=lambda x: -cnt[x]):
            mins = max(1.0, (load_end - load_start) / 60)
            ds = [(k, sr) for k, sr in S.items() if k[0] == "cowboy_node_disk" and k[1] == n and L(k, "path") and L(k, "path").rstrip("/").endswith("/data")]
            mb, ms = 0.0, 0.0
            sect = next((counter_increase(sr, load_start, load_end) for k, sr in ds if L(k, "key") == "write_sectors"), 0.0)
            wms = next((counter_increase(sr, load_start, load_end) for k, sr in ds if L(k, "key") == "write_ms"), 0.0)
            wio = next((counter_increase(sr, load_start, load_end) for k, sr in ds if L(k, "key") == "writes_completed"), 0.0)
            mb = sect * 512 / 1e6 / max(1.0, load_end - load_start)
            ms = wms / wio if wio else 0.0
            print("   %-16s %8d   %12.0f   %13.1f   %8.1f   %11.1f   %22.0f   %13.1f" %
                  (n, cnt[n], stalls(n, load_start, load_end, "0.5"), node_counter("cowboy_node_pressure_seconds_total", n, load_start, load_end, resource="io", kind="full") / mins,
                   node_counter("cowboy_node_cgroup", n, load_start, load_end, file="memory.stat", key="pgmajfault") / max(1.0, load_end - load_start),
                   node_counter("cowboy_node_net", n, load_start, load_end, source="snmp", key="RetransSegs") / mins, mb, ms))
print()
