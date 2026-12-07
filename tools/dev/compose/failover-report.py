"""The report of failover.sh (compose) and ../k8s/failover.sh: reads the run's directory (events.txt, metrics-<node>.log, metrics-gateway.log)
and says what the loss of a shard leader cost. See failover.sh for what it shows."""
import re, sys, glob, statistics
from collections import defaultdict

out = sys.argv[1]
ev = [l.split() for l in open(out + "/events.txt") if re.match(r"^[0-9.]+ (kill|stop|stopped|start|window-start|window-end) ", l.rstrip("\n") + " ")]
kills = [e for e in ev if e[1] in ("kill", "stop")]
t_kill = float(kills[0][0]) if kills else None
victim = kills[0][2] if kills else None
t_up = next((float(e[0]) for e in ev if e[1] == "start"), None)
mode = kills[0][1] if kills else "none"
win = {e[1]: float(e[0]) for e in ev if e[1] in ("window-start", "window-end")}
if "window-end" not in win and t_kill is not None:
    win = {"window-start": t_kill - 130, "window-end": t_kill - 10}
t_ref = t_kill if t_kill is not None else win.get("window-start", 0)

line = re.compile(r"^(\d+\.\d+) (\w+)(?:\{(.*)\})? (\S+)$")
lab = re.compile(r'(\w+)="([^"]*)"')
S = defaultdict(list)  # (metric, node, labels tuple) -> [(t, v)]
for f in glob.glob(out + "/metrics-*.log"):
    if "/metrics-gateway" in f:
        continue
    node = re.search(r"metrics-(.+)\.log$", f).group(1)
    for l in open(f):
        m = line.match(l.strip())
        if not m:
            continue
        t, name, ls, v = m.groups()
        S[(name, node, tuple(sorted(lab.findall(ls or ""))))].append((float(t), float(v)))

nodes = sorted({k[1] for k in S})
shards = sorted({dict(k[2]).get("shard") for k in S if dict(k[2]).get("shard")})

def series(name, node, **labels):
    want = tuple(sorted(labels.items()))
    for (n, nd, ls), v in S.items():
        if n == name and nd == node and all(item in ls for item in want):
            return v
    return []

def at(sr, t):  # last value at or before t
    last = None
    for tt, v in sr:
        if tt <= t:
            last = v
        else:
            break
    return last

def leader_before(shard):
    for n in nodes:
        if at(series("cowboy_ingester_leading", n, shard=shard), t_kill - 0.5) == 1:
            return n

def leader_after(shard):
    """The node that led the shard first after the kill, and when its first sample as the leader was."""
    before = leader_before(shard)
    best = None
    for n in nodes:
        if n == before:
            continue
        for tt, v in series("cowboy_ingester_leading", n, shard=shard):
            if tt > t_kill and v == 1:
                if best is None or tt < best[1]:
                    best = (n, tt)
                break
    return best

def rel(x):
    return "-" if not x else "%+.1f s" % (x - t_kill)

def counter_rate(sr, a, b):
    """The rate of a counter over [a, b], from the samples in it; a restart of the process (a lower value) counts from zero."""
    pts = [(t, v) for t, v in sr if a <= t <= b]
    if len(pts) < 2:
        return 0.0
    tot = 0.0
    for (t0, v0), (t1, v1) in zip(pts, pts[1:]):
        tot += (v1 - v0) if v1 >= v0 else v1
    return tot / (pts[-1][0] - pts[0][0])

def gauge_mean(sr, a, b):
    vals = [v for t, v in sr if a <= t <= b]
    return sum(vals) / len(vals) if vals else 0.0

def steady_state():
    """What the processes used in the window before the kill (or the window of a run with none), for each GB/s that the gateways received."""
    a, b = win.get("window-start"), win.get("window-end")
    if a is None or b is None or b <= a:
        return
    G = defaultdict(list)  # (file, name, labels) -> [(t, v)]
    for f in glob.glob(out + "/metrics-gateway*.log"):
        for l in open(f):
            m = line.match(l.strip())
            if m:
                t, name, ls, v = m.groups()
                G[(f, name, tuple(sorted(lab.findall(ls or ""))))].append((float(t), float(v)))
    recv = sum(counter_rate(sr, a, b) for (f, n, ls), sr in G.items() if n == "cowboy_push_bytes_total")
    lines_ = sum(counter_rate(sr, a, b) for (f, n, ls), sr in G.items() if n == "cowboy_push_bytes_total" and ("kind", "lines") in ls)
    gw_cpu = sum(counter_rate(sr, a, b) for (f, n, ls), sr in G.items() if n == "process_cpu_seconds_total")
    gw_rss = sum(gauge_mean(sr, a, b) for (f, n, ls), sr in G.items() if n == "process_resident_memory_bytes")
    nd_cpu = sum(counter_rate(sr, a, b) for (n, nd, ls), sr in S.items() if n == "process_cpu_seconds_total")
    nd_rss = sum(gauge_mean(sr, a, b) for (n, nd, ls), sr in S.items() if n == "process_resident_memory_bytes")
    seg = defaultdict(float)
    segb = defaultdict(float)
    for (n, nd, ls), sr in S.items():
        if n == "cowboy_localstore_segments_written_total":
            seg[dict(ls).get("by")] += counter_rate(sr, a, b)
        if n == "cowboy_localstore_segment_bytes_total":
            segb[dict(ls).get("by")] += counter_rate(sr, a, b)
    print("steady state, %d s of the run (%s to %s):" % (b - a, rel(a) if t_kill else "%.0f" % a, rel(b) if t_kill else "%.0f" % b))
    if recv <= 0:
        print("  the gateways received nothing in it")
        print()
        return
    print("  received %.0f MB/s (lines %.0f, structured metadata %.0f), %d nodes and %d gateways" % (recv / 1e6, lines_ / 1e6, (recv - lines_) / 1e6, len(nodes), len({f for (f, n, ls) in G})))
    print("  CPU: nodes %.1f cores, gateways %.1f cores -> %.1f + %.1f = %.1f cores for each GB/s received" %
          (nd_cpu, gw_cpu, nd_cpu / (recv / 1e9), gw_cpu / (recv / 1e9), (nd_cpu + gw_cpu) / (recv / 1e9)))
    print("  resident memory: nodes %.1f GiB, gateways %.1f GiB (%.1f GiB for each GB/s)" % (nd_rss / 2**30, gw_rss / 2**30, (nd_rss + gw_rss) / 2**30 / (recv / 1e9)))
    if seg:
        print("  segments written: %.1f a second by the seals and %.1f by the merges, %.0f MB/s and %.0f MB/s (%.2f of the push rate in all)" %
              (seg.get("seal", 0), seg.get("merge", 0), segb.get("seal", 0) / 1e6, segb.get("merge", 0) / 1e6, (segb.get("seal", 0) + segb.get("merge", 0)) / recv))
    print()

print("run %s: %s%s" % (out.split("/")[-1], ("%s of %s at t=0; the node was started again at %s" % (mode, victim, rel(t_up))) if t_kill is not None else "no kill, a steady measurement", ""))
print()
steady_state()

if t_kill is not None:

    def increments(name, shard):
        """Times at which the counter of a shard rose, on any node (a restarted worker starts again at 0)."""
        ts = []
        for n in nodes:
            sr = series(name, n, shard=shard)
            for (t0, v0), (t1, v1) in zip(sr, sr[1:]):
                if v1 > v0:
                    ts.append(t1)
        return sorted(ts)

    def gap_around(ts):
        before = [t for t in ts if t <= t_kill]
        after = [t for t in ts if t > t_kill]
        typ = [b - a for a, b in zip(before, before[1:])][-60:]
        if not before or not after:
            return None, None, None
        return after[0] - before[-1], (statistics.median(typ) if typ else None), (max(typ) if typ else None)

    moved = []
    for sh in shards:
        b = leader_before(sh)
        if b != victim:
            continue
        a = leader_after(sh)
        moved.append((sh, a))
    print("shards that led on %s: %d of %d" % (victim, len(moved), len(shards)))
    for sh, a in moved:
        short = sh[-6:]
        if not a:
            print("  %s: no new leader seen within the run" % short)
            continue
        n, t_lead = a
        # the phases of the first leader worker that started after the kill: a worker that starts again (the leadership moved once more) stamps them
        # again, so the distinct values of each series are told apart
        def distinct(phase):
            out_, prev = [], None
            for _, v in series("cowboy_ingester_leader_phase_timestamp_seconds", n, shard=sh, phase=phase):
                if v != prev:
                    out_.append(v)
                    prev = v
            return out_
        starts = [v for v in distinct("start") if v > t_kill]
        start1 = starts[0] if starts else 0
        ph = {"start": start1}
        for p in ("first_poll", "first_tick", "first_flush"):
            ph[p] = next((v for v in distinct(p) if v >= start1 and (len(starts) < 2 or v < starts[1])), 0)
        flips = sum(1 for nn in nodes for (t0, v0), (t1, v1) in zip(series("cowboy_ingester_leading", nn, shard=sh), series("cowboy_ingester_leading", nn, shard=sh)[1:]) if t1 > t_kill and v1 != v0)
        short = sh[-6:]
        print("  shard ...%s: new leader %s; leading %s; worker started %s, first poll %s, first tick %s, first flush %s" %
              (short, n, rel(t_lead), rel(ph["start"]), rel(ph["first_poll"]), rel(ph["first_tick"]), rel(ph["first_flush"])))
        # the takeovers that came after it, on any node: the leadership moving once more costs a stop of the new leader's loops like the first did
        later = []
        for nn in nodes:
            vals, prev = [], None
            for _, v in series("cowboy_ingester_leader_phase_timestamp_seconds", nn, shard=sh, phase="start"):
                if v != prev:
                    vals.append(v)
                    prev = v
            later += [(v, nn) for v in vals if v > start1 + 0.5]
        later.sort()
        if later:
            print("      the leadership moved %d more time(s) after that:" % len(later))
        for v, nn in later:
            nxt = [x for x, _ in later if x > v]
            phs = {}
            for p in ("first_poll", "first_tick", "first_flush"):
                vals, prev = [], None
                for _, x in series("cowboy_ingester_leader_phase_timestamp_seconds", nn, shard=sh, phase=p):
                    if x != prev:
                        vals.append(x)
                        prev = x
                phs[p] = next((x - v for x in vals if x >= v and (not nxt or x < nxt[0])), None)
            def gap(name):
                ts = increments(name, sh)
                b = [t for t in ts if t <= v]
                a = [t for t in ts if t > v]
                return (a[0] - b[-1]) if a and b else None
            f = lambda x: "-" if x is None else "%.1f s" % x
            print("        %s on %s: first poll %s, first tick %s, first flush %s after it started; %s without adopting, %s without flushing" %
                  (rel(v), nn, f(phs["first_poll"]), f(phs["first_tick"]), f(phs["first_flush"]), f(gap("cowboy_ingester_adopted_objects_total")), f(gap("cowboy_ingester_runs_flushed_total"))))
        g, typ, mx = gap_around(increments("cowboy_ingester_adopted_objects_total", sh))
        if g is not None:
            print("      adopted objects: %.1f s without one around the kill (usually %s, at most %s)" % (g, "%.1f s" % typ if typ else "-", "%.1f s" % mx if mx else "-"))
        g, typ, mx = gap_around(increments("cowboy_ingester_runs_flushed_total", sh))
        if g is not None:
            print("      runs flushed: %.1f s without a flush around the kill (usually %s, at most %s)" % (g, "%.1f s" % typ if typ else "-", "%.1f s" % mx if mx else "-"))
        # the slices the core lists and the age of the oldest, on the replicas that stay up
        for what, name, kw in (("slices listed", "cowboy_ingester_slices", {"state": "listed"}), ("oldest slice age", "cowboy_ingester_oldest_slice_age_seconds", {})):
            pts = []
            for nn in nodes:
                if nn == victim:
                    continue
                pts += series(name, nn, shard=sh, **kw)
            pts.sort()
            pre = [v for t, v in pts if t_kill - 60 <= t <= t_kill]
            post = [(t, v) for t, v in pts if t > t_kill]
            if pre and post:
                peak = max(post, key=lambda x: x[1])
                print("      %s: %.0f before (max of the last minute), peak %.0f at %s" % (what, max(pre), peak[1], rel(peak[0])))
        # what the new leader inherited, and what it did with it
        l0 = series("cowboy_localstore_segments", n, shard=sh, level="0")
        l1 = series("cowboy_localstore_segments", n, shard=sh, level="1")
        t_start = ph["start"] or t_lead
        if l0:
            at0 = at(l0, t_start)
            line_ = "      level-0 segments: %s at the start of its worker" % ("%d" % at0 if at0 is not None else "?")
            for dt in (10, 30, 60, 120):
                v = at(l0, t_start + dt)
                if v is not None:
                    line_ += ", %d after %d s" % (v, dt)
            low = next((t for t, v in l0 if t >= t_start and v <= 8), None)
            line_ += "; at 8 or fewer %s" % ("after %.0f s" % (low - t_start) if low else "not within the run")
            print(line_)
            if l1:
                print("      level-1 segments: %s at the start, %s at the end" % (at(l1, t_start), l1[-1][1]))
        rr, rb, rs = (series("cowboy_localstore_read_runs_total", n, shard=sh), series("cowboy_localstore_read_run_blocks_total", n, shard=sh), series("cowboy_localstore_read_run_seconds_total", n, shard=sh))
        if rr and rb:
            for lo, hi in ((0, 30), (30, 90), (90, 180)):
                a0, a1 = at(rr, t_start + lo), at(rr, t_start + hi)
                b0, b1 = at(rb, t_start + lo), at(rb, t_start + hi)
                if None not in (a0, a1, b0, b1) and a1 > a0:
                    print("      the flush read %d runs in %d..%d s after the start: %.1f blocks (reads) a run, %.0f us of reading a run" %
                          (a1 - a0, lo, hi, (b1 - b0) / (a1 - a0), 1e6 * ((at(rs, t_start + hi) or 0) - (at(rs, t_start + lo) or 0)) / (a1 - a0)))

    # the node that comes back: its elections give the leaders a newer term, and a leader worker restarts with every term (the worker started again)
    if t_up:
        restarted, total = {}, 0
        for sh in shards:
            stamps = set()
            for nn in nodes:
                prev = None
                for tt, v in series("cowboy_ingester_leader_phase_timestamp_seconds", nn, shard=sh, phase="start"):
                    if v != prev and v > t_up:
                        stamps.add((round(v, 1), nn))
                    prev = v
            if stamps:
                restarted[sh] = sorted(stamps)
                total += len(stamps)
        print()
        print("after the node was started again (%s): %d of %d shards had a leader worker start again, %d starts in all, from %s to %s" %
              (rel(t_up), len(restarted), len(shards), total,
               rel(min((x[0] for v in restarted.values() for x in v), default=0)), rel(max((x[0] for v in restarted.values() for x in v), default=0))))

    # the leaders that did not move: what a flush reads when the store is merged
    tot_r = tot_b = 0
    for sh in shards:
        n = leader_before(sh)
        if n is None or n == victim:
            continue
        rr, rb = series("cowboy_localstore_read_runs_total", n, shard=sh), series("cowboy_localstore_read_run_blocks_total", n, shard=sh)
        a0, a1, b0, b1 = at(rr, t_kill - 60), at(rr, t_kill), at(rb, t_kill - 60), at(rb, t_kill)
        if None not in (a0, a1, b0, b1):
            tot_r += a1 - a0
            tot_b += b1 - b0
    if tot_r:
        print()
        print("for comparison, the shards that kept their leader read %.1f blocks a run in the minute before the kill (%d runs)" % (tot_b / tot_r, tot_r))

import os
if os.path.exists(out + "/k6.log"):
    for l in open(out + "/k6.log"):
        m = re.match(r"\s*http_req_failed\.+:\s*(\S+)\s+\S+ (\d+)\s+\S+ (\d+)", l)
        if m:
            print()
            print("k6: %s of the pushes failed (%s failed, %s succeeded)" % (m.group(1), m.group(2), m.group(3)))
for l in open(out + "/events.txt"):
    if "drained" in l or "DRAIN FAILED" in l:
        print()
        print(("after the load ended: " + l.split(" ", 1)[1].strip()) if "drained" in l else l.strip())

if glob.glob(out + "/docker-events.log"):
    ev_ = [l.split(None, 3) for l in open(out + "/docker-events.log") if l.strip()]
    lines_ = ["%s %s %s" % (rel(float(e[0])), e[2], e[3].strip()) for e in ev_ if len(e) >= 4 and e[2] in ("oom", "die") and "cowboy" in e[3]]
    if lines_:
        print()
        print("containers that died or ran out of memory during the run:")
        for l_ in lines_[:12]:
            print("  " + l_)

# the gateway: pushes refused around the kill
gw = glob.glob(out + "/metrics-gateway*.log")
if gw:
    sums = defaultdict(float)
    for f in gw:
        tot = defaultdict(list)
        for l in open(f):
            m = line.match(l.strip())
            if not m:
                continue
            t, name, ls, v = m.groups()
            d = dict(lab.findall(ls or ""))
            if d.get("route") == "push":
                tot[d.get("code")].append((float(t), float(v)))
        for code, sr in tot.items():
            a0 = at(sr, t_ref - 5)
            if a0 is not None:
                sums[code] += sr[-1][1] - a0
    ok = sum(v for c, v in sums.items() if c and c.startswith("2"))
    bad = {c: v for c, v in sums.items() if c and not c.startswith("2") and v}
    print()
    print("pushes from 5 s before the kill to the end: %d accepted, refused %s" % (ok, ", ".join("%s: %d" % (c, v) for c, v in sorted(bad.items())) or "none"))
