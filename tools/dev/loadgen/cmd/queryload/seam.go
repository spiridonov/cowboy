package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// seam checks the merge of the Ingesters' recent data and the chunks (DESIGN.md 2.3) while lines move from the one to the other. A pusher
// sends one line a second for every stream, with the time of the push, and remembers the lines the gateway acknowledged. A prober asks for
// windows of the last minutes, with their ends from seconds to many minutes ago: a window whose lines are all unflushed, one on the flush
// edge, one whose lines are in the chunks and on the Ingesters' disks both (the retain period), and one that only the chunks have. It checks
// every answer: each line that was acknowledged before the query began, by more than the grace, is there exactly once, and no other line is.
type seam struct {
	t       *target
	mu      sync.RWMutex
	sent    []map[int64]int64 // for each stream, the time of each line sent, to when it was acknowledged (0: not yet, or never)
	started time.Time
}

type tally struct {
	probes, want, missing, dups, unexpected, disorder int
	tookTotal, tookMax                                time.Duration
	lines                                             int
}

func cmdSeam(args []string) int {
	fs := flag.NewFlagSet("seam", flag.ExitOnError)
	t := addTarget(fs, "seam")
	streams := fs.Int("streams", 120, "streams; each gets a line a second once it has started")
	dur := fs.Duration("duration", 9*time.Minute, "how long to push and probe")
	ramp := fs.Duration("ramp", 2*time.Minute, "the streams start spread over this, so that the closing of their runs is spread too")
	win := fs.Duration("window", 20*time.Second, "the width of a window")
	grace := fs.Duration("grace", 15*time.Second, "a line acknowledged less than this before a query is allowed to be missing from it (recent reads are eventually consistent)")
	flushAge := fs.Duration("flush-age", 2*time.Minute, "the flush age of the cluster, to say what each window should be served from")
	retain := fs.Duration("retain", time.Minute, "the local retain of the cluster")
	_ = fs.Parse(args)

	s := &seam{t: t, sent: make([]map[int64]int64, *streams), started: time.Now()}
	for k := range s.sent {
		s.sent[k] = map[int64]int64{}
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); s.pusher(*streams, *ramp, stop) }()

	// every end offset: how long ago the window ended
	ends := []time.Duration{10, 40, 70, 100, 130, 160, 190, 220, 280, 400}
	for i := range ends {
		ends[i] *= time.Second
	}
	wide := map[time.Duration]*tally{}
	tiny := map[time.Duration]*tally{}
	for _, e := range ends {
		wide[e], tiny[e] = &tally{}, &tally{}
	}
	whole, rotating := &tally{}, &tally{}
	deadline := s.started.Add(*dur)
	fmt.Printf("seam: %d streams, %v, windows of %v and 3s; flush age %v, retain %v; the first probes wait for %v of data\n", *streams, *dur, *win, *flushAge, *retain, *ramp)
	time.Sleep(*ramp / 2)
	next := time.Now()
	var pushErrs int
	for cycle := 0; time.Now().Before(deadline); cycle++ {
		next = next.Add(3 * time.Second)
		now := time.Now()
		age := now.Sub(s.started)
		for _, e := range ends {
			if age < e+*win {
				continue // no data that old yet
			}
			s.probe(wide[e], "", now, now.Add(-e-*win), now.Add(-e), *grace, *streams)
			s.probe(tiny[e], "", now, now.Add(-e-3*time.Second), now.Add(-e), *grace, *streams)
		}
		// one stream over everything it has had since the start, and over the last 5 minutes: a window that has all the states at once
		k := (cycle * 7) % *streams
		if age > *ramp {
			s.probe(whole, fmt.Sprintf(`instance="i%d"`, k), now, s.started, now, *grace, *streams)
			s.probe(rotating, fmt.Sprintf(`instance="i%d"`, k), now, now.Add(-5*time.Minute), now, *grace, *streams)
		}
		if cycle%10 == 9 {
			fmt.Printf("  %v: %d probes so far, missing %d, duplicates %d, unexpected %d\n", age.Round(time.Second), total(wide).probes+total(tiny).probes+whole.probes+rotating.probes,
				total(wide).missing+total(tiny).missing+whole.missing+rotating.missing, total(wide).dups+total(tiny).dups+whole.dups+rotating.dups,
				total(wide).unexpected+total(tiny).unexpected+whole.unexpected+rotating.unexpected)
		}
		time.Sleep(time.Until(next))
	}
	close(stop)
	wg.Wait()

	s.mu.RLock()
	for k := range s.sent {
		for _, ack := range s.sent[k] {
			if ack == 0 {
				pushErrs++
			}
		}
	}
	s.mu.RUnlock()
	fmt.Printf("\nlines pushed and not acknowledged: %d\n\n", pushErrs)
	fmt.Printf("%-26s %7s %9s %8s %6s %10s %8s %9s %9s\n", "window (end age, width)", "probes", "lines", "missing", "dups", "unexpected", "disorder", "avg ms", "max ms")
	bad := 0
	show := func(name string, x *tally) {
		if x.probes == 0 {
			return
		}
		fmt.Printf("%-26s %7d %9d %8d %6d %10d %8d %9.0f %9.0f\n", name, x.probes, x.want, x.missing, x.dups, x.unexpected, x.disorder,
			float64(x.tookTotal)/float64(x.probes)/1e6, float64(x.tookMax)/1e6)
		bad += x.missing + x.dups + x.unexpected + x.disorder
	}
	for _, e := range ends {
		show(fmt.Sprintf("ended %v ago, %v", e, *win), wide[e])
		show(fmt.Sprintf("ended %v ago, 3s", e), tiny[e])
	}
	show("one stream, since the start", whole)
	show("one stream, last 5 minutes", rotating)
	fmt.Printf("\n%s\n", map[bool]string{true: "every line is there once, in every window", false: fmt.Sprintf("%d things are wrong", bad)}[bad == 0])
	if bad > 0 {
		return 1
	}
	return 0
}

func total(m map[time.Duration]*tally) tally {
	var t tally
	for _, x := range m {
		t.probes += x.probes
		t.missing += x.missing
		t.dups += x.dups
		t.unexpected += x.unexpected
	}
	return t
}

// pusher sends a line for every stream that has started, each second.
func (s *seam) pusher(streams int, ramp time.Duration, stop chan struct{}) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for n := 0; ; n++ {
		select {
		case <-stop:
			return
		case <-tick.C:
		}
		now := time.Now()
		elapsed := now.Sub(s.started)
		var ss []pushStream
		var tss []int64
		var ks []int
		for k := 0; k < streams; k++ {
			if time.Duration(int64(ramp)*int64(k)/int64(streams)) > elapsed {
				continue
			}
			ts := now.UnixNano() + int64(k) // distinct across streams
			ss = append(ss, pushStream{Stream: map[string]string{"app": "seam", "instance": fmt.Sprintf("i%d", k)}, Values: [][]any{{strconv.FormatInt(ts, 10), seamLine(k, ts)}}})
			tss = append(tss, ts)
			ks = append(ks, k)
		}
		s.mu.Lock()
		for i, k := range ks {
			s.sent[k][tss[i]] = 0
		}
		s.mu.Unlock()
		code, _, err := s.t.push(ss)
		if err != nil || code != 204 {
			continue
		}
		ack := time.Now().UnixNano()
		s.mu.Lock()
		for i, k := range ks {
			s.sent[k][tss[i]] = ack
		}
		s.mu.Unlock()
	}
}

func seamLine(k int, ts int64) string { return fmt.Sprintf("seam k=%d ts=%d", k, ts) }

// probe asks for [from, to) of the streams (all of them, or the one the selector names) and checks the answer.
func (s *seam) probe(x *tally, sel string, began, from, to time.Time, grace time.Duration, streams int) {
	query := `{app="seam"}`
	if sel != "" {
		query = `{app="seam", ` + sel + `}`
	}
	// what must be there: acknowledged before the query began, by more than the grace; what may be: anything sent
	mustBefore := began.Add(-grace).UnixNano()
	want := map[[2]int64]bool{}
	may := map[[2]int64]bool{}
	s.mu.RLock()
	for k := range s.sent {
		if sel != "" && sel != fmt.Sprintf(`instance="i%d"`, k) {
			continue
		}
		for ts, ack := range s.sent[k] {
			if ts < from.UnixNano() || ts >= to.UnixNano() {
				continue
			}
			may[[2]int64{int64(k), ts}] = true
			if ack != 0 && ack < mustBefore {
				want[[2]int64{int64(k), ts}] = true
			}
		}
	}
	s.mu.RUnlock()
	limit := 5000
	if len(may) > limit {
		fmt.Printf("  a probe that expects %d lines is more than the limit; use fewer streams or a narrower window\n", len(may))
		return
	}
	q := url.Values{"query": {query}, "start": {strconv.FormatInt(from.UnixNano(), 10)}, "end": {strconv.FormatInt(to.UnixNano(), 10)}, "limit": {strconv.Itoa(limit)}, "direction": {"forward"}}
	rp, err := s.t.get("/loki/api/v1/query_range", q)
	x.probes++
	x.tookTotal += rp.took
	x.tookMax = max(x.tookMax, rp.took)
	if err != nil || rp.status != 200 {
		fmt.Printf("  probe failed: %v %d %s\n", err, rp.status, truncate(string(rp.body), 100))
		x.missing += len(want)
		return
	}
	var a answer
	if err := json.Unmarshal(rp.body, &a); err != nil {
		fmt.Println("  the body is not JSON:", err)
		return
	}
	got := map[[2]int64]int{}
	for _, st := range a.Data.Result {
		k, _ := strconv.Atoi(strings.TrimPrefix(st.Stream["instance"], "i"))
		var prev int64
		for _, v := range st.Values {
			var tsStr, line string
			_ = json.Unmarshal(v[0], &tsStr)
			_ = json.Unmarshal(v[1], &line)
			ts, _ := strconv.ParseInt(tsStr, 10, 64)
			if ts < prev {
				x.disorder++
			}
			prev = ts
			if line != seamLine(k, ts) {
				x.unexpected++
				continue
			}
			got[[2]int64{int64(k), ts}]++
		}
	}
	x.want += len(want)
	for id := range want {
		if got[id] == 0 {
			x.missing++
		}
	}
	keys := make([][2]int64, 0, len(got))
	for id := range got {
		keys = append(keys, id)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i][1] < keys[j][1] })
	for _, id := range keys {
		x.lines++
		if got[id] > 1 {
			x.dups++
		}
		if !may[id] {
			x.unexpected++
		}
	}
}
