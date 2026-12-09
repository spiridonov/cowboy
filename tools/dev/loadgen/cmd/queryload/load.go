package main

import (
	"bytes"
	"flag"
	"fmt"
	"math/rand"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// kind is a kind of query of the mix: how to make one over the data set (g), asking for a range that ends at end.
type kind struct {
	name  string
	build func(r *rand.Rand, g gen, end int64) url.Values
}

func rangeQuery(q string, end int64, back time.Duration, limit int, forward bool) url.Values {
	dir := "backward"
	if forward {
		dir = "forward"
	}
	return url.Values{"query": {q}, "start": {strconv.FormatInt(end-int64(back), 10)}, "end": {strconv.FormatInt(end, 10)}, "limit": {strconv.Itoa(limit)}, "direction": {dir}}
}

// kinds are the queries of the load, the ones a person or a dashboard sends that the gateway answers (the matrix says which those are).
var kinds = []kind{
	{"stream 5m", func(r *rand.Rand, g gen, end int64) url.Values {
		k := r.Intn(g.streams)
		return rangeQuery(fmt.Sprintf(`{instance="i%d", app="app%d"}`, k, k%8), end, 5*time.Minute, 1000, false)
	}},
	{"app 5m", func(r *rand.Rand, g gen, end int64) url.Values {
		return rangeQuery(fmt.Sprintf(`{app="app%d"}`, r.Intn(8)), end, 5*time.Minute, 1000, false)
	}},
	{"app 1m", func(r *rand.Rand, g gen, end int64) url.Values {
		return rangeQuery(fmt.Sprintf(`{app="app%d"}`, r.Intn(8)), end, time.Minute, 100, false)
	}},
	{"app 1h limit 100", func(r *rand.Rand, g gen, end int64) url.Values {
		return rangeQuery(fmt.Sprintf(`{app="app%d"}`, r.Intn(8)), end, time.Hour, 100, false)
	}},
	{"app 1h forward", func(r *rand.Rand, g gen, end int64) url.Values {
		return rangeQuery(fmt.Sprintf(`{app="app%d"}`, r.Intn(8)), end, time.Hour, 100, true)
	}},
	{"app 1h |= timeout", func(r *rand.Rand, g gen, end int64) url.Values {
		return rangeQuery(fmt.Sprintf(`{app="app%d"} |= "timeout"`, r.Intn(8)), end, time.Hour, 100, false)
	}},
	{"regex matchers 1h", func(r *rand.Rand, g gen, end int64) url.Values {
		return rangeQuery(`{env="prod", app=~"app[0-3]"} |~ "level=(error|warn)"`, end, time.Hour, 1000, false)
	}},
	{"metadata filter 1h", func(r *rand.Rand, g gen, end int64) url.Values {
		return rangeQuery(fmt.Sprintf(`{app="app%d"} | trace_id="t%d"`, r.Intn(8), 10*r.Intn(10)), end, time.Hour, 100, false)
	}},
	{"every stream 5m", func(r *rand.Rand, g gen, end int64) url.Values {
		return rangeQuery(`{env=~".+"}`, end, 5*time.Minute, 5000, false)
	}},
	{"app 6h", func(r *rand.Rand, g gen, end int64) url.Values {
		return rangeQuery(fmt.Sprintf(`{app="app%d"}`, r.Intn(8)), end, 6*time.Hour, 100, false)
	}},
	{"every stream 24h", func(r *rand.Rand, g gen, end int64) url.Values {
		return rangeQuery(`{env=~".+"}`, end, 24*time.Hour, 100, false)
	}},
	{"app 24h", func(r *rand.Rand, g gen, end int64) url.Values {
		return rangeQuery(fmt.Sprintf(`{app="app%d"}`, r.Intn(8)), end, 24*time.Hour, 100, false)
	}},
}

type result struct {
	took  time.Duration
	bytes int
	lines int
	ok    bool
}

type stat struct {
	mu   sync.Mutex
	rs   []result
	errs map[string]int
}

// cmdLoad runs the kinds chosen, at a concurrency, for a time, each worker taking a kind at random; it prints the latency of each kind, and the totals.
func cmdLoad(args []string) int {
	fs := flag.NewFlagSet("load", flag.ExitOnError)
	t := addTarget(fs, "q")
	gf := addGen(fs)
	end := fs.String("end", "now", "the end of the range of every query")
	conc := fs.Int("c", 8, "queries in flight (workers that send the next as soon as the last is answered); or, with -rate, at most")
	rate := fs.Float64("rate", 0, "queries a second, started on a clock whatever the answers are (an open load); 0 is a closed load of -c workers")
	dur := fs.Duration("d", 30*time.Second, "how long")
	mix := fs.String("mix", "all", "the names of the kinds, separated by commas, or all (-list shows them)")
	list := fs.Bool("list", false, "print the kinds")
	_ = fs.Parse(args)
	if *list {
		for _, k := range kinds {
			fmt.Println(k.name)
		}
		return 0
	}
	g, err := gf.resolve()
	if err != nil {
		fmt.Println(err)
		return 2
	}
	endNs, err := parseTime(*end)
	if err != nil {
		fmt.Println(err)
		return 2
	}
	var chosen []kind
	for _, k := range kinds {
		if *mix == "all" {
			chosen = append(chosen, k)
			continue
		}
		for _, n := range strings.Split(*mix, ",") {
			if strings.TrimSpace(n) == k.name {
				chosen = append(chosen, k)
			}
		}
	}
	if len(chosen) == 0 {
		fmt.Println("no kind chosen; -list shows them")
		return 2
	}
	stats := make([]*stat, len(chosen))
	for i := range stats {
		stats[i] = &stat{errs: map[string]int{}}
	}

	var issued atomic.Int64
	deadline := time.Now().Add(*dur)
	var wg sync.WaitGroup
	work := func(r *rand.Rand) {
		i := int(issued.Add(1)) % len(chosen)
		if *mix == "all" || len(chosen) > 1 {
			i = r.Intn(len(chosen))
		}
		q := chosen[i].build(r, g, endNs)
		rp, err := t.get("/loki/api/v1/query_range", q)
		res := result{took: rp.took, bytes: len(rp.body), ok: err == nil && rp.status == 200}
		if res.ok {
			res.lines = bytes.Count(rp.body, []byte(`],["`)) + bytes.Count(rp.body, []byte(`"values":[[`))
		}
		s := stats[i]
		s.mu.Lock()
		s.rs = append(s.rs, res)
		if !res.ok {
			msg := fmt.Sprint(err)
			if err == nil {
				msg = fmt.Sprintf("%d %s", rp.status, truncate(string(rp.body), 80))
			}
			s.errs[msg]++
		}
		s.mu.Unlock()
	}
	began := time.Now()
	if *rate > 0 {
		sem := make(chan struct{}, *conc)
		tick := time.NewTicker(time.Duration(float64(time.Second) / *rate))
		var dropped atomic.Int64
		r := rand.New(rand.NewSource(1))
		for time.Now().Before(deadline) {
			<-tick.C
			select {
			case sem <- struct{}{}:
				wg.Add(1)
				go func(seed int64) {
					defer wg.Done()
					defer func() { <-sem }()
					work(rand.New(rand.NewSource(seed)))
				}(r.Int63())
			default:
				dropped.Add(1)
			}
		}
		tick.Stop()
		if dropped.Load() > 0 {
			fmt.Printf("%d queries were not started because %d were already in flight\n", dropped.Load(), *conc)
		}
	} else {
		for w := 0; w < *conc; w++ {
			wg.Add(1)
			go func(seed int64) {
				defer wg.Done()
				r := rand.New(rand.NewSource(seed))
				for time.Now().Before(deadline) {
					work(r)
				}
			}(int64(w + 1))
		}
	}
	wg.Wait()
	elapsed := time.Since(began).Seconds()

	fmt.Printf("%-30s %7s %6s %7s %8s %8s %8s %9s %9s\n", "kind", "n", "err", "q/s", "p50 ms", "p90 ms", "p99 ms", "KB/query", "lines/q")
	var all []time.Duration
	var n, errs, totalBytes int
	for i, k := range chosen {
		s := stats[i]
		if len(s.rs) == 0 {
			continue
		}
		var ds []time.Duration
		var b, l, e int
		for _, r := range s.rs {
			if !r.ok {
				e++
				continue
			}
			ds = append(ds, r.took)
			b += r.bytes
			l += r.lines
		}
		sort.Slice(ds, func(a, c int) bool { return ds[a] < ds[c] })
		ok := len(ds)
		pct := func(p float64) float64 {
			if ok == 0 {
				return 0
			}
			return float64(ds[min(ok-1, int(float64(ok)*p))]) / 1e6
		}
		fmt.Printf("%-30s %7d %6d %7.1f %8.0f %8.0f %8.0f %9.0f %9.0f\n", k.name, len(s.rs), e, float64(len(s.rs))/elapsed, pct(0.5), pct(0.9), pct(0.99), float64(b)/1e3/float64(max(ok, 1)), float64(l)/float64(max(ok, 1)))
		all = append(all, ds...)
		n += len(s.rs)
		errs += e
		totalBytes += b
		for msg, c := range s.errs {
			fmt.Printf("    %d x %s\n", c, msg)
		}
	}
	sort.Slice(all, func(a, c int) bool { return all[a] < all[c] })
	if len(all) > 0 {
		p := func(f float64) float64 { return float64(all[min(len(all)-1, int(float64(len(all))*f))]) / 1e6 }
		fmt.Printf("%-30s %7d %6d %7.1f %8.0f %8.0f %8.0f %9.0f\n", "all", n, errs, float64(n)/elapsed, p(0.5), p(0.9), p(0.99), float64(totalBytes)/1e3/float64(len(all)))
	}
	if errs > 0 {
		return 1
	}
	return 0
}
