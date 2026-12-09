package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"net/url"
	"sort"
	"strconv"
	"strings"
)

// dprobe is a query of the differential test: a LogQL query for query_range, or for the instant API.
type dprobe struct {
	name    string
	query   string
	instant bool
	limit   int
	forward bool
}

// diffCorpus is what a Loki user asks of the data set: log queries with every kind of pipeline stage, and metric queries with every kind of
// range aggregation, vector aggregation and operator. The lines of the data set are logfmt: ts, level, stream, n, msg, bytes and pad.
func diffCorpus() []dprobe {
	sel := `{app="app1"}`
	logs := []string{
		sel,
		sel + ` |= "timeout"`,
		sel + ` |= "timeout" or "cache"`,
		sel + ` != "timeout" |~ "level=(error|warn)"`,
		sel + ` | trace_id="t10"`,
		sel + ` | env="prod"`,
		sel + ` | logfmt`,
		sel + ` | logfmt | level="error"`,
		sel + ` | logfmt | level=~"error|warn" | bytes > 4000`,
		sel + ` | logfmt | n >= 100 and n < 200`,
		sel + ` | logfmt | msg =~ "slow.*"`,
		sel + ` | logfmt | __error__=""`,
		sel + ` | logfmt | line_format "{{.level}} {{.n}} {{.msg}}"`,
		sel + ` | logfmt | label_format lvl=level`,
		sel + ` | logfmt | label_format lvl=level | drop level`,
		sel + ` | logfmt | keep level, n`,
		sel + ` | logfmt | level="error" | line_format "{{ .stream }}:{{ .n }}"`,
		sel + ` | json`,
		sel + ` | json | level="error"`,
		sel + ` | pattern "<_> level=<lvl> stream=<s> <_>" | lvl="warn"`,
		sel + ` | regexp "n=(?P<num>\\d+)" | num != ""`,
		sel + ` | unpack`,
		sel + ` | decolorize`,
		sel + ` | logfmt | distinct level`,
		sel + ` |= ip("10.0.0.0/8")`,
		`{app=~"app1|app2", env!="dev"} |= "error"`,
		`{instance="i17", app="app1"} | logfmt | level="error"`,
		`{env="prod"} | logfmt | level="error" | line_format "{{.msg}}"`,
	}
	var ps []dprobe
	for _, q := range logs {
		ps = append(ps, dprobe{name: q, query: q, limit: 500})
		ps = append(ps, dprobe{name: q + " (forward)", query: q, limit: 500, forward: true})
	}
	metrics := []string{
		`count_over_time(` + sel + `[1m])`,
		`rate(` + sel + `[1m])`,
		`rate(` + sel + ` |= "error" [5m])`,
		`bytes_over_time(` + sel + `[1m])`,
		`bytes_rate(` + sel + `[5m])`,
		`sum(rate(` + sel + `[1m]))`,
		`sum by (env) (rate({app=~".+"}[1m]))`,
		`sum by (app, env) (count_over_time({app=~"app[0-3]"}[5m]))`,
		`sum(count_over_time(` + sel + `[5m])) by (app)`,
		`avg by (env) (count_over_time({app=~"app[0-3]"}[2m]))`,
		`max by (env) (count_over_time({app=~"app[0-3]"}[2m]))`,
		`min by (env) (count_over_time({app=~"app[0-3]"}[2m]))`,
		`count by (env) (count_over_time({app=~"app[0-3]"}[2m]))`,
		`topk(3, sum by (instance) (sum_over_time(` + sel + ` | logfmt | unwrap bytes [5m])))`,
		`bottomk(2, sum by (instance) (sum_over_time(` + sel + ` | logfmt | unwrap bytes [5m])))`,
		`sum by (level) (count_over_time(` + sel + ` | logfmt [1m]))`,
		`sum by (level) (rate(` + sel + ` | logfmt | level != "info" [5m]))`,
		`quantile_over_time(0.99, ` + sel + ` | logfmt | unwrap bytes [5m]) by (instance)`,
		`quantile_over_time(0.5, ` + sel + ` | logfmt | unwrap bytes [5m]) by (env)`,
		`avg_over_time(` + sel + ` | logfmt | unwrap bytes [5m]) by (env)`,
		`sum_over_time(` + sel + ` | logfmt | unwrap bytes [5m]) by (env)`,
		`max_over_time(` + sel + ` | logfmt | unwrap bytes [5m]) by (env)`,
		`min_over_time(` + sel + ` | logfmt | unwrap bytes [5m]) by (env)`,
		`stddev_over_time(` + sel + ` | logfmt | unwrap bytes [5m]) by (env)`,
		`rate(` + sel + ` | logfmt | unwrap bytes [5m])`,
		`first_over_time(` + sel + ` | logfmt | unwrap bytes [5m]) by (instance)`,
		`last_over_time(` + sel + ` | logfmt | unwrap bytes [5m]) by (instance)`,
		`absent_over_time({app="nope"}[5m])`,
		`rate(` + sel + `[1m] offset 5m)`,
		`sum(rate(` + sel + `[1m])) > 0.5`,
		`sum(rate(` + sel + `[1m])) / sum(rate({app="app2"}[1m]))`,
		`sum(rate(` + sel + `[1m])) by (env) / ignoring (env) group_left sum(rate(` + sel + `[1m]))`,
		`sum(count_over_time({env="prod"}[1m])) and sum(count_over_time({env="dev"}[1m]))`,
		`label_replace(sum by (env) (rate(` + sel + `[1m])), "e", "$1", "env", "(.*)")`,
		`vector(1)`,
		`sum by (app) (count_over_time({app=~"app[0-7]"} |= "timeout" [5m]))`,
		`count_over_time({env="prod"} | logfmt | level="error" [5m])`,
		`sum(rate({app=~".+"} | logfmt | unwrap bytes [1m])) by (app)`,
		`approx_topk(2, sum by (instance) (rate(` + sel + `[5m])))`,
	}
	for _, q := range metrics {
		ps = append(ps, dprobe{name: q, query: q})
		ps = append(ps, dprobe{name: "instant " + q, query: q, instant: true})
	}
	return ps
}

// normalized is a response reduced to what must be the same: for streams, the lines of each stream; for series, their points.
type normalized struct {
	kind  string
	items map[string][]string
	err   string
}

func normalize(rp reply, err error) normalized {
	if err != nil {
		return normalized{err: err.Error()}
	}
	if rp.status != 200 {
		return normalized{err: fmt.Sprintf("status %d %s", rp.status, truncate(string(rp.body), 150))}
	}
	var body struct {
		Data struct {
			ResultType string          `json:"resultType"`
			Result     json.RawMessage `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rp.body, &body); err != nil {
		return normalized{err: "not JSON: " + err.Error()}
	}
	n := normalized{kind: body.Data.ResultType, items: map[string][]string{}}
	switch body.Data.ResultType {
	case "streams":
		var rs []struct {
			Stream map[string]string   `json:"stream"`
			Values [][]json.RawMessage `json:"values"`
		}
		_ = json.Unmarshal(body.Data.Result, &rs)
		for _, r := range rs {
			key := labelKey(r.Stream)
			for _, v := range r.Values {
				parts := make([]string, len(v))
				for i := range v {
					parts[i] = string(v[i])
				}
				n.items[key] = append(n.items[key], strings.Join(parts, " "))
			}
		}
	case "matrix":
		var rs []struct {
			Metric map[string]string `json:"metric"`
			Values [][2]any          `json:"values"`
		}
		_ = json.Unmarshal(body.Data.Result, &rs)
		for _, r := range rs {
			key := labelKey(r.Metric)
			for _, v := range r.Values {
				n.items[key] = append(n.items[key], fmt.Sprintf("%v %v", v[0], v[1]))
			}
		}
	case "vector":
		var rs []struct {
			Metric map[string]string `json:"metric"`
			Value  [2]any            `json:"value"`
		}
		_ = json.Unmarshal(body.Data.Result, &rs)
		for _, r := range rs {
			n.items[labelKey(r.Metric)] = []string{fmt.Sprintf("%v %v", r.Value[0], r.Value[1])}
		}
	default:
		n.items[""] = []string{string(body.Data.Result)}
	}
	return n
}

func labelKey(m map[string]string) string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	var b strings.Builder
	for _, k := range ks {
		fmt.Fprintf(&b, "%s=%q,", k, m[k])
	}
	return b.String()
}

// sameValue compares two samples "ts value", the values as numbers to a relative 1e-6: sums of floats are not the same to the last bit when
// the parts are added in another order, as a query that is sharded does.
func sameValue(a, b string) bool {
	if a == b {
		return true
	}
	fa, fb := strings.Fields(a), strings.Fields(b)
	if len(fa) != 2 || len(fb) != 2 || fa[0] != fb[0] {
		return false
	}
	x, err1 := strconv.ParseFloat(strings.Trim(fa[1], `"`), 64)
	y, err2 := strconv.ParseFloat(strings.Trim(fb[1], `"`), 64)
	if err1 != nil || err2 != nil {
		return false
	}
	if math.IsNaN(x) && math.IsNaN(y) {
		return true
	}
	return math.Abs(x-y) <= 1e-6*math.Max(1, math.Max(math.Abs(x), math.Abs(y)))
}

func compare(a, b normalized) string {
	if (a.err != "") != (b.err != "") || a.kind != b.kind {
		return fmt.Sprintf("a: %s %s, b: %s %s", a.kind, a.err, b.kind, b.err)
	}
	if a.err != "" {
		return "" // both refuse it
	}
	if len(a.items) != len(b.items) {
		return fmt.Sprintf("%d series or streams, b has %d", len(a.items), len(b.items))
	}
	for k, av := range a.items {
		bv, ok := b.items[k]
		if !ok {
			return "stream " + k + " is not in b"
		}
		if len(av) != len(bv) {
			return fmt.Sprintf("%s: %d values, b has %d", k, len(av), len(bv))
		}
		for i := range av {
			if !sameValue(av[i], bv[i]) {
				return fmt.Sprintf("%s: value %d is %s, b has %s", k, i, truncate(av[i], 60), truncate(bv[i], 60))
			}
		}
	}
	return ""
}

// cmdDiff runs the corpus against two gateways that hold the same data (Cowboy and Loki) and reports where the answers differ.
func cmdDiff(args []string) int {
	fs := flag.NewFlagSet("diff", flag.ExitOnError)
	a := addTarget(fs, "ref")
	other := fs.String("b", "http://loki-ref:3100", "the other gateway, the reference (it is asked as the same tenant)")
	gf := addGen(fs)
	only := fs.String("only", "", "run only the queries that contain this text")
	_ = fs.Parse(args)
	g, err := gf.resolve()
	if err != nil {
		fmt.Println(err)
		return 2
	}
	b := &target{url: *other, tenant: a.tenant, client: a.client}
	end := g.base + int64(g.lines)*g.step
	start := end - int64(g.lines)*g.step // the whole data set
	bad, n := 0, 0
	for _, p := range diffCorpus() {
		if *only != "" && !strings.Contains(p.name, *only) {
			continue
		}
		n++
		q := url.Values{"query": {p.query}}
		path := "/loki/api/v1/query_range"
		if p.instant {
			path = "/loki/api/v1/query"
			q.Set("time", strconv.FormatInt(end, 10))
		} else {
			q.Set("start", strconv.FormatInt(start, 10))
			q.Set("end", strconv.FormatInt(end, 10))
			q.Set("step", "60")
		}
		if p.limit > 0 {
			q.Set("limit", strconv.Itoa(p.limit))
			q.Set("direction", map[bool]string{true: "forward", false: "backward"}[p.forward])
		}
		ra, ea := a.get(path, q)
		rb, eb := b.get(path, q)
		if msg := compare(normalize(ra, ea), normalize(rb, eb)); msg != "" {
			bad++
			fmt.Printf("DIFF  %s\n      %s\n", p.name, msg)
			continue
		}
		fmt.Printf("same  %s  (%.0f ms, %.0f ms)\n", truncate(p.name, 100), float64(ra.took)/1e6, float64(rb.took)/1e6)
	}
	fmt.Printf("\n%d of %d queries differ\n", bad, n)
	if bad > 0 {
		return 1
	}
	return 0
}
