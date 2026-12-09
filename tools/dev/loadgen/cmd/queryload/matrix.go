package main

import (
	"flag"
	"fmt"
	"net/url"
	"strconv"
	"time"
)

// probe is one request of the matrix: a LogQL query or an endpoint of Loki's HTTP API.
type probe struct {
	group string
	name  string
	path  string
	q     url.Values
}

// matrix lists what a Loki user sends, in the groups of Loki's documentation: the log queries and their pipeline stages, the metric queries, and the
// other endpoints of the HTTP API. A request is only asked for its status: the table says what the gateway takes, not whether it is right.
func matrix(start, end int64) []probe {
	qr := func(group, q string) probe {
		return probe{group, q, "/loki/api/v1/query_range", url.Values{"query": {q}, "start": {strconv.FormatInt(start, 10)}, "end": {strconv.FormatInt(end, 10)}, "step": {"30"}, "limit": {"10"}}}
	}
	inst := func(group, q string) probe {
		return probe{group, "instant: " + q, "/loki/api/v1/query", url.Values{"query": {q}, "time": {strconv.FormatInt(end, 10)}, "limit": {"10"}}}
	}
	api := func(name, path string, q url.Values) probe { return probe{"endpoint", name, path, q} }
	rng := url.Values{"start": {strconv.FormatInt(start, 10)}, "end": {strconv.FormatInt(end, 10)}}
	with := func(extra url.Values) url.Values {
		v := url.Values{}
		for k, x := range rng {
			v[k] = x
		}
		for k, x := range extra {
			v[k] = x
		}
		return v
	}
	var ps []probe
	for _, q := range []string{
		`{app="app1"}`,
		`{app=~"app1|app2", env!="dev"}`,
		`{app="app1"} |= "timeout" != "cache"`,
		`{app="app1"} |~ "level=(error|warn)" !~ "gc"`,
		`{app="app1"} | trace_id="t10"`,
		`{app="app1"} |= "timeout" or "cache"`,
		`{app="app1"} |= ip("10.0.0.0/8")`,
		`{app="app1"} |> "<_> timeout <_>"`,
		`{app="app1"} | env="prod"`,
		`{app="app1"} | logfmt`,
		`{app="app1"} | logfmt | level="error"`,
		`{app="app1"} | logfmt | bytes > 1000`,
		`{app="app1"} | json`,
		`{app="app1"} | json | level="error"`,
		`{app="app1"} | pattern "<_> level=<lvl> <_>"`,
		`{app="app1"} | regexp "level=(?P<lvl>\\w+)"`,
		`{app="app1"} | unpack`,
		`{app="app1"} | line_format "{{.app}}"`,
		`{app="app1"} | label_format a=b`,
		`{app="app1"} | drop level`,
		`{app="app1"} | keep app`,
		`{app="app1"} | decolorize`,
		`{app="app1"} | logfmt | distinct level`,
		`{app="app1"} | logfmt | __error__=""`,
	} {
		ps = append(ps, qr("log query", q))
	}
	for _, q := range []string{
		`count_over_time({app="app1"}[1m])`,
		`rate({app="app1"}[1m])`,
		`rate({app="app1"} |= "error" [5m])`,
		`bytes_over_time({app="app1"}[1m])`,
		`bytes_rate({app="app1"}[1m])`,
		`sum by (env) (rate({app=~".+"}[1m]))`,
		`sum(count_over_time({app="app1"}[5m])) by (app)`,
		`topk(3, sum by (app) (rate({env="prod"}[5m])))`,
		`sum by (level) (count_over_time({app="app1"} | logfmt [1m]))`,
		`quantile_over_time(0.99, {app="app1"} | logfmt | unwrap bytes [5m])`,
		`avg_over_time({app="app1"} | logfmt | unwrap bytes [5m])`,
		`absent_over_time({app="nope"}[5m])`,
		`rate({app="app1"}[1m] offset 5m)`,
		`sum(rate({app="app1"}[1m])) > 0.5`,
		`vector(1)`,
		`1 + 1`,
	} {
		ps = append(ps, qr("metric query", q))
	}
	ps = append(ps, inst("instant", `{app="app1"}`), inst("instant", `count_over_time({app="app1"}[5m])`))
	ps = append(ps,
		api("labels", "/loki/api/v1/labels", rng),
		api("label values", "/loki/api/v1/label/app/values", rng),
		api("series", "/loki/api/v1/series", with(url.Values{"match[]": {`{app="app1"}`}})),
		api("index stats", "/loki/api/v1/index/stats", with(url.Values{"query": {`{app="app1"}`}})),
		api("index volume", "/loki/api/v1/index/volume", with(url.Values{"query": {`{app="app1"}`}})),
		api("index volume range", "/loki/api/v1/index/volume_range", with(url.Values{"query": {`{app="app1"}`}, "step": {"60"}})),
		api("patterns", "/loki/api/v1/patterns", with(url.Values{"query": {`{app="app1"}`}})),
		api("detected labels", "/loki/api/v1/detected_labels", with(url.Values{"query": {`{app="app1"}`}})),
		api("detected fields", "/loki/api/v1/detected_fields", with(url.Values{"query": {`{app="app1"}`}})),
		api("format query", "/loki/api/v1/format_query", url.Values{"query": {`{app="app1"}|="x"`}}),
		api("tail (websocket)", "/loki/api/v1/tail", url.Values{"query": {`{app="app1"}`}}),
		api("build info", "/loki/api/v1/status/buildinfo", nil),
		api("ready", "/ready", nil),
		api("metrics", "/metrics", nil),
	)
	return ps
}

// cmdMatrix asks the gateway every probe and prints the status, and the start of the answer when it is not a success.
func cmdMatrix(args []string) int {
	fs := flag.NewFlagSet("matrix", flag.ExitOnError)
	t := addTarget(fs, "q")
	_ = fs.Parse(args)
	end := time.Now().UnixNano()
	start := end - int64(time.Hour)
	ok, all := map[string]int{}, map[string]int{}
	group := ""
	for _, p := range matrix(start, end) {
		if p.group != group {
			group = p.group
			fmt.Printf("\n== %s\n", group)
		}
		rp, err := t.get(p.path, p.q)
		all[p.group]++
		switch {
		case err != nil:
			fmt.Printf("  error %-62s %v\n", truncate(p.name, 62), err)
		case rp.status == 200:
			ok[p.group]++
			fmt.Printf("  200   %-62s\n", truncate(p.name, 62))
		default:
			fmt.Printf("  %d   %-62s %s\n", rp.status, truncate(p.name, 62), truncate(string(rp.body), 70))
		}
	}
	fmt.Println()
	for _, g := range []string{"log query", "metric query", "instant", "endpoint"} {
		fmt.Printf("%-13s %2d of %2d answered with 200\n", g, ok[g], all[g])
	}
	return 0
}
