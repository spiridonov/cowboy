package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// answer is the body of a streams response of query_range.
type answer struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Stream map[string]string   `json:"stream"`
			Values [][]json.RawMessage `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

// rows flattens an answer into its lines, each with the number of its stream (the label instance is "i<k>"), and checks that the lines of every
// stream come in the order that was asked for.
func (a *answer) rows(backward bool) ([]row, error) {
	var out []row
	for _, s := range a.Data.Result {
		k, err := strconv.Atoi(strings.TrimPrefix(s.Stream["instance"], "i"))
		if err != nil {
			return nil, fmt.Errorf("a stream without a numbered instance label: %v", s.Stream)
		}
		prev := int64(0)
		for i, v := range s.Values {
			if len(v) < 2 {
				return nil, fmt.Errorf("a value of %d items", len(v))
			}
			var ts, line string
			if err := json.Unmarshal(v[0], &ts); err != nil {
				return nil, err
			}
			if err := json.Unmarshal(v[1], &line); err != nil {
				return nil, err
			}
			n, err := strconv.ParseInt(ts, 10, 64)
			if err != nil {
				return nil, err
			}
			if i > 0 && ((backward && n > prev) || (!backward && n < prev)) {
				return nil, fmt.Errorf("stream %s is not in order at value %d", s.Stream["instance"], i)
			}
			prev = n
			out = append(out, row{n, k, line})
		}
	}
	return out, nil
}

// cases are the queries of the log API that the gateway is expected to answer, over a data set; the end of each range is the end of the data.
func cases(g gen) []qcase {
	end := g.base + int64(g.lines)*g.step + int64(g.streams)*1000
	span := end - g.base
	last := func(frac float64) int64 { return end - int64(float64(span)*frac) }
	cs := []qcase{
		{name: "one stream, whole range, forward", sel: []matcher{m("instance", "=", "i17")}, from: g.base, to: end, limit: 5000},
		{name: "one stream, backward, limit 100", sel: []matcher{m("instance", "=", "i17")}, from: g.base, to: end, limit: 100, backward: true},
		{name: "app, last 10%", sel: []matcher{m("app", "=", "app1")}, from: last(0.1), to: end, limit: 1000, backward: true},
		{name: "app and env", sel: []matcher{m("app", "=", "app1"), m("env", "=", "prod")}, from: last(0.2), to: end, limit: 2000, backward: true},
		{name: "regex matcher", sel: []matcher{m("app", "=~", "app[0-3]")}, from: last(0.05), to: end, limit: 5000, backward: true},
		{name: "not-equal matcher", sel: []matcher{m("app", "=", "app2"), m("env", "!=", "dev")}, from: last(0.1), to: end, limit: 3000, backward: true},
		{name: "not-regex matcher", sel: []matcher{m("app", "=", "app2"), m("env", "!~", "dev|prod")}, from: last(0.1), to: end, limit: 3000},
		{name: "line contains", sel: []matcher{m("app", "=", "app3")}, lines: []lineFilter{lf("|=", "timeout")}, from: g.base, to: end, limit: 500, backward: true},
		{name: "line does not contain, twice", sel: []matcher{m("app", "=", "app3")}, lines: []lineFilter{lf("!=", "timeout"), lf("!=", "cache")}, from: last(0.1), to: end, limit: 1000, backward: true},
		{name: "line regex", sel: []matcher{m("env", "=", "prod")}, lines: []lineFilter{lf("|~", "level=(error|warn)")}, from: last(0.05), to: end, limit: 1000, backward: true},
		{name: "line not regex", sel: []matcher{m("env", "=", "prod")}, lines: []lineFilter{lf("!~", "level=error")}, from: last(0.02), to: end, limit: 1000},
		{name: "metadata equals", sel: []matcher{m("app", "=", "app4")}, meta: []matcher{m("trace_id", "=", "t10")}, from: g.base, to: end, limit: 500, backward: true},
		{name: "metadata not equal", sel: []matcher{m("instance", "=", "i4")}, meta: []matcher{m("trace_id", "!=", "t10")}, from: last(0.1), to: end, limit: 1000},
		{name: "metadata regex", sel: []matcher{m("app", "=", "app4")}, meta: []matcher{m("trace_id", "=~", "t[1-3]0")}, from: g.base, to: end, limit: 500},
		{name: "lines and metadata", sel: []matcher{m("app", "=", "app5"), m("env", "=", "staging")}, lines: []lineFilter{lf("|=", "n="), lf("!=", "slow query")}, meta: []matcher{m("trace_id", "=~", "t.*")}, from: g.base, to: end, limit: 1000, backward: true},
		{name: "a range before the data", sel: []matcher{m("app", "=", "app1")}, from: g.base - int64(time.Hour), to: g.base, limit: 100},
		{name: "start is in, end is out", sel: []matcher{m("instance", "=", "i0")}, from: g.ts(0, 5), to: g.ts(0, 10), limit: 100},
		{name: "a window of three steps, every stream", sel: []matcher{m("app", "=~", "app.*")}, from: g.ts(0, g.lines/2), to: g.ts(0, g.lines/2) + 3*g.step, limit: 5000, backward: true},
		{name: "limit 1, newest", sel: []matcher{m("env", "=", "dev")}, from: g.base, to: end, limit: 1, backward: true},
		{name: "limit 1, oldest", sel: []matcher{m("env", "=", "dev")}, from: g.base, to: end, limit: 1},
	}
	return cs
}

func (c qcase) params() url.Values {
	dir := "forward"
	if c.backward {
		dir = "backward"
	}
	return url.Values{"query": {c.logql()}, "start": {strconv.FormatInt(c.from, 10)}, "end": {strconv.FormatInt(c.to, 10)}, "limit": {strconv.Itoa(c.limit)}, "direction": {dir}}
}

// check compares the answer to a query with the expected one, and returns what is wrong with it, if anything.
func check(g gen, c qcase, rp reply) string {
	if rp.status != 200 {
		return fmt.Sprintf("status %d: %s", rp.status, truncate(string(rp.body), 100))
	}
	var a answer
	if err := json.Unmarshal(rp.body, &a); err != nil {
		return "the body is not JSON: " + err.Error()
	}
	got, err := a.rows(c.backward)
	if err != nil {
		return err.Error()
	}
	sort.Slice(got, func(i, j int) bool {
		if c.backward {
			return got[i].ts > got[j].ts
		}
		return got[i].ts < got[j].ts
	})
	want := g.expect(c)
	if len(got) != len(want) {
		return fmt.Sprintf("%d lines, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			return fmt.Sprintf("line %d is stream %d at %d, want stream %d at %d", i, got[i].k, got[i].ts, want[i].k, want[i].ts)
		}
	}
	return ""
}

func truncate(s string, n int) string {
	s = strings.ReplaceAll(strings.TrimSpace(s), "\n", " ")
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

// cmdVerify runs the cases against the data set `seed` pushed.
func cmdVerify(args []string) int {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	t := addTarget(fs, "q")
	gf := addGen(fs)
	_ = fs.Parse(args)
	g, err := gf.resolve()
	if err != nil {
		fmt.Println(err)
		return 2
	}
	bad := 0
	for _, c := range cases(g) {
		rp, err := t.get("/loki/api/v1/query_range", c.params())
		msg := ""
		if err != nil {
			msg = err.Error()
		} else {
			msg = check(g, c, rp)
		}
		want := len(g.expect(c))
		if msg == "" {
			fmt.Printf("ok    %-44s %5d lines  %7.0f ms\n", c.name, want, float64(rp.took)/1e6)
			continue
		}
		bad++
		fmt.Printf("FAIL  %-44s %s\n      %s\n", c.name, msg, c.logql())
	}
	fmt.Printf("%d of %d queries are wrong\n", bad, len(cases(g)))
	if bad > 0 {
		return 1
	}
	return 0
}
