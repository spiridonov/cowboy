package main

import (
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func testGen() gen {
	return gen{streams: 24, lines: 100, base: 1_700_000_000_000_000_000, step: int64(time.Second), padding: 16}
}

// The answer a query must get is computed, not remembered, so the computation is what these tests hold to account.
func TestExpectedRangeIsClosedAtTheStartAndOpenAtTheEnd(t *testing.T) {
	g := testGen()
	rows := g.expect(qcase{sel: []matcher{m("instance", "=", "i0")}, from: g.ts(0, 5), to: g.ts(0, 10), limit: 100})
	require.Len(t, rows, 5)
	require.EqualValues(t, g.ts(0, 5), rows[0].ts)
	require.EqualValues(t, g.ts(0, 9), rows[4].ts)
}

func TestExpectedOrderAndLimit(t *testing.T) {
	g := testGen()
	c := qcase{sel: []matcher{m("app", "=", "app1")}, from: g.base, to: g.base + 100*g.step, limit: 7, backward: true}
	rows := g.expect(c)
	require.Len(t, rows, 7)
	for i := 1; i < len(rows); i++ {
		require.Greater(t, rows[i-1].ts, rows[i].ts, "newest first")
	}
	c.backward = false
	rows = g.expect(c)
	require.Len(t, rows, 7)
	require.EqualValues(t, g.ts(1, 0), rows[0].ts, "oldest first starts at the first line of the first stream")
}

func TestNoTwoLinesShareATime(t *testing.T) {
	g := testGen()
	seen := map[int64]bool{}
	for k := 0; k < g.streams; k++ {
		for j := 0; j < g.lines; j++ {
			require.False(t, seen[g.ts(k, j)])
			seen[g.ts(k, j)] = true
		}
	}
}

func TestFiltersSelectWhatTheLogQLSays(t *testing.T) {
	g := testGen()
	c := qcase{
		sel:   []matcher{m("app", "=~", "app[0-3]"), m("env", "!=", "dev")},
		lines: []lineFilter{lf("|=", "timeout"), lf("!~", "level=error")},
		meta:  []matcher{m("trace_id", "=", "t10")},
		from:  g.base, to: g.base + 100*g.step, limit: 1000,
	}
	require.Equal(t, `{app=~"app[0-3]", env!="dev"} |= "timeout" !~ "level=error" | trace_id="t10"`, c.logql())
	for _, r := range g.expect(c) {
		ls := g.labels(r.k)
		require.Regexp(t, `^app[0-3]$`, ls["app"])
		require.NotEqual(t, "dev", ls["env"])
		require.Contains(t, r.line, "timeout")
		require.NotContains(t, r.line, "level=error")
	}
	require.NotEmpty(t, g.expect(c), "the case selects something, or it checks nothing")
}

func TestAnAnswerIsCheckedAgainstTheExpectedOne(t *testing.T) {
	g := testGen()
	c := qcase{sel: []matcher{m("instance", "=", "i3")}, from: g.base, to: g.base + 10*g.step, limit: 100}
	body := `{"status":"success","data":{"resultType":"streams","result":[{"stream":{"instance":"i3"},"values":[`
	for j := 0; j < 10; j++ {
		if j > 0 {
			body += ","
		}
		body += `["` + strconv.FormatInt(g.ts(3, j), 10) + `",` + quote(g.line(3, j)) + `]`
	}
	body += `]}]}}`
	require.Empty(t, check(g, c, reply{status: 200, body: []byte(body)}))
	require.Contains(t, check(g, c, reply{status: 200, body: []byte(`{"data":{"result":[]}}`)}), "0 lines, want 10")
	require.Contains(t, check(g, c, reply{status: 400, body: []byte("nope")}), "status 400")
}

func quote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}
