package cowboy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/lokiquery"
	"github.com/spiridonov/cowboy/pkg/workers"
)

// answer is the part of a query_range response that is the answer, and the part that says how the query was run.
type answer struct {
	Data struct {
		Result json.RawMessage `json:"result"`
		Stats  struct {
			Summary struct {
				Splits int `json:"splits"`
				Shards int `json:"shards"`
			} `json:"summary"`
		} `json:"stats"`
	} `json:"data"`
}

// fillAndFlush pushes 24 streams of 200 lines, a line a second, and flushes them to chunks, which is what the Indexer's statistics, and so the
// number of shards of a query, are made of.
func fillAndFlush(h *harness) {
	var ss []pushStream
	for k := 0; k < 24; k++ {
		s := pushStream{Stream: map[string]string{"app": fmt.Sprintf("app%d", k%4), "env": []string{"prod", "dev"}[k%2], "instance": fmt.Sprintf("i%02d", k)}}
		for j := 0; j < 200; j++ {
			s.Values = append(s.Values, []string{ns(int64(j)), fmt.Sprintf("level=%s n=%d k=%d", []string{"info", "error", "warn"}[(j+k)%3], j, k)})
		}
		ss = append(ss, s)
	}
	h.mustPush("t", ss...)
	h.flush()
}

// Loki's query frontend splits a query by time and shards it by stream, and what the parts answer is merged into the answer of the whole: the
// answer must be the one the query gets when it is neither split nor sharded. The Indexer's statistics make the shards: a shard is what holds a
// number of bytes, so a limit of a few bytes makes a shard of every part of the key space the data is in.
func TestASplitAndShardedQueryAnswersAsTheOneThatIsNot(t *testing.T) {
	plain := newHarness(t, nil)
	cut := newHarness(t, func(c *Config) {
		qc := lokiquery.DefaultConfig()
		require.NoError(t, qc.Limits.TSDBMaxBytesPerShard.Set("1"))
		require.NoError(t, qc.Limits.QuerySplitDuration.Set("1m"))
		require.NoError(t, qc.Limits.QueryTimeout.Set("10m")) // a query that is cut into dozens of parts takes minutes under the race detector
		qc.Frontend.ShardedQueries = true
		c.Query = &qc
	})
	fillAndFlush(plain)
	fillAndFlush(cut)

	for _, q := range []struct {
		name  string
		query string
		step  string
	}{
		{"a log query", `{env="prod"} |= "error"`, ""},
		{"a log query with a pipeline", `{app=~"app[01]"} | logfmt | level="warn" | line_format "{{.k}}:{{.n}}"`, ""},
		{"a count", `sum by (app) (count_over_time({env=~".+"}[1m]))`, "30"},
		{"a count of filtered lines", `sum by (env) (count_over_time({app=~"app.*"} | logfmt | level="error" [30s]))`, "30"},
		{"a count over all", `sum(count_over_time({env="dev"}[1m]))`, "60"},
	} {
		t.Run(q.name, func(t *testing.T) {
			p := url.Values{"query": {q.query}, "start": {ns(0)}, "end": {ns(200)}, "limit": {"5000"}, "direction": {"forward"}}
			if q.step != "" {
				p.Set("step", q.step)
			}
			code, whole := plain.rawQuery("t", p)
			require.Equal(t, 200, code, string(whole))
			code, parts := cut.rawQuery("t", p)
			require.Equal(t, 200, code, string(parts))
			var a, b answer
			require.NoError(t, json.Unmarshal(whole, &a))
			require.NoError(t, json.Unmarshal(parts, &b))

			require.LessOrEqual(t, a.Data.Stats.Summary.Shards, 1, "the default is one shard for what is so small")
			require.Greater(t, b.Data.Stats.Summary.Splits, 1, "the query is split by the minute")
			require.Greater(t, b.Data.Stats.Summary.Shards, 1, "and cut into shards of the key space")
			require.JSONEq(t, string(a.Data.Result), string(b.Data.Result))
		})
	}
}

// A stream that is faster than a shard is flushed as several streams of the Indexer (DESIGN.md 5.9), and a query has no way to tell: it gets one stream, with
// its own labels, every line once, from the Ingesters while they hold them and from the chunks of the shards afterwards, and the shards of a
// query (Loki's frontend cuts the IDs into ranges) read different parts of the chunks of the hot stream.
func TestAHotStreamIsSplitIntoShardsAndQueriesStillSeeOneStream(t *testing.T) {
	runHotStreamIsSplit(t, newHarness)
}

func TestClusteredAHotStreamIsSplitIntoShardsAndQueriesStillSeeOneStream(t *testing.T) {
	runHotStreamIsSplit(t, newClusteredHarness)
}

func runHotStreamIsSplit(t *testing.T, mk maker) {
	h := mk(t, func(c *Config) {
		// A wave is 30 kB, and the rate of a stream is the average of its last three buckets of a second (the core's clock decides which),
		// so even a machine that is busy (the race detector, a lot of tests at once), which puts a wave in the bucket before or after, has
		// at least 10 kB a second, which is five shards of 2 kB a second.
		c.Worker.StreamShards = workers.StreamShardConfig{Rate: 2_000, Bucket: time.Second, Window: 3, LowerAfter: 100000, Max: 8}
		qc := lokiquery.DefaultConfig()
		require.NoError(t, qc.Limits.TSDBMaxBytesPerShard.Set("1"))
		qc.Frontend.ShardedQueries = true
		c.Query = &qc
	})
	line := func(wave, i int) string {
		return fmt.Sprintf("wave %02d line %03d %s", wave, i, strings.Repeat("x", 300))
	}
	const perWave = 100
	wave := func(n int) {
		s := pushStream{Stream: map[string]string{"app": "hot"}}
		for i := 0; i < perWave; i++ {
			s.Values = append(s.Values, []string{ns(int64(n*1000 + i)), line(n, i)})
		}
		h.mustPush("t", s, pushStream{Stream: map[string]string{"app": "cold"}, Values: [][]string{{ns(int64(n*1000 + 999)), fmt.Sprintf("cold %d", n)}}})
		h.sync()
	}
	for n := 0; n < 3; n++ {
		wave(n)
		time.Sleep(700 * time.Millisecond) // the waves are in different buckets, or in the same
	}
	for _, w := range h.sys.Workers() {
		require.NoError(t, w.ShardOnce(context.Background()))
	}
	for n := 3; n < 15; n++ {
		wave(n)
		time.Sleep(70 * time.Millisecond) // each wave is a run of its own (the flush age is 50 ms)
	}

	check := func(when string) {
		got := h.query("t", `{app="hot"}`)
		require.Len(t, got, 1, "%s: one stream: %v", when, got)
		lines := got["app=hot"]
		require.Len(t, lines, 15*perWave, "%s: every line once", when)
		for n := 0; n < 15; n++ {
			require.Contains(t, lines, fmt.Sprintf("%s wave %02d line 000 %s", ns(int64(n*1000)), n, strings.Repeat("x", 300)))
		}
		require.Len(t, h.query("t", `{app="cold"}`), 1)
	}
	check("from the Ingesters")
	h.flush()
	check("from the chunks")

	// the chunks of the hot stream are under several IDs, those of the shards, and the cold stream's under one
	keys, err := h.sys.Bucket.List(context.Background(), "chunks/t/")
	require.NoError(t, err)
	streams := map[string]bool{}
	for _, k := range keys {
		streams[strings.Split(k, "/")[2]] = true
	}
	require.GreaterOrEqual(t, len(streams), 4, "the cold stream, the hot one as it was before it was split, and at least two of its shards: %v", streams)

	// the label is the Indexer's and nobody else's
	code, body := h.rawQuery("t", url.Values{"query": {`{app="hot"}`}, "start": {ns(0)}, "end": {ns(20000)}, "limit": {"5000"}})
	require.Equal(t, 200, code)
	require.NotContains(t, string(body), "__stream_shard__")
}
