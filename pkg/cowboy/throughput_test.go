package cowboy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/distributor"
	"github.com/spiridonov/cowboy/pkg/objstore"
	"github.com/spiridonov/cowboy/pkg/workers"
)

// A rough single-process sketch of the whole pipeline, to get a first number and a
// first profile. It has no network, an in-memory object store and one machine's
// cores, so it says nothing about a real deployment. Run it with COWBOY_SKETCH=1.
func TestThroughputSketch(t *testing.T) {
	if os.Getenv("COWBOY_SKETCH") == "" {
		t.Skip("set COWBOY_SKETCH=1 to run")
	}
	const (
		pushers   = 8
		streams   = 20000 // distinct streams
		perPush   = 200   // streams per push request
		linesEach = 10    // lines per stream per push
		lineBytes = 150
		totalPush = streams / perPush
	)
	sys, err := NewNonclustered(Config{
		Bucket: objstore.NewMemory(), IngesterShards: 8, IndexerShards: 4,
		Distributor: distributor.Config{FlushInterval: 50 * time.Millisecond, FlushBytes: 8 << 20},
		// A run closes when the core's clock passes its end, FlushMaxAge after its stream was first seen, so the flush below waits for
		// one FlushMaxAge of wall time, outside the measurement.
		Worker: workers.IngesterWorkerConfig{LocalRetain: time.Millisecond, ChunkTargetBytes: 1 << 40, FlushMaxAge: time.Second,
			SyncInterval: time.Hour, FlushInterval: time.Hour, GCInterval: time.Hour},
	})
	require.NoError(t, err)
	defer sys.Stop()
	ctx := context.Background()

	_ = strings.Repeat // lines below vary, so compression is realistic-ish rather than a run of one byte
	mk := func(first int) []distributor.Stream {
		out := make([]distributor.Stream, 0, perPush)
		for i := first; i < first+perPush; i++ {
			s := distributor.Stream{Labels: map[string]string{"app": fmt.Sprintf("svc-%05d", i), "env": "prod", "region": fmt.Sprintf("r%d", i%4)}}
			for j := 0; j < linesEach; j++ {
				s.Entries = append(s.Entries, distributor.Entry{Ts: base + int64(i)*1000 + int64(j), Line: logLine(i, j)})
			}
			out = append(out, s)
		}
		return out
	}

	var m0, m1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m0)

	// push: first pass registers every stream, second pass sees them cached
	pass := func() time.Duration {
		start := time.Now()
		var wg sync.WaitGroup
		work := make(chan int, totalPush)
		for i := 0; i < totalPush; i++ {
			work <- i * perPush
		}
		close(work)
		for w := 0; w < pushers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for first := range work {
					if err := sys.Distributor.Push(ctx, "t", mk(first)); err != nil {
						t.Error(err)
						return
					}
				}
			}()
		}
		wg.Wait()
		return time.Since(start)
	}
	first := pass()
	second := pass()
	lines := float64(streams * linesEach)
	mb := lines * lineBytes / 1e6
	t.Logf("push, new streams   : %6.0f ms  %8.0f lines/s  %6.1f MB/s", first.Seconds()*1000, lines/first.Seconds(), mb/first.Seconds())
	t.Logf("push, cached streams: %6.0f ms  %8.0f lines/s  %6.1f MB/s", second.Seconds()*1000, lines/second.Seconds(), mb/second.Seconds())

	// the sync loop picks the pushes up; a read does not wait for it
	start := time.Now()
	for _, w := range sys.Workers() {
		require.NoError(t, w.SyncOnce(ctx))
	}
	t.Logf("sync (poll, adopt, download): %6.1f ms", time.Since(start).Seconds()*1000)
	// the `adopted` marks go to the StagingService before any slice can be purged, as the report loop does
	for _, w := range sys.Workers() {
		require.NoError(t, w.ReportSlicesOnce(ctx))
	}

	// recent read of one stream and of a wide selector
	const limit = 5000
	end := base + int64(streams)*1000 + 1000
	start = time.Now()
	n := selectLines(t, sys, "t", `{app="svc-00042"}`, base, end, limit)
	t.Logf("recent read, 1 stream      : %6.1f ms  (%d lines)", time.Since(start).Seconds()*1000, n)
	start = time.Now()
	n = selectLines(t, sys, "t", `{env="prod"}`, base, end, limit)
	t.Logf("recent read, all streams   : %6.1f ms  (%d lines, limit %d)", time.Since(start).Seconds()*1000, n, limit)

	// flush everything to objects: let the buckets of the runs end on the core's clock first, which is not part of the flush
	time.Sleep(1100 * time.Millisecond)
	for _, w := range sys.Workers() {
		require.NoError(t, w.TickOnce(ctx))
		require.NoError(t, w.SyncOnce(ctx))
	}
	start = time.Now()
	require.NoError(t, sys.FlushNow(ctx))
	fl := time.Since(start)
	keys, _ := sys.Bucket.List(ctx, "chunks/")
	var objBytes int64
	for _, k := range keys {
		n, _ := sys.Bucket.Size(ctx, k)
		objBytes += n
	}
	t.Logf("flush               : %6.0f ms  %d objects, %.1f MB (raw %.1f MB, %.1fx)", fl.Seconds()*1000, len(keys), float64(objBytes)/1e6, mb*2, mb*2*1e6/float64(objBytes))

	// the workers let go of a slice when the core's clock is LocalRetain past the moment it stopped listing it; GCOnce moves the clock
	for pass := 0; pass < 2; pass++ {
		time.Sleep(5 * time.Millisecond)
		for _, w := range sys.Workers() {
			require.NoError(t, w.GCOnce(ctx))
			require.NoError(t, w.SyncOnce(ctx))
			require.NoError(t, w.ReportSlicesOnce(ctx))
		}
	}
	start = time.Now()
	n = selectLines(t, sys, "t", `{app="svc-00042"}`, base, end, limit)
	t.Logf("object read, 1 stream      : %6.1f ms  (%d lines)", time.Since(start).Seconds()*1000, n)
	start = time.Now()
	n = selectLines(t, sys, "t", `{env="prod"}`, base, end, limit)
	t.Logf("object read, all streams   : %6.1f ms  (%d lines, limit %d)", time.Since(start).Seconds()*1000, n, limit)

	runtime.ReadMemStats(&m1)
	t.Logf("heap after: %.0f MB (before %.0f MB)", float64(m1.HeapAlloc)/1e6, float64(m0.HeapAlloc)/1e6)
}

// selectLines runs a log query over [start, end) through the gateway's handler and returns how many lines it answers with.
func selectLines(t *testing.T, sys *System, tenant, query string, start, end int64, limit int) int {
	t.Helper()
	v := url.Values{"query": {query}, "start": {strconv.FormatInt(start, 10)}, "end": {strconv.FormatInt(end, 10)}, "limit": {strconv.Itoa(limit)}}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", tenant)
	rec := httptest.NewRecorder()
	sys.Handler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var out struct {
		Data struct {
			Result []struct {
				Values [][]any `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
	n := 0
	for _, r := range out.Data.Result {
		n += len(r.Values)
	}
	return n
}

// logLine makes a plausible-looking line of about 150 bytes: a timestamp-ish prefix, a
// level, a request id and some words, so it compresses like text and not like a constant.
func logLine(stream, n int) string {
	words := []string{"GET", "POST", "/api/v1/users", "/healthz", "200", "404", "503", "timeout", "retrying", "upstream", "cache", "miss", "hit", "db", "query", "took"}
	h := uint64(stream)*2654435761 + uint64(n)*40503
	var b strings.Builder
	fmt.Fprintf(&b, "level=%s ts=2026-10-30T10:%02d:%02d req=%016x", []string{"info", "info", "info", "warn", "error"}[h%5], (h>>3)%60, (h>>9)%60, h*11400714819323198485)
	for b.Len() < 150 {
		h = h*6364136223846793005 + 1442695040888963407
		b.WriteByte(' ')
		b.WriteString(words[(h>>33)%uint64(len(words))])
		if h&1 == 0 {
			fmt.Fprintf(&b, "=%d", (h>>20)%5000)
		}
	}
	return b.String()
}
