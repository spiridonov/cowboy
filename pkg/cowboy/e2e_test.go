package cowboy

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"

	"github.com/grafana/loki/v3/pkg/logproto"

	"github.com/spiridonov/cowboy/pkg/distributor"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/lokiquery"
	"github.com/spiridonov/cowboy/pkg/objstore"
	"github.com/spiridonov/cowboy/pkg/workers"
)

type harness struct {
	t   *testing.T
	sys *System
	srv *httptest.Server
}

// maker builds a harness in one mode, so a scenario can run in both.
type maker func(t *testing.T, tune func(*Config)) *harness

func newHarness(t *testing.T, tune func(*Config)) *harness          { return build(t, false, tune) }
func newClusteredHarness(t *testing.T, tune func(*Config)) *harness { return build(t, true, tune) }

func build(t *testing.T, clustered bool, tune func(*Config)) *harness {
	t.Helper()
	return buildWith(t, clustered, nil, tune)
}

// buildWith is build with a say in the cluster: tweak changes the ClusterConfig of a clustered system (three nodes with three replicas
// by default) before it starts.
func buildWith(t *testing.T, clustered bool, tweak func(*ClusterConfig), tune func(*Config)) *harness {
	t.Helper()
	cfg := Config{
		Bucket: objstore.NewMemory(), IngesterShards: 4, IndexerShards: 2,
		Distributor: distributor.Config{FlushInterval: 5 * time.Millisecond},
		Worker: workers.IngesterWorkerConfig{
			// A run closes when the clock of the core passes its end, FlushMaxAge after its stream was first seen (DESIGN.md 5.5),
			// and the clock is the leader's request time, so in these tests a run ends after FlushMaxAge of wall time: a test that
			// flushes needs a small one (FlushNow waits for it).
			LocalRetain: time.Millisecond, ChunkTargetBytes: 1 << 40, FlushMaxAge: 50 * time.Millisecond,
			SyncInterval: time.Hour, FlushInterval: time.Hour, GCInterval: time.Hour, // tests drive these by hand
		},
	}
	if tune != nil {
		tune(&cfg)
	}
	// Loki's batch iterators fetch the next batch of chunks while the first is read, and the race detector reports a race of theirs
	// in it (storage/batch.go: fetchLazyChunks writes a LazyChunk that buildMergeIterator reads the From and Through of; both
	// see the same values). It needs a query that opens more chunks than one batch holds, so the queries of these tests are one batch.
	if cfg.Query == nil {
		qc := lokiquery.DefaultConfig()
		cfg.Query = &qc
	}
	cfg.Query.Store.MaxChunkBatchSize = 1 << 20
	var sys *System
	var err error
	if clustered {
		cc := ClusterConfig{Config: cfg, Nodes: 3, ReplicationFactor: 3}
		if tweak != nil {
			tweak(&cc)
		}
		sys, err = NewClustered(cc)
	} else {
		sys, err = NewNonclustered(cfg)
	}
	require.NoError(t, err)
	h := &harness{t: t, sys: sys, srv: httptest.NewServer(sys.Handler)}
	t.Cleanup(func() { h.srv.Close(); sys.Stop() })
	return h
}

const base = int64(1_700_000_000_000_000_000)

func ns(sec int64) string { return strconv.FormatInt(base+sec*1_000_000_000, 10) }

type pushStream struct {
	Stream map[string]string `json:"stream"`
	Values [][]string        `json:"values"`
}

func (h *harness) push(tenant string, streams ...pushStream) *http.Response {
	h.t.Helper()
	body, err := json.Marshal(map[string]any{"streams": streams})
	require.NoError(h.t, err)
	req, _ := http.NewRequest("POST", h.srv.URL+"/loki/api/v1/push", bytes.NewReader(body))
	if tenant != "" {
		req.Header.Set("X-Scope-OrgID", tenant)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(h.t, err)
	return resp
}

// pushProtobuf pushes the same streams in Loki's native format: a protobuf PushRequest in a block of snappy, with the headers promtail
// and Alloy send.
func (h *harness) pushProtobuf(tenant string, streams ...pushStream) *http.Response {
	h.t.Helper()
	var req logproto.PushRequest
	for _, s := range streams {
		_, canon := ids.Canonical(s.Stream)
		ls := logproto.Stream{Labels: canon}
		for _, v := range s.Values {
			ns, err := strconv.ParseInt(v[0], 10, 64)
			require.NoError(h.t, err)
			ls.Entries = append(ls.Entries, logproto.Entry{Timestamp: time.Unix(0, ns).UTC(), Line: v[1]})
		}
		req.Streams = append(req.Streams, ls)
	}
	raw, err := req.Marshal()
	require.NoError(h.t, err)
	return h.pushBody(tenant, snappy.Encode(nil, raw), "Content-Type", "application/x-protobuf", "Content-Encoding", "snappy")
}

// pushBody posts a body to the push endpoint, with the headers given as name and value pairs.
func (h *harness) pushBody(tenant string, body []byte, headers ...string) *http.Response {
	h.t.Helper()
	req, _ := http.NewRequest("POST", h.srv.URL+"/loki/api/v1/push", bytes.NewReader(body))
	if tenant != "" {
		req.Header.Set("X-Scope-OrgID", tenant)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(h.t, err)
	return resp
}

func (h *harness) mustPush(tenant string, streams ...pushStream) {
	h.t.Helper()
	resp := h.push(tenant, streams...)
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.Equal(h.t, http.StatusNoContent, resp.StatusCode, string(b))
}

type qresult struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Stream map[string]string `json:"stream"`
			Values [][2]string       `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

func (h *harness) rawQuery(tenant string, params url.Values) (int, []byte) {
	h.t.Helper()
	req, _ := http.NewRequest("GET", h.srv.URL+"/loki/api/v1/query_range?"+params.Encode(), nil)
	if tenant != "" {
		req.Header.Set("X-Scope-OrgID", tenant)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(h.t, err)
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

// sync is one tick of every worker's sync loop and of its report loop: poll the StagingService, adopt, download, and deliver the
// `adopted` marks. The harness runs the loops by hand, and a read never does this itself. The marks are part of it because the
// poll lists an object until its mark arrives: the loops deliver it long before a slice is purged (the report interval against the
// local retain period), but a test retains for a millisecond, so a worker that purged a slice before its mark was delivered would
// adopt the object again.
func (h *harness) sync() {
	h.t.Helper()
	for _, w := range h.sys.Workers() {
		h.syncWorker(w)
	}
}

// syncWorker is sync for one worker.
func (h *harness) syncWorker(w *workers.IngesterWorker) {
	h.t.Helper()
	require.NoError(h.t, w.SyncOnce(context.Background()))
	require.NoError(h.t, w.ReportSlicesOnce(context.Background()))
}

// query returns "labels -> lines" for a query over the test's time range, after one sync tick:
// a push is only visible once the sync loop has picked it up.
func (h *harness) query(tenant, q string, extra ...string) map[string][]string {
	h.t.Helper()
	h.sync()
	return h.queryNow(tenant, q, extra...)
}

// queryNow is query without the sync tick: it reads what the replicas hold now.
func (h *harness) queryNow(tenant, q string, extra ...string) map[string][]string {
	h.t.Helper()
	p := url.Values{"query": {q}, "start": {ns(-1000)}, "end": {ns(100000)}, "limit": {"5000"}, "direction": {"forward"}}
	for i := 0; i+1 < len(extra); i += 2 {
		p.Set(extra[i], extra[i+1])
	}
	code, b := h.rawQuery(tenant, p)
	require.Equal(h.t, 200, code, string(b))
	var r qresult
	require.NoError(h.t, json.Unmarshal(b, &r), string(b))
	require.Equal(h.t, "success", r.Status)
	require.Equal(h.t, "streams", r.Data.ResultType)
	out := map[string][]string{}
	for _, s := range r.Data.Result {
		var ls []string
		for k, v := range s.Stream {
			ls = append(ls, k+"="+v)
		}
		sort.Strings(ls)
		key := strings.Join(ls, ",")
		for _, v := range s.Values {
			out[key] = append(out[key], v[0]+" "+v[1])
		}
	}
	return out
}

// flushRound is one round of the loops of every worker, by hand: tick, sync, flush. Unlike FlushNow it does not wait for the runs
// that are still open to close.
func (h *harness) flushRound(ctx context.Context) error {
	for _, w := range h.sys.Workers() {
		if err := w.TickOnce(ctx); err != nil {
			return err
		}
		if err := w.SyncOnce(ctx); err != nil {
			return err
		}
		if _, err := w.FlushOnce(ctx); err != nil {
			return err
		}
		if err := w.ReportSlicesOnce(ctx); err != nil {
			return err
		}
	}
	return nil
}

// flush flushes everything (FlushNow) and then lets the workers forget the flushed slices, so later reads must come from the
// objects. A worker lets go of a slice when the core stops listing it and its clock is LocalRetain past that moment, and the clock
// moves only with updates, so each pass sends one (GCOnce) before the sync.
func (h *harness) flush() {
	h.t.Helper()
	require.NoError(h.t, h.sys.FlushNow(context.Background()))
	for pass := 0; pass < 2; pass++ {
		time.Sleep(5 * time.Millisecond)
		for _, w := range h.sys.Workers() {
			require.NoError(h.t, w.GCOnce(context.Background()))
			h.syncWorker(w)
		}
	}
}

func many(n int) []pushStream {
	var out []pushStream
	for i := 0; i < n; i++ {
		out = append(out, pushStream{
			Stream: map[string]string{"app": fmt.Sprintf("svc-%02d", i), "env": []string{"prod", "dev", "stage"}[i%3]},
			Values: [][]string{{ns(int64(i)), fmt.Sprintf("svc-%02d boot", i)}, {ns(int64(i) + 50), fmt.Sprintf("svc-%02d error: disk full", i)}, {ns(int64(i) + 100), fmt.Sprintf("svc-%02d ok", i)}},
		})
	}
	return out
}

func runPushThenQueryLiveThenFlushedGivesTheSameAnswer(t *testing.T, mk maker) {
	h := mk(t, nil)
	h.mustPush("", many(40)...)

	live := h.query("", `{env="prod"}`)
	require.Len(t, live, 14, "40 streams, every third is prod: 14 of them")
	for k, lines := range live {
		require.Len(t, lines, 3, k)
	}
	liveErrors := h.query("", `{env=~"prod|dev"} |= "error" != "svc-01"`)
	require.NotEmpty(t, liveErrors)
	require.NotContains(t, liveErrors, "app=svc-01,env=dev")
	for _, lines := range liveErrors {
		require.Len(t, lines, 1)
		require.Contains(t, lines[0], "disk full")
	}

	h.flush()
	for _, w := range h.sys.Workers() {
		require.Zero(t, w.LocalSlices(), "the ingesters let go of everything: reads now come from objects")
	}
	keys, _ := h.sys.Bucket.List(context.Background(), "chunks/")
	require.NotEmpty(t, keys)

	require.Equal(t, live, h.query("", `{env="prod"}`), "same answer after the flush")
	require.Equal(t, liveErrors, h.query("", `{env=~"prod|dev"} |= "error" != "svc-01"`))
}

func runDirectionAndLimitAcrossStreams(t *testing.T, mk maker) {
	h := mk(t, nil)
	h.mustPush("", many(10)...)
	check := func() {
		fwd := h.query("", `{app=~"svc-.*"}`, "limit", "5", "direction", "forward")
		var all []string
		for _, ls := range fwd {
			all = append(all, ls...)
		}
		sort.Strings(all)
		require.Len(t, all, 5)
		for _, l := range all {
			ts, _ := strconv.ParseInt(strings.Fields(l)[0], 10, 64)
			require.Less(t, ts, base+int64(5)*1_000_000_000, "the five oldest lines overall: %s", l)
		}
		bwd := h.query("", `{app=~"svc-.*"}`, "limit", "5", "direction", "backward")
		all = nil
		for _, ls := range bwd {
			all = append(all, ls...)
		}
		require.Len(t, all, 5)
		for _, l := range all {
			ts, _ := strconv.ParseInt(strings.Fields(l)[0], 10, 64)
			require.GreaterOrEqual(t, ts, base+int64(105)*1_000_000_000, "the five newest lines overall: %s", l)
		}
	}
	check()
	h.flush()
	check()
}

func runTenantsAreIsolated(t *testing.T, mk maker) {
	h := mk(t, nil)
	h.mustPush("alice", pushStream{Stream: map[string]string{"app": "x"}, Values: [][]string{{ns(1), "alice line"}}})
	h.mustPush("bob", pushStream{Stream: map[string]string{"app": "x"}, Values: [][]string{{ns(1), "bob line"}}})
	require.Equal(t, map[string][]string{"app=x": {ns(1) + " alice line"}}, h.query("alice", `{app="x"}`))
	h.flush()
	require.Equal(t, map[string][]string{"app=x": {ns(1) + " alice line"}}, h.query("alice", `{app="x"}`))
	require.Equal(t, map[string][]string{"app=x": {ns(1) + " bob line"}}, h.query("bob", `{app="x"}`))
	require.Empty(t, h.query("carol", `{app="x"}`))
	resp := h.push("", pushStream{Stream: map[string]string{"app": "x"}, Values: [][]string{{ns(2), "default tenant"}}})
	require.Equal(t, 204, resp.StatusCode)
	require.Equal(t, map[string][]string{"app=x": {ns(2) + " default tenant"}}, h.query("fake", `{app="x"}`), "no header means the tenant \"fake\"")
}

func runClientRetriesDoNotDuplicate(t *testing.T, mk maker) {
	h := mk(t, nil)
	s := pushStream{Stream: map[string]string{"app": "x"}, Values: [][]string{{ns(1), "a"}, {ns(2), "b"}}}
	h.mustPush("", s)
	h.mustPush("", s) // the client retried after a timeout
	h.mustPush("", pushStream{Stream: map[string]string{"app": "x"}, Values: [][]string{{ns(2), "b"}, {ns(3), "c"}}})
	want := map[string][]string{"app=x": {ns(1) + " a", ns(2) + " b", ns(3) + " c"}}
	require.Equal(t, want, h.query("", `{app="x"}`))
	h.flush()
	require.Equal(t, want, h.query("", `{app="x"}`))
}

func runStreamLimit(t *testing.T, mk maker) {
	h := mk(t, func(c *Config) { c.MaxStreamsPerTenant = 3 })
	one := func(i int) pushStream {
		return pushStream{Stream: map[string]string{"s": strconv.Itoa(i)}, Values: [][]string{{ns(int64(i)), "x"}}}
	}
	h.mustPush("t", one(0), one(1), one(2))
	resp := h.push("t", one(3))
	b, _ := io.ReadAll(resp.Body)
	require.Equal(t, 429, resp.StatusCode, string(b))
	require.Contains(t, string(b), "live stream limit")
	h.mustPush("t", one(1), one(2)) // existing streams keep working at the limit
	h.mustPush("other", one(3))     // limits are per tenant
	require.Len(t, h.query("t", `{s=~".+"}`), 3, "the rejected stream left nothing behind")
}

// The limit counts active streams, the ones seen in the active window. A stream that went quiet is
// demoted: it stops counting, so the tenant has room again, but it stays stored and its data can still be
// flushed and read, because the flush resolves its labels from the IdService.
func runDemotedStreamsStopCountingAgainstTheLimit(t *testing.T, mk maker) {
	h := mk(t, func(c *Config) {
		c.MaxStreamsPerTenant = 3
		c.IdGC.ActiveAfter = 30 * time.Millisecond
		// the Distributor's cache and the delay of its reports must fit in the active window, or the system refuses to start (DESIGN.md 5.1)
		c.Distributor.CacheIdleTTL, c.Distributor.TouchGranularity, c.Distributor.TouchInterval = 5*time.Millisecond, 5*time.Millisecond, 5*time.Millisecond
	})
	ctx := context.Background()
	one := func(i int) pushStream {
		return pushStream{Stream: map[string]string{"s": strconv.Itoa(i)}, Values: [][]string{{ns(int64(i)), fmt.Sprintf("line %d", i)}}}
	}
	h.mustPush("t", one(0), one(1), one(2))
	resp := h.push("t", one(3))
	resp.Body.Close()
	require.Equal(t, 429, resp.StatusCode, "at the limit")

	time.Sleep(80 * time.Millisecond)
	evicted, demoted, err := h.sys.IdGC.GCOnceStats(ctx)
	require.NoError(t, err)
	require.Zero(t, evicted, "eviction is days away")
	require.Equal(t, 3, demoted)

	h.mustPush("t", one(3), one(4), one(5)) // room again, though the three quiet streams are still stored
	resp = h.push("t", one(6))
	resp.Body.Close()
	require.Equal(t, 429, resp.StatusCode, "and full again with the three new ones")

	// the first sync of the data of streams 0 to 2 happens only now, after they were demoted
	got := h.query("t", `{s=~".+"}`)
	require.Len(t, got, 6, "every stream is readable, the demoted ones too")
	h.flush()
	require.Equal(t, got, h.query("t", `{s=~".+"}`), "and still after the flush")
}

func TestBadRequests(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.Distributor.MaxLineBytes = 100 })
	post := func(body string, hdr map[string]string) int {
		req, _ := http.NewRequest("POST", h.srv.URL+"/loki/api/v1/push", strings.NewReader(body))
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		resp.Body.Close()
		return resp.StatusCode
	}
	require.Equal(t, 400, post(`not json`, nil))
	require.Equal(t, 400, post(`{"streams":[{"stream":{},"values":[["1","x"]]}]}`, nil), "a stream needs labels")
	require.Equal(t, 400, post(`{"streams":[{"stream":{"a":"b"},"values":[["notanumber","x"]]}]}`, nil))
	require.Equal(t, 400, post(`{"streams":[{"stream":{"a":"b"},"values":[["1"]]}]}`, nil))
	require.Equal(t, 400, post(`{"streams":[{"stream":{"a":"b"},"values":[[1,"x"]]}]}`, nil), "timestamps are strings")
	require.Equal(t, 400, post(fmt.Sprintf(`{"streams":[{"stream":{"a":"b"},"values":[["1","%s"]]}]}`, strings.Repeat("x", 101)), nil), "line too long")
	require.Equal(t, 400, post(`x`, map[string]string{"Content-Encoding": "gzip"}))
	require.Equal(t, 204, post(`{"streams":[]}`, nil), "an empty push is fine")

	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	_, _ = zw.Write([]byte(fmt.Sprintf(`{"streams":[{"stream":{"a":"b"},"values":[["%s","gzipped"]]}]}`, ns(1))))
	_ = zw.Close()
	req, _ := http.NewRequest("POST", h.srv.URL+"/loki/api/v1/push", &gz)
	req.Header.Set("Content-Encoding", "gzip")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, 204, resp.StatusCode)
	require.Contains(t, h.query("", `{a="b"}`)["a=b"][0], "gzipped")

	for _, p := range []url.Values{
		{"query": {`{`}}, {"query": {`{a="b"} |= x`}}, {"query": {`{a="b"}`}, "limit": {"0"}}, {"query": {`{a="b"}`}, "limit": {"99999"}},
		{"query": {`{a="b"}`}, "direction": {"sideways"}}, {"query": {`{a="b"}`}, "start": {"10"}, "end": {"5"}}, {"query": {`{a="b"}`}, "start": {"junk"}},
	} {
		code, _ := h.rawQuery("", p)
		require.Equal(t, 400, code, "%v", p)
	}
	code, body := h.rawQuery("", url.Values{"query": {`{a="b"}`}, "start": {"0"}, "end": {strconv.FormatInt(base, 10)}})
	require.Equal(t, 400, code, "a range of 39k windows is refused: Loki's limit of the length of a query (max_query_length), a mistake of the client's")
	require.Contains(t, string(body), "exceeds the limit")
}

func TestBackpressure(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.Distributor.MaxBufferBytes = 500; c.Distributor.FlushInterval = time.Hour })
	big := pushStream{Stream: map[string]string{"a": "b"}, Values: [][]string{{ns(1), strings.Repeat("x", 600)}}}
	resp := h.push("", big)
	resp.Body.Close()
	require.Equal(t, 429, resp.StatusCode)
}

// The invariant that makes flushing safe: a line a query has shown is in every later query's
// result, whatever the flush and purge machinery is doing. Reads do not wait for the sync loop, so
// a line can show up late; once it has shown up it must not disappear while a flush moves it from
// the ingester to an object.
func runNoShownLineEverDisappearsDuringFlushes(t *testing.T, mk maker) {
	h := mk(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var acked atomic.Int64 // highest sequence number acknowledged so far
	var wg sync.WaitGroup
	var failed atomic.Value

	// writer: sequential lines over several streams, recording what was acknowledged
	wg.Add(1)
	go func() {
		defer wg.Done()
		for seq := int64(1); ctx.Err() == nil && seq <= 400; seq++ {
			s := pushStream{Stream: map[string]string{"app": fmt.Sprintf("w%d", seq%7)}, Values: [][]string{{ns(seq), fmt.Sprintf("line-%d", seq)}}}
			resp := h.push("", s)
			resp.Body.Close()
			if resp.StatusCode != 204 {
				failed.Store(fmt.Sprintf("push %d: status %d", seq, resp.StatusCode))
				return
			}
			acked.Store(seq)
		}
	}()
	// flusher: flush, forget and purge as aggressively as possible
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ctx.Err() == nil {
			// one round of the loops of every worker, not FlushNow: with a writer that never stops there is always an open run,
			// and FlushNow waits until there is none
			if err := h.flushRound(ctx); err != nil && ctx.Err() == nil {
				failed.Store("flush: " + err.Error())
				return
			}
			for _, w := range h.sys.Workers() {
				_ = w.GCOnce(ctx)
			}
			time.Sleep(time.Millisecond)
		}
	}()
	// reader: nothing that an earlier query showed may be missing from a later one. Replicas sync on their own schedule and a read
	// goes to any replica, so two reads can differ by what one sync interval brought (DESIGN.md 5.5); the reader brings every
	// replica up to date first, and what is left to race against is the flush and the purge.
	var shownCount atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		shown := map[string]bool{}
		for ctx.Err() == nil && acked.Load() < 400 {
			for _, w := range h.sys.Workers() {
				_ = w.SyncOnce(ctx)
			}
			if ctx.Err() != nil {
				// the writer is done and the test is over: the syncs above were cut short, so the replicas are not up to date, and
				// what a query finds on them says nothing about what a flush or a purge did
				return
			}
			got := h.queryNoRequire(`{app=~"w.*"}`)
			if got == nil {
				continue
			}
			now := map[string]bool{}
			for _, lines := range got {
				for _, l := range lines {
					now[strings.Fields(l)[1]] = true
				}
			}
			for l := range shown {
				if !now[l] {
					failed.Store(fmt.Sprintf("%s was shown by an earlier query but is missing from a later one", l))
					return
				}
			}
			for l := range now {
				shown[l] = true
			}
			shownCount.Store(int64(len(shown)))
		}
	}()

	deadline := time.After(60 * time.Second)
	for acked.Load() < 400 && failed.Load() == nil {
		select {
		case <-deadline:
			t.Fatal("timed out")
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancel()
	wg.Wait()
	if f := failed.Load(); f != nil {
		t.Fatal(f)
	}
	require.NotZero(t, shownCount.Load(), "the reader saw lines while the writer was still running, so the check was not vacuous")

	// and in the end everything is there exactly once, from objects only
	h.flush()
	final := h.query("", `{app=~"w.*"}`)
	total := 0
	seen := map[string]int{}
	for _, lines := range final {
		for _, l := range lines {
			seen[strings.Fields(l)[1]]++
			total++
		}
	}
	require.Equal(t, 400, total)
	for seq := 1; seq <= 400; seq++ {
		require.Equal(t, 1, seen[fmt.Sprintf("line-%d", seq)], "line-%d", seq)
	}
}

// queryNoRequire is query() for goroutines: it reports failure as nil instead of failing the test.
func (h *harness) queryNoRequire(q string) map[string][]string {
	p := url.Values{"query": {q}, "start": {ns(-1000)}, "end": {ns(100000)}, "limit": {"5000"}, "direction": {"forward"}}
	req, _ := http.NewRequest("GET", h.srv.URL+"/loki/api/v1/query_range?"+p.Encode(), nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil
	}
	var r qresult
	if json.NewDecoder(resp.Body).Decode(&r) != nil {
		return nil
	}
	out := map[string][]string{}
	for _, s := range r.Data.Result {
		key := fmt.Sprint(s.Stream)
		for _, v := range s.Values {
			out[key] = append(out[key], v[0]+" "+v[1])
		}
	}
	return out
}

func TestDemotedStreamsStopCountingAgainstTheLimit(t *testing.T) {
	runDemotedStreamsStopCountingAgainstTheLimit(t, newHarness)
}
func TestClusteredDemotedStreamsStopCountingAgainstTheLimit(t *testing.T) {
	runDemotedStreamsStopCountingAgainstTheLimit(t, newClusteredHarness)
}

// The IdService has one shard, so a tenant's limit is exact: it is never rejected below its
// limit and never admitted above it, however many streams ask.
func TestStreamLimitIsExact(t *testing.T) {
	const limit = 400
	h := newHarness(t, func(c *Config) { c.MaxStreamsPerTenant = limit })

	accepted, rejectedBelow := 0, 0
	for i := 0; i < 1000; i++ {
		resp := h.push("t", pushStream{Stream: map[string]string{"s": strconv.Itoa(i)}, Values: [][]string{{ns(int64(i)), "x"}}})
		resp.Body.Close()
		switch resp.StatusCode {
		case 204:
			accepted++
		case 429:
			if accepted < limit {
				rejectedBelow++
			}
		default:
			t.Fatalf("unexpected status %d", resp.StatusCode)
		}
	}
	require.Zero(t, rejectedBelow, "no stream was rejected while the tenant was within its limit of %d", limit)
	require.Equal(t, limit, accepted)
}

// Every replica of an Ingester shard downloads the shard's slices into a local store of its own, so a recent read can be
// answered by any replica of a shard: the Monstera client picks one at random, followers included. Reading the same thing many
// times reaches all of them.
func TestClusteredEveryIngesterReplicaHoldsTheLinesAndAnyOfThemAnswers(t *testing.T) {
	h := newClusteredHarness(t, nil)
	ws := h.sys.Workers()
	require.Len(t, ws, 4*3, "four shards, three replicas each, every replica with a worker of its own")

	h.mustPush("", many(40)...)
	h.sync()
	slices := map[string][]int{}
	for _, w := range ws {
		slices[w.ShardID()] = append(slices[w.ShardID()], w.LocalSlices())
	}
	require.Len(t, slices, 4)
	total := 0
	for shard, n := range slices {
		require.Len(t, n, 3, shard)
		require.Equal(t, []int{n[0], n[0], n[0]}, n, "the replicas of %s hold the same slices", shard)
		total += n[0]
	}
	require.Positive(t, total)

	want := h.query("", `{env="prod"}`)
	require.Len(t, want, 14)
	for i := 0; i < 30; i++ {
		require.Equal(t, want, h.query("", `{env="prod"}`), "read %d, whichever replicas answered", i)
	}
}

// The scenarios above run against both the nonclustered stubs and an in-process Monstera
// cluster: the same assertions, with Raft, serialization, validation and a live layout behind them.
func TestPushThenQueryLiveThenFlushedGivesTheSameAnswer(t *testing.T) {
	runPushThenQueryLiveThenFlushedGivesTheSameAnswer(t, newHarness)
}
func TestClusteredPushThenQueryLiveThenFlushedGivesTheSameAnswer(t *testing.T) {
	runPushThenQueryLiveThenFlushedGivesTheSameAnswer(t, newClusteredHarness)
}
func TestDirectionAndLimitAcrossStreams(t *testing.T) {
	runDirectionAndLimitAcrossStreams(t, newHarness)
}
func TestClusteredDirectionAndLimitAcrossStreams(t *testing.T) {
	runDirectionAndLimitAcrossStreams(t, newClusteredHarness)
}
func TestTenantsAreIsolated(t *testing.T)          { runTenantsAreIsolated(t, newHarness) }
func TestClusteredTenantsAreIsolated(t *testing.T) { runTenantsAreIsolated(t, newClusteredHarness) }
func TestClientRetriesDoNotDuplicate(t *testing.T) { runClientRetriesDoNotDuplicate(t, newHarness) }
func TestClusteredClientRetriesDoNotDuplicate(t *testing.T) {
	runClientRetriesDoNotDuplicate(t, newClusteredHarness)
}
func TestStreamLimit(t *testing.T)          { runStreamLimit(t, newHarness) }
func TestClusteredStreamLimit(t *testing.T) { runStreamLimit(t, newClusteredHarness) }
func TestNoShownLineEverDisappearsDuringFlushes(t *testing.T) {
	runNoShownLineEverDisappearsDuringFlushes(t, newHarness)
}
func TestClusteredNoShownLineEverDisappearsDuringFlushes(t *testing.T) {
	runNoShownLineEverDisappearsDuringFlushes(t, newClusteredHarness)
}

// A read is served by the ingesters alone: it never polls the StagingService, so a pushed line
// is visible after the next tick of the sync loop and not before. There is no read-your-writes.
func runRecentReadsWaitForTheSyncLoop(t *testing.T, mk maker) {
	h := mk(t, nil) // the loops are off: the test is the loop
	h.mustPush("", many(6)...)

	got := h.queryNoRequire(`{app=~"svc-.*"}`)
	require.NotNil(t, got, "the query itself succeeds")
	require.Empty(t, got, "the push is acknowledged but no sync tick has picked it up yet")

	h.sync()
	require.Len(t, h.queryNoRequire(`{app=~"svc-.*"}`), 6)
}

// With the loops running nobody has to call anything: the lag is one sync interval and a download.
func runRecentReadsFollowTheRunningSyncLoop(t *testing.T, mk maker) {
	h := mk(t, func(c *Config) { c.Worker.SyncInterval = 5 * time.Millisecond })
	require.NoError(t, h.sys.Start(context.Background()))
	h.mustPush("", many(6)...)
	require.Eventually(t, func() bool {
		return len(h.queryNoRequire(`{app=~"svc-.*"}`)) == 6
	}, 10*time.Second, 5*time.Millisecond, "the sync loop adopts and downloads, and the next read sees it")
}

func TestRecentReadsWaitForTheSyncLoop(t *testing.T) { runRecentReadsWaitForTheSyncLoop(t, newHarness) }
func TestClusteredRecentReadsWaitForTheSyncLoop(t *testing.T) {
	runRecentReadsWaitForTheSyncLoop(t, newClusteredHarness)
}
func TestRecentReadsFollowTheRunningSyncLoop(t *testing.T) {
	runRecentReadsFollowTheRunningSyncLoop(t, newHarness)
}
func TestClusteredRecentReadsFollowTheRunningSyncLoop(t *testing.T) {
	runRecentReadsFollowTheRunningSyncLoop(t, newClusteredHarness)
}

// The staging object lives exactly as long as some shard still needs its slice: it is in the
// bucket and registered while data is unflushed, and gone, from both, once every shard has
// flushed and reported. What was flushed stays queryable from the chunks.
func runStagingObjectsAreCollectedAfterFlush(t *testing.T, mk maker) {
	h := mk(t, nil)
	ctx := context.Background()
	staged := func() int {
		keys, err := h.sys.Bucket.List(ctx, "staging/")
		require.NoError(t, err)
		return len(keys)
	}
	report := func() {
		for _, w := range h.sys.Workers() {
			require.NoError(t, w.ReportSlicesOnce(ctx))
		}
	}

	h.mustPush("t", many(24)...)
	require.NotZero(t, staged(), "a pushed line is in a staging object")
	want := h.query("t", `{app=~"svc-.+"}`) // the sync tick adopts the slices into the shards
	require.Len(t, want, 24)

	report()
	n, err := h.sys.StagingGC.GCOnce(ctx)
	require.NoError(t, err)
	require.Zero(t, n, "nothing is flushed, so nothing may be deleted")
	require.NotZero(t, staged())

	h.flush()
	report()
	n, err = h.sys.StagingGC.GCOnce(ctx)
	require.NoError(t, err)
	require.NotZero(t, n, "every shard has flushed its slices")
	require.Zero(t, staged(), "the staging objects are gone from the bucket")

	require.Equal(t, want, h.query("t", `{app=~"svc-.+"}`), "and the data is still there, from the chunks")
}

func TestStagingObjectsAreCollectedAfterFlush(t *testing.T) {
	runStagingObjectsAreCollectedAfterFlush(t, newHarness)
}
func TestClusteredStagingObjectsAreCollectedAfterFlush(t *testing.T) {
	runStagingObjectsAreCollectedAfterFlush(t, newClusteredHarness)
}

// A push in Loki's native format, protobuf in snappy, is stored and read back exactly as the same push in JSON: the data of one tenant
// goes in as JSON and the same data of another as protobuf, and the two read the same, live and after the flush.
func runProtobufPushIsTheSameAsJSON(t *testing.T, mk maker) {
	h := mk(t, nil)
	resp := h.pushProtobuf("proto", many(40)...)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.Equal(t, http.StatusNoContent, resp.StatusCode, string(body))
	h.mustPush("json", many(40)...)

	live := h.query("proto", `{app=~".+"}`)
	require.Len(t, live, 40)
	require.Equal(t, h.query("json", `{app=~".+"}`), live, "the same lines, in the same streams")
	require.Equal(t, h.query("json", `{env="prod"} |= "error"`), h.query("proto", `{env="prod"} |= "error"`))

	h.flush()
	require.Equal(t, live, h.query("proto", `{app=~".+"}`), "and the same after the flush")
	require.Equal(t, h.query("json", `{app=~".+"}`), h.query("proto", `{app=~".+"}`))

	// a client that retried a push of the other format does not store its lines twice either
	h.mustPush("proto", many(40)[:5]...)
	require.Equal(t, live, h.query("proto", `{app=~".+"}`), "a retry in the other format adds nothing")

	// what is wrong is a 400, whatever the format says
	for name, tc := range map[string]struct {
		body    []byte
		headers []string
	}{
		"text said to be snappy":    {[]byte("not a push"), []string{"Content-Type", "application/x-protobuf", "Content-Encoding", "snappy"}},
		"JSON said to be protobuf":  {[]byte(`{"streams":[]}`), []string{"Content-Type", "application/x-protobuf"}},
		"protobuf in gzip":          {[]byte("x"), []string{"Content-Type", "application/x-protobuf", "Content-Encoding", "gzip"}},
		"an empty body as protobuf": {nil, []string{"Content-Type", "application/x-protobuf"}},
	} {
		resp := h.pushBody("proto", tc.body, tc.headers...)
		resp.Body.Close()
		require.Equal(t, http.StatusBadRequest, resp.StatusCode, name)
	}
	// a stream with no labels and an entry before 1970 are refused by the Distributor, as in a JSON push
	resp = h.pushProtobuf("proto", pushStream{Stream: map[string]string{}, Values: [][]string{{ns(1), "x"}}})
	resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestProtobufPush(t *testing.T)          { runProtobufPushIsTheSameAsJSON(t, newHarness) }
func TestClusteredProtobufPush(t *testing.T) { runProtobufPushIsTheSameAsJSON(t, newClusteredHarness) }
