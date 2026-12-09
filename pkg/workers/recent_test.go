package workers

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/objstore"
	"github.com/spiridonov/cowboy/pkg/staging"
)

// pages reads every page of a recent read and returns them.
func pages(t *testing.T, w *IngesterWorker, req *corepb.QueryRecentRequest) []*corepb.QueryRecentResponse {
	t.Helper()
	var out []*corepb.QueryRecentResponse
	req = &corepb.QueryRecentRequest{Tenant: req.Tenant, Matchers: req.Matchers, StartNs: req.StartNs, EndNs: req.EndNs, MaxBytes: req.MaxBytes, MinId: req.MinId, MaxId: req.MaxId}
	for len(out) < 10_000 {
		resp, err := w.QueryRecent(context.Background(), req)
		require.NoError(t, err)
		out = append(out, resp)
		if len(resp.NextCursor) == 0 {
			return out
		}
		req.Cursor = resp.NextCursor
	}
	t.Fatal("a recent read did not end")
	return nil
}

// manyLines pushes streams of several lines each, as one staging object.
func manyLines(r *rig, streams, lines int) map[string][]string {
	var its []item
	want := map[string][]string{}
	for s := 0; s < streams; s++ {
		var es []staging.Entry
		for l := 0; l < lines; l++ {
			es = append(es, se(int64(l), fmt.Sprintf("stream %d line %d %s", s, l, strings.Repeat("x", 40))))
		}
		labels := map[string]string{"app": fmt.Sprintf("s%02d", s)}
		its = append(its, item{"t", labels, es})
		for _, e := range es {
			want[fmt.Sprintf(`{app="s%02d"}`, s)] = append(want[fmt.Sprintf(`{app="s%02d"}`, s)], fmt.Sprintf("%d:%s", e.Ts, e.Line))
		}
	}
	r.push(its...)
	return want
}

// A recent read in pages gives every line once, streams in ascending order of ID and each stream's lines in order of time,
// whatever the size of the pages.
func TestRecentPagesCoverEveryLineOnceInOrder(t *testing.T) {
	r := newRig(t, 1, nil)
	want := manyLines(r, 12, 20)
	r.syncAll()
	w := r.workers[0]
	all := []*corepb.Matcher{{Name: "app", Type: corepb.MatchType_MATCH_TYPE_REGEXP, Value: ".+"}}

	for _, maxBytes := range []int32{1, 100, 1000, 5000, 1 << 20, 0} {
		ps := pages(t, w, &corepb.QueryRecentRequest{Tenant: "t", Matchers: all, StartNs: 0, EndNs: 1 << 62, MaxBytes: maxBytes})
		got := map[string][]string{}
		var lastID uint64
		for _, p := range ps {
			for _, rs := range p.Streams {
				require.GreaterOrEqual(t, rs.Id, lastID, "streams come in ascending order of ID, across pages too (max %d)", maxBytes)
				lastID = rs.Id
				var prev int64 = -1
				for _, e := range rs.Entries {
					require.Greater(t, e.Ts, prev, "a stream's lines are in order of time, each timestamp once")
					prev = e.Ts
					got[rs.Labels] = append(got[rs.Labels], fmt.Sprintf("%d:%s", e.Ts, e.Line))
				}
			}
		}
		require.Equal(t, want, got, "max bytes %d", maxBytes)
		if maxBytes == 1 || maxBytes == 100 {
			require.Greater(t, len(ps), 5, "small pages are many (max %d)", maxBytes)
		}
		if maxBytes == 0 || maxBytes == 1<<20 {
			require.Len(t, ps, 1, "a default page holds all of this")
		}
	}

	// the helper that holds the worker gives the same lines
	res, err := w.Query(context.Background(), "t", all, 0, 1<<62)
	require.NoError(t, err)
	require.Len(t, res, 12)
	for _, s := range res {
		require.Equal(t, want[s.Labels], sortedLines(s.Entries), s.Labels)
	}
}

// A page ends before a timestamp, never inside one: all the lines of one timestamp are in one page, even when that is more than
// the page should hold. Otherwise a page that is full of one timestamp could never move on.
func TestARecentPageNeverEndsInsideATimestamp(t *testing.T) {
	r := newRig(t, 1, nil)
	var es []staging.Entry
	for i := 0; i < 30; i++ {
		es = append(es, se(5, fmt.Sprintf("same time %02d", i)))
	}
	es = append(es, se(6, "later"), se(7, "latest"))
	r.push(item{"t", map[string]string{"app": "a"}, es})
	r.syncAll()

	ps := pages(t, r.workers[0], &corepb.QueryRecentRequest{Tenant: "t", Matchers: eqm("app", "a"), StartNs: 0, EndNs: 1 << 62, MaxBytes: 1})
	var perTs = map[int64]int{}
	var lines int
	for i, p := range ps {
		inPage := map[int64]bool{}
		for _, rs := range p.Streams {
			for _, e := range rs.Entries {
				inPage[e.Ts] = true
				perTs[e.Ts]++
				lines++
			}
		}
		for ts := range inPage {
			for j, q := range ps {
				if j == i {
					continue
				}
				for _, rs := range q.Streams {
					for _, e := range rs.Entries {
						require.NotEqual(t, ts, e.Ts, "timestamp %d is in pages %d and %d", ts, i, j)
					}
				}
			}
		}
	}
	require.Equal(t, 32, lines)
	require.Equal(t, 30, perTs[ts(5)], "all lines of the timestamp came together")
	require.Len(t, ps, 3, "the burst, then the two later lines one at a time")
}

// The range of a read holds across pages, with the end exclusive, and only the matching streams are read.
func TestRecentPagesRespectTheRangeAndTheMatchers(t *testing.T) {
	r := newRig(t, 1, nil)
	manyLines(r, 6, 20)
	r.syncAll()
	ps := pages(t, r.workers[0], &corepb.QueryRecentRequest{Tenant: "t", Matchers: []*corepb.Matcher{{Name: "app", Type: corepb.MatchType_MATCH_TYPE_REGEXP, Value: "s0[1-3]"}}, StartNs: ts(5), EndNs: ts(9), MaxBytes: 300})
	n := 0
	streams := map[string]bool{}
	for _, p := range ps {
		for _, rs := range p.Streams {
			streams[rs.Labels] = true
			for _, e := range rs.Entries {
				require.GreaterOrEqual(t, e.Ts, ts(5))
				require.Less(t, e.Ts, ts(9))
				n++
			}
		}
	}
	require.Equal(t, 3*4, n, "three streams, four seconds")
	require.Len(t, streams, 3)
}

func TestARecentCursorThatIsNotOursIsRefused(t *testing.T) {
	r := newRig(t, 1, nil)
	r.push(fiveStreams()...)
	r.syncAll()
	_, err := r.workers[0].QueryRecent(context.Background(), &corepb.QueryRecentRequest{Tenant: "t", Matchers: eqm("app", "a0"), EndNs: 1 << 62, Cursor: []byte("junk")})
	require.Error(t, err)
}

// addReplica builds a second worker over the same shard, with a local store of its own: another replica.
func (r *rig) addReplica(shard int, tune func(*IngesterWorkerConfig)) *IngesterWorker {
	r.t.Helper()
	cfg := r.workers[shard].cfg
	cfg.Dir = filepath.Join(r.t.TempDir(), "replica")
	if tune != nil {
		tune(&cfg)
	}
	w := NewIngesterWorker(cfg)
	r.t.Cleanup(w.Stop)
	return w
}

// Every replica downloads the shard's slices into a store of its own, so each can answer a recent read alone, and the lines they
// flush are the same lines. The second replica to flush finds in the core the progress of the first one's runs, and drops them: it
// flushes nothing, and writes and registers nothing.
func TestEveryReplicaHoldsTheLinesAndTheSecondOneToFlushFlushesNothing(t *testing.T) {
	r := newRig(t, 1, nil)
	b := r.addReplica(0, nil)
	r.push(fiveStreams()...)
	r.syncAll()
	require.NoError(t, b.SyncOnce(context.Background()))
	expected := lineSet(r.recent("t", anyApp, 0, 1<<62))
	require.Len(t, expected, 5)

	got, err := b.Query(context.Background(), "t", anyApp, 0, 1<<62)
	require.NoError(t, err)
	byLabels := map[string][]string{}
	for _, s := range got {
		byLabels[s.Labels] = sortedLines(s.Entries)
	}
	require.Equal(t, expected, byLabels, "the second replica holds the same lines")

	r.tick(r.span()) // the runs are over on the clock of the core, which both replicas read before either flushes
	r.syncAll()
	require.NoError(t, b.SyncOnce(context.Background()))
	require.Len(t, mustStore(t, b).Closed(0), 0, "no run is closed before the replica looks at the clock")
	n, err := r.workers[0].FlushOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 5, n)
	nb, err := b.FlushOnce(context.Background())
	require.NoError(t, err)
	require.Zero(t, nb, "the second replica closes the same five runs, and drops them: the core says they are flushed")
	require.False(t, b.Unflushed())
	sl, _ := r.ing.ListSlices(context.Background(), &corepb.ListSlicesRequest{}, r.shards[0].ID)
	require.Empty(t, sl.Slices, "the slice is finalized, once")
	chunks, _ := r.bucket.List(context.Background(), "chunks/")
	require.Len(t, chunks, 5, "the five chunk objects of the first replica")
	require.Equal(t, expected, lineSet(r.stored("t", anyApp, 0, 1<<62)), "each line exactly once")
}

// failGetBucket cannot read some object, as when a replica's download fails.
type failGetBucket struct {
	objstore.Bucket
	fail func(key string) bool
}

func (f *failGetBucket) GetRange(ctx context.Context, key string, off, length int64) ([]byte, error) {
	if f.fail(key) {
		return nil, errors.New("injected GetRange failure")
	}
	return f.Bucket.GetRange(ctx, key, off, length)
}

// A replica finalizes only slices it holds. Another replica may have downloaded a slice that this one could not, so this one has
// nothing of it to flush, and finalizing it would release the staging object while the lines are still unflushed. A slice adopted
// when the first run is over is not in it, and starts the next, so the replica, which holds every slice of the first, closes it all the same.
func TestAReplicaDoesNotFinalizeASliceItNeverDownloaded(t *testing.T) {
	r := newRig(t, 1, nil)
	missing := ""
	lagging := r.addReplica(0, func(c *IngesterWorkerConfig) {
		c.Bucket = &failGetBucket{Bucket: r.bucket, fail: func(k string) bool { return k == missing }}
	})
	r.push(item{"t", map[string]string{"app": "a"}, []staging.Entry{se(0, "first")}})
	r.syncAll()
	require.NoError(t, lagging.SyncOnce(context.Background()))

	r.tick(r.span()) // slice 2 is adopted at the very end of the first run, and so starts a second
	r.push(item{"t", map[string]string{"app": "a"}, []staging.Entry{se(1, "second")}})
	missing = r.lastPath
	r.syncAll() // the first replica downloads it
	require.Error(t, lagging.SyncOnce(context.Background()), "the second replica cannot download it")

	n, err := lagging.FlushOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, n, "the first run is over and complete: slice 1 is all there is of it")
	sl, _ := r.ing.ListSlices(context.Background(), &corepb.ListSlicesRequest{}, r.shards[0].ID)
	require.Len(t, sl.Slices, 1, "the slice it holds is finalized, and only that one")
	require.EqualValues(t, 2, sl.Slices[0].Seq)

	// the replica that holds it flushes it, when the second run is over, and finalizes it
	r.advance(r.span())
	sl, _ = r.ing.ListSlices(context.Background(), &corepb.ListSlicesRequest{}, r.shards[0].ID)
	require.Empty(t, sl.Slices)
	// the two replicas cut the same runs, so there is nothing to merge: each line is in one chunk
	chunks, _ := r.bucket.List(context.Background(), "chunks/")
	require.Len(t, chunks, 2)
	require.Equal(t, map[string][]string{`{app="a"}`: {fmt.Sprintf("%d:first", ts(0)), fmt.Sprintf("%d:second", ts(1))}}, lineSet(r.stored("t", anyApp, 0, 1<<62)))
}

// The clock decides when a run is over, and a replica that does not hold every slice adopted before its end cannot tell that it is
// complete: a slice it lacks may hold lines of a stream that this replica has a run for. It closes nothing even when the clock is
// long past the end, and closes the run, with the lines of the slice it lacked, once it has downloaded it.
func TestAReplicaThatLacksASliceOfARunDoesNotCloseItEvenWhenTheClockIsPastIt(t *testing.T) {
	r := newRig(t, 1, nil)
	failing := true
	missing := ""
	lagging := r.addReplica(0, func(c *IngesterWorkerConfig) {
		c.Bucket = &failGetBucket{Bucket: r.bucket, fail: func(k string) bool { return failing && k == missing }}
	})
	ctx := context.Background()
	a := map[string]string{"app": "a"}
	r.push(item{"t", a, []staging.Entry{se(0, "first")}})
	r.syncAll()
	require.NoError(t, lagging.SyncOnce(ctx))
	r.at(5 * time.Second) // in the run of slice 1
	r.push(item{"t", a, []staging.Entry{se(1, "second")}})
	missing = r.lastPath
	r.syncAll()
	require.Error(t, lagging.SyncOnce(ctx), "slice 2 cannot be downloaded")

	r.at(3 * r.span()) // the clock is far past the end of the run
	require.Error(t, lagging.SyncOnce(ctx))
	n, err := lagging.FlushOnce(ctx)
	require.NoError(t, err)
	require.Zero(t, n, "no run is closed: slice 2, which is listed, has lines of the run and this replica does not hold it")
	require.True(t, lagging.Unflushed())
	require.Len(t, r.slicesOf(r.shards[0]), 2)
	chunks, _ := r.bucket.List(ctx, "chunks/")
	require.Empty(t, chunks)

	// every replica that holds the slices closes it as one run
	failing = false
	require.NoError(t, lagging.SyncOnce(ctx))
	n, err = lagging.FlushOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n, "now the replica holds the slice and closes the run")
	require.Empty(t, r.slicesOf(r.shards[0]), "and finalizes both")
	require.Equal(t, map[string][]string{`{app="a"}`: {fmt.Sprintf("%d:first", ts(0)), fmt.Sprintf("%d:second", ts(1))}}, lineSet(r.stored("t", anyApp, 0, 1<<62)))
	chunks, _ = r.bucket.List(ctx, "chunks/")
	require.Len(t, chunks, 1, "the lines of both slices are one chunk")
}

// A shard of Loki's query frontend is a range of stream IDs, and a recent read gives the streams of the range only, whatever the size of its pages.
func TestRecentReadInARangeOfStreamIDs(t *testing.T) {
	r := newRig(t, 1, nil)
	manyLines(r, 12, 20)
	r.syncAll()
	w := r.workers[0]
	all := []*corepb.Matcher{{Name: "app", Type: corepb.MatchType_MATCH_TYPE_REGEXP, Value: ".+"}}
	idsOf := func(minID, maxID uint64, maxBytes int32) []uint64 {
		var ids []uint64
		for _, p := range pages(t, w, &corepb.QueryRecentRequest{Tenant: "t", Matchers: all, StartNs: 0, EndNs: 1 << 62, MinId: minID, MaxId: maxID, MaxBytes: maxBytes}) {
			for _, rs := range p.Streams {
				if len(ids) == 0 || ids[len(ids)-1] != rs.Id { // a page can end inside a stream, which goes on in the next
					ids = append(ids, rs.Id)
				}
			}
		}
		return ids
	}
	every := idsOf(0, 0, 0)
	require.Len(t, every, 12)
	lo, hi := every[3], every[8]
	for _, maxBytes := range []int32{1, 500, 0} {
		require.Equal(t, every[3:9], idsOf(lo, hi, maxBytes), "the streams from lo to hi, both included (pages of %d bytes)", maxBytes)
	}
	require.Equal(t, every[:1], idsOf(0, every[0], 0), "a range from zero is a range")
	require.Empty(t, idsOf(every[11]+1, ^uint64(0), 0))
}
