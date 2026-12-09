package workers

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/localstore"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/staging"
)

// The tests of the flush protocol of the worker (DESIGN.md 5.5 and 5.7): the progress of the streams that the core holds is read
// before a stream is first stored and before a batch of runs is flushed, and is recorded after the Indexer knows the chunks and before
// the runs are counted flushed or their slices finalized.

// ---- a client of the core that watches what the worker asks about progress ----

// coreSpy is a client of the Ingester that records the calls a worker makes about the progress of streams and the finalizing of
// slices, in order, and lets a test fail them or change what they answer. Everything else goes to the core.
type coreSpy struct {
	coreapis.IngesterClientApi

	mu        sync.Mutex
	events    []string // "read", "advance" and "finalize", in the order they were called
	reads     []*corepb.GetStreamProgressRequest
	advances  []*corepb.AdvanceStreamsRequest
	finalizes []uint64
	listed    bool

	// onRead and onAdvance run before the call is passed on, and an error they return is its answer
	onRead    func(req *corepb.GetStreamProgressRequest) error
	onAdvance func(req *corepb.AdvanceStreamsRequest) error
	// reply changes the answer to a read of the progress
	reply func(req *corepb.GetStreamProgressRequest, resp *corepb.GetStreamProgressResponse)
	// afterList runs once, after the first ListSlices has returned: time passes between the listing of the slices and what follows it
	afterList func()
	// rowsDeleted and purged change what a FinalizeThrough and a RunGC say they did, given the number of the call (from 1): a core that has
	// more rows or slices than one transaction takes says that it did the most it may
	rowsDeleted func(call int) int32
	purged      func(call int) int32
	gcs         int
}

func (s *coreSpy) RunGC(ctx context.Context, req *corepb.RunGCRequest, shardID string, opts ...mrpc.CallOption) (*corepb.RunGCResponse, error) {
	s.mu.Lock()
	s.gcs++
	call, purged := s.gcs, s.purged
	s.mu.Unlock()
	resp, err := s.IngesterClientApi.RunGC(ctx, req, shardID, opts...)
	if err == nil && purged != nil {
		resp.PurgedSlices = purged(call)
	}
	return resp, err
}

func (s *coreSpy) GetStreamProgress(ctx context.Context, req *corepb.GetStreamProgressRequest, shardID string, opts ...mrpc.CallOption) (*corepb.GetStreamProgressResponse, error) {
	s.mu.Lock()
	s.events = append(s.events, "read")
	s.reads = append(s.reads, req)
	onRead, reply := s.onRead, s.reply
	s.mu.Unlock()
	if onRead != nil {
		if err := onRead(req); err != nil {
			return nil, err
		}
	}
	resp, err := s.IngesterClientApi.GetStreamProgress(ctx, req, shardID, opts...)
	if err == nil && reply != nil {
		reply(req, resp)
	}
	return resp, err
}

func (s *coreSpy) AdvanceStreams(ctx context.Context, req *corepb.AdvanceStreamsRequest, shardID string, opts ...mrpc.CallOption) (*corepb.AdvanceStreamsResponse, error) {
	s.mu.Lock()
	s.events = append(s.events, "advance")
	s.advances = append(s.advances, req)
	onAdvance := s.onAdvance
	s.mu.Unlock()
	if onAdvance != nil {
		if err := onAdvance(req); err != nil {
			return nil, err
		}
	}
	return s.IngesterClientApi.AdvanceStreams(ctx, req, shardID, opts...)
}

func (s *coreSpy) FinalizeThrough(ctx context.Context, req *corepb.FinalizeThroughRequest, shardID string, opts ...mrpc.CallOption) (*corepb.FinalizeThroughResponse, error) {
	s.mu.Lock()
	s.events = append(s.events, "finalize")
	s.finalizes = append(s.finalizes, req.Seq)
	call, rows := len(s.finalizes), s.rowsDeleted
	s.mu.Unlock()
	resp, err := s.IngesterClientApi.FinalizeThrough(ctx, req, shardID, opts...)
	if err == nil && rows != nil {
		resp.RowsDeleted = rows(call)
	}
	return resp, err
}

func (s *coreSpy) ListSlices(ctx context.Context, req *corepb.ListSlicesRequest, shardID string, opts ...mrpc.CallOption) (*corepb.ListSlicesResponse, error) {
	resp, err := s.IngesterClientApi.ListSlices(ctx, req, shardID, opts...)
	s.mu.Lock()
	first, hook := !s.listed, s.afterList
	s.listed = true
	s.mu.Unlock()
	if err == nil && first && hook != nil {
		hook()
	}
	return resp, err
}

// forget clears what the spy has recorded.
func (s *coreSpy) forget() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events, s.reads, s.advances, s.finalizes = nil, nil, nil, nil
}

func (s *coreSpy) eventNames() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.events...)
}

func (s *coreSpy) readSizes() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []int
	for _, req := range s.reads {
		out = append(out, len(req.Streams))
	}
	return out
}

func (s *coreSpy) advanceSizes() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []int
	for _, req := range s.advances {
		out = append(out, len(req.Streams))
	}
	return out
}

// spied puts a spy between a worker and its core.
func spied(w *IngesterWorker) *coreSpy {
	spy := &coreSpy{IngesterClientApi: w.cfg.Ingester}
	w.cfg.Ingester = spy
	return spy
}

// chunkLines is every chunk in the object store, by key, with its lines in order.
func (r *rig) chunkLines() map[string][]string {
	r.t.Helper()
	ctx := context.Background()
	keys, err := r.bucket.List(ctx, "chunks/")
	require.NoError(r.t, err)
	out := map[string][]string{}
	for _, k := range keys {
		data, err := r.bucket.Get(ctx, k)
		require.NoError(r.t, err)
		es, err := chunk.Read(ctx, data, 0, 1<<62)
		require.NoError(r.t, err)
		for _, e := range es {
			out[k] = append(out[k], e.Line)
		}
	}
	return out
}

// ---- the order: progress, then the run counts as flushed, then the slice can go ----

// The progress of the runs of a batch is recorded in the core after the Indexer knows their chunks and before the runs are counted
// as flushed, and the slices are finalized after that: so a slice never goes while the core lacks the progress of a run that reaches
// into it, and a replica that starts after the slice went finds the progress of every run it must skip.
func TestProgressIsRecordedAfterTheIndexerKnowsTheChunksAndBeforeTheRunsAreCountedFlushed(t *testing.T) {
	r := newRig(t, 1, nil)
	w := r.workers[0]
	spy := spied(w)
	r.push(fiveStreams()...)
	r.syncAll()
	r.tick(r.span())
	r.syncAll()
	st := mustStore(t, w)

	var seen atomic.Int32
	spy.onAdvance = func(req *corepb.AdvanceStreamsRequest) error {
		seen.Add(1)
		require.Len(t, r.stored("t", anyApp, 0, 1<<62), 5, "the Indexer knows the chunks of the runs already")
		require.Len(t, st.Closed(0), 5, "and the runs are not counted as flushed: they are closed still")
		require.Len(t, r.slicesOf(r.shards[0]), 1, "and the slice is not finalized")
		require.Equal(t, []string{"read", "advance"}, spy.eventNames(), "the progress was read before it was recorded, and nothing was finalized")
		return nil
	}
	spy.forget() // the downloads read the progress of the streams too
	n, err := w.FlushOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 5, n)
	require.EqualValues(t, 1, seen.Load())
	require.Equal(t, []string{"read", "advance", "finalize"}, spy.eventNames(), "progress is read, then recorded, and only then are the slices finalized")
	require.Empty(t, st.Closed(0))
	require.Empty(t, r.slicesOf(r.shards[0]))

	require.Len(t, spy.advances, 1)
	got := map[uint64]uint64{}
	for _, s := range spy.advances[0].Streams {
		require.Equal(t, "t", s.Tenant)
		got[s.Id] = s.Through
	}
	want := map[uint64]uint64{}
	for _, it := range fiveStreams() {
		want[uint64(streamID(it.labels))] = 1
	}
	require.Equal(t, want, got, "each of the five streams, through slice 1, the last slice of its run")
}

// A call of the core deletes at most MaxRowsDeleted progress rows, and a shard that had fallen behind has more when it catches up: the
// worker asks again with the same seq while the core says it deleted that many, and stops at the first call that deletes fewer.
func TestTheRowsOfTheFinalizedPrefixAreDeletedByCallsUntilOneDeletesFewerThanTheMost(t *testing.T) {
	r := newRig(t, 1, nil)
	w := r.workers[0]
	spy := spied(w)
	r.push(fiveStreams()...)
	r.syncAll()
	r.tick(r.span())
	r.syncAll()

	spy.rowsDeleted = func(call int) int32 {
		if call <= 3 {
			return corepb.MaxRowsDeleted
		}
		return corepb.MaxRowsDeleted - 1
	}
	spy.forget()
	n, err := w.FlushOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 5, n)
	require.Equal(t, []uint64{1, 1, 1, 1}, spy.finalizes, "the slice, and then the same seq again for each call that deleted the most, until one deleted fewer")
	require.Empty(t, r.slicesOf(r.shards[0]), "and the slice is finalized by the first call")
}

// RunGC purges at most MaxPurged slices a call: GCOnce asks again while the core says that it purged that many.
func TestGCOnceAsksAgainWhileTheCorePurgedTheMost(t *testing.T) {
	r := newRig(t, 1, nil)
	w := r.workers[0]
	spy := spied(w)

	spy.purged = func(call int) int32 {
		if call <= 2 {
			return corepb.MaxPurged
		}
		return corepb.MaxPurged - 1
	}
	require.NoError(t, w.GCOnce(context.Background()))
	require.Equal(t, 3, spy.gcs)

	spy.gcs, spy.purged = 0, func(int) int32 { return 0 }
	require.NoError(t, w.GCOnce(context.Background()))
	require.Equal(t, 1, spy.gcs, "a call that purged less than the most is the only one")
}

// When the core does not take the progress, nothing is counted as flushed, nothing is finalized, and the next flush does it again:
// the chunks that were written and registered are found, and cost a HEAD and no PUT.
func TestWhenTheCoreDoesNotTakeTheProgressNothingIsCountedFlushedOrFinalizedAndTheNextFlushRepeatsIt(t *testing.T) {
	r := newRig(t, 1, nil)
	w := r.workers[0]
	spy := spied(w)
	puts := &countingBucket{Bucket: r.bucket}
	w.cfg.Bucket = puts
	r.push(fiveStreams()...)
	r.syncAll()
	expected := lineSet(r.recent("t", anyApp, 0, 1<<62))
	r.tick(r.span())
	r.syncAll()
	st := mustStore(t, w)

	spy.onAdvance = func(*corepb.AdvanceStreamsRequest) error { return errors.New("injected AdvanceStreams failure") }
	spy.forget()
	n, err := w.FlushOnce(context.Background())
	require.ErrorContains(t, err, "injected AdvanceStreams failure")
	require.Zero(t, n, "no run is counted as flushed")
	require.Len(t, st.Closed(0), 5, "the runs are closed still")
	require.True(t, w.Unflushed())
	require.Len(t, r.slicesOf(r.shards[0]), 1, "and the slice is not finalized")
	require.Equal(t, []string{"read", "advance"}, spy.eventNames(), "the core is not asked to finalize anything")
	require.Len(t, puts.keys(), 5, "the chunks were written")
	require.Len(t, r.stored("t", anyApp, 0, 1<<62), 5, "and registered")
	require.Equal(t, []uint64{0, 0, 0, 0, 0}, r.progressOf(0, labelsOf(fiveStreams())...), "but the core holds no progress")

	spy.onAdvance = nil
	n, err = w.FlushOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 5, n, "the next flush does the runs again")
	require.Len(t, puts.keys(), 5, "and puts nothing: the chunks are there")
	require.Len(t, puts.heads(), 10, "it asks for each of them, again")
	require.Empty(t, st.Closed(0))
	require.Empty(t, r.slicesOf(r.shards[0]), "and the slice is finalized")
	require.Equal(t, expected, lineSet(r.stored("t", anyApp, 0, 1<<62)), "each line once")
}

func labelsOf(its []item) []map[string]string {
	var out []map[string]string
	for _, it := range its {
		out = append(out, it.labels)
	}
	return out
}

// ---- seeding ----

// A stream that the store does not know is seeded with the progress the core holds for it, before its first line is stored, and only
// the streams that the store does not know are asked about. The seed is the stream's own: here three streams have different numbers
// and each starts after its own.
func TestAStreamIsSeededBeforeItsFirstLineIsStoredAndOnlyOnce(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.FlushMaxAge = 1000 * time.Second })
	ctx := context.Background()
	w := r.workers[0]
	spy := spied(w)
	pb := private(w)
	a, b, c, d := map[string]string{"app": "a"}, map[string]string{"app": "b"}, map[string]string{"app": "c"}, map[string]string{"app": "d"}
	r.push(item{"t", a, []staging.Entry{se(0, "a1")}}, item{"t", b, []staging.Entry{se(0, "b1")}}, item{"t", c, []staging.Entry{se(0, "c1")}})
	r.push(item{"t", a, []staging.Entry{se(1, "a2")}}, item{"t", b, []staging.Entry{se(1, "b2")}}, item{"t", c, []staging.Entry{se(1, "c2")}})
	require.NoError(t, w.PollOnce(ctx)) // adopted, not downloaded
	require.Len(t, r.slicesOf(r.shards[0]), 2)
	// another replica has flushed: a through slice 1, c through slice 2
	_, err := r.ing.AdvanceStreams(ctx, &corepb.AdvanceStreamsRequest{Streams: []*corepb.StreamThrough{
		{Tenant: "t", Id: uint64(streamID(a)), Through: 1}, {Tenant: "t", Id: uint64(streamID(c)), Through: 2}}}, r.shards[0].ID)
	require.NoError(t, err)

	st := mustStore(t, w)
	require.NoError(t, w.SyncOnce(ctx))
	// The slices are fetched at once, so the second reads the progress of the streams that the first has not stored yet: at most one
	// read for each slice, and the streams of a slice that the store knows by the time it is fetched are not asked about.
	require.GreaterOrEqual(t, len(spy.reads), 1)
	require.LessOrEqual(t, len(spy.reads), 2)
	askedSet := map[uint64]bool{}
	for _, rd := range spy.reads {
		for _, s := range rd.Streams {
			askedSet[s.Id] = true
		}
	}
	var asked []uint64
	for id := range askedSet {
		asked = append(asked, id)
	}
	sort.Slice(asked, func(i, j int) bool { return asked[i] < asked[j] })
	wantAsked := []uint64{uint64(streamID(a)), uint64(streamID(b)), uint64(streamID(c))}
	sort.Slice(wantAsked, func(i, j int) bool { return wantAsked[i] < wantAsked[j] })
	require.Equal(t, wantAsked, asked)
	for _, k := range []map[string]string{a, b, c} {
		require.True(t, st.Has(localstore.Key{Tenant: "t", ID: streamID(k)}))
	}

	// a stream seen later is asked about, and the three are not asked about again
	before := len(spy.reads)
	r.push(item{"t", a, []staging.Entry{se(2, "a3")}}, item{"t", d, []staging.Entry{se(2, "d3")}})
	require.NoError(t, w.SyncOnce(ctx))
	require.Len(t, spy.reads, before+1)
	require.Len(t, spy.reads[before].Streams, 1)
	require.EqualValues(t, streamID(d), spy.reads[before].Streams[0].Id)
	require.NoError(t, w.SyncOnce(ctx))
	require.Len(t, spy.reads, before+1, "and a sync that has nothing new asks nothing")
	spy.onRead = nil

	// the runs: a starts after its slice 1 (and holds slices 2 and 3), b is all of its slices, c has none (it is flushed through 2), and
	// d is first seen in slice 3
	r.tick(2000 * time.Second)
	require.NoError(t, w.SyncOnce(ctx))
	want := map[ids.StreamID][][2]uint64{
		streamID(a): {{2, 3}},
		streamID(b): {{1, 2}},
		streamID(d): {{3, 3}},
	}
	require.Equal(t, want, closedRuns(t, w, pb))
	got := r.recent("t", anyApp, 0, 1<<62)
	require.Len(t, got, 4, "the lines of the flushed runs are on the disk and are read all the same")
	require.Equal(t, []string{fmt.Sprintf("%d:c1", ts(0)), fmt.Sprintf("%d:c2", ts(1))}, sortedLines(got[`{app="c"}`]))
}

// The progress is read for a slice before any of its lines is stored: a read that fails fails the download, and the slice is not held,
// and not a line of it is on the disk. The next sync, with a core that answers, downloads it all and nothing is lost.
func TestAFailedReadOfTheProgressFailsTheDownloadAndStoresNothing(t *testing.T) {
	r := newRig(t, 1, nil)
	ctx := context.Background()
	w := r.workers[0]
	spy := spied(w)
	r.push(fiveStreams()...)
	spy.onRead = func(*corepb.GetStreamProgressRequest) error { return errors.New("injected GetStreamProgress failure") }

	err := w.SyncOnce(ctx)
	require.ErrorContains(t, err, "injected GetStreamProgress failure")
	require.ErrorContains(t, err, "slice 1", "the sync says which slice it could not download")
	require.Zero(t, w.LocalSlices())
	st := mustStore(t, w)
	require.Zero(t, st.Stats().Streams, "not a line of the slice is stored")
	require.False(t, st.Has(localstore.Key{Tenant: "t", ID: streamID(fiveStreams()[0].labels)}), "and no stream is seeded")
	require.Empty(t, r.recent("t", anyApp, 0, 1<<62))

	spy.onRead = nil
	require.NoError(t, w.SyncOnce(ctx))
	require.Equal(t, 1, w.LocalSlices())
	require.Len(t, r.recent("t", anyApp, 0, 1<<62), 5)
	require.Equal(t, 5, r.settle(), "and the five streams are flushed")
}

// An answer that has not a number for every stream asked about is refused: the numbers go by position, and a shorter answer would
// give a stream the number of another.
func TestAnAnswerThatIsNotOneNumberForEachStreamIsRefused(t *testing.T) {
	r := newRig(t, 1, nil)
	ctx := context.Background()
	w := r.workers[0]
	spy := spied(w)
	short := atomic.Bool{}
	short.Store(true)
	spy.reply = func(req *corepb.GetStreamProgressRequest, resp *corepb.GetStreamProgressResponse) {
		if short.Load() {
			resp.Through = resp.Through[:len(resp.Through)-1]
		}
	}
	r.push(fiveStreams()...)
	err := w.SyncOnce(ctx)
	require.ErrorContains(t, err, "4 numbers for 5 streams")
	require.Zero(t, w.LocalSlices())

	short.Store(false)
	require.NoError(t, w.SyncOnce(ctx))
	r.tick(r.span())
	r.syncAll()
	short.Store(true)
	n, err := w.FlushOnce(ctx)
	require.ErrorContains(t, err, "4 numbers for 5 streams")
	require.Zero(t, n)
	require.Len(t, mustStore(t, w).Closed(0), 5, "and nothing was done with the runs")
	short.Store(false)
	n, err = w.FlushOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 5, n)
}

// ---- the check before a flush ----

// A flush reads the progress of the streams of the runs it is about to flush first, and does nothing if it cannot.
func TestAFailedReadOfTheProgressBeforeAFlushFlushesNothing(t *testing.T) {
	r := newRig(t, 1, nil)
	w := r.workers[0]
	spy := spied(w)
	r.push(fiveStreams()...)
	r.syncAll()
	r.tick(r.span())
	r.syncAll()
	spy.onRead = func(*corepb.GetStreamProgressRequest) error { return errors.New("injected GetStreamProgress failure") }

	n, err := w.FlushOnce(context.Background())
	require.ErrorContains(t, err, "injected GetStreamProgress failure")
	require.Zero(t, n)
	require.Empty(t, r.chunkLines(), "not a chunk is written")
	require.Len(t, mustStore(t, w).Closed(0), 5)
	require.Len(t, r.slicesOf(r.shards[0]), 1)

	spy.onRead = nil
	n, err = w.FlushOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 5, n)
}

// Another replica flushed some of the runs this one holds, and this one has not synced since: the runs are closed here, and the
// progress the core holds for their streams drops them before their lines are read, put or registered. What is left is flushed.
func TestAReplicaThatHoldsTheSlicesDropsTheRunsAnotherReplicaFlushed(t *testing.T) {
	r := newRig(t, 1, nil)
	ctx := context.Background()
	old := r.workers[0]
	puts := &countingBucket{Bucket: r.bucket}
	idx := &countingIndexer{IndexerClientApi: r.idx}
	b := r.addReplica(0, func(c *IngesterWorkerConfig) { c.Bucket = puts; c.Indexer = idx })
	r.push(fiveStreams()...)
	r.syncAll()
	require.NoError(t, b.SyncOnce(ctx)) // both hold the slice
	r.tick(r.span())
	r.syncAll()
	require.NoError(t, b.SyncOnce(ctx))

	// the old leader flushes two runs and stops
	var oldPuts atomic.Int32
	old.cfg.FlushBatch = 2
	old.cfg.Bucket = &hookBucket{Bucket: r.bucket, beforePut: func(string) error {
		if oldPuts.Add(1) > 2 {
			return errors.New("the old leader is gone")
		}
		return nil
	}}
	n, err := old.FlushOnce(ctx)
	require.Error(t, err)
	require.Equal(t, 2, n)
	flushedByOld, err := r.bucket.List(ctx, "chunks/")
	require.NoError(t, err)
	require.Len(t, flushedByOld, 2)

	spy := spied(b)
	n, err = b.FlushOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, n, "the other three")
	require.Equal(t, []int{5}, spy.readSizes(), "the progress of the five streams is read in one request")
	all, _ := r.bucket.List(ctx, "chunks/")
	require.Len(t, all, 5)
	var left []string
	for _, k := range all {
		if !contains(flushedByOld, k) {
			left = append(left, k)
		}
	}
	sort.Strings(left)
	require.Len(t, left, 3)
	require.Equal(t, left, puts.keys(), "this replica put the three chunks that were not there")
	require.Equal(t, left, puts.heads(), "and asked for no other: the two runs were dropped before they were read")
	require.EqualValues(t, 3, idx.added.Load(), "and registered no other")
	require.Empty(t, r.slicesOf(r.shards[0]), "the slice is finalized")
	require.Equal(t, 5, len(r.stored("t", anyApp, 0, 1<<62)))
}

// More runs than a batch: every closed run is flushed in one call, a batch at a time, and each batch reads the progress of its own
// streams.
func TestAFlushOfMoreRunsThanABatchFlushesEveryClosedRun(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.FlushBatch = 3 })
	w := r.workers[0]
	spy := spied(w)
	var its []item
	for i := 0; i < 8; i++ {
		its = append(its, item{"t", map[string]string{"app": fmt.Sprintf("s%d", i)}, []staging.Entry{se(int64(i), "line")}})
	}
	r.push(its...)
	r.syncAll()
	r.tick(r.span())
	r.syncAll()
	spy.forget()

	n, err := w.FlushOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 8, n, "all eight, in batches of 3, 3 and 2")
	require.Equal(t, []int{3, 3, 2}, spy.readSizes(), "each batch reads the progress of its own streams")
	require.Equal(t, []int{3, 3, 2}, spy.advanceSizes())
	require.Len(t, r.chunkLines(), 8)
	require.False(t, w.Unflushed())
	require.Empty(t, r.slicesOf(r.shards[0]))
	require.Equal(t, []string{"read", "advance", "read", "advance", "read", "advance", "finalize"}, spy.eventNames())

	n, err = w.FlushOnce(context.Background())
	require.NoError(t, err)
	require.Zero(t, n)
}

// A batch whose runs are all dropped by the progress does not end the flush: the next batch is taken, and it is read before it is
// flushed. The runs that come in when others are dropped are not flushed on a read that did not name their streams: here the core
// holds the progress of the first four streams, in order of ID, and only the last two are flushed.
func TestABatchThatIsAllDroppedDoesNotEndTheFlushAndTheNextOnesAreReadBeforeTheyAreFlushed(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.FlushBatch = 2 })
	ctx := context.Background()
	w := r.workers[0]
	spy := spied(w)
	var its []item
	for i := 0; i < 6; i++ {
		its = append(its, item{"t", map[string]string{"app": fmt.Sprintf("s%d", i)}, []staging.Entry{se(int64(i), "line")}})
	}
	r.push(its...)
	r.syncAll()
	sort.Slice(its, func(i, j int) bool { return streamID(its[i].labels) < streamID(its[j].labels) })
	// another replica has flushed the four with the smallest IDs: the runs of the first two batches
	var rows []*corepb.StreamThrough
	for _, it := range its[:4] {
		rows = append(rows, &corepb.StreamThrough{Tenant: "t", Id: uint64(streamID(it.labels)), Through: 1})
	}
	r.tick(r.span())
	r.syncAll() // the runs are closed on the next flush, and the progress is read only then
	_, err := r.ing.AdvanceStreams(ctx, &corepb.AdvanceStreamsRequest{Streams: rows}, r.shards[0].ID)
	require.NoError(t, err)
	spy.forget()

	n, err := w.FlushOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, n, "the two streams with the largest IDs")
	require.Equal(t, []int{2, 2, 2}, spy.readSizes(), "the batches are read in turn: the second is not flushed on the first's read")
	require.Equal(t, []int{2}, spy.advanceSizes(), "and only the last has anything to record")
	require.Len(t, r.chunkLines(), 2)
	require.Empty(t, r.slicesOf(r.shards[0]))
}

// ---- the runs of a stream and the progress of it ----

// The progress recorded for a stream is the end of its last run in the batch, and the runs of a stream that are cut into two batches
// are flushed in the order of the stream: the first batch holds its first runs, the second the rest. A progress that was recorded for
// a later run before an earlier one was flushed would make the next flush drop the earlier one as flushed, and its lines would be in
// no chunk; here the second batch fails to record, and the core holds the end of the first batch, nothing beyond.
func TestTheProgressOfAStreamIsTheEndOfTheRunsThatPrecedeItAllFlushed(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) {
		c.FlushBatch = 2
		c.ChunkTargetBytes = 500
		c.FlushMaxAge = 1000 * time.Second
	})
	ctx := context.Background()
	w := r.workers[0]
	spy := spied(w)
	x := map[string]string{"app": "x"}
	var pushed []string
	for i := 0; i < 6; i++ { // runs of two slices each: {1,2}, {3,4}, {5,6}
		line := fat("x", i)
		pushed = append(pushed, fmt.Sprintf("%d:%s", ts(int64(i)), line))
		r.push(item{"t", x, []staging.Entry{se(int64(i), line)}})
		r.syncAll()
	}
	st := mustStore(t, w)
	require.Len(t, st.Closed(0), 3)

	calls := 0
	spy.onAdvance = func(req *corepb.AdvanceStreamsRequest) error {
		calls++
		if calls == 2 {
			require.Equal(t, []uint64{4}, r.progressOf(0, x), "the core holds the end of the first two runs, which are flushed, and nothing beyond")
			return errors.New("injected AdvanceStreams failure")
		}
		return nil
	}
	n, err := w.FlushOnce(ctx)
	require.Error(t, err)
	require.Equal(t, 2, n, "the first batch: the runs {1,2} and {3,4}")
	require.Len(t, spy.advances, 2)
	require.Len(t, spy.advances[0].Streams, 1, "one entry for the stream, though it has two runs in the batch")
	require.EqualValues(t, 4, spy.advances[0].Streams[0].Through, "the end of the last of them")
	require.EqualValues(t, 6, spy.advances[1].Streams[0].Through)
	require.Equal(t, []localstore.Run{{Key: localstore.Key{Tenant: "t", ID: streamID(x)}, First: 5, Last: 6}}, st.Closed(0), "the run of the second batch is closed still")
	sl := r.slicesOf(r.shards[0])
	require.Len(t, sl, 2, "slices 1 to 4 are finalized, 5 and 6 are not")
	require.EqualValues(t, 5, sl[0].Seq)

	spy.onAdvance = nil
	n, err = w.FlushOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Empty(t, r.slicesOf(r.shards[0]))
	var got []string
	for _, es := range r.stored("t", eqm("app", "x"), 0, 1<<62) {
		got = append(got, sortedLines(es)...)
	}
	sort.Strings(pushed)
	require.Equal(t, pushed, got, "every line is in a chunk, once")
	require.Len(t, r.chunkLines(), 3)
}

// The progress of a stream is its highest run, whatever order the runs come in.
func TestTheProgressOfAStreamIsTheHighestEndOfItsRuns(t *testing.T) {
	r := newRig(t, 1, nil)
	w := r.workers[0]
	spy := spied(w)
	r.push(item{"t", map[string]string{"app": "a"}, []staging.Entry{se(0, "a")}})
	r.push(item{"t", map[string]string{"app": "b"}, []staging.Entry{se(0, "b")}})
	r.push(item{"t", map[string]string{"app": "a"}, []staging.Entry{se(0, "a")}})
	require.NoError(t, w.PollOnce(context.Background()))
	a, b := localstore.Key{Tenant: "t", ID: streamID(map[string]string{"app": "a"})}, localstore.Key{Tenant: "t", ID: streamID(map[string]string{"app": "b"})}
	err := w.recordProgress(context.Background(), []localstore.Run{{Key: a, First: 3, Last: 3}, {Key: b, First: 2, Last: 2}, {Key: a, First: 1, Last: 1}})
	require.NoError(t, err)
	require.Len(t, spy.advances, 1)
	require.Equal(t, []*corepb.StreamThrough{
		{Tenant: "t", Id: uint64(a.ID), Through: 3},
		{Tenant: "t", Id: uint64(b.ID), Through: 2},
	}, spy.advances[0].Streams, "in the order the streams come, each with its highest")
	require.NoError(t, w.recordProgress(context.Background(), nil))
	require.Len(t, spy.advances, 1, "a flush with no run asks nothing of the core")
}

// ---- the floor: the core's progress and its finalized prefix ----

// listedSeqs is the numbers of the slices the core of the first shard lists.
func (r *rig) listedSeqs() []uint64 {
	var out []uint64
	for _, s := range r.slicesOf(r.shards[0]) {
		out = append(out, s.Seq)
	}
	return out
}

// Where a stream starts is the larger of two things the core says: the progress of the stream, and the finalized prefix as of the
// same read. A leader that finalizes slices between a replica's listing and its read of the progress deletes the rows that the
// prefix reaches, and the progress of a stream whose lines are in them is 0 although they are flushed: starting a run at the first
// line the replica lists would begin it in the middle of one that was flushed. The core here says what it would say then.
func TestAStreamStartsAtTheLargerOfItsProgressAndTheFinalizedPrefix(t *testing.T) {
	r := newRig(t, 1, nil)
	ctx := context.Background()
	w := r.workers[0]
	spy := spied(w)
	pb := private(w)
	names := map[string]map[string]string{}
	for _, n := range []string{"a", "b", "c", "d", "e"} {
		names[n] = map[string]string{"app": n}
	}
	// a: slices 1, 2: all of it is in the finalized prefix, and its row is gone. b: slice 4. c: slices 2 and 4. d: slices 4, 5 and 6, and
	// the core holds 5 for it. e: slice 3, the last of the prefix.
	plan := [][]string{{"a"}, {"a", "c"}, {"e"}, {"b", "c", "d"}, {"d"}, {"d"}}
	spy.reply = func(req *corepb.GetStreamProgressRequest, resp *corepb.GetStreamProgressResponse) {
		resp.Finalized = 3
		for i, s := range req.Streams {
			resp.Through[i] = 0
			if s.Id == uint64(streamID(names["d"])) {
				resp.Through[i] = 5
			}
		}
	}
	for i, in := range plan {
		var its []item
		for _, n := range in {
			its = append(its, item{"t", names[n], []staging.Entry{se(int64(i), fmt.Sprintf("%s in slice %d", n, i+1))}})
		}
		r.push(its...)
		require.NoError(t, w.SyncOnce(ctx))
	}
	st := mustStore(t, w)
	first, ok := st.FirstUnflushedSeq()
	require.True(t, ok)
	require.EqualValues(t, 4, first, "nothing at or below the finalized prefix, 3, starts a run")

	r.tick(r.span())
	require.NoError(t, w.SyncOnce(ctx))
	want := map[ids.StreamID][][2]uint64{
		streamID(names["b"]): {{4, 4}},
		streamID(names["c"]): {{4, 4}}, // its line in slice 2 is flushed
		streamID(names["d"]): {{6, 6}}, // the core holds 5 for it: that is past the prefix
	}
	require.Equal(t, want, closedRuns(t, w, pb))
	n, err := w.FlushOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	var lines []string
	for _, data := range pb.written(t) {
		es, err := chunk.Read(ctx, data, 0, 1<<62)
		require.NoError(t, err)
		for _, e := range es {
			lines = append(lines, e.Line)
		}
	}
	sort.Strings(lines)
	require.Equal(t, []string{"b in slice 4", "c in slice 4", "d in slice 6"}, lines, "and only those lines are in chunks")
	got := r.recent("t", anyApp, 0, 1<<62)
	require.Len(t, got[`{app="a"}`], 2, "the lines below the floor are on the disk and are read all the same")
}

// The same number is used when the progress is read before a flush: a run that ends at or below the finalized prefix is flushed,
// and is dropped, though the core holds no row for its stream any more. A run that ends beyond is kept, whole.
func TestARunThatEndsInTheFinalizedPrefixIsDroppedBeforeAFlushWhateverTheRowSays(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) {
		c.ChunkTargetBytes = 500
		c.FlushMaxAge = 1000 * time.Second
	})
	ctx := context.Background()
	w := r.workers[0]
	spy := spied(w)
	var finalized, through atomic.Uint64
	spy.reply = func(req *corepb.GetStreamProgressRequest, resp *corepb.GetStreamProgressResponse) {
		resp.Finalized = finalized.Load()
		for i := range resp.Through {
			resp.Through[i] = through.Load()
		}
	}
	f, g := map[string]string{"app": "f"}, map[string]string{"app": "g"}
	r.push(item{"t", f, []staging.Entry{se(0, fat("f", 1))}})
	r.syncAll()
	r.push(item{"t", f, []staging.Entry{se(1, fat("f", 2))}}, item{"t", g, []staging.Entry{se(1, fat("g", 1))}})
	r.syncAll()
	r.push(item{"t", g, []staging.Entry{se(2, fat("g", 2))}})
	r.syncAll()
	st := mustStore(t, w)
	require.Equal(t, []localstore.Run{
		{Key: localstore.Key{Tenant: "t", ID: streamID(f)}, First: 1, Last: 2},
		{Key: localstore.Key{Tenant: "t", ID: streamID(g)}, First: 2, Last: 3},
	}, sortRuns(st.Closed(0)), "f has a run in slices 1 and 2, g in slices 2 and 3")

	finalized.Store(2) // the leader finalized slices 1 and 2 since: the run of f is flushed, and the run of g reaches beyond it
	n, err := w.FlushOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n, "g's run is flushed, f's is dropped")
	chunks := r.chunkLines()
	require.Len(t, chunks, 1)
	for _, ls := range chunks {
		require.Equal(t, []string{fat("g", 1), fat("g", 2)}, ls, "in whole: the lines of g in slices 2 and 3")
	}

	// and the row says it too, when it is larger
	r.push(item{"t", f, []staging.Entry{se(3, fat("f", 3))}})
	r.syncAll()
	r.push(item{"t", f, []staging.Entry{se(4, fat("f", 4))}})
	r.syncAll()
	finalized.Store(0)
	through.Store(5)
	n, err = w.FlushOnce(ctx)
	require.NoError(t, err)
	require.Zero(t, n, "the run of f in slices 4 and 5 is flushed according to the core: the row says 5")
	require.Len(t, r.chunkLines(), 1)
}

func sortRuns(rs []localstore.Run) []localstore.Run {
	sort.Slice(rs, func(i, j int) bool {
		if rs[i].Key.ID != rs[j].Key.ID {
			return rs[i].Key.ID < rs[j].Key.ID
		}
		return rs[i].First < rs[j].First
	})
	return rs
}

// The race with a real core. A replica lists the slices 1, 2 and 3, and while it does the leader flushes and finalizes slices 1 and 2,
// whose runs are one stream's: the core deletes the row of the stream, since the prefix has reached it. The replica then reads the
// progress of the stream, which has no row, and must not take it for a stream that has flushed nothing: its lines in slices 1 and 2 are
// below the prefix, and its run starts at slice 3, the same one every other replica cuts.
func TestAReplicaThatListsTheSlicesBeforeTheLeaderFinalizesThemStillStartsTheStreamAfterThem(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) {
		c.ChunkTargetBytes = 500
		c.FlushMaxAge = 1000 * time.Second
	})
	ctx := context.Background()
	leader := r.workers[0]
	b, pb := r.privateReplica(nil)
	spy := spied(b)
	x := map[string]string{"app": "x"}
	for i := 0; i < 3; i++ {
		r.push(item{"t", x, []staging.Entry{se(int64(i), fat("x", i))}})
		require.NoError(t, leader.SyncOnce(ctx))
	}
	spy.afterList = func() {
		n, err := leader.FlushOnce(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, n, "the leader flushes the run of slices 1 and 2")
	}
	require.NoError(t, b.SyncOnce(ctx))
	require.Equal(t, []uint64{3}, r.listedSeqs(), "the leader finalized slices 1 and 2 while the replica was listing them")
	require.Equal(t, 3, b.LocalSlices(), "and the replica holds the three it listed")
	require.Equal(t, []uint64{0}, r.progressOf(0, x), "the core has no row for the stream any more")
	first, ok := mustStore(t, b).FirstUnflushedSeq()
	require.True(t, ok)
	require.EqualValues(t, 3, first, "so the replica's first run is in slice 3, and not in the middle of the one that was flushed")

	r.tick(2000 * time.Second)
	require.NoError(t, leader.SyncOnce(ctx))
	require.NoError(t, b.SyncOnce(ctx))
	want := map[ids.StreamID][][2]uint64{streamID(x): {{3, 3}}}
	require.Equal(t, want, closedRuns(t, b, pb))
}

// ---- a short list of the parameters ----

// FlushWindow is 12 h, the Indexer's window, when the configuration says nothing, and a run is cut at the end of it. The test has
// a FlushMaxAge of 14 h and a stream first seen 10,000 s into the clock of the rig, which is 36,800 s into a window: the window ends
// at 49,600 s, 14 h would be 60,400 s, and a window of 6 h or 24 h would end somewhere else.
func TestTheWindowOfARunIsTheIndexerWindowByDefault(t *testing.T) {
	require.Equal(t, ids.WindowSize, NewIngesterWorker(IngesterWorkerConfig{}).cfg.FlushWindow)

	r := newRig(t, 1, func(c *IngesterWorkerConfig) {
		c.FlushWindow = 0
		c.FlushMaxAge = 14 * time.Hour
	})
	require.Equal(t, ids.WindowSize, r.workers[0].cfg.FlushWindow)
	r.at(10000 * time.Second)
	r.push(item{"t", map[string]string{"a": "1"}, []staging.Entry{se(0, "x")}})
	r.syncAll()
	require.Zero(t, r.advance(39600*time.Second-1), "1 ns before the end of the window")
	require.Equal(t, 1, r.advance(1), "at the end of the window, though the run is 11 h old and may be 14 h")
}

// A run is cut at the end of its window though FlushMaxAge is longer, and a FlushMaxAge that does not divide the window leaves runs
// that are cut short by it. Windows of 100 s, from the start of the clock, and a FlushMaxAge of 70 s: a run first seen at 0 s ends
// at 70 s; the next, first seen at 80 s, ends at 100 s (and not 150 s), with the line at 95 s and without the one adopted at exactly
// 100 s, which starts another that ends at 170 s.
func TestARunIsCutAtTheEndOfItsWindowAndFlushMaxAgeNeedNotDivideIt(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) {
		c.FlushWindow = 100 * time.Second
		c.FlushMaxAge = 70 * time.Second
	})
	x := map[string]string{"app": "x"}
	line := func(at int64, l string) item { return item{"t", x, []staging.Entry{se(at, l)}} }

	r.push(line(0, "p0")) // adopted at 0 s
	r.syncAll()
	require.Zero(t, r.advance(70*time.Second-1))
	require.Equal(t, 1, r.advance(1), "70 s: the first run")

	r.tick(10 * time.Second)
	r.push(line(80, "p1")) // adopted at 80 s
	r.syncAll()
	r.tick(15 * time.Second)
	r.push(line(95, "p2")) // 95 s
	r.syncAll()
	require.Zero(t, r.flushOnce())
	require.Zero(t, r.advance(5*time.Second-1), "1 ns before the end of the window")
	r.tick(1)
	r.push(line(100, "p3")) // adopted at 100 s: the window of the run is over
	r.syncAll()
	require.Equal(t, 1, r.flushOnce(), "100 s: the run of 80 s, cut at the end of its window, 50 s before its age is over")

	r.tick(30 * time.Second)
	r.push(line(130, "p4")) // 130 s
	r.syncAll()
	require.Zero(t, r.flushOnce())
	require.Zero(t, r.advance(40*time.Second-1))
	require.Equal(t, 1, r.advance(1), "170 s: the run of 100 s, 70 s later")

	got := r.chunkLines()
	var all [][]string
	for _, ls := range got {
		all = append(all, ls)
	}
	sort.Slice(all, func(i, j int) bool { return all[i][0] < all[j][0] })
	require.Equal(t, [][]string{{"p0"}, {"p1", "p2"}, {"p3", "p4"}}, all, "three chunks, and none has lines of two windows")
	require.Empty(t, r.slicesOf(r.shards[0]))
}

// ---- more streams than a request holds ----

// bigObject is a staging object with a line for each of n streams of tenant "t", whose labels the worker is given so that it asks no
// IdService, adopted by the core as one slice. It returns the keys of the streams in the order they decode in.
func (r *rig) bigObject(w *IngesterWorker, n int) []localstore.Key {
	r.t.Helper()
	ctx := context.Background()
	b := staging.NewBuilder(r.bits)
	for i := 0; i < n; i++ {
		id := ids.StreamID(1_000_000 + i)
		_, canon := ids.Canonical(map[string]string{"n": strconv.Itoa(i)})
		w.labels[labelKey{"t", id}] = parsedLabels{canon: canon}
		b.Add("t", id, sharding.ByStream("t", id, 32), []staging.Entry{se(int64(i%100), "x")})
	}
	obj, err := b.Finish()
	require.NoError(r.t, err)
	path := "staging/big.cpb"
	require.NoError(r.t, r.bucket.Put(ctx, path, obj.Data))
	g := obj.Groups
	_, err = r.ing.AdoptSlices(ctx, &corepb.AdoptSlicesRequest{Slices: []*corepb.StagedSlice{{
		Path: path, Offset: g[0].Offset, Length: g[len(g)-1].Offset + g[len(g)-1].Length - g[0].Offset, KeyLo: 0, KeyHi: 1<<32 - 1}}}, r.shards[0].ID)
	require.NoError(r.t, err)
	raw, err := r.bucket.GetRange(ctx, path, g[0].Offset, g[len(g)-1].Offset+g[len(g)-1].Length-g[0].Offset)
	require.NoError(r.t, err)
	data, err := staging.Decode(raw)
	require.NoError(r.t, err)
	require.Len(r.t, data, n)
	keys := make([]localstore.Key, n)
	for i, sd := range data {
		keys[i] = localstore.Key{Tenant: sd.Tenant, ID: sd.ID}
	}
	return keys
}

// More streams than a request holds. The progress of the streams of a slice is read in requests of at most MaxBatch, and each stream
// gets the number that is its own, across the edges of the requests: the streams at the ends of the slice, and either side of the
// first edge, have a row in the core and start no run. The flush that follows reads the progress of the streams of its batch in
// requests of at most MaxBatch too, and records it in as many: every stream is in one of them, once.
func TestTheProgressOfMoreThanMaxBatchStreamsIsReadAndRecordedInSeveralRequests(t *testing.T) {
	const n = corepb.MaxBatch + 7
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.ChunkTargetBytes = 1; c.FlushBatch = 2 * corepb.MaxBatch })
	ctx := context.Background()
	w := r.workers[0]
	spy := spied(w)
	keys := r.bigObject(w, n)
	flushed := []int{0, corepb.MaxBatch - 1, corepb.MaxBatch, n - 1}
	var rows []*corepb.StreamThrough
	for _, i := range flushed {
		rows = append(rows, &corepb.StreamThrough{Tenant: "t", Id: uint64(keys[i].ID), Through: 1})
	}
	_, err := r.ing.AdvanceStreams(ctx, &corepb.AdvanceStreamsRequest{Streams: rows}, r.shards[0].ID)
	require.NoError(t, err)

	require.NoError(t, w.SyncOnce(ctx))
	require.Equal(t, []int{corepb.MaxBatch, 7}, spy.readSizes(), "the progress of the streams of the slice, in two requests")
	st := mustStore(t, w)
	closed := st.Closed(0)
	require.Len(t, closed, n-len(flushed), "a run for each stream but the four whose rows are in the core: each of them was seeded with its own")
	have := map[ids.StreamID]bool{}
	for _, run := range closed {
		have[run.Key.ID] = true
	}
	for _, i := range flushed {
		require.False(t, have[keys[i].ID], "stream %d", i)
	}

	spy.forget()
	done, err := w.FlushOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, n-len(flushed), done)
	left := n - len(flushed)
	require.Equal(t, []int{corepb.MaxBatch, left - corepb.MaxBatch}, spy.readSizes(), "the progress of the streams of the batch, in two requests")
	// recorded in requests of at most MaxAdvanceStreams, which is what an update of the core takes
	var wantAdvances []int
	for rest := left; rest > 0; rest -= min(rest, corepb.MaxAdvanceStreams) {
		wantAdvances = append(wantAdvances, min(rest, corepb.MaxAdvanceStreams))
	}
	require.Equal(t, wantAdvances, spy.advanceSizes(), "and recorded in requests of what an update takes")
	// the slice is finalized by the first call, which deletes the first MaxRowsDeleted of the rows of the streams, and the same seq again
	// deletes the next ones until a call deletes fewer
	wantEvents := []string{"read", "read"}
	for range wantAdvances {
		wantEvents = append(wantEvents, "advance")
	}
	for range (left + corepb.MaxRowsDeleted) / corepb.MaxRowsDeleted {
		wantEvents = append(wantEvents, "finalize")
	}
	require.Equal(t, wantEvents, spy.eventNames(), "the rows of the streams are deleted MaxRowsDeleted at a time")
	seen := map[uint64]int{}
	for _, req := range spy.advances {
		for _, s := range req.Streams {
			seen[s.Id]++
			require.EqualValues(t, 1, s.Through)
		}
	}
	require.Len(t, seen, left)
	for _, run := range closed {
		require.Equal(t, 1, seen[uint64(run.Key.ID)])
	}
	require.Empty(t, st.Closed(0))
	require.Empty(t, r.slicesOf(r.shards[0]))
}

// The lines of a run that the progress dropped stay on the disk for the retain period, counted from the clock of the core at the time
// it dropped them, as those of a run that this replica flushed do: a reader of the Indexer that is a little behind may need them.
func TestTheLinesOfARunDroppedByTheProgressStayOnTheDiskForTheRetainPeriod(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.LocalRetain = time.Minute })
	ctx := context.Background()
	leader := r.workers[0]
	b := r.addReplica(0, nil)
	r.push(fiveStreams()...)
	r.syncAll()
	require.NoError(t, b.SyncOnce(ctx))
	r.tick(r.span())
	r.syncAll()
	require.NoError(t, b.SyncOnce(ctx))
	n, err := leader.FlushOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 5, n)

	n, err = b.FlushOnce(ctx)
	require.NoError(t, err)
	require.Zero(t, n, "the second replica drops the five runs: they are flushed")
	st := mustStore(t, b)
	for i := 0; i < 3; i++ {
		require.NoError(t, b.SyncOnce(ctx))
	}
	require.Equal(t, 5, st.Stats().Streams, "their lines are on the disk still: the retain period has not passed on the clock of the core")

	r.tick(2 * time.Minute)
	for i := 0; i < 3; i++ {
		require.NoError(t, b.SyncOnce(ctx))
	}
	require.Zero(t, st.Stats().Streams, "and are gone when it has")
}

// Two tenants can have a stream with the same labels, and the same stream ID: the progress is of the stream of a tenant. The
// requests name both, each with the end of its own run, and the runs of both are flushed.
func TestTheSameStreamOfTwoTenantsHasItsOwnProgress(t *testing.T) {
	r := newRig(t, 1, nil)
	ctx := context.Background()
	w := r.workers[0]
	spy := spied(w)
	x := map[string]string{"app": "x"}
	r.push(item{"t", x, []staging.Entry{se(0, "t one")}}, item{"u", x, []staging.Entry{se(0, "u one")}})
	r.syncAll()
	r.push(item{"t", x, []staging.Entry{se(1, "t two")}})
	r.syncAll()
	r.tick(r.span())
	r.syncAll()
	spy.forget()

	n, err := w.FlushOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, n, "a run for each tenant's stream")
	require.Equal(t, []int{2}, spy.readSizes(), "the progress of both is read")
	require.Len(t, spy.advances, 1)
	got := map[string]uint64{}
	for _, s := range spy.advances[0].Streams {
		require.EqualValues(t, streamID(x), s.Id)
		got[s.Tenant] = s.Through
	}
	require.Equal(t, map[string]uint64{"t": 2, "u": 1}, got, "each with the end of its own run")
}
