package workers

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"sort"
	"strconv"
	"strings"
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
	"github.com/spiridonov/cowboy/pkg/objstore"
	"github.com/spiridonov/cowboy/pkg/staging"
)

// ---- helpers for the tests of what replicas derive from the core ----

// privateBucket reads the staging objects from the rig's bucket, and keeps the chunks that one replica writes in a place of its own.
// What is in it is what that replica writes, whatever the other replicas did before it: with a shared bucket the second replica to
// flush would find the first one's objects and put nothing.
type privateBucket struct {
	objstore.Bucket // the staging objects
	chunks          *objstore.Memory
	failPuts        atomic.Bool
}

func (p *privateBucket) Put(ctx context.Context, key string, data []byte) error {
	if p.failPuts.Load() {
		return errors.New("injected put failure")
	}
	return p.chunks.Put(ctx, key, data)
}

func (p *privateBucket) Size(ctx context.Context, key string) (int64, error) {
	return p.chunks.Size(ctx, key)
}

func (p *privateBucket) Get(ctx context.Context, key string) ([]byte, error) {
	return p.chunks.Get(ctx, key)
}

func (p *privateBucket) List(ctx context.Context, prefix string) ([]string, error) {
	return p.chunks.List(ctx, prefix)
}

// written is every chunk the replica put, by key.
func (p *privateBucket) written(t *testing.T) map[string][]byte {
	t.Helper()
	keys, err := p.chunks.List(context.Background(), "chunks/")
	require.NoError(t, err)
	out := map[string][]byte{}
	for _, k := range keys {
		data, err := p.chunks.Get(context.Background(), k)
		require.NoError(t, err)
		out[k] = data
	}
	return out
}

// private makes the worker write its chunks to a bucket of its own.
func private(w *IngesterWorker) *privateBucket {
	pb := &privateBucket{Bucket: w.cfg.Bucket, chunks: objstore.NewMemory()}
	w.cfg.Bucket = pb
	return pb
}

// privateReplica is a replica of the first shard that writes its chunks to a bucket of its own. failGet makes the download of the
// staging objects it names fail.
func (r *rig) privateReplica(failGet func(key string) bool) (*IngesterWorker, *privateBucket) {
	r.t.Helper()
	w := r.addReplica(0, func(c *IngesterWorkerConfig) {
		c.Bucket = r.bucket
		if failGet != nil {
			c.Bucket = &failGetBucket{Bucket: r.bucket, fail: failGet}
		}
	})
	return w, private(w)
}

// streamID is the ID of a stream of the tests' tenant "t".
func streamID(labels map[string]string) ids.StreamID {
	_, canon := ids.Canonical(labels)
	return ids.Hash(canon)
}

// closedRuns flushes with an object store that fails, and returns the runs the worker has closed and could not flush: by stream, the
// first and the last slice of each. It is how a test sees the runs a replica cuts.
func closedRuns(t *testing.T, w *IngesterWorker, pb *privateBucket) map[ids.StreamID][][2]uint64 {
	t.Helper()
	pb.failPuts.Store(true)
	defer pb.failPuts.Store(false)
	_, err := w.FlushOnce(context.Background())
	require.Error(t, err)
	out := map[ids.StreamID][][2]uint64{}
	for _, run := range mustStore(t, w).Closed(0) {
		out[run.Key.ID] = append(out[run.Key.ID], [2]uint64{run.First, run.Last})
	}
	return out
}

func mustStore(t *testing.T, w *IngesterWorker) *localstore.Store {
	t.Helper()
	st, err := w.localStore()
	require.NoError(t, err)
	return st
}

// isolated is a client of the Ingester that never delivers AdvanceStreams or FinalizeThrough to the core, and says it did: the
// replica that uses it records no progress and finalizes nothing, so another replica that flushes the same runs finds nothing flushed
// (and no finalized prefix that says so) and does all of it itself, and a test can compare what each of them writes. The rest, the
// reads of the progress included, goes to the core.
type isolated struct{ coreapis.IngesterClientApi }

func (isolated) AdvanceStreams(context.Context, *corepb.AdvanceStreamsRequest, string, ...mrpc.CallOption) (*corepb.AdvanceStreamsResponse, error) {
	return &corepb.AdvanceStreamsResponse{}, nil
}

func (isolated) FinalizeThrough(context.Context, *corepb.FinalizeThroughRequest, string, ...mrpc.CallOption) (*corepb.FinalizeThroughResponse, error) {
	return &corepb.FinalizeThroughResponse{}, nil
}

// isolate makes the replicas flush on their own: none of them tells the core anything of its flush.
func isolate(ws ...*IngesterWorker) {
	for _, w := range ws {
		w.cfg.Ingester = isolated{w.cfg.Ingester}
	}
}

func workerClock(w *IngesterWorker) int64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.clock
}

// fat is a line of about 400 bytes, so that two of them in a stream are a run of 500 bytes.
func fat(tag string, i int) string {
	return fmt.Sprintf("%s %d %s", tag, i, noise(400, fmt.Sprintf("%s%d", tag, i)))
}

// entriesIn is how many lines the chunks hold.
func entriesIn(t *testing.T, m map[string][]byte) int {
	t.Helper()
	n := 0
	for _, data := range m {
		es, err := chunk.Read(context.Background(), data, 0, 1<<62)
		require.NoError(t, err)
		n += len(es)
	}
	return n
}

// chunkKeyOf is the key of the one chunk that the lines of a stream make: what a run is written as, whoever writes it.
func chunkKeyOf(t *testing.T, labels map[string]string, lines []chunk.Entry) string {
	t.Helper()
	cs, err := chunk.Build(lines, chunk.TargetBytes)
	require.NoError(t, err)
	require.Len(t, cs, 1)
	return chunk.Key("t", streamID(labels), cs[0].Ref())
}

// ---- the finalize race ----

// A slice that finishes downloading while the worker works out how far it may finalize must not be finalized: its lines are not
// flushed. The sync and the flush run at the same time, and a slice enters the held slices after its lines are in the store, so the
// worker has to look at the held slices before it looks at what is unflushed, not after.
func TestASliceDownloadedWhileFinalizingIsNotFinalized(t *testing.T) {
	r := newRig(t, 1, nil)
	w := r.workers[0]
	ctx := context.Background()

	r.push(fiveStreams()...)
	require.Positive(t, r.settle()) // slice 1 is flushed and finalized: nothing is unflushed any more

	r.push(fiveStreams()...) // slice 2
	require.NoError(t, w.PollOnce(ctx))
	sl, err := r.ing.ListSlices(ctx, &corepb.ListSlicesRequest{}, r.shards[0].ID)
	require.NoError(t, err)
	require.Len(t, sl.Slices, 1)
	info := sl.Slices[0]
	st := mustStore(t, w)

	// a sync has listed slice 2 and is about to finish downloading it. Hold the lock of the held slices, so that finalizeThrough can
	// only get as far as reading them, and let the download finish while it waits there: the lines go into the store first, then the
	// slice into the held ones.
	w.mu.Lock()
	w.listed = []sliceMeta{{seq: info.Seq, adoptedAt: info.AdoptedAt}}
	done := make(chan error, 1)
	go func() { done <- w.finalizeThrough(ctx, st) }()
	time.Sleep(150 * time.Millisecond) // had it read the store first, it would have done that by now, and found nothing unflushed
	require.NoError(t, st.Append(localstore.Key{Tenant: "t", ID: 12345}, info.Seq, info.AdoptedAt, []chunk.Entry{{Ts: ts(5), Line: "a line of slice 2"}}))
	w.slices[info.Seq] = &localSlice{}
	w.recountHeld()
	w.mu.Unlock()
	require.NoError(t, <-done)

	require.True(t, st.Unflushed(), "the lines of slice 2 are in the store and not flushed")
	sl, err = r.ing.ListSlices(ctx, &corepb.ListSlicesRequest{}, r.shards[0].ID)
	require.NoError(t, err)
	require.Len(t, sl.Slices, 1, "so slice 2 must still be listed: it is not finalized")
}

// ---- replicas that hold the same slices derive the same runs ----

// Replicas that synced at different times, one slice after another and all at once, hold the same lines. This is what every
// replica derives from the core: the slices it lists and the bytes they point at.
func TestReplicasThatSyncedAtDifferentTimesHoldTheSameLines(t *testing.T) {
	r := newRig(t, 1, nil)
	a := r.workers[0]
	b := r.addReplica(0, nil)
	ctx := context.Background()
	for i := 0; i < 4; i++ {
		var its []item
		for s := 0; s < 6; s++ {
			its = append(its, item{"t", map[string]string{"app": fmt.Sprintf("s%d", s)}, []staging.Entry{se(int64(i*10+s), fmt.Sprintf("push %d stream %d", i, s))}})
		}
		r.push(its...)
		require.NoError(t, a.SyncOnce(ctx)) // the first replica follows every push
	}
	require.NoError(t, b.SyncOnce(ctx)) // the second one comes up at the end and takes everything at once

	read := func(w *IngesterWorker) map[string][]string {
		res, err := w.Query(ctx, "t", anyApp, 0, 1<<62)
		require.NoError(t, err)
		out := map[string][]string{}
		for _, s := range res {
			out[s.Labels] = sortedLines(s.Entries)
		}
		return out
	}
	require.Len(t, read(a), 6)
	require.Equal(t, read(a), read(b), "the same lines in every stream")
	fa, oka := mustStore(t, a).FirstUnflushedSeq()
	fb, okb := mustStore(t, b).FirstUnflushedSeq()
	require.Equal(t, oka, okb)
	require.Equal(t, fa, fb, "and the same first unflushed slice")
	require.Equal(t, a.LocalSlices(), b.LocalSlices())
}

// Whether a run is closed, and what is in it, depends on when its slices were adopted, which the core says and every replica reads
// the same, and on the clock of the core, and not on when this replica downloaded them. A replica that is rebuilt, or that takes
// over as the leader, flushes at the same time as the others and writes the same chunks, however late it comes and whatever
// went wrong when it downloaded. Three replicas of one shard: one follows every push, one comes up at the end and takes everything
// at once, and one fails to download a slice and tries again. The runs they close are the same, and so are the chunks they write
// (they record no progress here, or the first to flush would leave nothing to the others).
func TestReplicasThatSyncAtDifferentTimesCloseTheSameRunsAndWriteTheSameChunks(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.ChunkTargetBytes = 500 })
	ctx := context.Background()
	a := r.workers[0]
	isolate(a)
	pa := private(a)
	b, pb := r.privateReplica(nil)
	var failing atomic.Bool
	failing.Store(true)
	c, pc := r.privateReplica(func(key string) bool { return failing.Load() && key == "staging/3.cpb" })

	thin := map[string]string{"app": "thin"}
	thick := map[string]string{"app": "thick"}
	// a run lasts 10 s from its first line: slices 1 to 3 are in the first run of the thin stream, 4 and 5 in the second
	for i, at := range []time.Duration{0, 3 * time.Second, 6 * time.Second, 12 * time.Second, 15 * time.Second} {
		r.at(at)
		r.push(item{"t", thin, []staging.Entry{se(int64(i), fmt.Sprintf("thin %d", i))}}, item{"t", thick, []staging.Entry{se(int64(i), fat("thick", i))}})
		require.NoError(t, a.SyncOnce(ctx))
	}
	r.at(25 * time.Second) // every run is over
	require.NoError(t, a.SyncOnce(ctx))
	require.NoError(t, b.SyncOnce(ctx)) // all five slices at once
	require.Error(t, c.SyncOnce(ctx), "slice 3 cannot be downloaded")
	require.Equal(t, 2, c.LocalSlices(), "it holds the two before it")
	failing.Store(false)
	require.NoError(t, c.SyncOnce(ctx), "and gets the rest the second time")
	require.Equal(t, 5, c.LocalSlices())

	// The thin stream is first seen at 0 s, so its first run ends at 10 s, and the line at 12 s starts the next. The thick one is cut
	// when it holds 500 bytes, after two lines, and its third run is first seen at 6 s: it ends at 16 s, with slice 4, which is the
	// second line of it; the last is alone, from 15 s to 25 s.
	want := map[ids.StreamID][][2]uint64{
		streamID(thin):  {{1, 3}, {4, 5}},
		streamID(thick): {{1, 2}, {3, 4}, {5, 5}},
	}
	require.Equal(t, want, closedRuns(t, a, pa))
	require.Equal(t, want, closedRuns(t, b, pb), "the replica that came up at the end")
	require.Equal(t, want, closedRuns(t, c, pc), "the replica that failed once")

	for _, w := range []*IngesterWorker{a, b, c} {
		n, err := w.FlushOnce(ctx)
		require.NoError(t, err)
		require.Equal(t, 5, n)
	}
	chunksA := pa.written(t)
	require.Len(t, chunksA, 5, "a chunk for each run")
	require.Equal(t, 10, entriesIn(t, chunksA), "with every line once")
	require.Equal(t, chunksA, pb.written(t), "the same keys, and the same bytes")
	require.Equal(t, chunksA, pc.written(t))
	require.Len(t, r.slicesOf(r.shards[0]), 5, "nothing of the flushes reached the core")
}

// A replica that starts after the leader finalized part of the backlog holds only the slices the core still lists, with an empty store.
// It reads the progress of the streams from the core, starts each at the end of its last flushed run, and so cuts the same runs from
// them as the replica that has held everything from the start, and writes no chunk of a run that was flushed. The finalized prefix
// need not be a place between runs: here it ends inside two runs that were flushed, a thick stream's, which ends in a slice that is
// still listed, and a sparse stream's, which is in slices 1 and 3 and not in 2, and the new replica skips what is left of them.
func TestANewReplicaThatStartsAfterTheLeaderFinalizedPartOfTheBacklogCutsTheSameRuns(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.ChunkTargetBytes = 500 })
	ctx := context.Background()
	a := r.workers[0]
	pa := private(a)
	thin := map[string]string{"app": "thin"}
	thick := map[string]string{"app": "thick"}
	sparse := map[string]string{"app": "sparse"}

	// A run lasts 10 s from its first line. Slices 1 to 3 are adopted at 0, 2 and 4 s: thin and sparse are first seen at 0 s, and their
	// first runs end at 10 s with slice 3; the thick stream is cut by size, after two lines.
	pushes := []struct {
		at     time.Duration
		sparse bool
	}{{0, true}, {2 * time.Second, false}, {4 * time.Second, true}, {12 * time.Second, true}, {14 * time.Second, false}, {16 * time.Second, true}}
	push := func(i int) {
		p := pushes[i]
		r.at(p.at)
		its := []item{
			{"t", thin, []staging.Entry{se(int64(i), fmt.Sprintf("thin %d", i))}},
			{"t", thick, []staging.Entry{se(int64(i), fat("thick", i))}},
		}
		if p.sparse {
			its = append(its, item{"t", sparse, []staging.Entry{se(int64(i), fmt.Sprintf("sparse %d", i))}})
		}
		r.push(its...)
		require.NoError(t, a.SyncOnce(ctx))
	}
	for i := 0; i < 3; i++ {
		push(i)
	}

	// 10 s: the first runs of thin and sparse are over, and the thick stream's first run is closed by its size. The leader flushes those
	// three, and finalizes slices 1 and 2: the thick stream's next run begins in slice 3, which it has not finished.
	r.at(10 * time.Second)
	require.NoError(t, a.SyncOnce(ctx))
	n, err := a.FlushOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, n, "thin and sparse, a run each, and the first run of the thick stream")
	var seqs []uint64
	for _, s := range r.slicesOf(r.shards[0]) {
		seqs = append(seqs, s.Seq)
	}
	require.Equal(t, []uint64{3}, seqs, "slices 1 and 2 are finalized")
	require.Equal(t, []uint64{3, 0, 3}, r.progressOf(0, thin, thick, sparse),
		"the thin and the sparse run end in slice 3, which is not finalized; the thick one ends in slice 2, which is, and its row is gone")
	firstPhase := pa.written(t)
	require.Len(t, firstPhase, 3)

	for i := 3; i < 6; i++ {
		push(i)
	}
	// a replica comes up, with nothing on disk, and the core lists slices 3 to 6 only
	d, pd := r.privateReplica(nil)
	require.NoError(t, d.SyncOnce(ctx))
	require.Equal(t, 4, d.LocalSlices(), "only the slices the core lists")
	seqs = nil
	for _, s := range r.slicesOf(r.shards[0]) {
		seqs = append(seqs, s.Seq)
	}
	require.Equal(t, []uint64{3, 4, 5, 6}, seqs)

	r.at(30 * time.Second) // every run is over
	require.NoError(t, a.SyncOnce(ctx))
	require.NoError(t, d.SyncOnce(ctx))
	want := map[ids.StreamID][][2]uint64{
		streamID(thin):   {{4, 6}},         // slice 3, in the run that was flushed, is not in a run
		streamID(sparse): {{4, 6}},         // spans slice 5, which it is not in
		streamID(thick):  {{3, 4}, {5, 6}}, // the thick stream starts again at slice 3, where its flushed run ended, at 2
	}
	require.Equal(t, want, closedRuns(t, a, pa), "the replica that has held everything from the start")
	require.Equal(t, want, closedRuns(t, d, pd), "the new one cuts the same")

	// both flush the runs on their own, to see that the chunks are the same
	isolate(a, d)
	nd, err := d.FlushOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 4, nd)
	na, err := a.FlushOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 4, na)

	// the new replica wrote what the old one wrote for these slices, and nothing else
	written := pd.written(t)
	require.Len(t, written, 4)
	all := pa.written(t)
	for k, data := range written {
		require.Contains(t, all, k, "the old replica wrote this chunk too")
		require.Equal(t, all[k], data, "the same bytes")
		require.NotContains(t, firstPhase, k, "and it is not the chunk of a run that was flushed")
	}
	require.Len(t, all, len(firstPhase)+len(written), "and the old replica wrote the first runs besides")
	require.Equal(t, 16, entriesIn(t, all), "every line once: 6 of thin, 6 of thick and 4 of sparse")
	require.Equal(t, 9, entriesIn(t, written), "and the new replica wrote the 9 that were not flushed")
}

// The old leader got through part of a flush and stopped. The replica that takes over has nothing of the old leader's memory and an
// empty store: it downloads what the core still lists and cuts the same runs, so it builds the same chunks. What the old leader
// recorded in the core, it finds there: the runs that were flushed are dropped, and the new leader reads, puts and registers none of
// them. What the old leader did not get to is done in full, and what it did without recording is found in the object store and the
// Indexer already, and costs a HEAD and no PUT.
func TestANewLeaderThatTakesOverFromOneThatStoppedMidFlushWritesNothingNew(t *testing.T) {
	// the lines of five streams, in two slices of the same run of 10 s
	lines := map[string][]chunk.Entry{}
	labels := map[string]map[string]string{}
	var first, later []item
	for i := 0; i < 5; i++ {
		l := map[string]string{"app": fmt.Sprintf("a%d", i), "env": []string{"prod", "dev"}[i%2]}
		name := fmt.Sprintf("a%d", i)
		labels[name] = l
		first = append(first, item{"t", l, []staging.Entry{se(int64(i), name+" first"), se(int64(i)+10, name+" second")}})
		later = append(later, item{"t", l, []staging.Entry{se(int64(i)+500, name+" later")}})
		lines[name] = []chunk.Entry{{Ts: ts(int64(i)), Line: name + " first"}, {Ts: ts(int64(i) + 10), Line: name + " second"}, {Ts: ts(int64(i) + 500), Line: name + " later"}}
	}
	var expected []string
	for name, es := range lines {
		expected = append(expected, chunkKeyOf(t, labels[name], es))
	}
	sort.Strings(expected)

	setup := func(t *testing.T) (r *rig, old, next *IngesterWorker, puts *countingBucket, idx *countingIndexer) {
		r = newRig(t, 1, nil)
		puts = &countingBucket{Bucket: r.bucket}
		idx = &countingIndexer{IndexerClientApi: r.idx}
		next = r.addReplica(0, func(c *IngesterWorkerConfig) { c.Bucket = puts; c.Indexer = idx })
		old = r.workers[0]
		r.push(first...)
		r.syncAll()
		r.at(4 * time.Second)
		r.push(later...)
		r.syncAll()
		r.at(10 * time.Second) // the run of both slices is over
		require.NoError(t, old.SyncOnce(context.Background()))
		return
	}

	t.Run("stopped with some runs flushed", func(t *testing.T) {
		r, old, next, puts, idx := setup(t)
		ctx := context.Background()

		// the old leader flushes two streams at a time, and its object store stops working after the second chunk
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
		require.Equal(t, 2, n, "two streams were flushed and registered before it stopped")
		require.Len(t, r.slicesOf(r.shards[0]), 2, "and nothing was finalized: three streams still have lines in the slices")
		written, err := r.bucket.List(ctx, "chunks/")
		require.NoError(t, err)
		require.Len(t, written, 2)
		for _, k := range written {
			require.Contains(t, expected, k, "the old leader wrote the chunk of a whole run")
		}

		// the new leader never saw the old one's memory, only what the core holds
		require.NoError(t, next.SyncOnce(ctx))
		k, err := next.FlushOnce(ctx)
		require.NoError(t, err)
		require.Equal(t, 3, k, "it flushes the three runs that are left: the other two are dropped, as the core says they are flushed")
		require.Empty(t, r.slicesOf(r.shards[0]), "both slices are finalized by the new leader")
		var missing []string
		for _, e := range expected {
			if !contains(written, e) {
				missing = append(missing, e)
			}
		}
		sort.Strings(missing)
		require.Len(t, missing, 3)
		require.Equal(t, missing, puts.keys(), "it put the three chunks that were not there, and none of the two that were")
		require.Equal(t, missing, puts.heads(), "and it did not even ask for the two: their runs were dropped before their lines were read")
		require.EqualValues(t, 3, idx.added.Load(), "and the Indexer found only these three new")
		all, _ := r.bucket.List(ctx, "chunks/")
		require.Equal(t, expected, all, "the chunks are exactly the runs' chunks, none overlaps another")
		require.Len(t, r.stored("t", anyApp, 0, 1<<62), 5)
	})

	t.Run("stopped before it finalized", func(t *testing.T) {
		r, old, next, puts, idx := setup(t)
		ctx := context.Background()

		// the old leader flushed every run, registered every chunk and recorded the progress, and could not tell the core to finalize
		old.cfg.Ingester = failFinalize{old.cfg.Ingester}
		n, err := old.FlushOnce(ctx)
		require.Error(t, err)
		require.Equal(t, 5, n)
		require.Len(t, r.slicesOf(r.shards[0]), 2)
		written, _ := r.bucket.List(ctx, "chunks/")
		require.Equal(t, expected, written)

		require.NoError(t, next.SyncOnce(ctx))
		k, err := next.FlushOnce(ctx)
		require.NoError(t, err)
		require.Zero(t, k, "it has nothing to flush: the core holds the progress of all five runs")
		require.Empty(t, puts.keys(), "and writes no chunk")
		require.Empty(t, puts.heads(), "and asks for none")
		require.Zero(t, idx.added.Load(), "the Indexer finds nothing new")
		require.Zero(t, idx.addStreams.Load(), "and is not asked about a stream")
		require.Empty(t, r.slicesOf(r.shards[0]), "and it finalizes the slices: nothing is unflushed")
		written, _ = r.bucket.List(ctx, "chunks/")
		require.Equal(t, expected, written, "the same chunks")
	})

	t.Run("stopped before it recorded the progress", func(t *testing.T) {
		r, old, next, puts, idx := setup(t)
		ctx := context.Background()

		// the old leader flushed every run and registered every chunk, and the core did not take the progress
		old.cfg.Ingester = failAdvance{old.cfg.Ingester}
		n, err := old.FlushOnce(ctx)
		require.Error(t, err)
		require.Zero(t, n, "nothing is counted as flushed")
		require.Len(t, r.slicesOf(r.shards[0]), 2, "and nothing is finalized")
		require.True(t, old.Unflushed())
		written, _ := r.bucket.List(ctx, "chunks/")
		require.Equal(t, expected, written)

		require.NoError(t, next.SyncOnce(ctx))
		k, err := next.FlushOnce(ctx)
		require.NoError(t, err)
		require.Equal(t, 5, k, "it flushes all five runs again")
		require.Empty(t, puts.keys(), "and writes no chunk: every one is in the object store already")
		require.Equal(t, expected, puts.heads(), "which it finds by asking")
		require.Zero(t, idx.added.Load(), "the Indexer finds nothing new")
		require.Zero(t, idx.addStreams.Load(), "and knows every stream")
		require.Empty(t, r.slicesOf(r.shards[0]), "the slices are finalized")
		written, _ = r.bucket.List(ctx, "chunks/")
		require.Equal(t, expected, written, "the same chunks")
	})
}

func contains(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}

// countingBucket records the keys of the objects that are put, and of those that are asked for with a HEAD (Size).
type countingBucket struct {
	objstore.Bucket
	mu    sync.Mutex
	puts  []string
	sizes []string
}

func (c *countingBucket) Size(ctx context.Context, key string) (int64, error) {
	c.mu.Lock()
	c.sizes = append(c.sizes, key)
	c.mu.Unlock()
	return c.Bucket.Size(ctx, key)
}

// heads are the keys asked for with Size, sorted.
func (c *countingBucket) heads() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := append([]string(nil), c.sizes...)
	sort.Strings(out)
	return out
}

func (c *countingBucket) Put(ctx context.Context, key string, data []byte) error {
	c.mu.Lock()
	c.puts = append(c.puts, key)
	c.mu.Unlock()
	return c.Bucket.Put(ctx, key, data)
}

// keys are the keys put, sorted.
func (c *countingBucket) keys() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := append([]string(nil), c.puts...)
	sort.Strings(out)
	return out
}

// countingIndexer counts what the Indexer finds new in what a worker registers.
type countingIndexer struct {
	coreapis.IndexerClientApi
	added, addStreams atomic.Int32
}

func (c *countingIndexer) AddChunks(ctx context.Context, req *corepb.AddChunksRequest, opts ...mrpc.CallOption) (*corepb.AddChunksResponse, error) {
	resp, err := c.IndexerClientApi.AddChunks(ctx, req, opts...)
	if err == nil {
		c.added.Add(resp.Added)
	}
	return resp, err
}

func (c *countingIndexer) AddStreams(ctx context.Context, req *corepb.AddStreamsRequest, opts ...mrpc.CallOption) (*corepb.AddStreamsResponse, error) {
	c.addStreams.Add(1)
	return c.IndexerClientApi.AddStreams(ctx, req, opts...)
}

// AddUnits is what a flush registers with: the chunks that were new, and the streams that were (as a call of AddStreams counts).
func (c *countingIndexer) AddUnits(ctx context.Context, req *corepb.AddUnitsRequest, shardID string, opts ...mrpc.CallOption) (*corepb.AddUnitsResponse, error) {
	resp, err := c.IndexerClientApi.AddUnits(ctx, req, shardID, opts...)
	if err == nil {
		c.added.Add(resp.ChunksAdded)
		if resp.StreamsAdded > 0 {
			c.addStreams.Add(1)
		}
	}
	return resp, err
}

// failAdvance is a client of the Ingester that cannot reach the core to record the progress of streams.
type failAdvance struct{ coreapis.IngesterClientApi }

func (failAdvance) AdvanceStreams(context.Context, *corepb.AdvanceStreamsRequest, string, ...mrpc.CallOption) (*corepb.AdvanceStreamsResponse, error) {
	return nil, errors.New("injected AdvanceStreams failure")
}

// failFinalize is a client of the Ingester that cannot reach the core to finalize.
type failFinalize struct{ coreapis.IngesterClientApi }

func (failFinalize) FinalizeThrough(context.Context, *corepb.FinalizeThroughRequest, string, ...mrpc.CallOption) (*corepb.FinalizeThroughResponse, error) {
	return nil, errors.New("injected FinalizeThrough failure")
}

// A replica that is behind when the leader finalizes part of the slices has runs that the core says are flushed, and drops them when
// it syncs: it has nothing to do for them, and writes none of their chunks. The runs it still has are kept, and it flushes them
// when they are over, as the others do. When the core lists nothing, everything is finalized and nothing is kept.
func TestAReplicaForgetsTheRunsThatTheCoreHasFinalized(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.ChunkTargetBytes = 500 })
	ctx := context.Background()
	a := r.workers[0]
	b, pb := r.privateReplica(nil)
	c, pc := r.privateReplica(nil)
	x := map[string]string{"app": "x"}
	y := map[string]string{"app": "y"}

	for i, at := range []time.Duration{0, 4 * time.Second, 12 * time.Second} { // slices 1 and 2 are in the first runs, 3 in the second
		r.at(at)
		r.push(item{"t", x, []staging.Entry{se(int64(i), fmt.Sprintf("x %d", i))}}, item{"t", y, []staging.Entry{se(int64(i), fat("y", i))}})
		require.NoError(t, a.SyncOnce(ctx))
	}
	r.at(15 * time.Second) // the first runs are over, and the second is not
	require.NoError(t, a.SyncOnce(ctx))
	require.NoError(t, b.SyncOnce(ctx))
	require.NoError(t, c.SyncOnce(ctx))
	st := mustStore(t, b)
	first, ok := st.FirstUnflushedSeq()
	require.True(t, ok)
	require.EqualValues(t, 1, first)

	n, err := a.FlushOnce(ctx) // the leader flushes the first runs: x, and y in a run of two
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.Len(t, r.slicesOf(r.shards[0]), 1, "slice 3 is left")

	require.NoError(t, b.SyncOnce(ctx))
	first, ok = st.FirstUnflushedSeq()
	require.True(t, ok)
	require.EqualValues(t, 3, first, "the runs of slices 1 and 2 are dropped, and the lines of slice 3 are kept")
	n, err = b.FlushOnce(ctx)
	require.NoError(t, err)
	require.Zero(t, n, "nothing to flush: the first runs were flushed by the leader, and the second are not over")
	require.Empty(t, pb.written(t))

	r.at(25 * time.Second) // the second runs are over
	require.NoError(t, b.SyncOnce(ctx))
	n, err = b.FlushOnce(ctx) // this replica flushes it first
	require.NoError(t, err)
	require.Equal(t, 2, n, "x and y of slice 3")
	require.Len(t, pb.written(t), 2)
	require.Empty(t, r.slicesOf(r.shards[0]))

	// the leader's own replica was behind this time: the core lists nothing, and it has nothing to flush
	require.NoError(t, a.SyncOnce(ctx))
	n, err = a.FlushOnce(ctx)
	require.NoError(t, err)
	require.Zero(t, n)

	// the third replica held the slices all along, and flushed nothing: the core lists nothing now, so all of them are finalized
	require.True(t, c.Unflushed())
	require.NoError(t, c.SyncOnce(ctx))
	require.False(t, c.Unflushed())
	n, err = c.FlushOnce(ctx)
	require.NoError(t, err)
	require.Zero(t, n)
	require.Empty(t, pc.written(t))
	require.False(t, b.Unflushed())
}

// ---- the clock never goes back ----

// A request that carries an earlier time than the core has seen, as when a leader changes and its wall clock is behind, moves
// nothing back: the clock of the core stays where it was, and a slice adopted then is adopted at the clock. A replica that had closed
// a run already, and one that comes up later and takes both slices at once, cut the same runs: the new slice is not part of the
// run that is over.
func TestAClockThatGoesBackDoesNotReopenARun(t *testing.T) {
	r := newRig(t, 1, nil)
	ctx := context.Background()
	a := r.workers[0]
	isolate(a)
	pa := private(a)
	x := map[string]string{"app": "x"}

	r.push(item{"t", x, []staging.Entry{se(0, "one")}})
	require.NoError(t, a.SyncOnce(ctx)) // adopted at 0
	r.at(25 * time.Second)
	require.NoError(t, a.SyncOnce(ctx))
	pa.failPuts.Store(true)
	_, err := a.FlushOnce(ctx) // the run [0, 10 s) is over: it is closed, and the flush fails
	require.Error(t, err)
	pa.failPuts.Store(false)
	require.EqualValues(t, ts(0)+int64(25*time.Second), workerClock(a))

	// the time of the requests goes back to 2 s
	r.at(2 * time.Second)
	lr, err := r.ing.ListSlices(ctx, &corepb.ListSlicesRequest{}, r.shards[0].ID)
	require.NoError(t, err)
	require.EqualValues(t, ts(0)+int64(25*time.Second), lr.Clock, "the Tick did not move the clock back")
	r.push(item{"t", x, []staging.Entry{se(1, "two")}})
	require.NoError(t, a.SyncOnce(ctx))
	sl := r.slicesOf(r.shards[0])
	require.Len(t, sl, 2)
	require.EqualValues(t, ts(0)+int64(25*time.Second), sl[1].AdoptedAt, "adopted at the clock of the core, not at the time of the request")
	require.EqualValues(t, ts(0)+int64(25*time.Second), workerClock(a), "and the worker's clock did not go back")

	b, pb := r.privateReplica(nil) // takes both slices at once
	require.NoError(t, b.SyncOnce(ctx))
	r.at(40 * time.Second) // slice 2's run, [25 s, 35 s), is over
	require.NoError(t, a.SyncOnce(ctx))
	require.NoError(t, b.SyncOnce(ctx))
	want := map[ids.StreamID][][2]uint64{streamID(x): {{1, 1}, {2, 2}}}
	require.Equal(t, want, closedRuns(t, a, pa), "two runs: slice 2 did not join the run that was over")
	require.Equal(t, want, closedRuns(t, b, pb))

	for _, w := range []*IngesterWorker{a, b} {
		n, err := w.FlushOnce(ctx)
		require.NoError(t, err)
		require.Equal(t, 2, n)
	}
	require.Len(t, pa.written(t), 2)
	require.Equal(t, pa.written(t), pb.written(t))
	require.Equal(t, 2, entriesIn(t, pa.written(t)))
}

// ---- chunks are a function of the lines ----

// Two replicas with the same parameters and the same state of the core write the same chunks, byte for byte, and each key is derived
// from the content of the chunk it names (the time of its first and last line, and a checksum of its bytes), so a chunk that is
// written twice is the same object. The lines come in a stream that repeats a push, in no order, across the edge of an index window,
// and in a thick stream that is cut by size, so the test covers a sort, a deduplication, two windows and several runs.
func TestTwoWorkersWithTheSameParametersAndTheSameStateWriteByteIdenticalChunks(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.ChunkTargetBytes = 600 })
	ctx := context.Background()
	a := r.workers[0]
	isolate(a)
	pa := private(a)
	b, pb := r.privateReplica(nil)

	edge := ids.WindowStart(ids.WindowOfNanos(ts(0))).Add(ids.WindowSize).UnixNano()
	across := map[string]string{"app": "across"}
	thick := map[string]string{"app": "thick"}
	var burst []staging.Entry
	for i := 0; i < 30; i++ {
		burst = append(burst, staging.Entry{Ts: ts(int64(100 - i)), Line: fmt.Sprintf("burst %02d %s", i, noise(40, fmt.Sprint(i)))})
	}
	pushes := [][]item{
		{{"t", across, []staging.Entry{{Ts: edge + 5, Line: "after"}, {Ts: edge - 5, Line: "before"}}}, {"t", thick, burst[:15]}},
		{{"t", across, []staging.Entry{{Ts: edge, Line: "at the edge"}, {Ts: edge - 5, Line: "before"}}}, {"t", thick, burst[10:]}},
		{{"t", across, []staging.Entry{{Ts: edge - 5, Line: "before"}}}, {"t", thick, burst[10:]}}, // a retried push
	}
	for i, its := range pushes {
		r.at(time.Duration(i) * 4 * time.Second)
		r.push(its...)
		require.NoError(t, a.SyncOnce(ctx))
	}
	r.at(15 * time.Second)
	require.NoError(t, a.SyncOnce(ctx))
	require.NoError(t, b.SyncOnce(ctx))

	for _, w := range []*IngesterWorker{a, b} {
		n, err := w.FlushOnce(ctx)
		require.NoError(t, err)
		require.Greater(t, n, 2, "the thick stream is more than one run, and the stream across the edge is another")
	}
	written := pa.written(t)
	require.Equal(t, written, pb.written(t), "the same keys and the same bytes")
	require.Greater(t, len(written), 3)

	for key, data := range written {
		// chunks/<tenant>/<stream ID>/<first line>:<last line>:<checksum of the bytes>, the times in milliseconds (chunk.Millis)
		parts := strings.Split(strings.Split(key, "/")[3], ":")
		require.Len(t, parts, 3, key)
		from, err := strconv.ParseUint(parts[0], 16, 64)
		require.NoError(t, err)
		through, err := strconv.ParseUint(parts[1], 16, 64)
		require.NoError(t, err)
		sum, err := strconv.ParseUint(parts[2], 16, 32)
		require.NoError(t, err)
		require.EqualValues(t, crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli)), sum, "the key carries the checksum of the content: %s", key)
		es, err := chunk.Read(ctx, data, 0, 1<<62)
		require.NoError(t, err)
		wantFrom, wantThrough := chunk.Millis(es[0].Ts, es[len(es)-1].Ts)
		require.EqualValues(t, wantFrom, from, key)
		require.EqualValues(t, wantThrough, through, key)
	}
}
