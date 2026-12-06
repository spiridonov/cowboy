package cowboy

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/workers"
)

// The flush is a function of the replicated state (DESIGN.md 5.5, D27): every replica of an Ingester shard cuts the lines of a stream
// into the same runs and builds the same chunks, whoever flushes and whenever, and a replica that starts from an empty store at
// the core's finalized prefix cuts the same runs as the ones that have been there all along. The tests here look at that from
// outside, in a clustered system with three replicas per shard: the chunks the Indexer holds and the objects in the bucket.
//
// Two ways to make the runs predictable:
//
//   - By size. Every record of every stream costs about the same number of bytes (46: the snappy of its 56 bytes), ChunkTargetBytes is two and a half of them, and FlushMaxAge
//     is far longer than the test, so a run is exactly three records, whatever the timing. That makes the expected chunks a
//     function of the input alone, and a single-replica system gives the reference to compare with.
//   - By time. A small FlushMaxAge and pushes spread over several moments: where the cuts fall depends on the timing, so the
//     assertions are the ones that hold for any cut: no two chunks of a stream overlap, no line is in two chunks, and a replica that
//     flushes after another writes no chunk the first did not.
//
// The first replica of a shard to flush records the progress of its streams in the core, so the others, which have cut the same
// runs, drop them when they read it: they flush nothing and the chunks are the first one's. A replica that cut a run differently, one
// that reached beyond the progress of its stream, would keep it, and would be left with a run that is not flushed: the tests ask
// that none is.

const (
	detTenant  = "t"
	detStreams = 24
	detBatches = 6
	detRunLen  = 3 // records in a run, in the size mode
)

// detLine is a line of exactly 20 bytes.
func detLine(stream, batch, j int) string {
	return fmt.Sprintf("s%02d p%d l%d ", stream, batch, j) + strings.Repeat("x", 10)
}

// detBatch pushes batch p: every stream gets two lines of 20 bytes, one second apart, 100 s after the lines of the batch before.
// The record of a stream in a slice is then 70 bytes: 8 of sequence number, 1 of count, 1 of body length, 4 of checksum, and 56 of
// body (9+1+20 for the first entry, 5+1+20 for the second), and costs a run about 46 bytes, which is what snappy makes of them.
func (h *harness) detBatch(p int) {
	h.t.Helper()
	var ss []pushStream
	for i := 0; i < detStreams; i++ {
		ss = append(ss, pushStream{
			Stream: map[string]string{"app": fmt.Sprintf("svc-%02d", i), "env": []string{"prod", "dev", "stage"}[i%3]},
			Values: [][]string{{ns(int64(p) * 100), detLine(i, p, 0)}, {ns(int64(p)*100 + 1), detLine(i, p, 1)}},
		})
	}
	h.mustPush(detTenant, ss...)
}

// detExpected is what a query over the streams returns after the first batches batches.
func detExpected(batches int) map[string][]string {
	out := map[string][]string{}
	for i := 0; i < detStreams; i++ {
		key := fmt.Sprintf("app=svc-%02d,env=%s", i, []string{"prod", "dev", "stage"}[i%3])
		for p := 0; p < batches; p++ {
			for j := 0; j < 2; j++ {
				out[key] = append(out[key], ns(int64(p)*100+int64(j))+" "+detLine(i, p, j))
			}
		}
	}
	return out
}

const detSelector = `{app=~"svc-.*"}`

// bySize makes a run exactly detRunLen records of detBatch, and a FlushMaxAge that outlasts the test, so nothing but the size
// closes a run and the clock is not needed.
func bySize(c *Config) {
	c.Worker.ChunkTargetBytes = 115
	c.Worker.FlushMaxAge = 1000 * time.Hour
}

// byTime has runs that end while a test runs.
func byTime(c *Config) { c.Worker.FlushMaxAge = 200 * time.Millisecond }

// ranks groups the workers of the cluster by replica: ranks[r] has the r-th replica of every shard.
func (h *harness) ranks() [][]*workers.IngesterWorker {
	h.t.Helper()
	byShard := map[string][]*workers.IngesterWorker{}
	var order []string
	for _, w := range h.sys.Workers() {
		if _, ok := byShard[w.ShardID()]; !ok {
			order = append(order, w.ShardID())
		}
		byShard[w.ShardID()] = append(byShard[w.ShardID()], w)
	}
	require.Len(h.t, order, 4, "four shards")
	ranks := make([][]*workers.IngesterWorker, 3)
	for _, id := range order {
		require.Len(h.t, byShard[id], 3, id)
		for r, w := range byShard[id] {
			ranks[r] = append(ranks[r], w)
		}
	}
	return ranks
}

// flushWorkers runs one flush on each of the workers and returns how many runs they flushed in all.
func (h *harness) flushWorkers(ws []*workers.IngesterWorker) int {
	h.t.Helper()
	n := 0
	for _, w := range ws {
		k, err := w.FlushOnce(context.Background())
		require.NoError(h.t, err)
		n += k
	}
	return n
}

// settle waits for the runs that are open to end, and brings the clock and the slices of every replica up to date.
func (h *harness) settle(span time.Duration) {
	h.t.Helper()
	time.Sleep(span + 30*time.Millisecond)
	for _, w := range h.sys.Workers() {
		require.NoError(h.t, w.TickOnce(context.Background()))
	}
	h.sync()
}

// replace stops the worker of a replica and gives the replica a new one, with an empty store: a restart of the process, or a
// replica that moved to another machine. The store is derived, so the new worker rebuilds it from the slices the core lists.
func (h *harness) replace(w *workers.IngesterWorker) *workers.IngesterWorker {
	h.t.Helper()
	rw := h.sys.replicas
	rw.mu.Lock()
	var r *replica
	for _, o := range rw.all {
		if o.worker == w {
			r = o
		}
	}
	require.NotNil(h.t, r, "the worker of no replica")
	r.worker = nil
	rw.mu.Unlock()
	w.Stop()

	rw.mu.Lock()
	nw := rw.build(r)
	ctx := rw.ctx
	rw.mu.Unlock()
	if ctx != nil {
		nw.Start(ctx)
	}
	return nw
}

// chunkKeys lists the chunk objects in the bucket.
func (h *harness) chunkKeys() []string {
	h.t.Helper()
	keys, err := h.sys.Bucket.List(context.Background(), "chunks/")
	require.NoError(h.t, err)
	return keys
}

// indexedChunk is a chunk as the Indexer holds it, without the stream ID, which two systems fed the same input need not agree on.
type indexedChunk struct {
	labels                 string
	from, through, entries int64
	checksum               uint32
}

func (c indexedChunk) String() string {
	return fmt.Sprintf("%s [%d, %d] %d lines %08x", c.labels, c.from, c.through, c.entries, c.checksum)
}

// indexedChunks lists every chunk the Indexer holds for the tenant, in the order of their descriptions.
func (h *harness) indexedChunks(tenant string) []indexedChunk {
	h.t.Helper()
	ctx := context.Background()
	start, end := base-1000*1_000_000_000, base+100000*1_000_000_000
	var out []indexedChunk
	for w := ids.WindowOfNanos(start); w <= ids.WindowOfNanos(end); w++ {
		unit := &corepb.UnitRef{Tenant: tenant, Window: w, Bucket: 0, Key: uint32(sharding.ByUnit(tenant, w, 0))}
		var cursor []byte
		for {
			r, err := h.sys.Indexer.SelectChunks(ctx, &corepb.SelectChunksRequest{
				Unit:     unit,
				Matchers: []*corepb.Matcher{{Name: "app", Type: corepb.MatchType_MATCH_TYPE_REGEXP, Value: ".+"}},
				StartNs:  start, EndNs: end, Cursor: cursor,
			})
			require.NoError(h.t, err)
			for _, s := range r.Streams {
				for _, c := range s.Chunks {
					out = append(out, indexedChunk{s.Labels, c.From, c.Through, c.Entries, c.Checksum})
				}
			}
			if len(r.NextCursor) == 0 {
				break
			}
			cursor = r.NextCursor
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out
}

// requireSameObjects fails, listing the first objects that differ, if the chunk objects in the bucket are not the ones in want.
func (h *harness) requireSameObjects(want []string, msg string, args ...any) {
	h.t.Helper()
	got := h.chunkKeys()
	diff := func(a, b []string) []string {
		in := map[string]bool{}
		for _, k := range b {
			in[k] = true
		}
		var out []string
		for _, k := range a {
			if !in[k] {
				out = append(out, k)
			}
		}
		return out[:min(len(out), 3)]
	}
	require.True(h.t, len(want) == len(got) && len(diff(got, want)) == 0 && len(diff(want, got)) == 0,
		"%s: %d chunk objects before, %d now; new: %v; gone: %v", fmt.Sprintf(msg, args...), len(want), len(got), diff(got, want), diff(want, got))
}

func describe(cs []indexedChunk) []string {
	out := make([]string, len(cs))
	for i, c := range cs {
		out[i] = c.String()
	}
	return out
}

// requireChunksAreTheLinesOnce checks the invariants of any cut: the chunks of a stream do not overlap in time (the lines of the
// test come in time order, so overlap means that two replicas cut a run differently and both flushed theirs), the chunks hold
// every line once, and every chunk in the bucket is one the Indexer holds, so no replica left an object that nothing refers to.
func (h *harness) requireChunksAreTheLinesOnce(batches int) []indexedChunk {
	h.t.Helper()
	cs := h.indexedChunks(detTenant)
	byStream := map[string][]indexedChunk{}
	lines := int64(0)
	for _, c := range cs {
		byStream[c.labels] = append(byStream[c.labels], c)
		lines += c.entries
	}
	require.Len(h.t, byStream, detStreams)
	for labels, list := range byStream {
		sort.Slice(list, func(i, j int) bool { return list[i].from < list[j].from })
		var lines int64
		for i, c := range list {
			lines += c.entries
			if i > 0 {
				require.Greater(h.t, c.from, list[i-1].through, "two chunks of %s overlap: %s and %s", labels, list[i-1], c)
			}
		}
		require.EqualValues(h.t, 2*batches, lines, "the lines of %s are in the chunks once", labels)
	}
	require.EqualValues(h.t, detStreams*2*batches, lines)
	require.Len(h.t, h.chunkKeys(), len(cs), "the bucket holds the chunks of the Indexer and nothing else")
	return cs
}

// detReference runs the input of the size mode through one replica per shard, the way the prototype did before there were three.
func detReference(t *testing.T) []indexedChunk {
	t.Helper()
	h := newHarness(t, bySize)
	for p := 0; p < detBatches; p++ {
		h.detBatch(p)
	}
	h.flush()
	require.Equal(t, detExpected(detBatches), h.query(detTenant, detSelector))
	cs := h.requireChunksAreTheLinesOnce(detBatches)
	require.Len(t, cs, detStreams*detBatches/detRunLen, "two runs of three records for every stream, one chunk each")
	return cs
}

// A replica that flushes after another writes no chunk the first did not, because it has cut the same runs: all replicas hold the
// same slices, and where a run ends is a function of them. Replicas flush one after the other, each with the runs it holds: the first
// flushes them, and each of the others reads the progress the first recorded, finds that every run it holds ends at or before the
// progress of its stream, and drops it, with nothing left unflushed.
func TestClusteredEveryReplicaFlushesTheSameRunsBySize(t *testing.T) {
	ref := detReference(t)

	h := newClusteredHarness(t, bySize)
	for p := 0; p < detBatches; p++ {
		h.detBatch(p)
	}
	h.sync()
	ranks := h.ranks()
	for i := range ranks[0] {
		require.Positive(t, ranks[0][i].LocalSlices())
		require.Equal(t, ranks[0][i].LocalSlices(), ranks[1][i].LocalSlices(), "the replicas of %s hold the same slices", ranks[0][i].ShardID())
		require.Equal(t, ranks[0][i].LocalSlices(), ranks[2][i].LocalSlices(), "the replicas of %s hold the same slices", ranks[0][i].ShardID())
	}
	require.Equal(t, detExpected(detBatches), h.queryNow(detTenant, detSelector), "everything is readable from the replicas before any flush")

	var keys []string
	for r := range ranks {
		n := h.flushWorkers(ranks[r])
		if r == 0 {
			require.EqualValues(t, detStreams*detBatches/detRunLen, n, "replica 0 flushed the runs there are: two for every stream")
			keys = h.chunkKeys()
			require.Len(t, keys, detStreams*detBatches/detRunLen)
		} else {
			require.Zero(t, n, "replica %d found the progress of every run it had cut, and flushed none", r)
			h.requireSameObjects(keys, "replica %d wrote a chunk that replica 0 did not", r)
		}
		for _, w := range ranks[r] {
			require.False(t, w.Unflushed(), "replica %d has no run left that the progress does not cover", r)
		}
		require.Equal(t, detExpected(detBatches), h.queryNow(detTenant, detSelector), "after the flush of replica %d", r)
	}

	h.flush()
	got := h.requireChunksAreTheLinesOnce(detBatches)
	require.Equal(t, describe(ref), describe(got), "the same chunks as one replica makes of the same input")
	require.Equal(t, detExpected(detBatches), h.query(detTenant, detSelector), "and the same answer, from the chunks only")
}

// The worker of a replica is replaced halfway: a new one with an empty store, joining after the core finalized the first runs. It
// downloads what the core still lists, starts each stream after the progress the core holds for it, and cuts the runs the others cut.
// Whichever replica flushes first, the chunks are those of a system that never lost a replica, and the others add none: the new
// worker, when it flushes first, writes the chunks the old ones would have.
func runReplacedReplicaCutsTheSameRunsBySize(t *testing.T, order []int) {
	ctx := context.Background()
	ref := detReference(t)

	h := newClusteredHarness(t, bySize)
	for p := 0; p < detRunLen; p++ {
		h.detBatch(p)
	}
	h.sync()
	ranks := h.ranks()

	// the first replica flushes the first runs of every stream: the core finalizes those slices
	require.EqualValues(t, detStreams, h.flushWorkers(ranks[0]))
	require.Len(t, h.chunkKeys(), detStreams)

	// two records of the next run have arrived, and the replica is replaced
	h.detBatch(3)
	h.detBatch(4)
	h.sync()
	for i, w := range ranks[1] {
		ranks[1][i] = h.replace(w)
	}
	h.sync()
	for _, w := range ranks[1] {
		lr, err := h.sys.Ingester.ListSlices(ctx, &corepb.ListSlicesRequest{Limit: 1000}, w.ShardID())
		require.NoError(t, err)
		require.Positive(t, len(lr.Slices))
		require.EqualValues(t, len(lr.Slices), w.LocalSlices(), "the new worker holds the slices the core lists, and not the finalized ones it never saw")
	}
	require.Equal(t, detExpected(5), h.queryNow(detTenant, detSelector), "nothing lost or doubled by the replacement")

	// the third record completes the run on the replicas that held the first two, and on the new one that downloaded them
	h.detBatch(5)
	h.sync()
	require.Equal(t, detExpected(detBatches), h.queryNow(detTenant, detSelector))

	var keys []string
	for k, r := range order {
		n := h.flushWorkers(ranks[r])
		if k == 0 {
			require.EqualValues(t, detStreams, n, "replica %d flushes the one run of every stream that is left", r)
			keys = h.chunkKeys()
			require.Len(t, keys, detStreams*detBatches/detRunLen)
		} else {
			require.Zero(t, n, "replica %d reads the progress of the runs that replica %d flushed, and drops its own", r, order[0])
			h.requireSameObjects(keys, "replica %d wrote a chunk that the replica before did not", r)
		}
		for _, w := range ranks[r] {
			require.False(t, w.Unflushed(), "replica %d has no run left that the progress does not cover", r)
		}
		require.Equal(t, detExpected(detBatches), h.queryNow(detTenant, detSelector), "after the flush of replica %d", r)
	}

	h.flush()
	got := h.requireChunksAreTheLinesOnce(detBatches)
	require.Equal(t, describe(ref), describe(got), "the same chunks as a system that kept all its replicas")
	require.Equal(t, detExpected(detBatches), h.query(detTenant, detSelector))
}

func TestClusteredReplacedReplicaCutsTheSameRunsBySize(t *testing.T) {
	runReplacedReplicaCutsTheSameRunsBySize(t, []int{0, 1, 2})
}

func TestClusteredReplacedReplicaFlushesFirstBySize(t *testing.T) {
	runReplacedReplicaCutsTheSameRunsBySize(t, []int{1, 2, 0})
}

// The same by time. The pushes are adopted at different moments, spread over several runs of 200 ms of the core's clock, and
// where the cuts fall depends on the timing of the run. The invariants of any cut hold.
func runTimeBucketedReplicasAgree(t *testing.T, replace bool, order []int) {
	const span = 200 * time.Millisecond
	h := newClusteredHarness(t, byTime)
	batch := func(p int) {
		h.detBatch(p)
		h.sync() // the poll adopts the batch now: the time of its slices is the time of this sync
		time.Sleep(70 * time.Millisecond)
	}
	for p := 0; p < 3; p++ {
		batch(p)
	}
	h.settle(span)
	ranks := h.ranks()

	// the first replica flushes what is closed, and the core finalizes it
	require.Positive(t, h.flushWorkers(ranks[0]))
	phaseOne := h.chunkKeys()
	require.NotEmpty(t, phaseOne)
	require.Equal(t, detExpected(3), h.queryNow(detTenant, detSelector))

	batch(3)
	batch(4)
	if replace {
		for i, w := range ranks[1] {
			ranks[1][i] = h.replace(w)
		}
		h.sync()
		require.Equal(t, detExpected(5), h.queryNow(detTenant, detSelector), "nothing lost or doubled by the replacement")
	}
	batch(5)
	h.settle(span)
	require.Equal(t, detExpected(detBatches), h.queryNow(detTenant, detSelector))

	var keys []string
	for k, r := range order {
		h.flushWorkers(ranks[r])
		if k == 0 {
			keys = h.chunkKeys()
			require.Greater(t, len(keys), len(phaseOne))
		} else {
			h.requireSameObjects(keys, "replica %d wrote a chunk that the replica before did not", r)
		}
		require.Equal(t, detExpected(detBatches), h.queryNow(detTenant, detSelector), "after the flush of replica %d", r)
	}

	h.flush()
	cs := h.requireChunksAreTheLinesOnce(detBatches)
	require.GreaterOrEqual(t, len(cs), 2*detStreams, "the lines of the first and of the last batches are in runs of their own: they are over a FlushMaxAge apart")
	h.requireSameObjects(keys, "the final flush of every replica added nothing")
	require.Equal(t, detExpected(detBatches), h.query(detTenant, detSelector))
}

func TestClusteredEveryReplicaFlushesTheSameRunsByTime(t *testing.T) {
	runTimeBucketedReplicasAgree(t, false, []int{0, 1, 2})
}

func TestClusteredReplacedReplicaCutsTheSameRunsByTime(t *testing.T) {
	runTimeBucketedReplicasAgree(t, true, []int{0, 1, 2})
}

func TestClusteredReplacedReplicaFlushesFirstByTime(t *testing.T) {
	runTimeBucketedReplicasAgree(t, true, []int{1, 0, 2})
}
