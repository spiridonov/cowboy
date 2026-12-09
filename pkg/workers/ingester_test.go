package workers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/idservice"
	"github.com/spiridonov/cowboy/pkg/indexer"
	"github.com/spiridonov/cowboy/pkg/ingester"
	"github.com/spiridonov/cowboy/pkg/nodestore"
	"github.com/spiridonov/cowboy/pkg/objstore"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/staging"
	"github.com/spiridonov/cowboy/pkg/stagingservice"
	"github.com/spiridonov/cowboy/pkg/topology"
)

// ---- fault injection ----

type flakyIndexer struct {
	coreapis.IndexerClientApi
	failAddChunks atomic.Int32
}

func (f *flakyIndexer) AddChunks(ctx context.Context, req *corepb.AddChunksRequest, opts ...mrpc.CallOption) (*corepb.AddChunksResponse, error) {
	if f.failAddChunks.Add(-1) >= 0 {
		return nil, errors.New("injected AddChunks failure")
	}
	return f.IndexerClientApi.AddChunks(ctx, req, opts...)
}

// AddUnits is what a flush registers its chunks with, and fails like AddChunks does.
func (f *flakyIndexer) AddUnits(ctx context.Context, req *corepb.AddUnitsRequest, shardID string, opts ...mrpc.CallOption) (*corepb.AddUnitsResponse, error) {
	if f.failAddChunks.Add(-1) >= 0 {
		return nil, errors.New("injected AddUnits failure")
	}
	return f.IndexerClientApi.AddUnits(ctx, req, shardID, opts...)
}

// deleteFailBucket fails Delete while fail is set.
type deleteFailBucket struct {
	objstore.Bucket
	fail *atomic.Bool
}

func (d *deleteFailBucket) Delete(ctx context.Context, key string) error {
	if d.fail.Load() {
		return errors.New("injected Delete failure")
	}
	return d.Bucket.Delete(ctx, key)
}

type hookBucket struct {
	objstore.Bucket
	beforePut func(key string) error
}

func (h *hookBucket) Put(ctx context.Context, key string, data []byte) error {
	if h.beforePut != nil {
		if err := h.beforePut(key); err != nil {
			return err
		}
	}
	return h.Bucket.Put(ctx, key, data)
}

// ---- rig ----

// clockCore is an Ingester core whose updates carry the rig's clock as their request time, so that the replicated clock of the core
// goes where the test sends it, and not where the wall clock is. The stub of a nonclustered core stamps every update with
// time.Now(); here that is replaced, as a leader's wall clock is in a real cluster, by a time the test controls (and can set back).
type clockCore struct {
	coreapis.CowboyIngesterCoreApi
	now *atomic.Int64
}

func (c *clockCore) AdoptSlices(req *coreapis.AdoptSlicesRequest, log *slog.Logger) (*coreapis.AdoptSlicesResponse, error) {
	req.Now = c.now.Load()
	return c.CowboyIngesterCoreApi.AdoptSlices(req, log)
}

func (c *clockCore) FinalizeThrough(req *coreapis.FinalizeThroughRequest, log *slog.Logger) (*coreapis.FinalizeThroughResponse, error) {
	req.Now = c.now.Load()
	return c.CowboyIngesterCoreApi.FinalizeThrough(req, log)
}

func (c *clockCore) AdvanceStreams(req *coreapis.AdvanceStreamsRequest, log *slog.Logger) (*coreapis.AdvanceStreamsResponse, error) {
	req.Now = c.now.Load()
	return c.CowboyIngesterCoreApi.AdvanceStreams(req, log)
}

func (c *clockCore) SetStreamShards(req *coreapis.SetStreamShardsRequest, log *slog.Logger) (*coreapis.SetStreamShardsResponse, error) {
	req.Now = c.now.Load()
	return c.CowboyIngesterCoreApi.SetStreamShards(req, log)
}

func (c *clockCore) AckReports(req *coreapis.AckReportsRequest, log *slog.Logger) (*coreapis.AckReportsResponse, error) {
	req.Now = c.now.Load()
	return c.CowboyIngesterCoreApi.AckReports(req, log)
}

func (c *clockCore) RunGC(req *coreapis.RunGCRequest, log *slog.Logger) (*coreapis.RunGCResponse, error) {
	req.Now = c.now.Load()
	return c.CowboyIngesterCoreApi.RunGC(req, log)
}

func (c *clockCore) Tick(req *coreapis.TickRequest, log *slog.Logger) (*coreapis.TickResponse, error) {
	req.Now = c.now.Load()
	return c.CowboyIngesterCoreApi.Tick(req, log)
}

// stagingCore is a StagingService core whose RegisterObjects carries a registration time the rig chooses, so that the order the
// objects were registered in, which the poll sorts by, is the order the test pushed them in, and a test can set the time of an object.
// The stub of a nonclustered core stamps every update with time.Now(), which can tie.
type stagingCore struct {
	coreapis.CowboyStagingServiceCoreApi
	stamp func(path string) int64
}

func (c *stagingCore) RegisterObjects(req *coreapis.RegisterObjectsRequest, log *slog.Logger) (*coreapis.RegisterObjectsResponse, error) {
	req.Now = c.stamp(req.Payload.Objects[0].Path) // a rig registers one object at a time
	return c.CowboyStagingServiceCoreApi.RegisterObjects(req, log)
}

// testMaxAge is the FlushMaxAge of the rigs: a run ends this long after the first moment its stream is seen (the time the core adopted
// the first slice that has a line of it that is not flushed), unless a test says otherwise.
const testMaxAge = 10 * time.Second

// testWindow is the FlushWindow of the rigs. 1.7e18 ns, where the rig's clock starts, is a multiple of it, so the clock starts at the
// beginning of a window that lasts for 11 days, and no test of a few hours meets the end of one unless it sets a window of its own.
// (The real window, 12 h, would end 1 h 46 min 40 s after the start of the clock: a trap for a test that moves the clock by hours.)
const testWindow = 1_000_000 * time.Second

type rig struct {
	t *testing.T
	// shards are the Ingester shards, and workers has a worker for each of them unless the rig was made with fewer (rigOpts.workers).
	shards  []topology.Shard
	ing     coreapis.IngesterClientApi
	idx     coreapis.IndexerClientApi
	ids     coreapis.IdServiceClientApi
	stg     coreapis.StagingServiceClientApi
	bucket  objstore.Bucket
	workers []*IngesterWorker
	seq     int
	// stagingShards are the StagingService shards, ordered by key range, and stagingLayout is what the workers and the collector are
	// given: the layout of the stub, as the Monstera client lists it in a cluster.
	stagingShards []topology.Shard
	stagingLayout topology.Layout
	// bits is the key bucket bits of the objects push writes.
	bits int
	// clock is the request time of every update to an Ingester core: the time the test says it is, in Unix nanoseconds. It starts
	// at ts(0) and moves only when the test moves it (at, tick, advance, settle).
	clock *atomic.Int64
	// the registration time of each object: stamps says it for a path, and the others get the next time of a counter
	stampMu   sync.Mutex
	stamps    map[string]int64
	nextStamp int64
	// lastObj and lastPath are the staging object of the latest push.
	lastObj  *staging.Object
	lastPath string
	// paths are the staging objects pushed, in order
	paths []string
}

// rigOpts says how a rig is made. The zero value of a field is its default.
type rigOpts struct {
	ingesters int // Ingester shards, a power of two (1)
	staging   int // StagingService shards, a power of two (2)
	bits      int // key bucket bits of the staging objects (10)
	// workers are the Ingester shards that get a worker, by index; nil is all of them. A rig of many shards needs only a few workers.
	workers []int
}

func newRig(t *testing.T, nShards int, tune func(*IngesterWorkerConfig)) *rig {
	t.Helper()
	return newRigWith(t, rigOpts{ingesters: nShards}, tune)
}

func newRigWith(t *testing.T, o rigOpts, tune func(*IngesterWorkerConfig)) *rig {
	t.Helper()
	if o.ingesters == 0 {
		o.ingesters = 1
	}
	if o.staging == 0 {
		o.staging = 2
	}
	if o.bits == 0 {
		o.bits = 10
	}
	var capture, stagingCapture topology.Capture
	clock := &atomic.Int64{}
	clock.Store(ts(0))
	r := &rig{t: t, clock: clock, bits: o.bits, stamps: map[string]int64{}, nextStamp: ts(0)}
	ns, err := nodestore.Open("")
	require.NoError(t, err)
	t.Cleanup(ns.Close)
	idsvc := coreapis.NewIdServiceNonclusteredStub(1, &coreapis.IdServiceNonclusteredApplicationCoresFactory{
		CowboyIdServiceCoreFactoryFunc: func(id string, lo, hi cluster.ShardKey) coreapis.CowboyIdServiceCoreApi {
			return coreapis.NewCowboyIdServiceValidatingCore(idservice.NewCore(ns.DB, ns.Prefix(id), lo, hi, idservice.Config{}))
		},
	}, nil)
	stg := coreapis.NewStagingServiceNonclusteredStub(o.staging, &coreapis.StagingServiceNonclusteredApplicationCoresFactory{
		CowboyStagingServiceCoreFactoryFunc: func(id string, lo, hi cluster.ShardKey) coreapis.CowboyStagingServiceCoreApi {
			stagingCapture.Add(id, lo, hi)
			return &stagingCore{CowboyStagingServiceCoreApi: coreapis.NewCowboyStagingServiceValidatingCore(stagingservice.NewCore(ns.DB, ns.Prefix(id), lo, hi)), stamp: r.stamp}
		},
	}, nil)
	ing := coreapis.NewIngesterNonclusteredStub(o.ingesters, &coreapis.IngesterNonclusteredApplicationCoresFactory{
		CowboyIngesterCoreFactoryFunc: func(id string, lo, hi cluster.ShardKey) coreapis.CowboyIngesterCoreApi {
			capture.Add(id, lo, hi)
			return &clockCore{CowboyIngesterCoreApi: coreapis.NewCowboyIngesterValidatingCore(ingester.NewCore(ns.DB, ns.Prefix(id), lo, hi)), now: clock}
		},
	}, nil)
	shards, _ := capture.Shards()
	stagingShards, _ := stagingCapture.Shards()
	var indexerCapture topology.Capture
	idx := coreapis.NewIndexerNonclusteredStub(2, &coreapis.IndexerNonclusteredApplicationCoresFactory{
		CowboyIndexerCoreFactoryFunc: func(id string, lo, hi cluster.ShardKey) coreapis.CowboyIndexerCoreApi {
			indexerCapture.Add(id, lo, hi)
			return coreapis.NewCowboyIndexerValidatingCore(indexer.NewCore(ns.DB, ns.Prefix(id), lo, hi))
		},
	}, nil)
	r.shards, r.ing, r.idx, r.ids, r.stg, r.bucket = shards, ing, idx, idsvc, stg, objstore.NewMemory()
	r.stagingShards, r.stagingLayout = stagingShards, &stagingCapture
	workerShards := o.workers
	if workerShards == nil {
		for i := range shards {
			workerShards = append(workerShards, i)
		}
	}
	for _, i := range workerShards {
		sh := shards[i]
		cfg := IngesterWorkerConfig{Shard: sh, Ingester: ing, Indexer: idx, IndexerLayout: &indexerCapture, Staging: stg, StagingLayout: r.stagingLayout, IdService: idsvc, Bucket: r.bucket,
			LocalRetain: time.Hour, ChunkTargetBytes: 1 << 40, FlushMaxAge: testMaxAge, FlushWindow: testWindow, Dir: filepath.Join(t.TempDir(), sh.ID)}
		if tune != nil {
			tune(&cfg)
		}
		r.workers = append(r.workers, NewIngesterWorker(cfg))
	}
	return r
}

// stamp is the registration time of an object.
func (r *rig) stamp(path string) int64 {
	r.stampMu.Lock()
	defer r.stampMu.Unlock()
	if at, ok := r.stamps[path]; ok {
		return at
	}
	r.nextStamp += 1000
	return r.nextStamp
}

// registerAt makes the next registration of the path carry this time, in Unix nanoseconds.
func (r *rig) registerAt(path string, at int64) {
	r.stampMu.Lock()
	defer r.stampMu.Unlock()
	r.stamps[path] = at
}

type item struct {
	tenant  string
	labels  map[string]string
	entries []staging.Entry
}

func ts(sec int64) int64 { return 1_700_000_000_000_000_000 + sec*1e9 }

// push does what a Distributor does, minimally: resolve the IDs with the IdService, write
// a staging object, and register it with the StagingService.
func (r *rig) push(items ...item) {
	r.t.Helper()
	r.seq++
	r.pushAs(fmt.Sprintf("staging/%d.cpb", r.seq), r.bits, items...)
}

// pushBits is push for an object whose key buckets are bits wide.
func (r *rig) pushBits(bits int, items ...item) {
	r.t.Helper()
	r.seq++
	r.pushAs(fmt.Sprintf("staging/%d.cpb", r.seq), bits, items...)
}

// pushOn is push for an object whose path hashes into the given StagingService shard (by index in the layout).
func (r *rig) pushOn(stagingShard int, items ...item) {
	r.t.Helper()
	r.pushAs(r.pathOn(stagingShard), r.bits, items...)
}

// pathOn is a new object path that the given StagingService shard owns.
func (r *rig) pathOn(stagingShard int) string {
	r.t.Helper()
	sh := r.stagingShards[stagingShard]
	for {
		r.seq++
		p := fmt.Sprintf("staging/%d.cpb", r.seq)
		if sh.Contains(sharding.ByObject(p)) {
			return p
		}
	}
}

// stagingShardOf is the index in the layout of the StagingService shard that owns the path.
func (r *rig) stagingShardOf(path string) int {
	r.t.Helper()
	sh, ok := topology.Find(r.stagingShards, sharding.ByObject(path))
	require.True(r.t, ok)
	for i, s := range r.stagingShards {
		if s.ID == sh.ID {
			return i
		}
	}
	panic("unreachable")
}

// pushAs resolves the streams, puts the staging object at the path and registers it.
func (r *rig) pushAs(path string, bits int, items ...item) {
	r.t.Helper()
	ctx := context.Background()
	b := staging.NewBuilder(bits)
	for _, it := range items {
		_, canon := ids.Canonical(it.labels)
		resp, err := r.ids.ResolveStreams(ctx, &corepb.ResolveStreamsRequest{Tenant: it.tenant, Streams: []*corepb.StreamReg{{Labels: canon}}})
		require.NoError(r.t, err)
		require.Contains(r.t, []corepb.StreamStatus{corepb.StreamStatus_STREAM_STATUS_CREATED, corepb.StreamStatus_STREAM_STATUS_EXISTS}, resp.Results[0].Status)
		id := ids.StreamID(resp.Results[0].Id)
		b.Add(it.tenant, id, sharding.ByStream(it.tenant, id, 32), it.entries)
	}
	obj, err := b.Finish()
	require.NoError(r.t, err)
	require.NoError(r.t, r.bucket.Put(ctx, path, obj.Data))
	_, err = r.stg.RegisterObjects(ctx, &corepb.RegisterObjectsRequest{Objects: []*corepb.ObjectRegistration{{Path: path, Size: int64(len(obj.Data)), Buckets: obj.BucketRanges(), Bits: uint32(bits)}}})
	require.NoError(r.t, err)
	r.lastObj, r.lastPath = obj, path
	r.paths = append(r.paths, path)
}

func (r *rig) syncAll() {
	r.t.Helper()
	for _, w := range r.workers {
		require.NoError(r.t, w.SyncOnce(context.Background()))
	}
}

// span is the FlushMaxAge of the rig's workers: a run that is open at the clock is closed by the time the clock has moved this far.
func (r *rig) span() time.Duration { return r.workers[0].cfg.FlushMaxAge }

// now is the time the test says it is.
func (r *rig) now() int64 { return r.clock.Load() }

// at sets the request time of the updates that follow to ts(0)+d, which can be earlier than it was, as when a leader changes
// or a wall clock is off, and sends every shard a Tick. The clock of a core is the largest request time it has seen.
func (r *rig) at(d time.Duration) {
	r.t.Helper()
	r.clock.Store(ts(0) + int64(d))
	r.tickCores()
}

// tick moves the request time on by d and sends every shard a Tick.
func (r *rig) tick(d time.Duration) {
	r.t.Helper()
	r.clock.Add(int64(d))
	r.tickCores()
}

func (r *rig) tickCores() {
	r.t.Helper()
	for _, w := range r.workers {
		require.NoError(r.t, w.TickOnce(context.Background()))
	}
}

// flushOnce is one flush of every worker, with the clock where it is. It returns how many runs were flushed.
func (r *rig) flushOnce() int {
	r.t.Helper()
	n := 0
	for _, w := range r.workers {
		k, err := w.FlushOnce(context.Background())
		require.NoError(r.t, err)
		n += k
	}
	return n
}

// advance moves the clock on by d, and then every worker syncs and flushes once, as its loops do. It returns how many runs were flushed.
func (r *rig) advance(d time.Duration) int {
	r.t.Helper()
	r.tick(d)
	r.syncAll()
	return r.flushOnce()
}

// settle lets time pass until nothing more is to be flushed: the clock moves on by FlushMaxAge, which is past the end of every run
// that is open, and the workers sync and flush after each step, until no worker has a run that is not flushed and no core lists a
// slice. What was pushed is adopted first, at the clock where it is. It returns how many runs were flushed.
func (r *rig) settle() int {
	r.t.Helper()
	r.syncAll()
	n := 0
	for round := 0; round < 10; round++ {
		r.tick(r.span())
		r.syncAll()
		n += r.flushOnce()
		if r.settled() {
			return n
		}
	}
	r.t.Fatal("the shards did not settle: something is not flushed, or a slice is not finalized")
	return n
}

func (r *rig) settled() bool {
	for _, w := range r.workers {
		if w.Unflushed() || len(r.slicesOf(w.cfg.Shard)) > 0 {
			return false
		}
	}
	return true
}

// progressOf reads from the core of a shard the progress of the streams of tenant "t" with these labels, in this order: the number of
// the last slice of the last run of each that was flushed, 0 for a stream with no row.
func (r *rig) progressOf(shard int, labels ...map[string]string) []uint64 {
	r.t.Helper()
	req := &corepb.GetStreamProgressRequest{}
	for _, l := range labels {
		req.Streams = append(req.Streams, &corepb.TenantStream{Tenant: "t", Id: uint64(streamID(l))})
	}
	resp, err := r.ing.GetStreamProgress(context.Background(), req, r.shards[shard].ID)
	require.NoError(r.t, err)
	return resp.Through
}

func eqm(n, v string) []*corepb.Matcher {
	return []*corepb.Matcher{{Name: n, Type: corepb.MatchType_MATCH_TYPE_EQUAL, Value: v}}
}

// recent merges the workers' recent reads.
func (r *rig) recent(tenant string, ms []*corepb.Matcher, start, end int64) map[string][]chunk.Entry {
	r.t.Helper()
	out := map[string][]chunk.Entry{}
	for _, w := range r.workers {
		res, err := w.Query(context.Background(), tenant, ms, start, end)
		require.NoError(r.t, err)
		for _, s := range res {
			out[s.Labels] = append(out[s.Labels], s.Entries...)
		}
	}
	return out
}

// stored reads what the Indexer and the chunks hold for a tenant.
func (r *rig) stored(tenant string, ms []*corepb.Matcher, start, end int64) map[string][]chunk.Entry {
	r.t.Helper()
	ctx := context.Background()
	out := map[string][]chunk.Entry{}
	// tests pass huge ranges; only the windows around the test data can hold anything
	lo, hi := ids.WindowOfNanos(max(start, ts(0)))-2, ids.WindowOfNanos(min(end, ts(0)))+2
	if end > ts(0)+int64(3*ids.WindowSize) {
		hi = ids.WindowOfNanos(ts(0)) + 2
	}
	for w := lo; w <= hi; w++ {
		unit := &corepb.UnitRef{Tenant: tenant, Window: w, Key: uint32(sharding.ByUnit(tenant, w, 0))}
		var cursor []byte
		for {
			sr, err := r.idx.SelectChunks(ctx, &corepb.SelectChunksRequest{Unit: unit, Matchers: ms, StartNs: start, EndNs: end, Limit: 3, Cursor: cursor})
			require.NoError(r.t, err)
			for _, st := range sr.Streams {
				for _, ref := range st.Chunks {
					data, err := r.bucket.Get(ctx, chunk.Key(tenant, ids.StreamID(st.Id), ref))
					require.NoError(r.t, err)
					require.NoError(r.t, chunk.Verify(data, ref))
					es, err := chunk.Read(ctx, data, start, end)
					require.NoError(r.t, err)
					out[st.Labels] = append(out[st.Labels], es...)
				}
			}
			if len(sr.NextCursor) == 0 {
				break
			}
			cursor = sr.NextCursor
		}
	}
	return out
}

func sortedLines(es []chunk.Entry) []string {
	var out []string
	for _, e := range es {
		out = append(out, fmt.Sprintf("%d:%s", e.Ts, e.Line))
	}
	sort.Strings(out)
	return out
}

func lineSet(m map[string][]chunk.Entry) map[string][]string {
	out := map[string][]string{}
	for k, v := range m {
		out[k] = sortedLines(v)
	}
	return out
}

func se(sec int64, line string) staging.Entry { return staging.Entry{Ts: ts(sec), Line: line} }

func fiveStreams() []item {
	var its []item
	for i := 0; i < 5; i++ {
		its = append(its, item{"t", map[string]string{"app": fmt.Sprintf("a%d", i), "env": []string{"prod", "dev"}[i%2]},
			[]staging.Entry{se(int64(i), fmt.Sprintf("a%d first", i)), se(int64(i)+10, fmt.Sprintf("a%d second", i))}})
	}
	return its
}

// ---- tests ----

func TestSyncAndRecentRead(t *testing.T) {
	r := newRig(t, 4, nil)
	r.push(fiveStreams()...)
	r.push(item{"other", map[string]string{"app": "a0"}, []staging.Entry{se(1, "other tenant")}})
	r.syncAll()
	r.syncAll() // repeated sync must not duplicate anything

	got := r.recent("t", []*corepb.Matcher{{Name: "app", Type: corepb.MatchType_MATCH_TYPE_REGEXP, Value: ".+"}}, 0, 1<<62)
	require.Len(t, got, 5)
	require.Equal(t, []string{fmt.Sprintf("%d:a2 first", ts(2)), fmt.Sprintf("%d:a2 second", ts(12))}, sortedLines(got[`{app="a2", env="prod"}`]))

	got = r.recent("t", eqm("env", "dev"), 0, 1<<62)
	require.Len(t, got, 2, "a1 and a3 are dev")
	got = r.recent("t", eqm("app", "a0"), ts(0), ts(10))
	require.Equal(t, []string{fmt.Sprintf("%d:a0 first", ts(0))}, sortedLines(got[`{app="a0", env="prod"}`]), "end is exclusive")
	require.Empty(t, r.recent("t", eqm("app", "nope"), 0, 1<<62))
	require.Len(t, r.recent("other", eqm("app", "a0"), 0, 1<<62), 1, "tenants are isolated")
	require.Empty(t, r.recent("nobody", eqm("app", "a0"), 0, 1<<62))
	_, err := r.workers[0].Query(context.Background(), "t", []*corepb.Matcher{{Name: "a", Type: corepb.MatchType_MATCH_TYPE_REGEXP, Value: "("}}, 0, 1)
	require.Error(t, err)
}

func TestFlushMovesDataToObjectsAndIndexer(t *testing.T) {
	r := newRig(t, 4, func(c *IngesterWorkerConfig) { c.LocalRetain = time.Minute })
	r.push(fiveStreams()...)
	r.syncAll()
	before := lineSet(r.recent("t", eqm("env", "prod"), 0, 1<<62))
	require.NotEmpty(t, before)

	require.Zero(t, r.flushOnce(), "nothing is due: no run is over on the clock of the core, and none is as large as a chunk")
	flushed := r.settle()
	require.Positive(t, flushed)
	require.Equal(t, 5, flushed, "every stream was flushed, each by the shard that owns it")
	chunks, err := r.bucket.List(context.Background(), "chunks/")
	require.NoError(t, err)
	require.Len(t, chunks, 5, "one chunk per stream: five streams in the window")

	// the objects and the Indexer now hold exactly what the ingesters held
	require.Equal(t, before, lineSet(r.stored("t", eqm("env", "prod"), 0, 1<<62)))
	require.Equal(t, lineSet(r.recent("t", eqm("env", "dev"), 0, 1<<62)), lineSet(r.stored("t", eqm("env", "dev"), 0, 1<<62)))

	// nothing is pending any more
	for _, sh := range r.shards {
		sl, _ := r.ing.ListSlices(context.Background(), &corepb.ListSlicesRequest{}, sh.ID)
		require.Empty(t, sl.Slices, "finalized slices are not listed")
	}

	// once the local retain period is over the next sync forgets the data, and then only the Indexer has it
	r.syncAll() // the first sync notices that the core stopped listing the slices
	for _, w := range r.workers {
		require.Positive(t, w.LocalSlices(), "still retained, so a lagging reader of the Indexer can find the data")
	}
	r.advance(2 * time.Minute) // on the clock of the core
	for _, w := range r.workers {
		require.Zero(t, w.LocalSlices())
	}
	require.Empty(t, r.recent("t", eqm("env", "prod"), 0, 1<<62))
	require.Equal(t, before, lineSet(r.stored("t", eqm("env", "prod"), 0, 1<<62)))
}

// A stream whose run is as large as a chunk is flushed at once, before its age is over, and a run that is not is flushed when the
// clock of the core passes the end of its age and not before.
func TestARunIsFlushedWhenItIsAChunkOrItsAgeIsOver(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.ChunkTargetBytes = 100; c.FlushMaxAge = 1000 * time.Second })
	r.push(item{"t", map[string]string{"a": "1"}, []staging.Entry{se(0, "tiny")}})
	r.syncAll()
	require.Zero(t, r.flushOnce(), "too small, and the run is not over")
	r.push(item{"t", map[string]string{"a": "1"}, []staging.Entry{se(1, noise(200, "z"))}})
	r.syncAll()
	require.Equal(t, 1, r.flushOnce(), "now the run holds a chunk's worth: it is cut at once, though its age is far from over")
	sl := r.slicesOf(r.shards[0])
	require.Empty(t, sl, "and its slices are finalized: nothing else is in them")
}

// A run ends FlushMaxAge after the first moment its stream is seen, on the replicated clock, and not at a line of a grid: this stream is
// first seen 407 s into the window, with a FlushMaxAge of 1000 s, so its run is closed and flushed when the clock reaches 1407 s,
// and not at 1000 s, where a grid of FlushMaxAge would cut it. The wall clock plays no part: the test sleeps for no time at all and
// moves the clock of the core by hand. A line that comes after the run is over starts another run, which counts from its own time.
func TestARunEndsFlushMaxAgeAfterItsStreamWasFirstSeen(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.FlushMaxAge = 1000 * time.Second })
	r.at(407 * time.Second)
	r.push(item{"t", map[string]string{"a": "1"}, []staging.Entry{se(0, "x")}})
	r.syncAll()
	require.EqualValues(t, ts(0)+int64(407*time.Second), r.slicesOf(r.shards[0])[0].AdoptedAt, "adopted at the clock of the core")
	require.Zero(t, r.flushOnce())
	require.True(t, r.workers[0].Unflushed())

	require.Zero(t, r.advance(593*time.Second), "at 1000 s, where a grid of FlushMaxAge has a line: the run is 593 s old")
	require.Zero(t, r.advance(406*time.Second), "at 1406 s")
	require.Zero(t, r.advance(time.Second-1), "1 ns before the end of the run")
	require.Len(t, r.slicesOf(r.shards[0]), 1)
	require.Equal(t, 1, r.advance(1), "at 1407 s the run is closed and flushed")
	require.Empty(t, r.slicesOf(r.shards[0]))

	// the lines of a later time are another run, which counts from the time they are seen
	r.push(item{"t", map[string]string{"a": "1"}, []staging.Entry{se(2, "y")}})
	r.syncAll() // adopted at 1407 s, so the run ends at 2407 s, not at the grid line at 2000 s
	require.Zero(t, r.advance(593*time.Second), "2000 s")
	require.Zero(t, r.advance(406*time.Second))
	require.Equal(t, 1, r.advance(time.Second))
	chunks, _ := r.bucket.List(context.Background(), "chunks/")
	require.Len(t, chunks, 2, "a chunk for each run")
}

// A stream that lives for less than FlushMaxAge makes one run and one chunk, however it falls on a grid: this one has lines either
// side of a multiple of FlushMaxAge, which would cut it in two if there was one.
func TestAShortLivedStreamMakesOneChunkWhereverItStarted(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.FlushMaxAge = 1000 * time.Second })
	x := map[string]string{"app": "x"}
	for i, at := range []time.Duration{999 * time.Second, 1001 * time.Second, 1300 * time.Second, 1900 * time.Second} {
		r.at(at)
		r.push(item{"t", x, []staging.Entry{se(int64(i), fmt.Sprintf("line %d", i))}})
		r.syncAll()
		require.Zero(t, r.flushOnce(), "the run is not over: it began at 999 s")
	}
	require.Zero(t, r.advance(98*time.Second+999999999), "1 ns before 1999 s, the end of the run")
	require.Equal(t, 1, r.advance(1))
	chunks, _ := r.bucket.List(context.Background(), "chunks/")
	require.Len(t, chunks, 1, "one chunk")
	require.Len(t, r.stored("t", eqm("app", "x"), 0, 1<<62)[`{app="x"}`], 4, "with every line")
}

func TestRetriedPushesDeduplicateAtFlush(t *testing.T) {
	r := newRig(t, 2, nil)
	it := item{"t", map[string]string{"app": "x"}, []staging.Entry{se(0, "one"), se(1, "two")}}
	r.push(it)
	r.push(it) // the client retried the whole push after a timeout
	r.push(item{"t", map[string]string{"app": "x"}, []staging.Entry{se(1, "two"), se(2, "three")}})
	r.syncAll()
	want := []string{fmt.Sprintf("%d:one", ts(0)), fmt.Sprintf("%d:two", ts(1)), fmt.Sprintf("%d:three", ts(2))}
	sort.Strings(want)
	require.Equal(t, want, sortedLines(r.recent("t", eqm("app", "x"), 0, 1<<62)[`{app="x"}`]), "recent reads deduplicate")
	r.settle()
	require.Equal(t, 3, len(r.stored("t", eqm("app", "x"), 0, 1<<62)[`{app="x"}`]), "and so does the object")
}

func TestPushSpanningTwoWindows(t *testing.T) {
	r := newRig(t, 1, nil)
	w0 := ids.WindowStart(ids.WindowOfNanos(ts(0)))
	edge := w0.Add(ids.WindowSize).UnixNano() // first instant of the next window
	r.push(item{"t", map[string]string{"a": "1"}, []staging.Entry{{Ts: edge - 5, Line: "before"}, {Ts: edge, Line: "at the edge"}, {Ts: edge + 5, Line: "after"}}})
	r.syncAll()

	require.Equal(t, 1, r.settle(), "one stream")
	chunks, _ := r.bucket.List(context.Background(), "chunks/")
	require.Len(t, chunks, 2, "a chunk never crosses a window: one chunk for each")
	sl, _ := r.ing.ListSlices(context.Background(), &corepb.ListSlicesRequest{}, r.shards[0].ID)
	require.Empty(t, sl.Slices, "the slice is finalized, as every stream in it is flushed")

	got := r.stored("t", eqm("a", "1"), edge-100, edge+100)
	want := []string{fmt.Sprintf("%d:after", edge+5), fmt.Sprintf("%d:at the edge", edge), fmt.Sprintf("%d:before", edge-5)}
	sort.Strings(want)
	require.Equal(t, want, sortedLines(got[`{a="1"}`]))
}

// A flush that fails leaves the streams as they were: nothing is registered, the slices are not finalized, the lines are still
// served, and the next flush does it again.
func TestFailedUploadLeavesTheStreamsUnflushedAndRetries(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	r := newRig(t, 1, nil)
	r.workers[0].cfg.Bucket = &hookBucket{Bucket: r.bucket, beforePut: func(k string) error {
		if fail.Load() && strings.HasPrefix(k, "chunks/") {
			return errors.New("injected put failure")
		}
		return nil
	}}
	r.push(fiveStreams()...)
	r.syncAll()
	r.tick(r.span()) // the runs are over on the clock of the core, so they close, and the flush fails at the upload
	r.syncAll()

	_, err := r.workers[0].FlushOnce(context.Background())
	require.Error(t, err)
	require.Empty(t, r.stored("t", eqm("env", "prod"), 0, 1<<62), "nothing was registered")
	sl, _ := r.ing.ListSlices(context.Background(), &corepb.ListSlicesRequest{}, r.shards[0].ID)
	require.Len(t, sl.Slices, 1, "the slice is not finalized")
	require.Len(t, r.recent("t", anyApp, 0, 1<<62), 5, "and the lines are still served")

	fail.Store(false)
	n, err := r.workers[0].FlushOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 5, n)
	require.Len(t, r.stored("t", eqm("env", "prod"), 0, 1<<62), 3)
	sl, _ = r.ing.ListSlices(context.Background(), &corepb.ListSlicesRequest{}, r.shards[0].ID)
	require.Empty(t, sl.Slices)
}

// The Indexer refuses the chunks once. The chunks are in the object store already, but the streams are not counted as flushed,
// so the next flush uploads the same chunks (the same keys) and registers them: nothing is lost and nothing is doubled.
func TestAFailedRegistrationIsRetriedWithoutLossOrDoubling(t *testing.T) {
	r := newRig(t, 1, nil)
	flaky := &flakyIndexer{IndexerClientApi: r.idx}
	flaky.failAddChunks.Store(1)
	r.workers[0].cfg.Indexer = flaky
	r.push(fiveStreams()...)
	r.syncAll()
	expected := lineSet(r.recent("t", anyApp, 0, 1<<62))
	r.tick(r.span())
	r.syncAll()

	_, err := r.workers[0].FlushOnce(context.Background())
	require.Error(t, err)
	require.Empty(t, r.stored("t", eqm("env", "prod"), 0, 1<<62), "not visible in the Indexer yet")
	require.NotEmpty(t, r.recent("t", eqm("env", "prod"), 0, 1<<62), "but the ingester still serves it: nothing is lost in between")
	sl, _ := r.ing.ListSlices(context.Background(), &corepb.ListSlicesRequest{}, r.shards[0].ID)
	require.Len(t, sl.Slices, 1)

	n, err := r.workers[0].FlushOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 5, n)
	require.Equal(t, expected, lineSet(r.stored("t", anyApp, 0, 1<<62)), "each line once")
	chunks, _ := r.bucket.List(context.Background(), "chunks/")
	require.Len(t, chunks, 5, "the second attempt wrote the same objects as the first")
}

// Two replicas flush the same streams, as when a leader stalls and another takes over, and then the first one wakes up and finishes.
// Both cut the same runs, so the chunks are the same objects and registering them is idempotent: every line is there once, and the
// slices are finalized once.
func TestTwoWorkersFlushingTheSameDataLeaveEachLineOnce(t *testing.T) {
	r := newRig(t, 1, nil)
	stalled := r.addReplica(0, nil)
	r.push(fiveStreams()...)
	r.syncAll()
	expected := lineSet(r.recent("t", anyApp, 0, 1<<62))
	r.tick(r.span())
	r.syncAll()
	require.NoError(t, stalled.SyncOnce(context.Background()))

	release := make(chan struct{})
	var releaseOnce sync.Once
	letGo := func() { releaseOnce.Do(func() { close(release) }) }
	defer letGo()
	reached := make(chan struct{})
	var once sync.Once
	stalled.cfg.Bucket = &hookBucket{Bucket: r.bucket, beforePut: func(k string) error {
		once.Do(func() { close(reached); <-release })
		return nil
	}}
	done := make(chan error, 1)
	go func() { _, err := stalled.FlushOnce(context.Background()); done <- err }()
	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		t.Fatal("the first flusher did not get as far as its first upload")
	}

	// the other worker flushes everything while the first one is stuck in its first upload
	n, err := r.workers[0].FlushOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 5, n)
	sl, _ := r.ing.ListSlices(context.Background(), &corepb.ListSlicesRequest{}, r.shards[0].ID)
	require.Empty(t, sl.Slices)

	letGo()
	require.NoError(t, <-done, "the second flusher is not an error: it only repeats work")
	chunks, _ := r.bucket.List(context.Background(), "chunks/")
	require.Len(t, chunks, 5, "the same five objects")
	require.Equal(t, expected, lineSet(r.stored("t", anyApp, 0, 1<<62)), "each line exactly once")
}

// Streams are flushed on their own. A thick stream is cut into runs of a chunk's worth, and each is flushed when it is cut, long
// before its age is over. A thin stream is one run for FlushMaxAge from its first line, which is flushed when the clock passes its
// end, so it gathers all its lines of the period in one chunk. A slice is finalized only when no run that is not flushed has a line in
// it, so the slices wait for the thin stream.
func TestAThickStreamFlushesOftenAndAThinOneInOneLargerChunk(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) {
		c.ChunkTargetBytes = 500
		c.FlushMaxAge = 1000 * time.Second
	})
	ctx := context.Background()
	thick := map[string]string{"app": "thick"}
	thin := map[string]string{"app": "thin"}
	for i := 0; i < 3; i++ {
		r.push(
			item{"t", thick, []staging.Entry{se(int64(i*10), noise(600, "t"))}},
			item{"t", thin, []staging.Entry{se(int64(i*10), fmt.Sprintf("thin line %d", i))}},
		)
		r.syncAll()
		require.Equal(t, 1, r.flushOnce(), "only the thick stream is cut, round %d", i)
		r.tick(time.Minute)
	}
	chunksOf := func(app string) []*corepb.ChunkRef {
		var refs []*corepb.ChunkRef
		unit := &corepb.UnitRef{Tenant: "t", Window: ids.WindowOfNanos(ts(0)), Key: uint32(sharding.ByUnit("t", ids.WindowOfNanos(ts(0)), 0))}
		sr, err := r.idx.SelectChunks(ctx, &corepb.SelectChunksRequest{Unit: unit, Matchers: eqm("app", app), StartNs: 0, EndNs: 1 << 62})
		require.NoError(t, err)
		for _, st := range sr.Streams {
			refs = append(refs, st.Chunks...)
		}
		return refs
	}
	require.Len(t, chunksOf("thick"), 3, "a chunk every time")
	require.Empty(t, chunksOf("thin"), "the thin stream waits")
	require.Len(t, r.slicesOf(r.shards[0]), 3, "and holds all three slices with it, though the thick stream is flushed in all of them")

	require.Equal(t, 1, r.advance(time.Hour))
	thinChunks := chunksOf("thin")
	require.Len(t, thinChunks, 1, "one chunk")
	require.EqualValues(t, 3, thinChunks[0].Entries, "with the lines of all three slices")
	require.Empty(t, r.slicesOf(r.shards[0]), "now the slices are finalized")
}

// The slices are finalized in order: a newer slice whose lines are all flushed waits for an older one that is not.
func TestASliceWaitsForAnOlderSlice(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) {
		c.ChunkTargetBytes = 500
		c.FlushMaxAge = 1000 * time.Second
	})
	r.push(item{"t", map[string]string{"app": "thin"}, []staging.Entry{se(0, "old thin line")}}, item{"t", map[string]string{"app": "thick"}, []staging.Entry{se(0, noise(600, "a"))}})
	r.push(item{"t", map[string]string{"app": "thick"}, []staging.Entry{se(10, noise(600, "b"))}})
	r.syncAll()
	require.Equal(t, 2, r.flushOnce(), "the thick stream, a run in each slice")
	require.Len(t, r.slicesOf(r.shards[0]), 2, "slice 2 holds only flushed lines, and still waits for slice 1")

	r.advance(2000 * time.Second)
	require.Empty(t, r.slicesOf(r.shards[0]))
}

// F, the slice up to which the core is told that everything is flushed, is the one before the first line of the oldest run that is not
// flushed, and may be inside a run that is: nothing needs a place between runs. A thick stream's run, flushed, spans slices 1 and 2,
// where a thin stream's run, still open, begins in slice 2: slice 1 is finalized, with the thick run's last line in slice 2, because the
// core holds the thick stream's progress, slice 2, and a replica that starts from slice 2 skips the tail of the thick run.
func TestTheFinalizedPrefixMayEndInsideAFlushedRun(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) {
		c.ChunkTargetBytes = 500
		c.FlushMaxAge = 1000 * time.Second
	})
	thick := map[string]string{"app": "thick"}
	thin := map[string]string{"app": "thin"}
	r.push(item{"t", thick, []staging.Entry{se(0, noise(300, "a"))}})
	r.syncAll()
	r.push(item{"t", thick, []staging.Entry{se(1, noise(300, "b"))}}, item{"t", thin, []staging.Entry{se(1, "a thin line")}})
	r.syncAll()
	require.Equal(t, 1, r.flushOnce(), "the thick run, slices 1 and 2: the thin run is open")
	st, err := r.workers[0].localStore()
	require.NoError(t, err)
	first, ok := st.FirstUnflushedSeq()
	require.True(t, ok)
	require.EqualValues(t, 2, first, "everything in slice 1 is flushed")
	sl := r.slicesOf(r.shards[0])
	require.Len(t, sl, 1, "so slice 1 is finalized, though the last line of the thick run is in slice 2")
	require.EqualValues(t, 2, sl[0].Seq)
	require.Equal(t, []uint64{2, 0}, r.progressOf(0, thick, thin), "and the core holds the progress of the thick stream: its run ends in slice 2")

	// time passing inside the run changes nothing: slice 2 is released when the thin run is flushed
	r.at(500 * time.Second)
	r.syncAll()
	require.Zero(t, r.flushOnce())
	require.Len(t, r.slicesOf(r.shards[0]), 1)

	require.Equal(t, 1, r.advance(500*time.Second), "the thin run, 1000 s after it was first seen")
	require.Empty(t, r.slicesOf(r.shards[0]), "and now slice 2 is finalized")
	require.Equal(t, []uint64{0, 0}, r.progressOf(0, thick, thin), "and the rows of the progress that the prefix has reached are gone")
}

// What F is does not depend on the lines of a flushed run being on the disk: they leave it after the retain period, and the slices
// that are finalized, and those that are not, stay as they were.
func TestTheFinalizedPrefixDoesNotDependOnTheLinesOfAFlushedRunBeingOnTheDisk(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) {
		c.LocalRetain = time.Minute
		c.ChunkTargetBytes = 500
		c.FlushMaxAge = 1000 * time.Second
	})
	thick := map[string]string{"app": "thick"}
	thin := map[string]string{"app": "thin"}
	r.push(item{"t", thick, []staging.Entry{se(0, noise(300, "a"))}})
	r.syncAll()
	r.push(item{"t", thick, []staging.Entry{se(1, noise(300, "b"))}}, item{"t", thin, []staging.Entry{se(1, "a thin line")}})
	r.syncAll()
	require.Equal(t, 1, r.flushOnce(), "the thick run, slices 1 and 2")
	require.Len(t, r.slicesOf(r.shards[0]), 1, "slice 1 is finalized")

	r.tick(3 * time.Minute) // the run of the thin stream, 1000 s, is not over, and the retain period is
	for i := 0; i < 3; i++ {
		r.syncAll()
	}
	st := mustStore(t, r.workers[0])
	require.Equal(t, 1, st.Stats().Streams, "the lines of the thick run are off the disk, the thin stream's are not")
	require.Zero(t, r.flushOnce())
	sl := r.slicesOf(r.shards[0])
	require.Len(t, sl, 1, "and slice 2 is still not finalized: the thin run has lines in it")
	require.EqualValues(t, 2, sl[0].Seq)

	require.Equal(t, 1, r.advance(time.Hour), "the thin run")
	require.Empty(t, r.slicesOf(r.shards[0]))
}

func TestRecentReadDoesNotPollTheStagingService(t *testing.T) {
	spy := &stagingSpy{}
	r := newRig(t, 2, func(c *IngesterWorkerConfig) {
		spy.StagingServiceClientApi = c.Staging
		c.Staging = spy
	})
	all := []*corepb.Matcher{{Name: "app", Type: corepb.MatchType_MATCH_TYPE_REGEXP, Value: ".+"}}

	r.push(fiveStreams()...) // registered with the StagingService, but no worker has polled yet
	for i := 0; i < 3; i++ {
		require.Empty(t, r.recent("t", all, 0, 1<<62), "the acknowledged push is not visible before the sync loop ran")
	}
	require.Empty(t, spy.takeListPending(), "reads never list staging objects")

	r.syncAll() // what the sync loop does every SyncInterval
	require.NotEmpty(t, spy.takeListPending(), "the sync loop is what polls")
	require.Len(t, r.recent("t", all, 0, 1<<62), 5)
	require.Len(t, r.recent("t", all, 0, 1<<62), 5)
	require.Empty(t, spy.takeListPending(), "and the reads after it polled nothing either")
}

// pagedIngester is a client of the Ingester that runs a hook after the first page of ListSlices has been read, as when time passes
// between two pages of a long listing, and counts the FinalizeThrough calls.
type pagedIngester struct {
	coreapis.IngesterClientApi
	lists      atomic.Int32
	finalizes  atomic.Int32
	afterFirst func()
}

func (p *pagedIngester) ListSlices(ctx context.Context, req *corepb.ListSlicesRequest, shardID string, opts ...mrpc.CallOption) (*corepb.ListSlicesResponse, error) {
	resp, err := p.IngesterClientApi.ListSlices(ctx, req, shardID, opts...)
	if err == nil && p.lists.Add(1) == 1 && p.afterFirst != nil {
		p.afterFirst()
	}
	return resp, err
}

func (p *pagedIngester) FinalizeThrough(ctx context.Context, req *corepb.FinalizeThroughRequest, shardID string, opts ...mrpc.CallOption) (*corepb.FinalizeThroughResponse, error) {
	p.finalizes.Add(1)
	return p.IngesterClientApi.FinalizeThrough(ctx, req, shardID, opts...)
}

// A shard that lists more slices than one page holds is synced in pages, and all of them are held. The sync goes by the clock that
// came with the first page, read before any later page, and no later: a slice adopted from the time of that clock on cannot belong to
// a run that the clock has passed, but nothing says this of a clock read later, so the sync does not borrow one from a later page.
// The slices are finalized in steps, as one transaction is not made of thousands.
func TestASyncOfMoreThanAPageOfSlicesHoldsThemAllAndGoesByTheClockOfTheFirstPage(t *testing.T) {
	r := newRig(t, 1, nil)
	w := r.workers[0]
	ctx := context.Background()
	r.push(item{"t", map[string]string{"app": "x"}, []staging.Entry{se(0, "a line")}})

	// the one staging object, under 2005 paths (the core adopts a path once): three pages, and two steps of finalizing
	const n = 2005
	g := r.lastObj.Groups
	data, err := r.bucket.Get(ctx, r.lastPath)
	require.NoError(t, err)
	slices := make([]*corepb.StagedSlice, n)
	for i := range slices {
		path := r.lastPath
		if i > 0 {
			path = fmt.Sprintf("staging/copy-%d.cpb", i)
			require.NoError(t, r.bucket.Put(ctx, path, data))
		}
		slices[i] = &corepb.StagedSlice{Path: path, Offset: g[0].Offset, Length: g[len(g)-1].Offset + g[len(g)-1].Length - g[0].Offset, KeyLo: 0, KeyHi: 1<<32 - 1}
	}
	for rest := slices; len(rest) > 0; { // in requests of what an update takes
		k := min(len(rest), corepb.MaxAdoptSlices)
		ar, err := r.ing.AdoptSlices(ctx, &corepb.AdoptSlicesRequest{Slices: rest[:k]}, r.shards[0].ID)
		require.NoError(t, err)
		require.EqualValues(t, k, ar.Adopted)
		rest = rest[k:]
	}

	paged := &pagedIngester{IngesterClientApi: r.ing, afterFirst: func() { r.at(30 * time.Second) }}
	w.cfg.Ingester = paged
	require.NoError(t, w.SyncOnce(ctx))
	require.EqualValues(t, 3, paged.lists.Load(), "1000, 1000 and 5 slices")
	require.Equal(t, n, w.LocalSlices())
	require.EqualValues(t, ts(0), workerClock(w), "the clock of the first page, not of a later one")
	lr, err := r.ing.ListSlices(ctx, &corepb.ListSlicesRequest{Limit: 1}, r.shards[0].ID)
	require.NoError(t, err)
	require.EqualValues(t, ts(0)+int64(30*time.Second), lr.Clock, "the clock of the core had moved on while the pages were read")
	require.Len(t, r.recent("t", anyApp, 0, 1<<62), 1)

	require.Equal(t, 1, r.settle(), "the stream is one run of all the slices")
	require.EqualValues(t, 3, paged.finalizes.Load(), "1000 slices, 1000 and then 5")
	require.Empty(t, r.slicesOf(r.shards[0]))
	require.Zero(t, r.flushOnce())
	require.EqualValues(t, 3, paged.finalizes.Load(), "a flush with nothing new to finalize does not ask the core again")
}
