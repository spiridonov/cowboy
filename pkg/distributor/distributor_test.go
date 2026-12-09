package distributor

import (
	"context"
	"errors"
	"fmt"
	"math/bits"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/idservice"
	"github.com/spiridonov/cowboy/pkg/nodestore"
	"github.com/spiridonov/cowboy/pkg/objstore"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/staging"
	"github.com/spiridonov/cowboy/pkg/topology"
)

// spyIds wraps the IdService client to count calls.
type spyIds struct {
	coreapis.IdServiceClientApi
	lookups, resolves, touches atomic.Int64
	touched                    atomic.Int64                  // streams in all touches
	gate                       atomic.Pointer[chan struct{}] // if set, LookupStreams waits for it to close
	failResolves               atomic.Int64                  // the next this many ResolveStreams calls fail
}

func (s *spyIds) LookupStreams(ctx context.Context, r *corepb.LookupStreamsRequest, o ...mrpc.CallOption) (*corepb.LookupStreamsResponse, error) {
	s.lookups.Add(1)
	if g := s.gate.Load(); g != nil {
		<-*g
	}
	return s.IdServiceClientApi.LookupStreams(ctx, r, o...)
}

func (s *spyIds) ResolveStreams(ctx context.Context, r *corepb.ResolveStreamsRequest, o ...mrpc.CallOption) (*corepb.ResolveStreamsResponse, error) {
	s.resolves.Add(1)
	if s.failResolves.Add(-1) >= 0 {
		return nil, errors.New("the IdService is not there")
	}
	return s.IdServiceClientApi.ResolveStreams(ctx, r, o...)
}

func (s *spyIds) TouchStreams(ctx context.Context, r *corepb.TouchStreamsRequest, shardID string, o ...mrpc.CallOption) (*corepb.TouchStreamsResponse, error) {
	s.touches.Add(1)
	s.touched.Add(int64(len(r.Streams)))
	return s.IdServiceClientApi.TouchStreams(ctx, r, shardID, o...)
}

// spyStaging wraps the StagingService client to count registrations, inject failures and hold
// a registration back.
type spyStaging struct {
	coreapis.StagingServiceClientApi
	registers atomic.Int64
	fail      atomic.Bool
	objects   atomic.Int64                  // objects in all the registrations
	gate      atomic.Pointer[chan struct{}] // if set, RegisterObjects waits for it to close
}

func (s *spyStaging) RegisterObjects(ctx context.Context, r *corepb.RegisterObjectsRequest, o ...mrpc.CallOption) (*corepb.RegisterObjectsResponse, error) {
	s.registers.Add(1)
	s.objects.Add(int64(len(r.Objects)))
	if g := s.gate.Load(); g != nil {
		<-*g
	}
	if s.fail.Load() {
		return nil, errors.New("injected RegisterObjects failure")
	}
	return s.StagingServiceClientApi.RegisterObjects(ctx, r, o...)
}

type failingBucket struct {
	objstore.Bucket
	failPut atomic.Bool
}

func (b *failingBucket) Put(ctx context.Context, k string, d []byte) error {
	if b.failPut.Load() {
		return errors.New("injected Put failure")
	}
	return b.Bucket.Put(ctx, k, d)
}

func newIdService(t *testing.T, cfg idservice.Config) coreapis.IdServiceClientApi {
	t.Helper()
	ns, err := nodestore.Open("")
	require.NoError(t, err)
	t.Cleanup(ns.Close)
	return coreapis.NewIdServiceNonclusteredStub(1, &coreapis.IdServiceNonclusteredApplicationCoresFactory{
		CowboyIdServiceCoreFactoryFunc: func(id string, lo, hi cluster.ShardKey) coreapis.CowboyIdServiceCoreApi {
			return coreapis.NewCowboyIdServiceValidatingCore(idservice.NewCore(ns.DB, ns.Prefix(id), lo, hi, cfg))
		},
	}, nil)
}

// memStaging is an in-memory StagingService client. It checks every registration with the request's own validation, as the
// client stub does before it sends one, and keeps the accepted ones. The real core is tested in pkg/stagingservice and the
// whole path in pkg/cowboy; what these tests look at is what a Distributor registers.
type memStaging struct {
	coreapis.StagingServiceClientApi // nil: a method the Distributor does not use panics

	mu    sync.Mutex
	paths map[string]bool
	reqs  []*corepb.ObjectRegistration
	calls int // RegisterObjects calls that registered something
}

func (m *memStaging) RegisterObjects(_ context.Context, r *corepb.RegisterObjectsRequest, _ ...mrpc.CallOption) (*corepb.RegisterObjectsResponse, error) {
	if err := r.Validate(); err != nil {
		return nil, mrpc.NewError(mrpc.InvalidRequest, err.Error())
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.paths == nil {
		m.paths = map[string]bool{}
	}
	resp := &corepb.RegisterObjectsResponse{Duplicate: make([]bool, len(r.Objects))}
	registered := false
	for i, o := range r.Objects {
		if m.paths[o.Path] {
			resp.Duplicate[i] = true
			continue
		}
		m.paths[o.Path] = true
		m.reqs = append(m.reqs, o)
		registered = true
	}
	if registered {
		m.calls++
	}
	return resp, nil
}

// callCount is how many RegisterObjects calls registered something.
func (m *memStaging) callCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

// registered is the objects that were accepted, in order.
func (m *memStaging) registered() []*corepb.ObjectRegistration {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]*corepb.ObjectRegistration(nil), m.reqs...)
}

func newStagingService(t *testing.T) *memStaging {
	t.Helper()
	return &memStaging{}
}

// mustNew starts a Distributor that has a valid configuration.
func mustNew(t *testing.T, cfg Config) *Distributor {
	t.Helper()
	d, err := New(cfg)
	require.NoError(t, err)
	return d
}

type fixture struct {
	d      *Distributor
	ids    *spyIds
	stg    *spyStaging
	mem    *memStaging
	bucket *failingBucket
	now    atomic.Int64
}

func newFixture(t *testing.T, tune func(*Config)) *fixture {
	t.Helper()
	f := &fixture{}
	f.now.Store(time.Now().UnixNano())
	f.ids = &spyIds{IdServiceClientApi: newIdService(t, idservice.Config{})}
	f.mem = newStagingService(t)
	f.stg = &spyStaging{StagingServiceClientApi: f.mem}
	f.bucket = &failingBucket{Bucket: objstore.NewMemory()}
	cfg := Config{IdService: f.ids, Staging: f.stg, Bucket: f.bucket, FlushInterval: 5 * time.Millisecond,
		Now: func() time.Time { return time.Unix(0, f.now.Load()) }}
	if tune != nil {
		tune(&cfg)
	}
	f.d = mustNew(t, cfg)
	t.Cleanup(f.d.Close)
	return f
}

func lbl(i int) map[string]string { return map[string]string{"app": fmt.Sprintf("s%d", i)} }

func one(l map[string]string, ts int64, line string) []Stream {
	return []Stream{{Labels: l, Entries: []Entry{{Ts: ts, Line: line}}}}
}

// read returns the streams of one registered object, frame by frame, the way an Ingester shard of that bucket would read
// them: a range GET of the frame the registration names, decoded on its own. Every stream must be in the bucket its
// registration puts it in, for the bits the registration says, and the object must say the same about itself.
func (f *fixture) read(t *testing.T, req *corepb.ObjectRegistration) []staging.StreamData {
	t.Helper()
	ctx := context.Background()
	whole, err := f.bucket.Get(ctx, req.Path)
	require.NoError(t, err)
	require.EqualValues(t, req.Size, len(whole), "the registered size is the object's")
	hbits, groups, err := staging.ReadHeader(whole)
	require.NoError(t, err)
	require.EqualValues(t, req.Bits, hbits, "the object carries the bits it was registered with")
	require.Equal(t, groups, staging.GroupsOf(req.Buckets), "and the buckets")

	var out []staging.StreamData
	for _, br := range req.Buckets {
		raw, err := f.bucket.GetRange(ctx, req.Path, br.Offset, br.Length)
		require.NoError(t, err)
		data, err := staging.Decode(raw)
		require.NoError(t, err)
		require.NotEmpty(t, data, "an empty bucket has no frame")
		for _, sd := range data {
			key := sharding.ByStream(sd.Tenant, sd.ID, f.d.cfg.KeyBits)
			require.EqualValues(t, br.Bucket, sharding.KeyBucket(key, int(req.Bits)), "stream %d is in the frame of bucket %d, of %d bits", sd.ID, br.Bucket, req.Bits)
		}
		out = append(out, data...)
	}
	return out
}

// staged returns every line of every registered staging object, by "tenant/id", read back frame by frame.
func (f *fixture) staged(t *testing.T) map[string][]staging.Entry {
	t.Helper()
	out := map[string][]staging.Entry{}
	for _, req := range f.mem.registered() {
		for _, sd := range f.read(t, req) {
			k := fmt.Sprintf("%s/%d", sd.Tenant, sd.ID)
			out[k] = append(out[k], sd.Entries...)
		}
	}
	return out
}

func (f *fixture) objects(t *testing.T) int {
	t.Helper()
	return len(f.mem.registered())
}

func idOf(t *testing.T, f *fixture, tenant string, l map[string]string) uint64 {
	t.Helper()
	_, canon := ids.Canonical(l)
	r, err := f.ids.IdServiceClientApi.LookupStreams(context.Background(), &corepb.LookupStreamsRequest{Tenant: tenant, Streams: []*corepb.StreamReg{{Labels: canon}}})
	require.NoError(t, err)
	require.Equal(t, corepb.StreamStatus_STREAM_STATUS_EXISTS, r.Results[0].Status)
	return r.Results[0].Id
}

// However many streams, tenants and shards a flush spans, it costs one PUT and one write to
// the StagingService. This is the availability argument for the whole design.
func TestOneRegistrationPerFlushWhateverTheShards(t *testing.T) {
	f := newFixture(t, nil)
	var streams []Stream
	for i := 0; i < 60; i++ {
		streams = append(streams, Stream{Labels: lbl(i), Entries: []Entry{{Ts: int64(i + 1), Line: fmt.Sprintf("line %d", i)}}})
	}
	require.NoError(t, f.d.Push(context.Background(), "t", streams))
	require.EqualValues(t, 1, f.stg.registers.Load(), "one registration for 60 streams over all IdService shards")
	require.Equal(t, 1, f.objects(t))

	got := f.staged(t)
	require.Len(t, got, 60)
	for i := 0; i < 60; i++ {
		id := idOf(t, f, "t", lbl(i))
		require.Equal(t, []staging.Entry{{Ts: int64(i + 1), Line: fmt.Sprintf("line %d", i)}}, got[fmt.Sprintf("t/%d", id)], "stream %d is in the object under its IdService ID", i)
	}
}

func TestConcurrentPushesShareObjects(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.FlushInterval = 30 * time.Millisecond })
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			require.NoError(t, f.d.Push(context.Background(), "t", one(lbl(i), int64(i+1), "x")))
		}(i)
	}
	wg.Wait()
	require.Len(t, f.staged(t), 20)
	require.Less(t, f.stg.registers.Load(), int64(20), "pushes that arrive together are written together")
}

// A push is acknowledged when the registration commits and not before.
func TestPushIsAckedOnlyAfterTheRegistrationCommits(t *testing.T) {
	f := newFixture(t, nil)
	gate := make(chan struct{})
	f.stg.gate.Store(&gate)
	done := make(chan error, 1)
	go func() { done <- f.d.Push(context.Background(), "t", one(lbl(1), 1, "a")) }()
	select {
	case err := <-done:
		t.Fatalf("acknowledged before the registration committed: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	require.EqualValues(t, 1, f.stg.registers.Load(), "the object was PUT and registration is under way")
	close(gate)
	require.NoError(t, <-done)
	require.Equal(t, 1, f.objects(t))
}

func TestObjectStoreFailureFailsEveryPushAndRegistersNothing(t *testing.T) {
	f := newFixture(t, nil)
	f.bucket.failPut.Store(true)
	require.Error(t, f.d.Push(context.Background(), "t", one(lbl(1), 1, "a")))
	require.Zero(t, f.stg.registers.Load())
	f.bucket.failPut.Store(false)
	require.NoError(t, f.d.Push(context.Background(), "t", one(lbl(1), 2, "b")))
}

// If the registration fails the object is an orphan nobody will ever delete, so it is removed
// at once; the push failed and the client retries.
func TestRegistrationFailureFailsThePushAndLeavesNoOrphan(t *testing.T) {
	f := newFixture(t, nil)
	f.stg.fail.Store(true)
	require.Error(t, f.d.Push(context.Background(), "t", one(lbl(1), 1, "a")))
	keys, err := f.bucket.List(context.Background(), "staging/")
	require.NoError(t, err)
	require.Empty(t, keys, "the unregistered object was deleted")

	f.stg.fail.Store(false)
	require.NoError(t, f.d.Push(context.Background(), "t", one(lbl(1), 1, "a")), "a retry succeeds")
	require.Len(t, f.staged(t), 1)
}

// An ID is allocated by the IdService once. The Distributor asks for it only when its cache
// does not have it, and a lookup comes first so that labels are only sent for streams that
// really are new.
func TestIdsAreResolvedOnceAndCached(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.CacheIdleTTL = time.Minute; c.TouchInterval = 5 * time.Millisecond })
	l := lbl(1)
	require.NoError(t, f.d.Push(context.Background(), "t", one(l, 1, "a")))
	require.EqualValues(t, 1, f.ids.lookups.Load(), "a new stream is looked up first")
	require.EqualValues(t, 1, f.ids.resolves.Load(), "and created, since the IdService did not know it")

	require.NoError(t, f.d.Push(context.Background(), "t", one(l, 2, "b")))
	require.EqualValues(t, 1, f.ids.lookups.Load(), "a cached stream needs no calls at all")
	require.EqualValues(t, 1, f.ids.resolves.Load())
	require.Equal(t, 1, f.d.CacheLen())

	// the idle TTL passes: the stream is forgotten and the next push looks it up again. The
	// IdService still knows it, so nothing is created a second time and the ID is the same.
	id := idOf(t, f, "t", l)
	f.now.Add(int64(2 * time.Minute))
	require.Eventually(t, func() bool { return f.d.CacheLen() == 0 }, 2*time.Second, 5*time.Millisecond, "the idle entry expires")
	require.NoError(t, f.d.Push(context.Background(), "t", one(l, 3, "c")))
	require.EqualValues(t, 2, f.ids.lookups.Load())
	require.EqualValues(t, 1, f.ids.resolves.Load())
	require.Equal(t, id, idOf(t, f, "t", l))

	// a second Distributor that has never seen the stream does the same
	d2 := mustNew(t, Config{ID: "d2", IdService: f.ids, Staging: f.stg, Bucket: f.bucket, FlushInterval: 5 * time.Millisecond})
	defer d2.Close()
	require.NoError(t, d2.Push(context.Background(), "t", one(l, 4, "d")))
	require.EqualValues(t, 3, f.ids.lookups.Load())
	require.EqualValues(t, 1, f.ids.resolves.Load())

	got := f.staged(t)
	require.Len(t, got[fmt.Sprintf("t/%d", id)], 4, "all four lines are under the one ID")
}

// Activity is reported coarsely: a stream is reported once per granularity, however often it
// is pushed, and a stream the IdService has forgotten is dropped from the cache.
func TestTouchIsCoarseAndForgetsEvictedStreams(t *testing.T) {
	f := newFixture(t, func(c *Config) {
		c.TouchInterval = time.Hour // the loop does not interfere; the test calls Touch itself
		c.TouchGranularity = 5 * time.Minute
	})
	ctx := context.Background()
	require.NoError(t, f.d.Push(ctx, "t", []Stream{{Labels: lbl(1), Entries: []Entry{{Ts: 1, Line: "a"}}}, {Labels: lbl(2), Entries: []Entry{{Ts: 1, Line: "a"}}}}))

	f.d.Touch(ctx)
	require.Zero(t, f.ids.touches.Load(), "resolving marked the streams seen: nothing to report yet")

	// pushes within the granularity do not cause reports
	for i := 0; i < 5; i++ {
		f.now.Add(int64(10 * time.Second))
		require.NoError(t, f.d.Push(ctx, "t", one(lbl(1), int64(10+i), "b")))
	}
	f.d.Touch(ctx)
	require.Zero(t, f.ids.touches.Load())

	// after the granularity, the stream that kept being pushed is reported, the idle one is not
	f.now.Add(int64(6 * time.Minute))
	require.NoError(t, f.d.Push(ctx, "t", one(lbl(1), 100, "c")))
	f.d.Touch(ctx)
	require.EqualValues(t, 1, f.ids.touches.Load())
	require.EqualValues(t, 1, f.ids.touched.Load())
	f.d.Touch(ctx)
	require.EqualValues(t, 1, f.ids.touches.Load(), "reported streams are not reported again until the next granularity")

	// the IdService evicts everything it has not seen for a nanosecond: the next report finds
	// out, and the Distributor resolves the streams again on the next push
	time.Sleep(5 * time.Millisecond)
	shardIDs, err := f.ids.ListShards(topology.IdServiceApp)
	require.NoError(t, err)
	for _, id := range shardIDs {
		_, err := f.ids.IdServiceClientApi.EvictStreams(ctx, &corepb.EvictStreamsRequest{EvictAfterNanos: 1}, id)
		require.NoError(t, err)
	}
	f.now.Add(int64(6 * time.Minute))
	require.NoError(t, f.d.Push(ctx, "t", one(lbl(1), 200, "d"))) // cache hit: the IdService does not know it any more
	f.d.Touch(ctx)
	require.Eventually(t, func() bool { return f.d.CacheLen() == 1 }, time.Second, time.Millisecond, "lbl(1) was forgotten; lbl(2) was never reported and stays until it idles")
	resolvesBefore := f.ids.resolves.Load()
	require.NoError(t, f.d.Push(ctx, "t", one(lbl(1), 300, "e")))
	require.Greater(t, f.ids.resolves.Load(), resolvesBefore, "a forgotten stream is created again")
}

// By default a stream that is pushed all the time is reported to the IdService once in half an hour, from the loop that runs every
// minute: the IdService hears of it up to that much late, which the cache time and the active window leave room for (DESIGN.md 5.1).
func TestADefaultDistributorReportsAStreamEveryHalfHour(t *testing.T) {
	f := newFixture(t, nil)
	require.Equal(t, 30*time.Minute, f.d.cfg.TouchGranularity)
	require.Equal(t, time.Minute, f.d.cfg.TouchInterval)
	require.Equal(t, time.Hour, f.d.cfg.CacheIdleTTL)

	f = newFixture(t, func(c *Config) { c.TouchInterval = time.Hour }) // the loop does not interfere; the test calls Touch itself
	ctx := context.Background()
	require.NoError(t, f.d.Push(ctx, "t", one(lbl(1), 1, "a")))
	var reported []int64 // when, in minutes since the first push, the stream was reported
	start := f.now.Load()
	for minute := int64(1); minute <= 100; minute++ {
		f.now.Add(int64(time.Minute))
		require.NoError(t, f.d.Push(ctx, "t", one(lbl(1), 1+minute, "b")))
		before := f.ids.touches.Load()
		f.d.Touch(ctx)
		if f.ids.touches.Load() > before {
			reported = append(reported, (f.now.Load()-start)/int64(time.Minute))
		}
	}
	require.Equal(t, []int64{30, 60, 90}, reported, "once every half hour, however often it is pushed")
}

func TestValidation(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.MaxLineBytes = 10 })
	var inv *InvalidError
	require.ErrorAs(t, f.d.Push(context.Background(), "", one(map[string]string{"a": "b"}, 1, "x")), &inv)
	require.ErrorAs(t, f.d.Push(context.Background(), "t", []Stream{{Labels: nil, Entries: []Entry{{Ts: 1, Line: "x"}}}}), &inv)
	require.ErrorAs(t, f.d.Push(context.Background(), "t", one(map[string]string{"a": "b"}, 1, "this line is too long")), &inv)
	require.ErrorAs(t, f.d.Push(context.Background(), "t", one(map[string]string{"a": "b"}, -1, "x")), &inv)
	require.NoError(t, f.d.Push(context.Background(), "t", []Stream{{Labels: map[string]string{"a": "b"}}}), "a stream with no lines is a no-op")
	require.NoError(t, f.d.Push(context.Background(), "t", nil))
	require.Zero(t, f.stg.registers.Load(), "none of that stored anything")
	require.Zero(t, f.ids.resolves.Load(), "and none of it created a stream")
}

func TestBackpressureAndClose(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.MaxBufferBytes = 100; c.FlushInterval = time.Hour })
	l := lbl(1)
	err := f.d.Push(context.Background(), "t", one(l, 1, string(make([]byte, 200))))
	require.ErrorIs(t, err, ErrBackpressure)

	// Close flushes what is buffered, so an in-flight push is acknowledged, not dropped
	done := make(chan error, 1)
	go func() { done <- f.d.Push(context.Background(), "t", one(l, 1, "small")) }()
	time.Sleep(30 * time.Millisecond)
	f.d.Close()
	require.NoError(t, <-done)
	require.Equal(t, 1, f.objects(t))
	require.ErrorIs(t, f.d.Push(context.Background(), "t", one(l, 2, "late")), ErrClosed)
	f.d.Close() // closing twice is fine
}

func TestLimitIsReportedAndLeavesNoStream(t *testing.T) {
	d := mustNew(t, Config{IdService: newIdService(t, idservice.Config{MaxStreamsPerTenant: 1}), Staging: newStagingService(t), Bucket: objstore.NewMemory(), FlushInterval: 5 * time.Millisecond})
	defer d.Close()
	require.NoError(t, d.Push(context.Background(), "t", one(map[string]string{"a": "1"}, 1, "x")))
	var lim *LimitError
	require.ErrorAs(t, d.Push(context.Background(), "t", one(map[string]string{"a": "2"}, 1, "x")), &lim)
	require.Equal(t, "t", lim.Tenant)
	require.NoError(t, d.Push(context.Background(), "t", one(map[string]string{"a": "1"}, 2, "y")), "the existing stream is unaffected")
	require.NoError(t, d.Push(context.Background(), "other", one(map[string]string{"a": "2"}, 1, "x")), "another tenant has its own limit")
}

// A request to the IdService is bounded by the bytes of labels as well as by the number of streams,
// because an update has a size limit and labels vary in length.
func TestIdServiceRequestsAreBoundedByLabelBytes(t *testing.T) {
	p := &pending{}
	var idx []int
	for i := 0; i < 30; i++ {
		p.streams = append(p.streams, reqStream{labels: string(make([]byte, 100<<10))}) // 100 KiB of labels each
		idx = append(idx, i)
	}
	n := batchLen(p, idx)
	require.Greater(t, n, 1)
	require.LessOrEqual(t, n, 6, "512 KiB of labels at 100 KiB a stream")

	huge := &pending{streams: []reqStream{{labels: string(make([]byte, 2<<20))}, {labels: "{a=\"b\"}"}}}
	require.Equal(t, 1, batchLen(huge, []int{0, 1}), "one oversized stream still goes alone, so progress is always made")

	small := &pending{}
	var all []int
	for i := 0; i < corepb.MaxResolveStreams+10; i++ {
		small.streams = append(small.streams, reqStream{labels: `{a="b"}`})
		all = append(all, i)
	}
	require.Equal(t, corepb.MaxResolveStreams, batchLen(small, all), "and small ones are bounded by the count")
}

// bucketsOf is the buckets the streams of a push must land in, from the IdService's IDs and the bits.
func bucketsOf(t *testing.T, f *fixture, tenant string, n, bits int) map[uint16]int {
	t.Helper()
	out := map[uint16]int{}
	for i := 0; i < n; i++ {
		id := ids.StreamID(idOf(t, f, tenant, lbl(i)))
		out[sharding.KeyBucket(sharding.ByStream(tenant, id, 32), bits)]++
	}
	return out
}

// A Distributor writes objects of the configured bucket bits, registers them with those bits, and the buckets it
// registers are the buckets of the streams' keys at those bits. Zero means the default.
func TestRegistrationCarriesTheConfiguredBits(t *testing.T) {
	for _, c := range []struct{ config, want int }{
		{0, sharding.DefaultKeyBucketBits}, {sharding.DefaultKeyBucketBits, 10}, {6, 6}, {7, 7}, {12, 12}, {15, 15}, {16, 16},
	} {
		t.Run(fmt.Sprintf("bits%d", c.config), func(t *testing.T) {
			f := newFixture(t, func(cfg *Config) { cfg.BucketBits = c.config })
			require.Equal(t, c.want, f.d.cfg.BucketBits)
			var streams []Stream
			for i := 0; i < 150; i++ {
				streams = append(streams, Stream{Labels: lbl(i), Entries: []Entry{{Ts: int64(i + 1), Line: fmt.Sprintf("line %d", i)}}})
			}
			require.NoError(t, f.d.Push(context.Background(), "t", streams))

			regs := f.mem.registered()
			require.Len(t, regs, 1)
			req := regs[0]
			require.EqualValues(t, c.want, req.Bits, "the registration says the bits of the object")
			require.NoError(t, (&corepb.RegisterObjectsRequest{Objects: []*corepb.ObjectRegistration{req}}).Validate())

			want := bucketsOf(t, f, "t", 150, c.want)
			var got []uint16
			for _, b := range req.Buckets {
				got = append(got, uint16(b.Bucket))
			}
			var wantList []uint16
			for b := range want {
				wantList = append(wantList, b)
			}
			sort.Slice(wantList, func(i, j int) bool { return wantList[i] < wantList[j] })
			require.Equal(t, wantList, got, "one bucket per bucket of a stream's key, ascending")
			require.Greater(t, len(got), 1)
			if c.want >= 12 {
				require.Greater(t, len(got), 64, "the keys of 150 streams spread over many buckets")
			}
			for _, b := range req.Buckets {
				require.Less(t, int(b.Bucket), 1<<c.want)
			}

			// the object says it too, and each stream is in its frame
			sds := f.read(t, req)
			require.Len(t, sds, 150)
			byBucket := map[uint16]int{}
			for _, br := range req.Buckets {
				raw, err := f.bucket.GetRange(context.Background(), req.Path, br.Offset, br.Length)
				require.NoError(t, err)
				data, err := staging.Decode(raw)
				require.NoError(t, err)
				byBucket[uint16(br.Bucket)] = len(data)
			}
			require.Equal(t, want, byBucket, "the number of streams in each frame")
		})
	}
}

// Distributors with different bucket bits write side by side; each object describes itself.
func TestDistributorsOfDifferentBitsRegisterObjectsThatDescribeThemselves(t *testing.T) {
	f := newFixture(t, nil) // d0: the default bits
	d6 := mustNew(t, Config{ID: "d6", BucketBits: 6, IdService: f.ids, Staging: f.stg, Bucket: f.bucket, FlushInterval: 5 * time.Millisecond})
	defer d6.Close()
	d16 := mustNew(t, Config{ID: "d16", BucketBits: 16, IdService: f.ids, Staging: f.stg, Bucket: f.bucket, FlushInterval: 5 * time.Millisecond})
	defer d16.Close()

	var streams []Stream
	for i := 0; i < 100; i++ {
		streams = append(streams, Stream{Labels: lbl(i), Entries: []Entry{{Ts: int64(i + 1), Line: fmt.Sprintf("line %d", i)}}})
	}
	ctx := context.Background()
	require.NoError(t, f.d.Push(ctx, "t", streams))
	require.NoError(t, d6.Push(ctx, "t", streams))
	require.NoError(t, d16.Push(ctx, "t", streams))

	regs := f.mem.registered()
	require.Len(t, regs, 3)
	bitsByDistributor := map[string]uint32{}
	for _, req := range regs {
		switch {
		case strings.HasPrefix(req.Path, "staging/d0-"):
			bitsByDistributor["d0"] = req.Bits
		case strings.HasPrefix(req.Path, "staging/d6-"):
			bitsByDistributor["d6"] = req.Bits
		case strings.HasPrefix(req.Path, "staging/d16-"):
			bitsByDistributor["d16"] = req.Bits
		default:
			t.Fatalf("unexpected path %q", req.Path)
		}
		// read() checks the object against its own registration, frame by frame
		sds := f.read(t, req)
		require.Len(t, sds, 100)
	}
	require.Equal(t, map[string]uint32{"d0": 10, "d6": 6, "d16": 16}, bitsByDistributor)

	// more bits, more and narrower buckets
	counts := map[uint32]int{}
	for _, req := range regs {
		counts[req.Bits] = len(req.Buckets)
	}
	require.LessOrEqual(t, counts[6], 64)
	require.Less(t, counts[6], counts[10])
	require.Less(t, counts[10], counts[16])

	// the three hold the same lines: each stream has its line three times, once per object
	got := f.staged(t)
	require.Len(t, got, 100)
	for i := 0; i < 100; i++ {
		id := idOf(t, f, "t", lbl(i))
		e := staging.Entry{Ts: int64(i + 1), Line: fmt.Sprintf("line %d", i)}
		require.Equal(t, []staging.Entry{e, e, e}, got[fmt.Sprintf("t/%d", id)])
	}
}

// A bucket width an object cannot have is refused when the Distributor is made, and nothing is started.
func TestInvalidBucketBitsAreRefused(t *testing.T) {
	for _, bits := range []int{-100, -1, 1, 5, 17, 18, 24, 32, 64, 1 << 20} {
		d, err := New(Config{BucketBits: bits, IdService: newIdService(t, idservice.Config{}), Staging: newStagingService(t), Bucket: objstore.NewMemory()})
		require.Error(t, err, "bits %d", bits)
		require.Nil(t, d)
		require.Contains(t, err.Error(), "BucketBits")
		require.Contains(t, err.Error(), fmt.Sprint(bits))
	}
	for _, bits := range []int{0, 6, 16} {
		d, err := New(Config{BucketBits: bits, IdService: newIdService(t, idservice.Config{}), Staging: newStagingService(t), Bucket: objstore.NewMemory()})
		require.NoError(t, err, "bits %d", bits)
		d.Close()
	}
}

// The default is the sharding package's, and an explicit value is kept.
func TestBucketBitsDefault(t *testing.T) {
	c := Config{}
	c.defaults()
	require.Equal(t, sharding.DefaultKeyBucketBits, c.BucketBits)
	c = Config{BucketBits: 14}
	c.defaults()
	require.Equal(t, 14, c.BucketBits)
}

// With a tenant's slice of the key space smaller than the key space, the buckets of its streams are the buckets of keys
// inside that slice, at whatever bits the Distributor writes: a slice of 2^20 keys is 16 buckets of 16 bits and fits in one
// of 10 bits.
func TestBucketsFollowTheTenantsSliceOfTheKeys(t *testing.T) {
	for _, c := range []struct{ bits, maxBuckets int }{{10, 1}, {16, 16}, {6, 1}} {
		f := newFixture(t, func(cfg *Config) { cfg.KeyBits = 20; cfg.BucketBits = c.bits })
		var streams []Stream
		for i := 0; i < 120; i++ {
			streams = append(streams, Stream{Labels: lbl(i), Entries: []Entry{{Ts: int64(i + 1), Line: "x"}}})
		}
		require.NoError(t, f.d.Push(context.Background(), "tenant", streams))
		regs := f.mem.registered()
		require.Len(t, regs, 1)
		require.EqualValues(t, c.bits, regs[0].Bits)
		want := map[uint32]bool{}
		for i := 0; i < 120; i++ {
			id := ids.StreamID(idOf(t, f, "tenant", lbl(i)))
			key := sharding.ByStream("tenant", id, 20)
			require.Equal(t, sharding.ByTenant("tenant")>>20, uint32(key)>>20, "the tenant's slice")
			want[uint32(sharding.KeyBucket(key, c.bits))] = true
		}
		var got []uint32
		for _, b := range regs[0].Buckets {
			got = append(got, b.Bucket)
		}
		require.Len(t, got, len(want))
		for _, b := range got {
			require.True(t, want[b], "bucket %d", b)
		}
		require.LessOrEqual(t, len(got), c.maxBuckets, "bits %d", c.bits)
		require.Len(t, f.read(t, regs[0]), 120)
	}
}

func TestDefaultsKeepAPushWithinTodaysAckLatency(t *testing.T) {
	var c Config
	c.defaults()
	// the buffer is most of what a push waits for, and a push may not be acknowledged more slowly than it is today (DESIGN.md 5.1)
	require.Equal(t, 250*time.Millisecond, c.FlushInterval)
	require.Equal(t, 4, c.MaxInFlight)
}

// A push waits for the next cut of the buffer and for its own object to be written: no more than a flush interval and the write.
func TestAPushWaitsAboutOneFlushIntervalAndNoMore(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.FlushInterval = 100 * time.Millisecond })
	var longest time.Duration
	for i := 0; i < 5; i++ {
		start := time.Now()
		require.NoError(t, f.d.Push(context.Background(), "t", one(lbl(1), int64(i+1), "a")))
		longest = max(longest, time.Since(start))
	}
	require.Less(t, longest, 100*time.Millisecond+400*time.Millisecond, "an interval and a write, with room for a slow machine")
}

// The buffer is cut every flush interval whether or not the object before it has been acknowledged: an object that is slow to
// register delays the pushes in it and no others.
func TestASlowObjectDoesNotDelayTheNextOne(t *testing.T) {
	f := newFixture(t, nil)
	gate := make(chan struct{})
	f.stg.gate.Store(&gate)
	slow := make(chan error, 1)
	go func() { slow <- f.d.Push(context.Background(), "t", one(lbl(1), 1, "slow")) }()
	require.Eventually(t, func() bool { return f.stg.registers.Load() == 1 }, 5*time.Second, time.Millisecond, "the first object is being registered")

	f.stg.gate.Store(nil) // the next registration goes through
	require.NoError(t, f.d.Push(context.Background(), "t", one(lbl(2), 2, "fast")))
	select {
	case err := <-slow:
		t.Fatalf("the slow object was acknowledged before its registration committed: %v", err)
	default:
	}

	close(gate)
	require.NoError(t, <-slow)
	require.Equal(t, 2, f.objects(t))
}

// At most MaxInFlight objects are being written at once; the buffer then waits, and the pushes in it with it.
func TestAtMostMaxInFlightObjectsAreWrittenAtOnce(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.MaxInFlight = 2 })
	gate := make(chan struct{})
	f.stg.gate.Store(&gate)
	done := make(chan error, 3)
	push := func(i int) { done <- f.d.Push(context.Background(), "t", one(lbl(i), int64(i), "x")) }
	go push(1)
	require.Eventually(t, func() bool { return f.stg.registers.Load() == 1 }, 5*time.Second, time.Millisecond)
	go push(2)
	require.Eventually(t, func() bool { return f.stg.registers.Load() == 2 }, 5*time.Second, time.Millisecond)
	go push(3)
	time.Sleep(100 * time.Millisecond) // many flush intervals
	require.EqualValues(t, 2, f.stg.registers.Load(), "a third object is not cut while two are being written")
	require.Len(t, done, 0, "nothing is acknowledged before its registration commits")

	close(gate)
	for i := 0; i < 3; i++ {
		require.NoError(t, <-done)
	}
	require.EqualValues(t, 3, f.stg.registers.Load())
	require.Equal(t, 3, f.objects(t))
}

// Close does not return, nor drop a push, while an object is being written.
func TestCloseWaitsForTheObjectsBeingWritten(t *testing.T) {
	f := newFixture(t, nil)
	gate := make(chan struct{})
	f.stg.gate.Store(&gate)
	push := make(chan error, 1)
	go func() { push <- f.d.Push(context.Background(), "t", one(lbl(1), 1, "a")) }()
	require.Eventually(t, func() bool { return f.stg.registers.Load() == 1 }, 5*time.Second, time.Millisecond)

	closed := make(chan struct{})
	go func() { f.d.Close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("Close returned while an object was being written")
	case <-time.After(100 * time.Millisecond):
	}
	close(gate)
	<-closed
	require.NoError(t, <-push)
	require.Equal(t, 1, f.objects(t))
}

// ---- a cut of the buffer in several objects (DESIGN.md 5.1)

// partOf is the object of a cut that a stream with these labels goes to, of k: the top bits of its shard key.
func partOf(tenant string, l map[string]string, k int) int {
	_, canon := ids.Canonical(l)
	key := sharding.ByStream(tenant, ids.Hash(canon), 32)
	return int(uint32(key) >> (32 - bits.TrailingZeros(uint(k))))
}

// labelsIn returns n sets of labels, none of them seen before in the fixture, whose streams go to object part of k.
func labelsIn(tenant string, k, part, n int) []map[string]string {
	var out []map[string]string
	for i := 0; len(out) < n; i++ {
		if l := lbl(10000 + i); partOf(tenant, l, k) == part {
			out = append(out, l)
		}
	}
	return out
}

// pathPart is the number of an object in its cut: the name of the object in staging/<route>/<n>.cpb.
func pathPart(t *testing.T, path string) int {
	t.Helper()
	trimmed := strings.TrimSuffix(path, ".cpb")
	n, err := strconv.Atoi(trimmed[strings.LastIndex(trimmed, "/")+1:])
	require.NoError(t, err, path)
	return n
}

func TestACutIsDividedByKeyRangeAndLosesNothing(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.ObjectsPerFlush = 4 })
	var streams []Stream
	for i := 0; i < 200; i++ {
		streams = append(streams, one(lbl(i), int64(i+1), fmt.Sprintf("line %d", i))...)
	}
	require.NoError(t, f.d.Push(context.Background(), "t", streams))

	reqs := f.mem.registered()
	require.Len(t, reqs, 4, "200 streams have a stream in each of the four ranges")
	seen := map[string]int{}
	paths := map[string]bool{}
	for _, req := range reqs {
		paths[req.Path] = true
		part := pathPart(t, req.Path)
		for _, br := range req.Buckets {
			// the buckets of the object are in its fourth of the key space: 1,024 buckets, 256 to an object
			require.EqualValues(t, part, br.Bucket/256, "bucket %d is not in the fourth of object %d", br.Bucket, part)
		}
		for _, sd := range f.read(t, req) {
			key := sharding.ByStream(sd.Tenant, sd.ID, 32)
			require.Equal(t, part, int(uint32(key)>>30), "stream %d is in the object of its key range", sd.ID)
			seen[fmt.Sprintf("%s/%d", sd.Tenant, sd.ID)]++
		}
	}
	require.Len(t, paths, 4, "the objects have a path each")
	require.Len(t, seen, 200)
	for k, n := range seen {
		require.Equal(t, 1, n, "stream %s is in one object", k)
	}
	require.Len(t, f.staged(t), 200)
}

// A cut in one object is one registration of one object, in a path with a route of its own.
func TestOneObjectPerCutIsOneRegistrationInARoutedPath(t *testing.T) {
	f := newFixture(t, nil)
	var streams []Stream
	for i := 0; i < 50; i++ {
		streams = append(streams, one(lbl(i), int64(i+1), "x")...)
	}
	require.NoError(t, f.d.Push(context.Background(), "t", streams))
	reqs := f.mem.registered()
	require.Len(t, reqs, 1)
	require.Regexp(t, `^staging/d0-\d+-\d+/0\.cpb$`, reqs[0].Path)
	require.Regexp(t, `^d0-\d+-\d+$`, sharding.RouteOf(reqs[0].Path), "the route is the cut's, with the Distributor's ID")
	require.EqualValues(t, 1, f.stg.registers.Load())
}

// The objects of a cut are one call to one StagingService shard, because they have one route in their paths (DESIGN.md 5.4 and 5.1), and
// the objects of two cuts have two.
func TestTheObjectsOfACutAreOneRegistrationToOneShard(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.ObjectsPerFlush = 4 })
	push := func(base int) {
		var streams []Stream
		for i := 0; i < 200; i++ {
			streams = append(streams, one(lbl(base+i), int64(i+1), "x")...)
		}
		require.NoError(t, f.d.Push(context.Background(), "t", streams))
	}
	push(0)
	require.EqualValues(t, 1, f.stg.registers.Load(), "one call for the four objects")
	require.EqualValues(t, 4, f.stg.objects.Load())
	require.Equal(t, 1, f.mem.callCount(), "and it registered them together")
	first := f.mem.registered()
	routes := map[string]bool{}
	for i, r := range first {
		routes[sharding.RouteOf(r.Path)] = true
		require.Equal(t, sharding.ByObject(first[0].Path), sharding.ByObject(r.Path), "object %d is on the shard of the first", i)
	}
	require.Len(t, routes, 1)

	push(1000)
	require.EqualValues(t, 2, f.stg.registers.Load())
	all := f.mem.registered()
	require.Len(t, all, 8)
	for _, r := range all {
		routes[sharding.RouteOf(r.Path)] = true
	}
	require.Len(t, routes, 2, "the next cut has a route of its own")
}

// The route is the second element of the path, so the Distributor's ID must not have a '/'.
func TestADistributorIDWithASlashIsRefused(t *testing.T) {
	_, err := New(Config{ID: "a/b", IdService: newIdService(t, idservice.Config{}), Staging: newStagingService(t), Bucket: objstore.NewMemory()})
	require.Error(t, err)
	require.Contains(t, err.Error(), "ID")
}

// A push whose cut has several objects is acknowledged when the one registration of the cut commits, and not before; the objects are
// registered together.
func TestAPushIsAckedOnlyWhenTheRegistrationOfItsCutCommits(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.ObjectsPerFlush = 2 })
	gate := make(chan struct{})
	f.stg.gate.Store(&gate)
	var streams []Stream
	for i := 0; i < 40; i++ {
		streams = append(streams, one(lbl(i), int64(i+1), "x")...)
	}
	done := make(chan error, 1)
	go func() { done <- f.d.Push(context.Background(), "t", streams) }()
	require.Eventually(t, func() bool { return f.stg.registers.Load() == 1 }, 5*time.Second, time.Millisecond, "the registration is under way")
	select {
	case err := <-done:
		t.Fatalf("acknowledged before the registration committed: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	require.Empty(t, f.mem.registered(), "the objects are registered together: none is registered while the call is held")
	close(gate)
	require.NoError(t, <-done)
	require.Len(t, f.mem.registered(), 2)
	require.EqualValues(t, 1, f.stg.registers.Load(), "one call for both objects")
	require.Len(t, f.staged(t), 40)
}

// An object that could not be PUT fails the pushes that have a stream in it, and no others: the objects that were PUT are registered.
func TestAnObjectThatCouldNotBePutFailsOnlyThePushesThatHaveAStreamInIt(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.ObjectsPerFlush = 2; c.FlushInterval = time.Hour })
	pb := &partBucket{Bucket: f.bucket.Bucket, failPart: 1}
	f.d.cfg.Bucket = pb // the Distributor reads its configuration at each flush
	in0, in1 := labelsIn("t", 2, 0, 3), labelsIn("t", 2, 1, 3)

	results := make([]chan error, 3)
	pushes := [][]Stream{
		one(in0[0], 1, "a"), // only object 0
		one(in1[0], 2, "b"), // only object 1
		append(one(in0[1], 3, "c"), one(in1[1], 3, "c")...), // both
	}
	for i, p := range pushes {
		results[i] = make(chan error, 1)
		go func() { results[i] <- f.d.Push(context.Background(), "t", p) }()
	}
	require.Eventually(t, func() bool {
		f.d.mu.Lock()
		defer f.d.mu.Unlock()
		return len(f.d.buf) == 3
	}, 5*time.Second, time.Millisecond, "all three pushes wait in the buffer for one cut")
	f.d.flushNow()

	require.NoError(t, <-results[0], "its streams are in the object that was PUT and registered")
	require.Error(t, <-results[1])
	require.Error(t, <-results[2], "one of its streams is in the object that could not be PUT")

	reqs := f.mem.registered()
	require.Len(t, reqs, 1)
	require.Equal(t, 0, pathPart(t, reqs[0].Path))
	require.EqualValues(t, 1, f.stg.registers.Load(), "the object that was PUT is registered, by itself")
	keys, err := f.bucket.List(context.Background(), "staging/")
	require.NoError(t, err)
	require.Equal(t, []string{reqs[0].Path}, keys)
}

// If the registration of the cut fails, the pushes of every object of it fail and the objects, which nobody knows, are deleted.
func TestAFailedRegistrationFailsEveryPushOfTheCutAndLeavesNoOrphan(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.ObjectsPerFlush = 2 })
	f.stg.fail.Store(true)
	var streams []Stream
	for i := 0; i < 40; i++ {
		streams = append(streams, one(lbl(i), int64(i+1), "x")...)
	}
	require.Error(t, f.d.Push(context.Background(), "t", streams))
	require.Empty(t, f.mem.registered())
	keys, err := f.bucket.List(context.Background(), "staging/")
	require.NoError(t, err)
	require.Empty(t, keys, "both objects were deleted")
	f.stg.fail.Store(false)
	require.NoError(t, f.d.Push(context.Background(), "t", streams), "and a retry works")
	require.Len(t, f.mem.registered(), 2)
}

// The objects of a cut are built, PUT and registered together, not one after the other.
func TestTheObjectsOfACutAreWrittenInParallel(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.ObjectsPerFlush = 4 })
	barrier := newBarrierBucket(f.bucket.Bucket, 4)
	f.d.cfg.Bucket = barrier // the Distributor reads its configuration at each flush
	var streams []Stream
	for i := 0; i < 100; i++ {
		streams = append(streams, one(lbl(i), int64(i+1), "x")...)
	}
	require.NoError(t, f.d.Push(context.Background(), "t", streams), "all four PUTs were under way at once, or the barrier timed out")
	require.EqualValues(t, 4, barrier.most.Load())
}

func TestObjectsPerFlushIsValidatedAndDefaultsToOne(t *testing.T) {
	var c Config
	c.defaults()
	require.Equal(t, 1, c.ObjectsPerFlush)
	base := func(k int) Config {
		return Config{IdService: newIdService(t, idservice.Config{}), Staging: newStagingService(t), Bucket: objstore.NewMemory(), ObjectsPerFlush: k}
	}
	for _, k := range []int{1, 2, 4, 8, 16, 32, 64} {
		d, err := New(base(k))
		require.NoError(t, err, "K=%d", k)
		d.Close()
	}
	for _, k := range []int{-2, -1, 3, 5, 6, 12, 63, 65, 100, 128, 1024} {
		_, err := New(base(k))
		require.Error(t, err, "K=%d", k)
		require.Contains(t, err.Error(), "ObjectsPerFlush")
	}
}

// With objects of a few buckets each, a key bucket is never split between two objects.
func TestAKeyBucketIsInOneObject(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.ObjectsPerFlush = 64; c.BucketBits = 6 })
	var streams []Stream
	for i := 0; i < 600; i++ {
		streams = append(streams, one(lbl(i), int64(i+1), "x")...)
	}
	require.NoError(t, f.d.Push(context.Background(), "t", streams))
	owner := map[uint32]string{}
	for _, req := range f.mem.registered() {
		for _, br := range req.Buckets {
			if prev, ok := owner[br.Bucket]; ok {
				t.Fatalf("bucket %d is in %s and in %s", br.Bucket, prev, req.Path)
			}
			owner[br.Bucket] = req.Path
		}
	}
	require.Len(t, f.staged(t), 600)
}

// partBucket fails the PUT of the object of a cut that has a given number.
type partBucket struct {
	objstore.Bucket
	failPart int
}

func (b *partBucket) Put(ctx context.Context, k string, d []byte) error {
	trimmed := strings.TrimSuffix(k, ".cpb")
	if n, err := strconv.Atoi(trimmed[strings.LastIndex(trimmed, "/")+1:]); err == nil && n == b.failPart {
		return errors.New("injected Put failure")
	}
	return b.Bucket.Put(ctx, k, d)
}

// barrierBucket makes every Put wait until n are under way at once, and fails them if that does not happen in time.
type barrierBucket struct {
	objstore.Bucket
	n       int
	mu      sync.Mutex
	now     int
	most    atomic.Int64
	arrived chan struct{}
}

func newBarrierBucket(b objstore.Bucket, n int) *barrierBucket {
	return &barrierBucket{Bucket: b, n: n, arrived: make(chan struct{})}
}

func (b *barrierBucket) Put(ctx context.Context, k string, d []byte) error {
	b.mu.Lock()
	b.now++
	if int64(b.now) > b.most.Load() {
		b.most.Store(int64(b.now))
	}
	if b.now == b.n {
		close(b.arrived)
	}
	b.mu.Unlock()
	select {
	case <-b.arrived:
	case <-time.After(3 * time.Second):
		return errors.New("the PUTs of the cut were not under way together")
	}
	return b.Bucket.Put(ctx, k, d)
}

// The default size at which a buffer is cut is the 128 MiB that DESIGN.md 8 sizes the cell with. A smaller one cuts more often than the
// interval wherever a Distributor takes more than that in an interval, and each cut is an object, a registration and a read of the slice
// of every Ingester shard that overlaps it (DESIGN.md 11.1).
func TestTheDefaultCutIs128MiB(t *testing.T) {
	d := mustNew(t, Config{IdService: newIdService(t, idservice.Config{}), Staging: newStagingService(t), Bucket: objstore.NewMemory()})
	defer d.Close()
	require.EqualValues(t, 128<<20, d.cfg.FlushBytes)
	require.EqualValues(t, DefaultFlushBytes, d.cfg.FlushBytes)
	require.EqualValues(t, 250*time.Millisecond, d.cfg.FlushInterval)
}

// The buffer holds at least what two cuts hold: a Distributor with a larger FlushBytes (a cut every 2 s at 147 MB/s is 294 MB) would
// otherwise refuse the pushes of the bursts that the next cut takes, which a 256 MiB buffer did at 5 GB/s with 512 MiB cuts.
func TestTheBufferHoldsTwoCuts(t *testing.T) {
	for _, tc := range []struct{ flush, want int }{
		{0, 256 << 20},       // the default 128 MiB cut: 256 MiB, as before
		{1 << 10, 256 << 20}, // a small cut does not shrink the buffer
		{512 << 20, 1 << 30},
	} {
		c := Config{FlushBytes: tc.flush}
		c.defaults()
		require.EqualValues(t, tc.want, c.MaxBufferBytes, "FlushBytes %d", tc.flush)
	}
	c := Config{FlushBytes: 512 << 20, MaxBufferBytes: 100}
	c.defaults()
	require.EqualValues(t, 100, c.MaxBufferBytes, "a value that is set is kept")
}

// A buffer is cut when it holds FlushBytes, whatever its interval: a push that fills it is acknowledged long before the interval ends,
// and one that does not waits for the interval.
func TestABufferIsCutAtFlushBytesBeforeTheInterval(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.FlushInterval = time.Hour; c.FlushBytes = 1 << 10 })

	small := make(chan error, 1)
	go func() { small <- f.d.Push(context.Background(), "t", one(lbl(1), 1, "a")) }()
	select {
	case err := <-small:
		t.Fatalf("a push under FlushBytes was acknowledged before the interval ended: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	big := make(chan error, 1)
	go func() { big <- f.d.Push(context.Background(), "t", one(lbl(2), 2, strings.Repeat("x", 2<<10))) }()
	select {
	case err := <-big:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the buffer was not cut when it held FlushBytes")
	}
	require.NoError(t, <-small, "the small push is in the same cut")
}

// The metrics tell a push that the cache had its stream from one the IdService had to be asked about, and show the cuts: the first push of a
// stream misses and the second hits, the IdService is called once, and a cut is counted with its stages.
func TestMetricsShowTheCacheTheIdServiceAndTheCut(t *testing.T) {
	RegisterMetrics(prometheus.NewRegistry()) // registers without a clash
	f := newFixture(t, nil)
	hit0 := testutil.ToFloat64(streamCache.WithLabelValues("hit"))
	miss0 := testutil.ToFloat64(streamCache.WithLabelValues("miss"))
	created0 := testutil.ToFloat64(streamsResolved.WithLabelValues("created"))
	cuts0 := testutil.CollectAndCount(cutSeconds)
	pushes0 := testutil.CollectAndCount(cutPushes)

	require.NoError(t, f.d.Push(context.Background(), "t", one(lbl(7), 1, "first")))
	require.NoError(t, f.d.Push(context.Background(), "t", one(lbl(7), 2, "second")))

	require.EqualValues(t, 1, testutil.ToFloat64(streamCache.WithLabelValues("miss"))-miss0, "the first push of a stream is a miss")
	require.EqualValues(t, 1, testutil.ToFloat64(streamCache.WithLabelValues("hit"))-hit0, "the second is a hit")
	require.EqualValues(t, 1, testutil.ToFloat64(streamsResolved.WithLabelValues("created"))-created0, "and the stream was made once")
	require.GreaterOrEqual(t, testutil.CollectAndCount(cutSeconds), cuts0, "the stages of a cut are there")
	require.GreaterOrEqual(t, testutil.CollectAndCount(cutPushes), pushes0)
	require.EqualValues(t, 0, testutil.ToFloat64(pushesInFlight), "no push is left in the Distributor")
}

// Pushes that need a stream nobody has the ID of yet ask the IdService once, not once each: the first looks it up and creates it, the others
// wait for it and find it in the cache. Without that, a cold cache under many concurrent pushes turns into one resolve (an update of a Raft
// group) for every push, they queue for seconds, and more pushes come in meanwhile (DESIGN.md 5.1).
func TestPushesThatNeedTheSameNewStreamAskTheIdServiceOnce(t *testing.T) {
	f := newFixture(t, nil)
	gate := make(chan struct{})
	f.ids.gate.Store(&gate) // the first lookup is held, so that the others are in the Distributor, waiting for it
	const pushes = 50
	errs := make(chan error, pushes)
	for i := 0; i < pushes; i++ {
		go func() {
			errs <- f.d.Push(context.Background(), "t", one(lbl(1), int64(i+1), fmt.Sprintf("line %d", i)))
		}()
	}
	require.Eventually(t, func() bool { return f.ids.lookups.Load() == 1 }, 5*time.Second, 5*time.Millisecond)
	time.Sleep(100 * time.Millisecond) // the others have found the stream in flight
	close(gate)
	for i := 0; i < pushes; i++ {
		require.NoError(t, <-errs)
	}
	require.EqualValues(t, 1, f.ids.lookups.Load(), "one lookup for %d pushes of one stream", pushes)
	require.EqualValues(t, 1, f.ids.resolves.Load(), "and one stream made")
	require.Equal(t, 1, f.d.CacheLen())
	require.Len(t, f.d.flights, 0, "no flight is left")
}

// If the push that is finding a stream does not, the ones that wait for it ask themselves: one failed push does not fail the others.
func TestAFailedResolveDoesNotFailThePushesThatWaitForIt(t *testing.T) {
	f := newFixture(t, nil)
	gate := make(chan struct{})
	f.ids.gate.Store(&gate)
	f.ids.failResolves.Store(1) // the first resolve fails
	errs := make(chan error, 3)
	for i := 0; i < 3; i++ {
		go func() { errs <- f.d.Push(context.Background(), "t", one(lbl(2), int64(i+1), "x")) }()
	}
	require.Eventually(t, func() bool { return f.ids.lookups.Load() == 1 }, 5*time.Second, 5*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	close(gate)
	failed := 0
	for i := 0; i < 3; i++ {
		if err := <-errs; err != nil {
			failed++
		}
	}
	require.Equal(t, 1, failed, "the push that asked and was refused fails, and the two that waited for it ask again and are served")
	require.EqualValues(t, 2, f.ids.resolves.Load())
	require.Len(t, f.d.flights, 0)
}

// A push that waits for a stream does not wait longer than its own context says.
func TestAPushThatWaitsForAStreamStopsWhenItsContextEnds(t *testing.T) {
	f := newFixture(t, nil)
	gate := make(chan struct{})
	f.ids.gate.Store(&gate)
	done := make(chan error, 1)
	go func() { done <- f.d.Push(context.Background(), "t", one(lbl(3), 1, "owner")) }()
	require.Eventually(t, func() bool { return f.ids.lookups.Load() == 1 }, 5*time.Second, 5*time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := f.d.Push(ctx, "t", one(lbl(3), 2, "waiter"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), 2*time.Second)

	close(gate)
	require.NoError(t, <-done)
}
