package workers

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/staging"
	"github.com/spiridonov/cowboy/pkg/topology"
)

func (r *rig) progress(shard topology.Shard) *corepb.GetProgressResponse {
	r.t.Helper()
	pr, err := r.ing.GetProgress(context.Background(), &corepb.GetProgressRequest{}, shard.ID)
	require.NoError(r.t, err)
	return pr
}

func (r *rig) slicesOf(shard topology.Shard) []*corepb.SliceInfo {
	r.t.Helper()
	sl, err := r.ing.ListSlices(context.Background(), &corepb.ListSlicesRequest{}, shard.ID)
	require.NoError(r.t, err)
	return sl.Slices
}

// Each shard adopts only the slice of an object that its key range covers: a shard that has nothing in the object asks about it, is
// told there is nothing, and adopts nothing, however often it asks.
func TestPollAdoptsOnlyTheShardsSlices(t *testing.T) {
	r := newRig(t, 4, nil)
	r.push(item{"t", map[string]string{"app": "only"}, []staging.Entry{se(0, "x")}})
	_, canon := ids.Canonical(map[string]string{"app": "only"})
	key := sharding.ByStream("t", ids.Hash(canon), 32)
	owner := -1
	for i, sh := range r.shards {
		if sh.Contains(key) {
			owner = i
		}
	}
	require.GreaterOrEqual(t, owner, 0)

	for _, w := range r.workers {
		require.NoError(t, w.PollOnce(context.Background()))
	}
	for i, sh := range r.shards {
		if i == owner {
			sl := r.slicesOf(sh)
			require.Len(t, sl, 1)
			require.EqualValues(t, sh.Lower, sl[0].KeyLo, "the keys of the buckets that meet the shard's range, which it is aligned to")
			require.EqualValues(t, sh.Upper, sl[0].KeyHi)
			require.EqualValues(t, 1, r.progress(sh).LastSeq)
		} else {
			require.Empty(t, r.slicesOf(sh))
			require.Zero(t, r.progress(sh).LastSeq)
		}
	}

	// polling again with nothing new changes nothing
	for _, w := range r.workers {
		require.NoError(t, w.PollOnce(context.Background()))
	}
	require.Len(t, r.slicesOf(r.shards[owner]), 1)
	require.EqualValues(t, 1, r.progress(r.shards[owner]).LastSeq)
}

// racingIngester runs a hook just before the first AdoptSlices, so another poller can get in first.
type racingIngester struct {
	coreapis.IngesterClientApi
	once sync.Once
	hook func()
}

func (r *racingIngester) AdoptSlices(ctx context.Context, req *corepb.AdoptSlicesRequest, shardID string, o ...mrpc.CallOption) (*corepb.AdoptSlicesResponse, error) {
	r.once.Do(r.hook)
	return r.IngesterClientApi.AdoptSlices(ctx, req, shardID, o...)
}

// Two pollers for one shard, as when a leader changes: the one that loses the race finds that the core has the objects already.
// Nothing is adopted twice, and an object that arrives meanwhile is adopted by the next poll.
func TestRacingPollersAdoptEachSliceOnce(t *testing.T) {
	r := newRig(t, 1, nil)
	for i := 0; i < 3; i++ {
		r.push(item{"t", map[string]string{"app": fmt.Sprintf("a%d", i)}, []staging.Entry{se(int64(i), "x")}})
	}
	other := NewIngesterWorker(r.workers[0].cfg)
	slow := NewIngesterWorker(r.workers[0].cfg)
	slow.cfg.Ingester = &racingIngester{IngesterClientApi: r.ing, hook: func() {
		require.NoError(t, other.PollOnce(context.Background()))
		r.push(item{"t", map[string]string{"app": "late"}, []staging.Entry{se(9, "y")}}) // and a new object arrives meanwhile
	}}
	require.NoError(t, slow.PollOnce(context.Background()))

	seqPaths := func() map[uint64]string {
		out := map[uint64]string{}
		for _, s := range r.slicesOf(r.shards[0]) {
			out[s.Seq] = s.ObjectPath
		}
		return out
	}
	require.Equal(t, map[uint64]string{1: "staging/1.cpb", 2: "staging/2.cpb", 3: "staging/3.cpb"}, seqPaths(), "each object once, in the order it was registered")
	require.EqualValues(t, 3, r.progress(r.shards[0]).LastSeq)

	require.NoError(t, slow.PollOnce(context.Background()))
	require.Equal(t, map[uint64]string{1: "staging/1.cpb", 2: "staging/2.cpb", 3: "staging/3.cpb", 4: "staging/4.cpb"}, seqPaths(), "the late one is adopted by the next poll, and none twice")
	require.EqualValues(t, 4, r.progress(r.shards[0]).LastSeq)
}

// wholeSlice is the slice of the whole of the last pushed object, with every key.
func (r *rig) wholeSlice() *corepb.StagedSlice {
	g := r.lastObj.Groups
	return &corepb.StagedSlice{Path: r.lastPath, Offset: g[0].Offset, Length: g[len(g)-1].Offset + g[len(g)-1].Length - g[0].Offset, KeyLo: 0, KeyHi: 1<<32 - 1}
}

// After a split a slice can cover more than the shard that holds it. The worker keeps only the
// streams of its own range, both for what it serves and for what it tells the core is inside.
func TestSliceWiderThanTheShardIsFiltered(t *testing.T) {
	r := newRig(t, 2, nil)
	var its []item
	inRange := map[string]bool{}
	for i := 0; i < 24; i++ {
		l := map[string]string{"app": fmt.Sprintf("s%d", i)}
		its = append(its, item{"t", l, []staging.Entry{se(int64(i), fmt.Sprintf("line %d", i))}})
		_, canon := ids.Canonical(l)
		inRange[canon] = r.shards[0].Contains(sharding.ByStream("t", ids.Hash(canon), 32))
	}
	r.push(its...)

	// shard 0 adopts the whole object, as if it had inherited it from a parent that covered both halves
	ar, err := r.ing.AdoptSlices(context.Background(), &corepb.AdoptSlicesRequest{Slices: []*corepb.StagedSlice{r.wholeSlice()}}, r.shards[0].ID)
	require.NoError(t, err)
	require.EqualValues(t, 1, ar.Adopted)
	require.NoError(t, r.workers[0].SyncOnce(context.Background()))

	got, err := r.workers[0].Query(context.Background(), "t", []*corepb.Matcher{{Name: "app", Type: corepb.MatchType_MATCH_TYPE_REGEXP, Value: ".+"}}, 0, 1<<62)
	require.NoError(t, err)
	want := 0
	for _, in := range inRange {
		if in {
			want++
		}
	}
	require.NotZero(t, want)
	require.Less(t, want, 24, "the test needs streams on both sides")
	require.Len(t, got, want, "only the streams of the shard's own range")
	for _, s := range got {
		require.True(t, inRange[s.Labels], "stream %s is in range", s.Labels)
	}

	st, err := r.workers[0].localStore()
	require.NoError(t, err)
	require.Equal(t, want, st.Stats().Streams, "only the streams of the shard's own range reached the disk")
	require.Len(t, r.slicesOf(r.shards[0]), 1)
}

func (r *rig) reportAll() {
	r.t.Helper()
	for _, w := range r.workers {
		require.NoError(r.t, w.ReportSlicesOnce(context.Background()))
	}
}

// registered is how many staging objects the StagingService still holds and has not completed: the objects in the bucket that are
// not deletable. The collector deletes an object from the bucket before it drops its record.
func (r *rig) registered() int {
	r.t.Helper()
	keys, err := r.bucket.List(context.Background(), "staging/")
	require.NoError(r.t, err)
	return len(keys) - r.deletable()
}

// deletable is how many completed objects the StagingService shards list.
func (r *rig) deletable() int {
	r.t.Helper()
	n := 0
	for _, sh := range r.stagingShards {
		n += len(r.deletableOn(sh))
	}
	return n
}

// deletableOn lists every completed object of one StagingService shard.
func (r *rig) deletableOn(sh topology.Shard) []string {
	r.t.Helper()
	var out []string
	after := ""
	for {
		lr, err := r.stg.ListDeletableObjects(context.Background(), &corepb.ListDeletableObjectsRequest{After: after, Limit: 100}, sh.ID)
		require.NoError(r.t, err)
		out = append(out, lr.Paths...)
		if len(lr.Paths) < 100 {
			return out
		}
		after = lr.Paths[len(lr.Paths)-1]
	}
}

// pending lists every object of one StagingService shard that has keys in the range that nobody has adopted.
func (r *rig) pending(sh topology.Shard, lo, hi uint32) []*corepb.StagedSlice {
	r.t.Helper()
	var out []*corepb.StagedSlice
	var after []byte
	for {
		lr, err := r.stg.ListPending(context.Background(), &corepb.ListPendingRequest{KeyLo: lo, KeyHi: hi, After: after, Limit: 50}, sh.ID)
		require.NoError(r.t, err)
		out = append(out, lr.Slices...)
		if len(lr.Next) == 0 {
			return out
		}
		after = lr.Next
	}
}

// owed is what the core of a shard still owes the StagingService.
func (r *rig) owed(shard topology.Shard) []*corepb.Report {
	r.t.Helper()
	var out []*corepb.Report
	var after uint64
	for {
		lr, err := r.ing.ListReports(context.Background(), &corepb.ListReportsRequest{Limit: 1000, AfterId: after}, shard.ID)
		require.NoError(r.t, err)
		out = append(out, lr.Reports...)
		if len(lr.Reports) < 1000 {
			return out
		}
		after = lr.Reports[len(lr.Reports)-1].Id
	}
}

// A staging object is deleted from the bucket, and forgotten by the StagingService, only when
// every shard that holds data of it has flushed. The collector is given no list of Ingester shards: the
// StagingService works out from the flushed marks that nothing is left.
func TestStagingObjectsAreDeletedWhenEveryShardHasFlushed(t *testing.T) {
	r := newRig(t, 4, nil)
	gc := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: r.bucket})
	ctx := context.Background()

	r.push(fiveStreams()...)
	r.syncAll()
	r.reportAll() // the adopted marks go out; nothing is flushed
	n, err := gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Zero(t, n, "nothing is flushed yet, so the object is still needed")
	require.Equal(t, 1, r.registered())

	// flush only the shards that have data, one at a time: the object stays until the last one is done
	withData := r.shardsWithData()
	require.Greater(t, withData, 1, "the test needs the object to span several shards")
	r.tick(r.span()) // the bucket of the slices is over on the clock of the cores
	r.syncAll()
	flushed := 0
	for _, w := range r.workers {
		k, err := w.FlushOnce(ctx)
		require.NoError(t, err)
		if k == 0 {
			continue
		}
		flushed++
		r.reportAll()
		n, err = gc.GCOnce(ctx)
		require.NoError(t, err)
		if flushed < withData {
			require.Zero(t, n, "a shard still holds its slice")
			require.Equal(t, 1, r.registered())
			require.Zero(t, r.deletable())
		}
	}
	require.Equal(t, 1, n, "the last flush frees the object")
	require.Zero(t, r.registered())
	require.Zero(t, r.deletable())
	keys, err := r.bucket.List(ctx, "staging/")
	require.NoError(t, err)
	require.Empty(t, keys, "and it is gone from the bucket")
	// what was flushed is still queryable
	require.NotEmpty(t, r.stored("t", eqm("env", "prod"), 0, 1<<62))
}

func (r *rig) shardsWithData() int {
	n := 0
	for _, sh := range r.shards {
		if len(r.slicesOf(sh)) > 0 {
			n++
		}
	}
	return n
}

// A flush that has not been reported keeps the object, however many other shards are done:
// the StagingService cannot tell a shard that has not flushed from one it has not heard of,
// and it errs on the side of keeping the object. The mark is not lost when the report fails, and
// it survives the worker: a replacement for it delivers what the first one never did.
func TestAnUndeliveredFlushKeepsTheObjectAndSurvivesTheWorker(t *testing.T) {
	r := newRig(t, 2, nil)
	gc := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: r.bucket})
	ctx := context.Background()
	r.push(fiveStreams()...)
	r.syncAll()
	require.Equal(t, 2, r.shardsWithData(), "the test needs both shards to hold data")
	r.settle()

	// shard 0 reports; shard 1 cannot reach the StagingService
	require.NoError(t, r.workers[0].ReportSlicesOnce(ctx))
	down := &stagingSpy{StagingServiceClientApi: r.stg, failReport: func(string, *corepb.ReportSlicesRequest) error {
		return errors.New("injected ReportSlices failure")
	}}
	r.workers[1].cfg.Staging = down
	require.Error(t, r.workers[1].ReportSlicesOnce(ctx))
	n, err := gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Zero(t, n, "one shard has not delivered its flushed mark")
	require.NotEmpty(t, r.owed(r.shards[1]), "and the core still owes it")

	// the worker is replaced; the new one has no memory, only the core
	fresh := NewIngesterWorker(r.workers[1].cfg)
	fresh.cfg.Staging = r.stg
	require.NoError(t, fresh.ReportSlicesOnce(ctx))
	require.Empty(t, r.owed(r.shards[1]), "delivered and acknowledged")
	n, err = gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Zero(t, r.registered())
}

// The marks of a shard go out in batches, not one request per slice: a shard that adopted many objects reports them all with one
// call for each StagingService shard that owns some of them, and a second call has nothing left to say. Both kinds are owed from the
// moment of adoption (the adopted mark) and of finalization (the flushed mark).
func TestMarksAreReportedInBatches(t *testing.T) {
	r := newRig(t, 1, nil)
	spy := &stagingSpy{StagingServiceClientApi: r.stg}
	r.workers[0].cfg.Staging = spy
	ctx := context.Background()
	const objects = 30
	for i := 0; i < objects; i++ {
		r.push(fiveStreams()...)
	}
	owners := map[int]bool{}
	for _, p := range r.paths {
		owners[r.stagingShardOf(p)] = true
	}
	require.Len(t, owners, 2, "the test needs the objects on both StagingService shards")

	r.syncAll()
	require.Len(t, r.owed(r.shards[0]), objects, "an adopted slice owes its adopted mark at once")
	require.NoError(t, r.workers[0].ReportSlicesOnce(ctx))
	calls := spy.takeReports()
	require.Len(t, calls, 2, "one request for each StagingService shard")
	adopted := 0
	for _, c := range calls {
		require.Empty(t, c.req.Flushed)
		adopted += len(c.req.Adopted)
	}
	require.Equal(t, objects, adopted)
	require.Empty(t, r.owed(r.shards[0]))

	require.NoError(t, r.workers[0].ReportSlicesOnce(ctx))
	require.Empty(t, spy.takeReports(), "and a second call has nothing left to say")

	r.settle()
	require.Len(t, r.owed(r.shards[0]), objects, "and a finalized one its flushed mark")
	require.NoError(t, r.workers[0].ReportSlicesOnce(ctx))
	calls = spy.takeReports()
	require.Len(t, calls, 2)
	flushed := 0
	for _, c := range calls {
		require.Empty(t, c.req.Adopted)
		flushed += len(c.req.Flushed)
	}
	require.Equal(t, objects, flushed)
	require.Empty(t, r.owed(r.shards[0]))

	n, err := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: r.bucket}).GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, objects, n)
}

// A failed delete from the object store keeps the record, so the next pass tries again, and it
// does not hold up the objects that can be deleted.
func TestStagingGCKeepsTheRecordOfAnObjectItCouldNotDelete(t *testing.T) {
	r := newRig(t, 1, nil)
	r.push(fiveStreams()...)
	r.syncAll()
	r.settle()
	r.reportAll()
	require.Equal(t, 1, r.deletable())

	var failing atomic.Bool
	failing.Store(true)
	gc := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: &deleteFailBucket{Bucket: r.bucket, fail: &failing}})
	_, err := gc.GCOnce(context.Background())
	require.Error(t, err)
	require.Equal(t, 1, r.deletable(), "still on the list")

	failing.Store(false)
	n, err := gc.GCOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Zero(t, r.deletable())
}

func TestIdServiceGCEvictsIdleStreams(t *testing.T) {
	r := newRig(t, 1, nil)
	r.push(fiveStreams()...)
	ctx := context.Background()
	lookup := func() corepb.StreamStatus {
		_, canon := ids.Canonical(map[string]string{"app": "a0", "env": "prod"})
		lr, err := r.ids.LookupStreams(ctx, &corepb.LookupStreamsRequest{Tenant: "t", Streams: []*corepb.StreamReg{{Labels: canon}}})
		require.NoError(t, err)
		return lr.Results[0].Status
	}
	require.Equal(t, corepb.StreamStatus_STREAM_STATUS_EXISTS, lookup())

	gc := NewIdServiceGC(IdServiceGCConfig{IdService: r.ids, EvictAfter: time.Hour})
	n, err := gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Zero(t, n, "nothing is old enough")

	gc = NewIdServiceGC(IdServiceGCConfig{IdService: r.ids, EvictAfter: time.Millisecond, PageSize: 2})
	time.Sleep(10 * time.Millisecond)
	n, err = gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 5, n, "all five streams, in pages of two")
	require.Equal(t, corepb.StreamStatus_STREAM_STATUS_UNKNOWN, lookup())
}

// A stream that went quiet is demoted first: it stops counting against the tenant's limit but stays
// stored, so its labels still resolve (a flush may need them) and it keeps its ID. Only the later
// eviction forgets it.
func TestIdServiceGCDemotesThenEvictsIdleStreams(t *testing.T) {
	r := newRig(t, 1, nil)
	r.push(fiveStreams()...)
	ctx := context.Background()
	_, canon := ids.Canonical(map[string]string{"app": "a0", "env": "prod"})
	id := uint64(ids.Hash(canon))
	status := func() corepb.StreamStatus {
		lr, err := r.ids.LookupStreams(ctx, &corepb.LookupStreamsRequest{Tenant: "t", Streams: []*corepb.StreamReg{{Labels: canon}}})
		require.NoError(t, err)
		return lr.Results[0].Status
	}
	labels := func() string {
		gr, err := r.ids.GetStreams(ctx, &corepb.GetStreamsRequest{Tenant: "t", Streams: []*corepb.StreamRef{{Id: id}}})
		require.NoError(t, err)
		return gr.Labels[0]
	}
	require.Equal(t, corepb.StreamStatus_STREAM_STATUS_EXISTS, status())

	young := NewIdServiceGC(IdServiceGCConfig{IdService: r.ids, ActiveAfter: time.Hour, EvictAfter: 2 * time.Hour})
	evicted, demoted, err := young.GCOnceStats(ctx)
	require.NoError(t, err)
	require.Zero(t, evicted+demoted, "nothing has been quiet long enough")

	time.Sleep(10 * time.Millisecond)
	demoter := NewIdServiceGC(IdServiceGCConfig{IdService: r.ids, ActiveAfter: time.Millisecond, EvictAfter: time.Hour, PageSize: 2})
	evicted, demoted, err = demoter.GCOnceStats(ctx)
	require.NoError(t, err)
	require.Zero(t, evicted)
	require.Equal(t, 5, demoted, "all five streams, in pages of two")
	require.Equal(t, corepb.StreamStatus_STREAM_STATUS_UNKNOWN, status(), "an inactive stream must go through ResolveStreams, where the limit is enforced")
	require.Equal(t, canon, labels(), "but its labels are still stored")

	evictor := NewIdServiceGC(IdServiceGCConfig{IdService: r.ids, ActiveAfter: time.Millisecond, EvictAfter: time.Millisecond})
	time.Sleep(10 * time.Millisecond)
	evicted, demoted, err = evictor.GCOnceStats(ctx)
	require.NoError(t, err)
	require.Equal(t, 5, evicted)
	require.Zero(t, demoted, "a stream old enough to be evicted is evicted, not demoted")
	require.Empty(t, labels(), "and now it is forgotten")
}

// After a split a slice can be adopted whose streams all belong to the sibling. The shard has
// nothing to flush from it: the core finalizes it at once and owes both marks. The marks cover the
// shard's own part of the slice only, not the sibling's, or the object would be deleted while the
// sibling still holds data of it.
func TestASliceWithNothingForTheShardIsReportedAsFlushedForItsOwnRangeOnly(t *testing.T) {
	r := newRig(t, 2, nil)
	spy := &stagingSpy{StagingServiceClientApi: r.stg}
	r.workers[0].cfg.Staging = spy
	gc := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: r.bucket})
	ctx := context.Background()
	var its []item
	for i := 0; len(its) < 6; i++ {
		l := map[string]string{"app": fmt.Sprintf("s%d", i)}
		_, canon := ids.Canonical(l)
		if r.shards[1].Contains(sharding.ByStream("t", ids.Hash(canon), 32)) { // all in the other half
			its = append(its, item{"t", l, []staging.Entry{se(int64(i), "x")}})
		}
	}
	r.push(its...)

	// shard 0 adopts the whole object, as if it had inherited it from a parent that covered both halves
	ar, err := r.ing.AdoptSlices(ctx, &corepb.AdoptSlicesRequest{Slices: []*corepb.StagedSlice{r.wholeSlice()}}, r.shards[0].ID)
	require.NoError(t, err)
	require.EqualValues(t, 1, ar.Adopted)

	require.NoError(t, r.workers[0].SyncOnce(ctx))
	require.EqualValues(t, 1, r.progress(r.shards[0]).LastSeq)
	require.Len(t, r.slicesOf(r.shards[0]), 1, "the slice is adopted, and finalized by the next flush, which has nothing to flush for it")
	st, err := r.workers[0].localStore()
	require.NoError(t, err)
	require.Zero(t, st.Stats().Streams, "nothing of the slice belongs to this shard, so nothing is on disk")
	n0, err := r.workers[0].FlushOnce(ctx)
	require.NoError(t, err)
	require.Zero(t, n0, "no stream to flush")
	require.Empty(t, r.slicesOf(r.shards[0]), "a finalized slice is not listed")
	owed := r.owed(r.shards[0])
	require.Len(t, owed, 2, "nothing to flush: the flushed mark is owed at once, with the adopted one")
	require.EqualValues(t, 2, owed[0].Id)
	require.Equal(t, corepb.ReportKind_REPORT_KIND_ADOPTED, owed[0].Kind)
	require.EqualValues(t, 3, owed[1].Id)
	require.Equal(t, corepb.ReportKind_REPORT_KIND_FLUSHED, owed[1].Kind)

	require.NoError(t, r.workers[0].ReportSlicesOnce(ctx))
	calls := spy.takeReports()
	require.Len(t, calls, 1)
	for _, m := range append(append([]*corepb.SliceMark(nil), calls[0].req.Adopted...), calls[0].req.Flushed...) {
		require.Equal(t, r.lastPath, m.Path)
		require.EqualValues(t, r.shards[0].Lower, m.KeyLo, "only the shard's own half of the slice")
		require.EqualValues(t, r.shards[0].Upper, m.KeyHi)
	}
	require.Len(t, calls[0].req.Adopted, 1)
	require.Len(t, calls[0].req.Flushed, 1)
	n, err := gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Zero(t, n, "shard 0 is done, but its mark covers its half: shard 1 has not flushed")
	require.Equal(t, 1, r.registered())

	// shard 1 polls the object normally, flushes when its bucket is over, and reports
	require.NoError(t, r.workers[1].SyncOnce(ctx))
	r.tick(r.span())
	require.NoError(t, r.workers[1].SyncOnce(ctx))
	k, err := r.workers[1].FlushOnce(ctx)
	require.NoError(t, err)
	require.NotZero(t, k)
	require.NoError(t, r.workers[1].ReportSlicesOnce(ctx))
	n, err = gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n, "now every bucket with data is flushed")
}
