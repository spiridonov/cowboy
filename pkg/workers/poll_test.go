package workers

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/staging"
	"github.com/spiridonov/cowboy/pkg/topology"
)

// ---- helpers ----

// labelsIn returns n label sets, named from prefix, whose streams of tenant "t" have a shard key in [lo, hi].
func labelsIn(t *testing.T, lo, hi uint32, n int, prefix string) []map[string]string {
	t.Helper()
	var out []map[string]string
	for i := 0; len(out) < n; i++ {
		require.Less(t, i, 1<<24, "no streams in the range")
		l := map[string]string{"app": fmt.Sprintf("%s%d", prefix, i)}
		_, canon := ids.Canonical(l)
		if k := uint32(sharding.ByStream("t", ids.Hash(canon), 32)); k >= lo && k <= hi {
			out = append(out, l)
		}
	}
	return out
}

// namedOn is a path that starts with name and that the StagingService shard owns. The names sort the way the test says; the suffix
// is only what it takes to land in the shard.
func (r *rig) namedOn(stagingShard int, name string) string {
	r.t.Helper()
	for i := 0; ; i++ {
		p := fmt.Sprintf("staging/%s-%d.cpb", name, i)
		if r.stagingShards[stagingShard].Contains(sharding.ByObject(p)) {
			return p
		}
	}
}

// slice is a slice of a staging object that covers every key, as a StagingService shard lists it.
func slice(path string, registeredAt int64) *corepb.StagedSlice {
	return &corepb.StagedSlice{Path: path, Offset: 0, Length: 10, KeyLo: 0, KeyHi: math.MaxUint32, RegisteredAt: registeredAt}
}

// twoStagingShards are two StagingService shards that are not in a rig: A has the low half of the keys and B the high half.
func twoStagingShards() []topology.Shard {
	return []topology.Shard{{ID: "A", Lower: 0, Upper: math.MaxUint32 / 2}, {ID: "B", Lower: math.MaxUint32/2 + 1, Upper: math.MaxUint32}}
}

// wholeKeyspace is the shard of an Ingester that has every key.
var wholeKeyspace = topology.Shard{ID: "ingester", Lower: 0, Upper: cluster.ShardKey(math.MaxUint32)}

// fakeWorker is a worker over clients that are not backed by a core: it can poll and report, and it cannot sync or flush.
func fakeWorker(stg *stagingSpy, ing *ingesterSpy, layout topology.Layout) *IngesterWorker {
	return NewIngesterWorker(IngesterWorkerConfig{Shard: wholeKeyspace, Ingester: ing, Staging: stg, StagingLayout: layout})
}

// token is the page token the spy gives for a page that starts at the row.
func token(row int) []byte { return binary.BigEndian.AppendUint64(nil, uint64(row)) }

func pathsOf(slices []*corepb.StagedSlice) []string {
	var out []string
	for _, s := range slices {
		out = append(out, s.Path)
	}
	return out
}

// ---- the poll ----

// The poll asks every StagingService shard of the layout for the objects of the worker's own range, and adopts all of them.
func TestPollAdoptsTheObjectsOfEveryStagingShard(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 2, staging: 4}, nil)
	ctx := context.Background()
	w := r.workers[1]
	spy := &stagingSpy{StagingServiceClientApi: r.stg}
	w.cfg.Staging = spy
	mine := labelsIn(t, uint32(r.shards[1].Lower), uint32(r.shards[1].Upper), 1, "m")[0]
	others := labelsIn(t, uint32(r.shards[0].Lower), uint32(r.shards[0].Upper), 1, "o")[0]
	var want []string
	for i := range r.stagingShards {
		for k := 0; k < 2; k++ {
			r.pushOn(i, item{"t", mine, []staging.Entry{se(int64(k), "line")}})
			want = append(want, r.lastPath)
		}
		r.pushOn(i, item{"t", others, []staging.Entry{se(0, "not for this shard")}})
	}

	require.NoError(t, w.PollOnce(ctx))
	asked := map[string]bool{}
	for _, c := range spy.takeListPending() {
		asked[c.shard] = true
		require.EqualValues(t, r.shards[1].Lower, c.req.KeyLo, "the worker's own range")
		require.EqualValues(t, r.shards[1].Upper, c.req.KeyHi)
		require.EqualValues(t, 200, c.req.Limit)
		require.Empty(t, c.req.After)
	}
	require.Len(t, asked, 4, "every StagingService shard was asked")

	sl := r.slicesOf(r.shards[1])
	require.Len(t, sl, 8, "the objects of all four shards, and none of the others")
	var paths []string
	for i, s := range sl {
		require.EqualValues(t, i+1, s.Seq, "numbered without gaps")
		paths = append(paths, s.ObjectPath)
	}
	require.ElementsMatch(t, want, paths)
	require.Empty(t, r.slicesOf(r.shards[0]), "the other worker has not polled")
}

// An object can be listed by two StagingService shards, around a split, and by one shard twice if a page is read twice. The core
// adopts a path once, but the worker does not ask it twice either: a path is in the request once.
func TestAnObjectListedByTwoStagingShardsIsSentToTheCoreOnce(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	w := r.workers[0]
	ing := &ingesterSpy{IngesterClientApi: r.ing}
	w.cfg.Ingester = ing
	// the layout names shard 0 twice, as one that is read before and after a split would
	w.cfg.StagingLayout = topology.Static{r.stagingShards[0], r.stagingShards[1], r.stagingShards[0]}
	for i := 0; i < 3; i++ {
		r.pushOn(0, fiveStreams()[i])
	}
	for i := 0; i < 2; i++ {
		r.pushOn(1, fiveStreams()[i])
	}

	require.NoError(t, w.PollOnce(context.Background()))
	paths := ing.adoptedPaths()
	require.Len(t, paths, 5, "each object once")
	require.ElementsMatch(t, r.paths, paths)
	require.Len(t, r.slicesOf(r.shards[0]), 5)
}

// What the last sync saw in the core is not sent again, whatever the StagingService lists: it lists an object until the adopted mark
// reaches it, which takes a report interval, and the poll runs far more often.
func TestThePollDoesNotSendWhatTheCoreIsKnownToHave(t *testing.T) {
	r := newRig(t, 1, nil)
	ctx := context.Background()
	w := r.workers[0]
	ing := &ingesterSpy{IngesterClientApi: r.ing}
	w.cfg.Ingester = ing
	for i := 0; i < 3; i++ {
		r.push(fiveStreams()[i])
	}

	require.NoError(t, w.SyncOnce(ctx))
	require.Len(t, ing.adoptedPaths(), 3)
	listed := 0
	for _, sh := range r.stagingShards {
		listed += len(r.pending(sh, 0, math.MaxUint32))
	}
	require.Equal(t, 3, listed, "and the StagingService still lists them: no adopted mark was delivered")

	before := len(ing.adopts)
	require.NoError(t, w.SyncOnce(ctx))
	require.NoError(t, w.SyncOnce(ctx))
	require.Len(t, ing.adopts, before, "the core has them: nothing is sent")

	r.push(fiveStreams()[3])
	require.NoError(t, w.SyncOnce(ctx))
	require.Len(t, ing.adopts, before+1)
	require.Equal(t, []string{r.lastPath}, pathsOf(ing.adopts[before].Slices), "only the new object")
	var seqs []uint64
	for _, s := range r.slicesOf(r.shards[0]) {
		seqs = append(seqs, s.Seq)
	}
	require.Equal(t, []uint64{1, 2, 3, 4}, seqs, "and the numbers have no gaps")
}

// The StagingService lists an object until the adopted mark of the shard reaches it. Once the marks are delivered, the shard's range
// has nothing left to adopt, on any StagingService shard, and the objects are still held: nothing is flushed.
func TestAdoptedObjectsStayListedUntilTheirMarksAreDelivered(t *testing.T) {
	r := newRig(t, 2, nil)
	for i := 0; i < 6; i++ {
		r.push(fiveStreams()...)
	}
	r.syncAll()
	require.Equal(t, 2, r.shardsWithData())

	listed := func(w *IngesterWorker) int {
		n := 0
		for _, sh := range r.stagingShards {
			n += len(r.pending(sh, uint32(w.cfg.Shard.Lower), uint32(w.cfg.Shard.Upper)))
		}
		return n
	}
	for _, w := range r.workers {
		require.Len(t, r.slicesOf(w.cfg.Shard), 6)
		require.Equal(t, 6, listed(w), "adopted, and still listed: the mark is not delivered")
	}
	r.reportAll()
	for _, w := range r.workers {
		require.Zero(t, listed(w), "the adopted marks took the objects off the lists")
		require.Empty(t, r.owed(w.cfg.Shard))
	}
	require.Equal(t, 6, r.registered(), "but nothing is flushed, so the objects stay")
	require.Zero(t, r.deletable())

	// and the next sync adopts nothing new
	r.syncAll()
	for _, w := range r.workers {
		require.Len(t, r.slicesOf(w.cfg.Shard), 6)
		require.EqualValues(t, 6, r.progress(w.cfg.Shard).LastSeq)
	}
}

// A StagingService shard that fails does not stop the poll of the others: what they list is adopted, and the error is returned. The
// next poll adopts the rest, and nothing is stuck.
func TestAPollWithAFailingStagingShardAdoptsTheOthersAndTheNextPollTheRest(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	ctx := context.Background()
	w := r.workers[0]
	var failing atomic.Bool
	failing.Store(true)
	w.cfg.Staging = &stagingSpy{StagingServiceClientApi: r.stg, failListPending: func(shard string, _ *corepb.ListPendingRequest) error {
		if failing.Load() && shard == r.stagingShards[0].ID {
			return errors.New("injected ListPending failure")
		}
		return nil
	}}
	var onFirst, onSecond []string
	for i := 0; i < 3; i++ {
		r.pushOn(0, fiveStreams()[i])
		onFirst = append(onFirst, r.lastPath)
	}
	for i := 0; i < 2; i++ {
		r.pushOn(1, fiveStreams()[i])
		onSecond = append(onSecond, r.lastPath)
	}

	err := w.PollOnce(ctx)
	require.Error(t, err)
	require.ErrorContains(t, err, r.stagingShards[0].ID, "the error says which shard")
	var adopted []string
	for _, s := range r.slicesOf(r.shards[0]) {
		adopted = append(adopted, s.ObjectPath)
	}
	require.ElementsMatch(t, onSecond, adopted, "the objects of the shard that answered are adopted")

	failing.Store(false)
	require.NoError(t, w.PollOnce(ctx))
	sl := r.slicesOf(r.shards[0])
	require.Len(t, sl, 5)
	for i, s := range sl {
		require.EqualValues(t, i+1, s.Seq, "no gaps")
	}
	adopted = nil
	for _, s := range sl[2:] {
		adopted = append(adopted, s.ObjectPath)
	}
	require.ElementsMatch(t, onFirst, adopted, "the rest is adopted by the next poll")
}

// A shard that fails after some pages gives what it has read: the slices of the pages before are adopted, with those of the shards
// that did not fail.
func TestAPollThatFailsInALaterPageAdoptsWhatItHasRead(t *testing.T) {
	var a, b []*corepb.StagedSlice
	for i := 0; i < 450; i++ {
		a = append(a, slice(fmt.Sprintf("a%03d", i), int64(i)))
	}
	for i := 0; i < 3; i++ {
		b = append(b, slice(fmt.Sprintf("b%d", i), int64(1000+i)))
	}
	stg := &stagingSpy{pending: map[string][]*corepb.StagedSlice{"A": a, "B": b}, failListPending: func(shard string, req *corepb.ListPendingRequest) error {
		if shard == "A" && len(req.After) > 0 {
			return errors.New("injected ListPending failure")
		}
		return nil
	}}
	ing := &ingesterSpy{}
	w := fakeWorker(stg, ing, topology.Static(twoStagingShards()))

	err := w.PollOnce(context.Background())
	require.Error(t, err)
	require.ErrorContains(t, err, "A")
	want := append(pathsOf(a[:200]), pathsOf(b)...)
	require.Equal(t, want, ing.adoptedPaths(), "the first page of A, and all of B, in order of registration")
}

// A shard with more objects than a page is read page by page, each page from where the last ended, until the shard says there is no
// more, and every object is adopted.
func TestPollReadsEveryPageOfAShard(t *testing.T) {
	var a, b []*corepb.StagedSlice
	for i := 0; i < 450; i++ {
		a = append(a, slice(fmt.Sprintf("a%03d", i), int64(i)))
	}
	for i := 0; i < 30; i++ {
		b = append(b, slice(fmt.Sprintf("b%02d", i), int64(1000+i)))
	}
	stg := &stagingSpy{pending: map[string][]*corepb.StagedSlice{"A": a, "B": b}}
	ing := &ingesterSpy{}
	w := fakeWorker(stg, ing, topology.Static(twoStagingShards()))

	require.NoError(t, w.PollOnce(context.Background()))
	var onA, onB []pendingCall
	for _, c := range stg.takeListPending() {
		require.EqualValues(t, 200, c.req.Limit, "pages of 200")
		require.EqualValues(t, 0, c.req.KeyLo)
		require.EqualValues(t, uint32(math.MaxUint32), c.req.KeyHi)
		if c.shard == "A" {
			onA = append(onA, c)
		} else {
			onB = append(onB, c)
		}
	}
	require.Len(t, onA, 3, "450 objects in pages of 200")
	require.Empty(t, onA[0].req.After)
	require.Equal(t, token(200), onA[1].req.After, "the second page starts where the first ended")
	require.Equal(t, token(400), onA[2].req.After)
	require.Len(t, onB, 1)
	require.Equal(t, append(pathsOf(a), pathsOf(b)...), ing.adoptedPaths(), "all of them, in order of registration")
}

// The same against a real StagingService: more than a page of objects on one shard, read with the page tokens it gives.
func TestPollReadsEveryPageOfARealStagingShard(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	w := r.workers[0]
	spy := &stagingSpy{StagingServiceClientApi: r.stg}
	w.cfg.Staging = spy
	const onFirst, onSecond = 250, 3
	for i := 0; i < onFirst; i++ {
		r.pushOn(0, fiveStreams()[0])
	}
	for i := 0; i < onSecond; i++ {
		r.pushOn(1, fiveStreams()[0])
	}

	require.NoError(t, w.PollOnce(context.Background()))
	perShard := map[string][]pendingCall{}
	for _, c := range spy.takeListPending() {
		perShard[c.shard] = append(perShard[c.shard], c)
	}
	require.Len(t, perShard[r.stagingShards[0].ID], 2, "250 objects in pages of 200")
	require.Empty(t, perShard[r.stagingShards[0].ID][0].req.After)
	require.NotEmpty(t, perShard[r.stagingShards[0].ID][1].req.After)
	require.Len(t, perShard[r.stagingShards[1].ID], 1)
	sl := r.slicesOf(r.shards[0])
	require.Len(t, sl, onFirst+onSecond)
	paths := map[string]bool{}
	for i, s := range sl {
		require.EqualValues(t, i+1, s.Seq)
		paths[s.ObjectPath] = true
	}
	for _, p := range r.paths {
		require.True(t, paths[p], p)
	}
}

// The slices are sent in order of (registered_at, path), and a path breaks a tie, so that the numbers the core gives do not depend on
// which shard answered first or on the order of its page. Here the order of registration is neither the order of the paths nor the
// order of the shards.
func TestPollAdoptsInOrderOfRegistrationThenPath(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	w := r.workers[0]
	z, m, b, a := r.namedOn(1, "z"), r.namedOn(0, "m"), r.namedOn(1, "b"), r.namedOn(0, "a")
	// z first, then b and m together (b sorts first), and a last
	for path, at := range map[string]int64{z: 100, m: 200, b: 200, a: 300} {
		r.registerAt(path, at)
	}
	for _, p := range []string{a, m, z, b} { // pushed in any order
		r.pushAs(p, r.bits, fiveStreams()[0])
	}

	require.NoError(t, w.PollOnce(context.Background()))
	var got []string
	for _, s := range r.slicesOf(r.shards[0]) {
		got = append(got, s.ObjectPath)
	}
	require.Equal(t, []string{z, b, m, a}, got)
}

// Two workers that list the same objects send the same request, whatever the order of their layouts and of the pages: this is what
// makes the numbering a function of the input. The same object listed twice is sent once, and a tie in the time of registration is
// broken by the path.
func TestTwoWorkersWithTheSameInputSendTheSameRequest(t *testing.T) {
	stg := &stagingSpy{pending: map[string][]*corepb.StagedSlice{
		"A": {slice("p3", 5), slice("p1", 5), slice("p2", 1)},
		"B": {slice("p4", 9), slice("p1", 5), slice("p0", 5)},
	}}
	forward, backward := twoStagingShards(), twoStagingShards()
	backward[0], backward[1] = backward[1], backward[0]
	ingA, ingB := &ingesterSpy{}, &ingesterSpy{}
	require.NoError(t, fakeWorker(stg, ingA, topology.Static(forward)).PollOnce(context.Background()))
	require.NoError(t, fakeWorker(stg, ingB, topology.Static(backward)).PollOnce(context.Background()))

	want := []string{"p2", "p0", "p1", "p3", "p4"}
	require.Equal(t, want, ingA.adoptedPaths())
	require.Equal(t, want, ingB.adoptedPaths())
}

// A request carries at most MaxAdoptSlices slices (an update of the core is one transaction), and the batches follow the order: the slices are not
// reordered between them.
func TestPollSendsTheSlicesInBatchesOfAtMostMaxAdoptSlices(t *testing.T) {
	const n = 2*corepb.MaxAdoptSlices + 500
	var a []*corepb.StagedSlice
	for i := 0; i < n; i++ {
		a = append(a, slice(fmt.Sprintf("p%06d", i), int64(n-i))) // listed in reverse order of registration
	}
	stg := &stagingSpy{pending: map[string][]*corepb.StagedSlice{"A": a}}
	ing := &ingesterSpy{}
	w := fakeWorker(stg, ing, topology.Static(twoStagingShards()[:1]))

	require.NoError(t, w.PollOnce(context.Background()))
	var sizes []int
	for _, req := range ing.adopts {
		sizes = append(sizes, len(req.Slices))
	}
	require.Equal(t, []int{corepb.MaxAdoptSlices, corepb.MaxAdoptSlices, 500}, sizes)
	got := ing.adoptedPaths()
	require.Len(t, got, n)
	require.Equal(t, fmt.Sprintf("p%06d", n-1), got[0], "the oldest registration first")
	require.Equal(t, "p000000", got[n-1])
	require.True(t, sort.SliceIsSorted(got, func(i, j int) bool { return got[i] > got[j] }), "in order of registration across the batches")
}

// A batch that the core refuses ends the adoption of that poll, with the error and the errors of the shards; what the core took stays.
func TestPollStopsAtABatchTheCoreRefuses(t *testing.T) {
	var a []*corepb.StagedSlice
	for i := 0; i < 2*corepb.MaxAdoptSlices+10; i++ {
		a = append(a, slice(fmt.Sprintf("p%06d", i), int64(i)))
	}
	stg := &stagingSpy{pending: map[string][]*corepb.StagedSlice{"A": a, "B": {slice("b", 1)}}, failListPending: func(shard string, _ *corepb.ListPendingRequest) error {
		if shard == "B" {
			return errors.New("injected ListPending failure")
		}
		return nil
	}}
	var requests int
	ing := &ingesterSpy{failAdopt: func(req *corepb.AdoptSlicesRequest) error {
		if requests++; requests == 2 {
			return errors.New("injected AdoptSlices failure")
		}
		return nil
	}}
	w := fakeWorker(stg, ing, topology.Static(twoStagingShards()))

	err := w.PollOnce(context.Background())
	require.ErrorContains(t, err, "injected AdoptSlices failure")
	require.ErrorContains(t, err, "injected ListPending failure", "the error of the shard is not lost")
	require.Len(t, ing.adopts, 2, "the second batch failed, and the third is not sent")
}

// ---- the layout ----

type failingLayout struct{}

func (failingLayout) Shards() ([]topology.Shard, error) { return nil, errors.New("no cluster config") }

// A worker that has a StagingService client needs the layout of the service, and says so; one without a client does not poll or
// report at all.
func TestTheWorkersAndTheCollectorNeedAStagingLayout(t *testing.T) {
	ctx := context.Background()
	stg := &stagingSpy{}
	owed := []*corepb.Report{{Id: 2, Kind: corepb.ReportKind_REPORT_KIND_ADOPTED, Path: "p", KeyLo: 0, KeyHi: math.MaxUint32}}

	for name, layout := range map[string]topology.Layout{"nil": nil, "empty": topology.Static{}, "an error": failingLayout{}} {
		ing := &ingesterSpy{owed: owed}
		w := fakeWorker(stg, ing, layout)
		require.Error(t, w.PollOnce(ctx), name)
		require.Error(t, w.ReportSlicesOnce(ctx), name)
		require.Equal(t, []uint64{2}, ing.owedIDs(), "nothing is acknowledged without a layout: %s", name)
		_, err := NewStagingGC(StagingGCConfig{Staging: stg, StagingLayout: layout, Bucket: nil}).GCOnce(ctx)
		require.Error(t, err, name)
	}
	// a missing layout is an error even when nothing is owed
	require.Error(t, fakeWorker(stg, &ingesterSpy{}, nil).ReportSlicesOnce(ctx))

	w := fakeWorker(nil, &ingesterSpy{owed: owed}, nil)
	w.cfg.Staging = nil
	require.NoError(t, w.PollOnce(ctx))
	require.NoError(t, w.ReportSlicesOnce(ctx))
}

// stallingStaging is a StagingService client whose ListPending of one shard waits until the call's context ends or release is closed.
type stallingStaging struct {
	coreapis.StagingServiceClientApi
	shard   string
	release chan struct{}
}

func (s *stallingStaging) ListPending(ctx context.Context, req *corepb.ListPendingRequest, shardID string, opts ...mrpc.CallOption) (*corepb.ListPendingResponse, error) {
	if shardID == s.shard {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.release:
		}
	}
	return s.StagingServiceClientApi.ListPending(ctx, req, shardID, opts...)
}

// A StagingService shard that does not answer (it is electing a leader, and a call to it waits) holds up its own objects for PollTimeout and
// not the others': they are adopted by the same poll, which returns when the timeout has ended.
func TestAStagingShardThatDoesNotAnswerHoldsUpOnlyItsOwnObjects(t *testing.T) {
	const timeout = 300 * time.Millisecond
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, func(c *IngesterWorkerConfig) { c.PollTimeout = timeout })
	w := r.workers[0]
	stall := &stallingStaging{StagingServiceClientApi: r.stg, shard: r.stagingShards[0].ID, release: make(chan struct{})}
	w.cfg.Staging = stall
	var onFirst, onSecond []string
	for i := 0; i < 3; i++ {
		r.pushOn(0, fiveStreams()[i])
		onFirst = append(onFirst, r.lastPath)
	}
	for i := 0; i < 2; i++ {
		r.pushOn(1, fiveStreams()[i])
		onSecond = append(onSecond, r.lastPath)
	}

	began := time.Now()
	err := w.PollOnce(context.Background())
	took := time.Since(began)
	require.ErrorContains(t, err, r.stagingShards[0].ID, "the error says which shard did not answer")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.GreaterOrEqual(t, took, timeout, "the poll waited for the call's timeout")
	require.Less(t, took, 5*timeout, "and for no longer than that")
	var adopted []string
	for _, s := range r.slicesOf(r.shards[0]) {
		adopted = append(adopted, s.ObjectPath)
	}
	require.ElementsMatch(t, onSecond, adopted, "the objects of the shard that answered are adopted")

	close(stall.release)
	require.NoError(t, w.PollOnce(context.Background()))
	adopted = nil
	for _, s := range r.slicesOf(r.shards[0]) {
		adopted = append(adopted, s.ObjectPath)
	}
	require.ElementsMatch(t, append(onFirst, onSecond...), adopted, "and the others' when it answers")
}

// The shards are asked at once: two that each take a while are waited for together.
func TestTheStagingShardsAreAskedAtOnce(t *testing.T) {
	const wait = 250 * time.Millisecond
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	w := r.workers[0]
	w.cfg.Staging = &stagingSpy{StagingServiceClientApi: r.stg, failListPending: func(string, *corepb.ListPendingRequest) error {
		time.Sleep(wait)
		return nil
	}}
	r.pushOn(0, fiveStreams()[0])
	r.pushOn(1, fiveStreams()[1])
	began := time.Now()
	require.NoError(t, w.PollOnce(context.Background()))
	require.Less(t, time.Since(began), wait*3/2, "one wait, not two")
	require.Len(t, r.slicesOf(r.shards[0]), 2)
}
