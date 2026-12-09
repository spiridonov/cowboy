package workers

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync/atomic"
	"testing"

	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/topology"
)

// ---- helpers ----

func adoptedReport(id uint64, path string, lo, hi uint32) *corepb.Report {
	return &corepb.Report{Id: id, Kind: corepb.ReportKind_REPORT_KIND_ADOPTED, Path: path, KeyLo: lo, KeyHi: hi}
}

func flushedReport(id uint64, path string, lo, hi uint32) *corepb.Report {
	return &corepb.Report{Id: id, Kind: corepb.ReportKind_REPORT_KIND_FLUSHED, Path: path, KeyLo: lo, KeyHi: hi}
}

// marksOf is the marks of the calls to the shard, by kind and path.
func marksOf(calls []reportCall, shard string) (adopted, flushed map[string]*corepb.SliceMark) {
	adopted, flushed = map[string]*corepb.SliceMark{}, map[string]*corepb.SliceMark{}
	for _, c := range calls {
		if c.shard != shard {
			continue
		}
		for _, m := range c.req.Adopted {
			adopted[m.Path] = m
		}
		for _, m := range c.req.Flushed {
			flushed[m.Path] = m
		}
	}
	return
}

// ownedBy says whether the path belongs to the StagingService shard.
func ownedBy(shards []topology.Shard, id, path string) bool {
	sh, ok := topology.Find(shards, sharding.ByObject(path))
	return ok && sh.ID == id
}

// pathsOnShard is n paths that a StagingService shard owns.
func pathsOnShard(shards []topology.Shard, id, prefix string, n int) []string {
	var out []string
	for i := 0; len(out) < n; i++ {
		if p := fmt.Sprintf("%s%d", prefix, i); ownedBy(shards, id, p) {
			out = append(out, p)
		}
	}
	return out
}

// pushOnEveryShard pushes n objects on each StagingService shard, and returns their paths by shard ID.
func (r *rig) pushOnEveryShard(n int) map[string][]string {
	r.t.Helper()
	out := map[string][]string{}
	for i, sh := range r.stagingShards {
		for k := 0; k < n; k++ {
			r.pushOn(i, fiveStreams()[k%5])
			out[sh.ID] = append(out[sh.ID], r.lastPath)
		}
	}
	return out
}

func sortedIDs(ids []uint64) []uint64 {
	out := append([]uint64(nil), ids...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// ---- both kinds, grouped by the shard that owns the path ----

// Both kinds of mark are delivered, one ReportSlices for each StagingService shard, and a call carries only the paths of its shard,
// in the list of its kind. Here every adopted slice is also finalized, so both marks are owed for each of them when the call is made.
func TestReportsGoToTheStagingShardThatOwnsThePathAndKeepTheirKind(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 4}, nil)
	ctx := context.Background()
	w := r.workers[0]
	spy := &stagingSpy{StagingServiceClientApi: r.stg}
	w.cfg.Staging = spy
	onShard := r.pushOnEveryShard(3)
	r.settle()
	require.Len(t, r.owed(r.shards[0]), 24, "an adopted and a flushed mark for each of the twelve objects")

	require.NoError(t, w.ReportSlicesOnce(ctx))
	calls := spy.takeReports()
	require.Len(t, calls, 4, "one call for each StagingService shard")
	for _, sh := range r.stagingShards {
		adopted, flushed := marksOf(calls, sh.ID)
		var a, f []string
		for p, m := range adopted {
			a = append(a, p)
			require.EqualValues(t, r.shards[0].Lower, m.KeyLo)
			require.EqualValues(t, r.shards[0].Upper, m.KeyHi)
		}
		for p, m := range flushed {
			f = append(f, p)
			require.EqualValues(t, r.shards[0].Lower, m.KeyLo)
			require.EqualValues(t, r.shards[0].Upper, m.KeyHi)
		}
		require.ElementsMatch(t, onShard[sh.ID], a, "the adopted marks of the objects of %s", sh.ID)
		require.ElementsMatch(t, onShard[sh.ID], f, "the flushed marks of the objects of %s", sh.ID)
	}
	for _, c := range calls {
		for _, m := range append(append([]*corepb.SliceMark(nil), c.req.Adopted...), c.req.Flushed...) {
			require.True(t, ownedBy(r.stagingShards, c.shard, m.Path), "%s is not an object of %s", m.Path, c.shard)
		}
	}
	require.Empty(t, r.owed(r.shards[0]), "everything delivered is acknowledged")
	require.Equal(t, 12, r.deletable(), "and every object is complete")
}

// A mark is the key range of the slice narrowed to the worker's own: a slice can be wider than the shard after a split, and the
// shard only speaks for its part. A slice that is inside the range is reported as it is.
func TestMarksAreNarrowedToTheWorkersRange(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 4, staging: 2}, nil)
	ctx := context.Background()
	sh := r.shards[1]
	w := r.workers[1]
	spy := &stagingSpy{StagingServiceClientApi: r.stg}
	w.cfg.Staging = spy
	lo, hi := uint32(sh.Lower), uint32(sh.Upper)
	whole, below, above, inside := r.pathOn(0), r.pathOn(1), r.pathOn(0), r.pathOn(1)
	sl := func(path string, klo, khi uint32) *corepb.StagedSlice {
		return &corepb.StagedSlice{Path: path, Offset: 0, Length: 10, KeyLo: klo, KeyHi: khi}
	}
	_, err := r.ing.AdoptSlices(ctx, &corepb.AdoptSlicesRequest{Slices: []*corepb.StagedSlice{
		sl(whole, 0, math.MaxUint32), sl(below, lo-100, lo+500), sl(above, hi-500, hi+100), sl(inside, lo+1000, lo+2000),
	}}, sh.ID)
	require.NoError(t, err)

	require.NoError(t, w.ReportSlicesOnce(ctx))
	calls := spy.takeReports()
	got := map[string][2]uint32{}
	for _, c := range calls {
		require.Empty(t, c.req.Flushed)
		for _, m := range c.req.Adopted {
			got[m.Path] = [2]uint32{m.KeyLo, m.KeyHi}
		}
	}
	require.Equal(t, map[string][2]uint32{
		whole:  {lo, hi},
		below:  {lo, lo + 500},
		above:  {hi - 500, hi},
		inside: {lo + 1000, lo + 2000},
	}, got)
	require.Empty(t, r.owed(sh))
}

// A report whose range does not meet the worker's has nothing to say: it is acknowledged and not sent. A range that touches the
// worker's at one key meets it, and is sent narrowed to that key.
func TestAReportThatDoesNotMeetTheWorkersRangeIsAcknowledgedUnsent(t *testing.T) {
	stg := &stagingSpy{}
	ing := &ingesterSpy{owed: []*corepb.Report{
		adoptedReport(2, "below", 0, 999),
		flushedReport(3, "above", 2001, 5000),
		adoptedReport(4, "touches-lo", 500, 1000),
		flushedReport(5, "touches-hi", 2000, 3000),
		adoptedReport(6, "inside", 1500, 1600),
	}}
	w := NewIngesterWorker(IngesterWorkerConfig{Shard: topology.Shard{ID: "x", Lower: 1000, Upper: 2000}, Ingester: ing, Staging: stg, StagingLayout: topology.Static(twoStagingShards())})

	require.NoError(t, w.ReportSlicesOnce(context.Background()))
	adopted, flushed := map[string]*corepb.SliceMark{}, map[string]*corepb.SliceMark{}
	for _, c := range stg.takeReports() {
		for _, m := range c.req.Adopted {
			adopted[m.Path] = m
		}
		for _, m := range c.req.Flushed {
			flushed[m.Path] = m
		}
	}
	require.Len(t, adopted, 2)
	require.EqualValues(t, 1000, adopted["touches-lo"].KeyLo)
	require.EqualValues(t, 1000, adopted["touches-lo"].KeyHi)
	require.EqualValues(t, 1500, adopted["inside"].KeyLo)
	require.EqualValues(t, 1600, adopted["inside"].KeyHi)
	require.Len(t, flushed, 1)
	require.EqualValues(t, 2000, flushed["touches-hi"].KeyLo)
	require.EqualValues(t, 2000, flushed["touches-hi"].KeyHi)
	require.Equal(t, []uint64{2, 3, 4, 5, 6}, ing.ackedIDs(), "the two that were not sent are acknowledged with the rest, in order")
	require.Empty(t, ing.owedIDs())

	// with nothing to send at all, the reports are acknowledged and no call is made
	stg = &stagingSpy{}
	ing = &ingesterSpy{owed: []*corepb.Report{adoptedReport(2, "below", 0, 999), flushedReport(3, "above", 2001, 5000)}}
	w = NewIngesterWorker(IngesterWorkerConfig{Shard: topology.Shard{ID: "x", Lower: 1000, Upper: 2000}, Ingester: ing, Staging: stg, StagingLayout: topology.Static(twoStagingShards())})
	require.NoError(t, w.ReportSlicesOnce(context.Background()))
	require.Empty(t, stg.takeReports())
	require.Equal(t, []uint64{2, 3}, ing.ackedIDs())
	require.Empty(t, ing.owedIDs())
}

// ---- failures ----

// A StagingService shard that fails keeps its reports owed, and the others are delivered and acknowledged in the same call. The next
// call, with the shard back, delivers the rest, and nothing is delivered twice that need not be.
func TestAFailingStagingShardLeavesItsReportsOwedAndTheOthersAreDelivered(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	ctx := context.Background()
	w := r.workers[0]
	var failing atomic.Bool
	failing.Store(true)
	spy := &stagingSpy{StagingServiceClientApi: r.stg, failReport: func(shard string, _ *corepb.ReportSlicesRequest) error {
		if failing.Load() && shard == r.stagingShards[0].ID {
			return errors.New("injected ReportSlices failure")
		}
		return nil
	}}
	w.cfg.Staging = spy
	onShard := r.pushOnEveryShard(3)
	r.settle()

	err := w.ReportSlicesOnce(ctx)
	require.Error(t, err)
	require.ErrorContains(t, err, r.stagingShards[0].ID)
	require.Len(t, spy.takeReports(), 2, "the other shard was called all the same")
	owed := r.owed(r.shards[0])
	require.Len(t, owed, 6, "an adopted and a flushed mark for each object of the shard that failed, and nothing else")
	for _, rep := range owed {
		require.Contains(t, onShard[r.stagingShards[0].ID], rep.Path)
	}
	require.Len(t, r.deletableOn(r.stagingShards[1]), 3, "the objects of the other shard are complete")
	require.Empty(t, r.deletableOn(r.stagingShards[0]))

	failing.Store(false)
	require.NoError(t, w.ReportSlicesOnce(ctx))
	calls := spy.takeReports()
	require.Len(t, calls, 1, "only the shard that is behind has anything to say")
	require.Equal(t, r.stagingShards[0].ID, calls[0].shard)
	require.Empty(t, r.owed(r.shards[0]))
	require.Len(t, r.deletableOn(r.stagingShards[0]), 3)
}

// The owed marks of a shard that keeps failing do not hold up the others: a call reads the outbox page by page, each page after the
// last report of the one before, so a page that stays owed is not read again in the call. Here more than a page is owed to the shard
// that fails, and the other shard's marks come after them in the outbox.
func TestReportsOwedToAFailingShardDoNotHoldUpTheOthers(t *testing.T) {
	const onA, onB = 5500, 10
	shards := twoStagingShards()
	var owed []*corepb.Report
	id := uint64(2)
	var idsA, idsB []uint64
	for _, p := range pathsOnShard(shards, "A", "a", onA) {
		owed = append(owed, adoptedReport(id, p, 0, math.MaxUint32))
		idsA = append(idsA, id)
		id++
	}
	for _, p := range pathsOnShard(shards, "B", "b", onB) {
		owed = append(owed, adoptedReport(id, p, 0, math.MaxUint32))
		idsB = append(idsB, id)
		id++
	}
	var down atomic.Bool
	down.Store(true)
	stg := &stagingSpy{failReport: func(shard string, _ *corepb.ReportSlicesRequest) error {
		if down.Load() && shard == "A" {
			return errors.New("injected ReportSlices failure")
		}
		return nil
	}}
	ing := &ingesterSpy{owed: owed}
	w := fakeWorker(stg, ing, topology.Static(shards))
	ctx := context.Background()

	require.ErrorContains(t, w.ReportSlicesOnce(ctx), "A")
	require.Len(t, ing.listReports, 2)
	require.EqualValues(t, 5000, ing.listReports[0].Limit)
	require.EqualValues(t, 0, ing.listReports[0].AfterId)
	require.EqualValues(t, 5000, ing.listReports[1].Limit)
	require.EqualValues(t, idsA[4999], ing.listReports[1].AfterId, "the second page starts after the last report of the first, which was left owed")
	require.Equal(t, idsB, sortedIDs(ing.ackedIDs()), "the shard that is up is delivered and acknowledged, in the call that failed")
	require.Equal(t, idsA, ing.owedIDs())
	calls := stg.takeReports()
	// a call takes at most MaxReportObjects objects (an update of the StagingService is one transaction): a page of one shard is cut to them
	perPage := func(n int) int { return (n + corepb.MaxReportObjects - 1) / corepb.MaxReportObjects }
	require.Len(t, calls, perPage(5000)+perPage(onA-5000)+perPage(onB), "the calls for A for each page, and the calls for B")
	marksOf := map[string]int{}
	for i, c := range calls {
		require.LessOrEqual(t, len(c.req.Adopted), corepb.MaxReportObjects, "call %d", i)
		marksOf[c.shard] += len(c.req.Adopted)
		if i < perPage(5000)+perPage(onA-5000) {
			require.Equal(t, "A", c.shard)
		} else {
			require.Equal(t, "B", c.shard)
		}
	}
	require.Equal(t, map[string]int{"A": onA, "B": onB}, marksOf)

	// the next call starts from the front of the outbox again, and meets the reports that were left
	ing.listReports = nil
	require.Error(t, w.ReportSlicesOnce(ctx))
	require.EqualValues(t, 0, ing.listReports[0].AfterId)
	require.Equal(t, idsA, ing.owedIDs())

	down.Store(false)
	require.NoError(t, w.ReportSlicesOnce(ctx))
	require.Empty(t, ing.owedIDs())
	require.Equal(t, append(append([]uint64(nil), idsB...), idsA...), ing.ackedIDs(), "all of them are acknowledged in the end, and none twice")
}

// A call reads at most maxReportPages pages of 5,000 reports, and the next call finds the rest.
func TestACallReadsAtMostMaxReportPages(t *testing.T) {
	const n = maxReportPages*5000 + 7
	var owed []*corepb.Report
	for i := 0; i < n; i++ {
		owed = append(owed, adoptedReport(uint64(i+2), fmt.Sprintf("p%d", i), 0, math.MaxUint32))
	}
	stg := &stagingSpy{}
	ing := &ingesterSpy{owed: owed}
	w := fakeWorker(stg, ing, topology.Static(twoStagingShards()))

	require.NoError(t, w.ReportSlicesOnce(context.Background()))
	require.Len(t, ing.listReports, maxReportPages)
	for i, req := range ing.listReports {
		require.EqualValues(t, 5000, req.Limit)
		if i == 0 {
			require.EqualValues(t, 0, req.AfterId)
		} else {
			require.EqualValues(t, i*5000+1, req.AfterId, "after the last report of page %d", i-1)
		}
	}
	require.Len(t, ing.owedIDs(), 7, "what is left for the next call")
	require.EqualValues(t, maxReportPages*5000+2, ing.owedIDs()[0])

	ing.listReports = nil
	require.NoError(t, w.ReportSlicesOnce(context.Background()))
	require.Len(t, ing.listReports, 1)
	require.EqualValues(t, 0, ing.listReports[0].AfterId)
	require.Empty(t, ing.owedIDs())
}

// A report that cannot be delivered because no shard of the layout owns its path, or that is of no kind, stays owed, and the others
// are delivered.
func TestReportsThatCannotBeDeliveredStayOwed(t *testing.T) {
	shards := twoStagingShards()
	onA := pathsOnShard(shards, "A", "a", 2)
	onB := pathsOnShard(shards, "B", "b", 2)
	stg := &stagingSpy{}
	ing := &ingesterSpy{owed: []*corepb.Report{
		adoptedReport(2, onA[0], 0, math.MaxUint32),
		{Id: 3, Path: onA[1], KeyLo: 0, KeyHi: math.MaxUint32}, // no kind
		adoptedReport(4, onB[0], 0, math.MaxUint32),
		flushedReport(5, onB[1], 0, math.MaxUint32),
	}}
	// a layout with a gap: shard B is missing, so no shard owns the paths of B
	w := fakeWorker(stg, ing, topology.Static(shards[:1]))

	err := w.ReportSlicesOnce(context.Background())
	require.Error(t, err)
	require.ErrorContains(t, err, onB[0])
	require.ErrorContains(t, err, "unknown kind")
	require.Equal(t, []uint64{2}, ing.ackedIDs())
	require.Equal(t, []uint64{3, 4, 5}, ing.owedIDs())
	calls := stg.takeReports()
	require.Len(t, calls, 1)
	require.Equal(t, []string{onA[0]}, pathsOfMarks(calls[0].req.Adopted))
	require.Empty(t, calls[0].req.Flushed)
}

func pathsOfMarks(ms []*corepb.SliceMark) []string {
	var out []string
	for _, m := range ms {
		out = append(out, m.Path)
	}
	return out
}

// When the core cannot be told that the marks were delivered, the call ends with the error; the marks are sent again by the next
// call, which changes nothing in the StagingService.
func TestMarksThatWereDeliveredButNotAcknowledgedAreSentAgainAndChangeNothing(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	ctx := context.Background()
	w := r.workers[0]
	spy := &stagingSpy{StagingServiceClientApi: r.stg}
	var failAck atomic.Bool
	failAck.Store(true)
	ing := &ingesterSpy{IngesterClientApi: r.ing, failAck: func([]uint64) error {
		if failAck.Load() {
			return errors.New("injected AckReports failure")
		}
		return nil
	}}
	w.cfg.Staging, w.cfg.Ingester = spy, ing
	r.pushOnEveryShard(2)
	r.settle()

	require.ErrorContains(t, w.ReportSlicesOnce(ctx), "acknowledge reports")
	require.Len(t, spy.takeReports(), 2)
	require.Len(t, r.owed(r.shards[0]), 8, "still owed: the core was not told")
	require.Len(t, ing.listReports, 1, "and the call ended there")
	require.Equal(t, 4, r.deletable(), "though the StagingService has the marks")

	failAck.Store(false)
	require.NoError(t, w.ReportSlicesOnce(ctx))
	require.Len(t, spy.takeReports(), 2, "the same marks again")
	require.Empty(t, r.owed(r.shards[0]))
	require.Equal(t, 4, r.deletable())
}

// A page that cannot be acknowledged ends the call: the marks of the next pages would be delivered and could not be acknowledged
// either, and the core is probably not there.
func TestACallEndsWhenTheCoreCannotAcknowledge(t *testing.T) {
	var owed []*corepb.Report
	for i := 0; i < 5001; i++ {
		owed = append(owed, adoptedReport(uint64(i+2), fmt.Sprintf("p%d", i), 0, math.MaxUint32))
	}
	stg := &stagingSpy{}
	ing := &ingesterSpy{owed: owed, failAck: func([]uint64) error { return errors.New("injected AckReports failure") }}
	w := fakeWorker(stg, ing, topology.Static(twoStagingShards()))

	require.ErrorContains(t, w.ReportSlicesOnce(context.Background()), "injected AckReports failure")
	require.Len(t, ing.listReports, 1, "the second page is not read")
	delivered := 0
	shardsCalled := map[string]bool{}
	for _, c := range stg.takeReports() {
		require.LessOrEqual(t, len(c.req.Adopted), corepb.MaxReportObjects)
		delivered += len(c.req.Adopted)
		shardsCalled[c.shard] = true
	}
	require.Equal(t, 5000, delivered, "the first page was delivered")
	require.Len(t, shardsCalled, 2, "to both shards")
	require.Len(t, ing.owedIDs(), 5001)
}

// ---- a layout that is old ----

// A StagingService shard that is sent a path it does not own says range_mismatch: the layout is old. Nothing it was sent is
// acknowledged. The next call asks the layout again, and delivers.
func TestAStaleLayoutLeavesEverythingOwedAndTheNextCallDelivers(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	ctx := context.Background()
	w := r.workers[0]
	layout := &switchLayout{shards: r.stagingShards}
	spy := &stagingSpy{StagingServiceClientApi: r.stg}
	w.cfg.Staging, w.cfg.StagingLayout = spy, layout
	r.pushOnEveryShard(3)
	r.settle()
	require.Len(t, r.owed(r.shards[0]), 12)

	layout.set(misnamed(r.stagingShards, 0, 1)) // the right ranges and the wrong owners
	err := w.ReportSlicesOnce(ctx)
	require.Error(t, err)
	require.True(t, rangeMismatch(err), "the error is the shard's range_mismatch")
	require.ErrorContains(t, err, "layout is old")
	require.Len(t, spy.takeReports(), 2)
	require.Len(t, r.owed(r.shards[0]), 12, "nothing is acknowledged")
	require.Zero(t, r.deletable(), "and nothing was applied")
	asked := layout.timesAsked()

	layout.set(r.stagingShards)
	require.NoError(t, w.ReportSlicesOnce(ctx))
	require.Greater(t, layout.timesAsked(), asked, "the layout is asked again")
	require.Empty(t, r.owed(r.shards[0]))
	require.Equal(t, 6, r.deletable())
}

// With some of the layout right, the shards that are right are delivered and acknowledged, and only the rest stay owed.
func TestAPartlyStaleLayoutDeliversWhatItCan(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 4}, nil)
	ctx := context.Background()
	w := r.workers[0]
	layout := &switchLayout{shards: r.stagingShards}
	w.cfg.StagingLayout = layout
	r.pushOnEveryShard(2)
	r.settle()

	layout.set(misnamed(r.stagingShards, 0, 1)) // shards 2 and 3 are right
	require.True(t, rangeMismatch(w.ReportSlicesOnce(ctx)))
	owed := r.owed(r.shards[0])
	require.Len(t, owed, 8, "the adopted and flushed marks of the objects of shards 0 and 1")
	for _, rep := range owed {
		require.True(t, ownedBy(r.stagingShards, r.stagingShards[0].ID, rep.Path) || ownedBy(r.stagingShards, r.stagingShards[1].ID, rep.Path), rep.Path)
	}
	require.Len(t, r.deletableOn(r.stagingShards[2]), 2)
	require.Len(t, r.deletableOn(r.stagingShards[3]), 2)
	require.Empty(t, r.deletableOn(r.stagingShards[0]))
	require.Empty(t, r.deletableOn(r.stagingShards[1]))

	layout.set(r.stagingShards)
	require.NoError(t, w.ReportSlicesOnce(ctx))
	require.Empty(t, r.owed(r.shards[0]))
	require.Equal(t, 8, r.deletable())
}

// A range_mismatch of one shard does not stop the delivery to the others (fake clients).
func TestARangeMismatchOfOneShardDoesNotStopTheOthers(t *testing.T) {
	shards := twoStagingShards()
	onA := pathsOnShard(shards, "A", "a", 2)
	onB := pathsOnShard(shards, "B", "b", 2)
	stg := &stagingSpy{failReport: func(shard string, _ *corepb.ReportSlicesRequest) error {
		if shard == "A" {
			return mrpc.NewErrorWithContext(mrpc.InvalidRequest, "the path is not in the range of the shard", map[string]string{"reason": "range_mismatch"})
		}
		return nil
	}}
	ing := &ingesterSpy{owed: []*corepb.Report{
		adoptedReport(2, onA[0], 0, math.MaxUint32), adoptedReport(3, onB[0], 0, math.MaxUint32),
		flushedReport(4, onA[1], 0, math.MaxUint32), flushedReport(5, onB[1], 0, math.MaxUint32),
	}}
	w := fakeWorker(stg, ing, topology.Static(shards))

	err := w.ReportSlicesOnce(context.Background())
	require.True(t, rangeMismatch(err))
	require.Equal(t, []uint64{3, 5}, sortedIDs(ing.ackedIDs()))
	require.Equal(t, []uint64{2, 4}, ing.owedIDs())
}

// Only the error that says range_mismatch is a stale layout.
func TestRangeMismatchIsTheErrorOfAShardThatDoesNotOwnAPath(t *testing.T) {
	mismatch := func(code mrpc.ErrorCode, reason string) error {
		return mrpc.NewErrorWithContext(code, "x", map[string]string{"reason": reason, "other": "range_mismatch"})
	}
	require.True(t, rangeMismatch(mismatch(mrpc.InvalidRequest, "range_mismatch")))
	require.True(t, rangeMismatch(fmt.Errorf("wrapped: %w", mismatch(mrpc.InvalidRequest, "range_mismatch"))))
	require.True(t, rangeMismatch(errors.Join(errors.New("another"), mismatch(mrpc.InvalidRequest, "range_mismatch"))))
	require.False(t, rangeMismatch(mismatch(mrpc.InvalidRequest, "bad_range")), "another reason")
	require.False(t, rangeMismatch(mismatch(mrpc.NotFound, "range_mismatch")), "another code")
	require.False(t, rangeMismatch(mrpc.NewError(mrpc.InvalidRequest, "range_mismatch")), "an error of the wrapper has no context")
	require.False(t, rangeMismatch(errors.New("range_mismatch")))
	require.False(t, rangeMismatch(nil))
}

// A report round trip against the real cores leaves nothing owed and the objects deletable only when both kinds have gone out: the
// adopted marks alone do not complete an object, and the flushed ones do.
func TestAnAdoptedMarkAloneDoesNotCompleteAnObject(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	ctx := context.Background()
	r.push(fiveStreams()...)
	r.syncAll()
	require.NoError(t, r.workers[0].ReportSlicesOnce(ctx))
	require.Zero(t, r.deletable())
	r.settle()
	require.NoError(t, r.workers[0].ReportSlicesOnce(ctx))
	require.Equal(t, 1, r.deletable())
}
