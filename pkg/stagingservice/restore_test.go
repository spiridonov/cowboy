package stagingservice

import (
	"bytes"
	"fmt"
	"io"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/evrblk/yellowstone-common/honey"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// The paths of the fixture. Even ones hash into the low half of the key space and odd ones into the
// high half, so that a split gives each half something of every kind.
type fixturePaths struct{ p [12]string }

func newFixturePaths(t *testing.T) fixturePaths {
	var f fixturePaths
	for i := range f.p {
		if i%2 == 0 {
			f.p[i] = pathIn(t, fmt.Sprint("f", i), lowHalfLo, lowHalfHi)
		} else {
			f.p[i] = pathIn(t, fmt.Sprint("f", i), highHalfLo, highHalfHi)
		}
	}
	return f
}

// fixture fills a core with every kind of state:
//
//	f0 (low)   deletable, completed at 100
//	f1 (high)  deletable, completed at 300
//	f2 (low)   completed and dropped
//	f3 (high)  live, untouched, 6 bits, buckets 0, 20, 63: three pending rows
//	f4 (low)   live, 10 bits, buckets 1, 20, 1000: bucket 1 adopted, bucket 20 flushed
//	f5 (high)  live, 16 bits: all adopted (the index is dropped) and a part flushed
//	f6 (low)   live, 12 bits: adopted but for the very last key (the index is kept)
//	f7 (high)  live, 10 bits, the 16 buckets of block 0, untouched
//	f8 (low)   live, 6 bits, every bucket: 64 pending rows, a half of them adopted
//	f9 (high)  live, 10 bits, adopted by a shard narrower than its bucket (a quarter of it)
//	f10 (low)  live, flushed (so adopted) in several pieces that are one span after the last
//	f11 (high) live, registered late, untouched
func fixture(t *testing.T, c *Core) fixturePaths {
	t.Helper()
	f := newFixturePaths(t)
	registerNew(t, c, f.p[0], 10, synthetic(10, 1))
	registerNew(t, c, f.p[1], 11, synthetic(10, 2))
	registerNew(t, c, f.p[2], 12, synthetic(10, 3))
	require.EqualValues(t, 1, reportAt(t, c, 100, nil, []*corepb.SliceMark{mark(f.p[0], 0, 0xffffffff)}))
	require.EqualValues(t, 1, reportAt(t, c, 300, nil, []*corepb.SliceMark{mark(f.p[1], 0, 0xffffffff)}))
	require.EqualValues(t, 1, reportAt(t, c, 200, nil, []*corepb.SliceMark{mark(f.p[2], 0, 0xffffffff)}))
	require.EqualValues(t, 1, drop(t, c, f.p[2]))

	registerNew(t, c, f.p[3], 13, synthetic(6, 0, 20, 63))
	registerNew(t, c, f.p[4], 14, synthetic(10, 1, 20, 1000))
	adopt(t, c, bucketMark(f.p[4], 10, 1, 1))
	flush(t, c, bucketMark(f.p[4], 10, 20, 20))
	registerNew(t, c, f.p[5], 15, synthetic(16, 5, 40000))
	adopt(t, c, mark(f.p[5], 0, 0xffffffff))
	flush(t, c, bucketMark(f.p[5], 16, 5, 5))
	registerNew(t, c, f.p[6], 16, synthetic(12, 7, 4000))
	adopt(t, c, bucketMark(f.p[6], 12, 7, 7), mark(f.p[6], 4000<<20, 4001<<20-2))
	registerNew(t, c, f.p[7], 17, synthetic(10, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15))
	var all []uint32
	for i := uint32(0); i < 64; i++ {
		all = append(all, i)
	}
	registerNew(t, c, f.p[8], 18, synthetic(6, all...))
	adopt(t, c, mark(f.p[8], 0, 0x7fffffff))
	registerNew(t, c, f.p[9], 19, synthetic(10, 5))
	adopt(t, c, mark(f.p[9], 0x1400000, 0x14fffff))
	registerNew(t, c, f.p[10], 20, synthetic(10, 100, 101))
	flush(t, c, mark(f.p[10], 100<<22, 100<<22+99), mark(f.p[10], 100<<22+101, 101<<22))
	registerNew(t, c, f.p[11], 21, synthetic(16, 65535))

	audit(t, c)
	require.Equal(t, []string{f.p[0], f.p[1]}, sortedStrings(deletablePaths(t, c)))
	require.Len(t, livePaths(t, c), 9)
	return f
}

func TestCore_RestoreReplacesWhatWasThere(t *testing.T) {
	from := newCore(t)
	f := fixture(t, from)

	to := newCore(t)
	registerNew(t, to, "other", 1, synthetic(10, 0, 1000))
	registerNew(t, to, f.p[4], 2, synthetic(6, 7)) // a path that the snapshot has, in another state
	registerNew(t, to, f.p[3], 3, synthetic(10, 7))
	finish(t, to, f.p[3])
	flush(t, to, bucketMark("other", 10, 0, 0))

	snapshotInto(t, from, to)
	audit(t, to)
	require.Equal(t, dumpAll(t, from), dumpAll(t, to))
	require.Equal(t, snapshotBytes(t, from), snapshotBytes(t, to))
	require.Equal(t, countRows(t, from), countRows(t, to), "nothing is left of what was there: no row, no pending row")
	require.Nil(t, objectRow(t, to, "other"))
	require.Nil(t, marksRow(t, to, "other"))
	require.Equal(t, []string{f.p[0], f.p[1]}, sortedStrings(deletablePaths(t, to)))
	require.EqualValues(t, 100, deletableRows(t, to)[0].CompletedAt, "with their times")
	for _, row := range pendingRows(t, to) {
		require.NotContains(t, row, "other")
	}
	require.EqualValues(t, 6, objectRow(t, to, f.p[3]).Bits, "the live object of the snapshot, not the one that was there")

	// the path of a deletable object is a duplicate, the path of a dropped one is free
	require.True(t, register(t, to, f.p[0], 900, synthetic(10, 9)))
	require.False(t, register(t, to, f.p[2], 900, synthetic(10, 9)))
}

// The marks are primary rows: a restored core carries on from where the other was. What the shards
// reported is not lost and the objects complete as they would have.
func TestCore_RestoreKeepsTheMarks(t *testing.T) {
	from := newCore(t)
	f := fixture(t, from)
	to := newCore(t)
	snapshotInto(t, from, to)
	audit(t, to)

	for _, c := range []*Core{from, to} {
		m := liveMarks(t, c, f.p[4])
		require.Equal(t, "400000-7fffff,5000000-53fffff,fa000000-fa3fffff", spansStr(m.Needed))
		require.Equal(t, "400000-7fffff,5000000-53fffff", spansStr(m.Adopted))
		require.Equal(t, "5000000-53fffff", spansStr(m.Flushed))
		require.NotEmpty(t, objectRow(t, c, f.p[4]).Buckets)

		m = liveMarks(t, c, f.p[5])
		require.Equal(t, "0-ffffffff", spansStr(m.Adopted))
		require.Equal(t, "50000-5ffff", spansStr(m.Flushed))
		require.Empty(t, objectRow(t, c, f.p[5]).Buckets, "the dropped index stays dropped")

		m = liveMarks(t, c, f.p[10])
		require.Equal(t, "19000000-197fffff", spansStr(m.Needed))
		require.Equal(t, "19000000-19000063,19000065-19400000", spansStr(m.Flushed))
		require.Equal(t, spansStr(m.Flushed), spansStr(m.Adopted))
		require.Nil(t, marksRow(t, c, f.p[0]), "the marks of a completed object are gone")
	}

	// the same requests give the same answers on both
	for _, c := range []*Core{from, to} {
		require.EqualValues(t, 0, flush(t, c, mark(f.p[4], 1<<22, 1<<22+5)))
		require.EqualValues(t, 0, flush(t, c, mark(f.p[4], 1<<22+6, 2<<22-1)))
		require.EqualValues(t, 1, flush(t, c, mark(f.p[4], 1000<<22, 1001<<22-1)), "the last needed keys complete f4")
		require.EqualValues(t, 1, flush(t, c, mark(f.p[11], 0xffff0000, 0xffffffff)))
		require.EqualValues(t, 0, flush(t, c, mark(f.p[10], 100<<22+100, 100<<22+100)))
		require.Equal(t, "19000000-19400000", spansStr(liveMarks(t, c, f.p[10]).Flushed), "the key that was missing joins two spans")
	}
	require.Equal(t, dumpAll(t, from), dumpAll(t, to))
	require.Equal(t, snapshotBytes(t, from), snapshotBytes(t, to))
	audit(t, to)
}

// The pending index is derived, and a restore has to rebuild it: a restored core lists what was
// pending, and the rows go as marks arrive.
func TestCore_RestoreRebuildsThePendingIndex(t *testing.T) {
	from := newCore(t)
	f := fixture(t, from)
	to := newCore(t)
	snapshotInto(t, from, to)
	audit(t, to)

	require.Equal(t, pendingRows(t, from), pendingRows(t, to))
	require.NotEmpty(t, pendingRows(t, to))
	require.Equal(t, dumpReads(t, from), dumpReads(t, to), "every listing is the same, page by page")
	for _, rg := range [][2]uint32{{0, 0xffffffff}, {0, 0x7fffffff}, {0x80000000, 0xffffffff}, {0x1400000, 0x14fffff}, {0x1500000, 0x15fffff}} {
		fromAll, _ := listAll(t, from, rg[0], rg[1], 3)
		toAll, _ := listAll(t, to, rg[0], rg[1], 3)
		require.Equal(t, fromAll, toAll)
	}

	// what is adopted is not listed, and what is not is
	require.NotContains(t, listedPaths(t, to, 0, 0xffffffff), f.p[5], "f5 is adopted")
	require.Contains(t, listedPaths(t, to, 0, 0xffffffff), f.p[3])
	require.Contains(t, listedPaths(t, to, 0xfa0fffff, 0xfa0fffff), f.p[6], "f6 has the last key of its last bucket left")
	require.NotContains(t, listedPaths(t, to, 0xfa000000, 0xfa0ffffe), f.p[6])
	require.Contains(t, listedPaths(t, to, 0x1500000, 0x15fffff), f.p[9], "the other quarters of f9")
	require.NotContains(t, listedPaths(t, to, 0x1400000, 0x14fffff), f.p[9], "the quarter that adopted")

	// the rows are kept by the restored core as it goes on
	before := len(pendingBlocksOf(t, to, f.p[3]))
	require.Equal(t, 3, before)
	adopt(t, to, mark(f.p[3], 0, 0x3ffffff))
	require.Equal(t, 2, len(pendingBlocksOf(t, to, f.p[3])))
	adopt(t, to, mark(f.p[3], 0, 0xffffffff))
	require.Empty(t, pendingBlocksOf(t, to, f.p[3]))
	require.EqualValues(t, 1, finish(t, to, f.p[3]))
	require.Empty(t, pendingBlocksOf(t, to, f.p[3]))
	audit(t, to)
}

// A split moves the objects by the hash of their path, with their marks and deletable rows; nothing
// is renumbered and the pending index is rebuilt on each side.
func TestCore_RestoreSplitAndMergeByHashRange(t *testing.T) {
	store := newStore(t)
	parent := newCoreOn(t, store, []byte{0xaa, 0, 0, 1}, 0, full)
	f := fixture(t, parent)
	low := newCoreOn(t, store, []byte{0xaa, 0, 0, 2}, lowHalfLo, lowHalfHi)
	high := newCoreOn(t, store, []byte{0xaa, 0, 0, 3}, highHalfLo, highHalfHi)
	parentRows := countRows(t, parent)
	snapshotInto(t, parent, low)
	snapshotInto(t, parent, high)
	audit(t, low)
	audit(t, high)
	require.Equal(t, parentRows, countRows(t, parent), "the parent is not touched")

	t.Run("the rows go to the half that owns the path", func(t *testing.T) {
		odd := []string{f.p[3], f.p[5], f.p[7], f.p[9], f.p[11]}
		require.Equal(t, sortedStrings([]string{f.p[4], f.p[6], f.p[8], f.p[10]}), livePaths(t, low))
		require.Equal(t, sortedStrings(odd), livePaths(t, high))
		require.Equal(t, []string{f.p[0]}, deletablePaths(t, low))
		require.Equal(t, []string{f.p[1]}, deletablePaths(t, high))
		require.EqualValues(t, 100, deletableRows(t, low)[0].CompletedAt)
		require.EqualValues(t, 300, deletableRows(t, high)[0].CompletedAt)
		for _, p := range livePaths(t, low) {
			require.LessOrEqual(t, sharding.ByObject(p), cluster.ShardKey(0x7fffffff))
		}
		for _, p := range livePaths(t, high) {
			require.GreaterOrEqual(t, sharding.ByObject(p), cluster.ShardKey(0x80000000))
		}
	})

	t.Run("counts add up", func(t *testing.T) {
		require.Equal(t, countRows(t, parent), countRows(t, low)+countRows(t, high))
		require.Equal(t, sortedRows(pendingRows(t, parent)), sortedRows(append(pendingRows(t, low), pendingRows(t, high)...)))
		require.Equal(t, len(pendingRows(t, parent)), len(pendingRows(t, low))+len(pendingRows(t, high)))
	})

	t.Run("the pending index is rebuilt on each side: the halves list between them what the parent lists", func(t *testing.T) {
		for _, rg := range [][2]uint32{{0, 0xffffffff}, {0, 0x7fffffff}, {0x80000000, 0xffffffff}, {0x1400000, 0x14fffff}, {0xffffffff, 0xffffffff}, {0x3fffffff, 0x40000000}, {0, 0}} {
			want := sliceSet(t, parent, rg[0], rg[1])
			got := sliceSet(t, low, rg[0], rg[1])
			for p, s := range sliceSet(t, high, rg[0], rg[1]) {
				require.NotContains(t, got, p)
				got[p] = s
			}
			require.Equal(t, want, got, "range %x-%x", rg[0], rg[1])
		}
	})

	t.Run("a half refuses the marks and the registrations of the other", func(t *testing.T) {
		e := reportWithError(t, low, nil, []*corepb.SliceMark{mark(f.p[3], 0, 1)})
		require.Equal(t, "range_mismatch", errReason(e))
		e = reportWithError(t, high, nil, []*corepb.SliceMark{mark(f.p[4], 0, 1)})
		require.Equal(t, "range_mismatch", errReason(e))
		e = registerWithError(t, low, synthetic(10, 1).request(f.p[1]))
		require.Equal(t, "range_mismatch", errReason(e), "even for a path the other half holds")
	})

	t.Run("a merge of the halves is the parent, in either order", func(t *testing.T) {
		merged := newCoreOn(t, store, []byte{0xaa, 0, 0, 4}, 0, full)
		require.NoError(t, restoreFrom(t, merged, low, high))
		audit(t, merged)
		require.Equal(t, snapshotBytes(t, parent), snapshotBytes(t, merged))
		require.Equal(t, dumpAll(t, parent), dumpAll(t, merged))
		require.NoError(t, restoreFrom(t, merged, high, low))
		require.Equal(t, snapshotBytes(t, parent), snapshotBytes(t, merged))
		require.Equal(t, countRows(t, parent), countRows(t, merged))
	})

	t.Run("a merge of a half and a part of the other keeps only what its range holds", func(t *testing.T) {
		// a core of the key space from a quarter to three quarters, restored from both halves
		mid := newCoreOn(t, store, []byte{0xaa, 0, 0, 5}, 0x40000000, 0xbfffffff)
		require.NoError(t, restoreFrom(t, mid, low, high))
		audit(t, mid)
		for _, p := range livePaths(t, mid) {
			k := sharding.ByObject(p)
			require.True(t, k >= 0x40000000 && k <= 0xbfffffff, "%s: %#x", p, k)
		}
		all := append(livePaths(t, parent), deletablePaths(t, parent)...)
		inRange := 0
		for _, p := range all {
			if k := sharding.ByObject(p); k >= 0x40000000 && k <= 0xbfffffff {
				inRange++
			}
		}
		require.Equal(t, inRange, len(livePaths(t, mid))+len(deletablePaths(t, mid)))
	})

	t.Run("the halves go on on their own and the results add up", func(t *testing.T) {
		route := func(path string) *Core {
			if sharding.ByObject(path) <= 0x7fffffff {
				return low
			}
			return high
		}
		completed := 0
		for _, p := range livePaths(t, parent) {
			completed += int(flush(t, route(p), mark(p, 0, 0xffffffff)))
		}
		require.Equal(t, 9, completed)
		require.Empty(t, livePaths(t, low))
		require.Empty(t, livePaths(t, high))
		require.Empty(t, pendingRows(t, low))
		require.Empty(t, pendingRows(t, high))
		require.Equal(t, 11, len(deletablePaths(t, low))+len(deletablePaths(t, high)), "f0 and f1, and the nine that were live")
		audit(t, low)
		audit(t, high)
	})
}

// A split or a merge of the service moves whole routes: the objects of one route (the objects of a cut, which a
// Distributor registers in one batch) are on one side of any cut point, live or complete, and a half that has a route
// answers a retry of its batch as the whole did.
func TestCore_RestoreSplitAndMergeKeepsARouteTogether(t *testing.T) {
	store := newStore(t)
	parent := newCoreOn(t, store, []byte{0xab, 0, 0, 1}, 0, full)

	// six routes of four objects each, registered as a Distributor does, three that hash into each half, and in
	// every state a route can be in
	var cuts [][]entry
	for i := 0; i < 6; i++ {
		lo, hi := lowHalfLo, lowHalfHi
		if i%2 == 1 {
			lo, hi = highHalfLo, highHalfHi
		}
		route := routeIn(t, fmt.Sprint("cut", i), lo, hi)
		entries := routeEntries(route, synthetic(10, 1, 2), synthetic(6, 0, 63), synthetic(12, 7), synthetic(10, 500, 501))
		registerBatchNew(t, parent, int64(100+i), entries...)
		cuts = append(cuts, entries)
	}
	// cut0: untouched
	// cut1: one object complete, one complete and dropped, one adopted, one untouched
	finish(t, parent, cuts[1][0].path, cuts[1][1].path)
	drop(t, parent, cuts[1][1].path)
	adopt(t, parent, mark(cuts[1][2].path, 0, 0xffffffff))
	// cut2: every object complete, none dropped
	finish(t, parent, entryPaths(cuts[2])...)
	// cut3: some keys adopted and some flushed, in every object
	for _, e := range cuts[3] {
		adopt(t, parent, mark(e.path, 0, 0x7fffffff))
		flush(t, parent, mark(e.path, 0, 0x3fffffff))
	}
	// cut4: one complete and dropped, the rest untouched; cut5: two complete
	finish(t, parent, cuts[4][3].path)
	drop(t, parent, cuts[4][3].path)
	finish(t, parent, cuts[5][0].path, cuts[5][2].path)
	audit(t, parent)

	require.Len(t, livePaths(t, parent), 13, "cut0: 4, cut1: 2, cut3: 2 (the ones with keys above the middle), cut4: 3, cut5: 2")
	require.Len(t, deletablePaths(t, parent), 9, "cut1: 1, cut2: 4, cut3: 2 (the ones with keys below the middle only), cut5: 2")

	// the test would say nothing if the hash of the whole path put a route on one side: it does not, for some route
	parted := 0
	for _, entries := range cuts {
		low, high := 0, 0
		for _, e := range entries {
			if uint32(utils.GetShardKey([]byte(e.path))) <= 0x7fffffff {
				low++
			} else {
				high++
			}
		}
		if low > 0 && high > 0 {
			parted++
		}
	}
	require.Positive(t, parted, "the hash of the paths of some route is on both sides of the middle: the routes are not trivially together")

	// together says: the objects of a route, live or complete, are all in one of the two cores, and the two hold what the parent did
	together := func(t *testing.T, low, high *Core, what string) {
		t.Helper()
		sides := map[string]map[string]bool{}
		held := 0
		for name, c := range map[string]*Core{"low": low, "high": high} {
			for _, p := range append(livePaths(t, c), deletablePaths(t, c)...) {
				held++
				if sides[routeOf(p)] == nil {
					sides[routeOf(p)] = map[string]bool{}
				}
				sides[routeOf(p)][name] = true
			}
		}
		for route, on := range sides {
			require.Len(t, on, 1, "%s: the objects of the route %s are on both halves", what, route)
		}
		require.Equal(t, len(livePaths(t, parent))+len(deletablePaths(t, parent)), held, "%s: nothing is lost or counted twice", what)
		require.Equal(t, countRows(t, parent), countRows(t, low)+countRows(t, high), "%s: the rows add up", what)
	}

	// every cut point that matters: the middle, the very ends, and the two sides of the key of every route
	cutPoints := []uint32{0x7fffffff, 0, 0xfffffffe}
	for _, entries := range cuts {
		k := uint32(sharding.ByObject(entries[0].path))
		cutPoints = append(cutPoints, k, k-1)
	}
	for i, cut := range cutPoints {
		t.Run(fmt.Sprintf("cut %#x", cut), func(t *testing.T) {
			prefix := []byte{0xab, 1, byte(i), 0}
			low := newCoreOn(t, store, append(prefix[:3:3], 1), 0, cluster.ShardKey(cut))
			high := newCoreOn(t, store, append(prefix[:3:3], 2), cluster.ShardKey(cut+1), full)
			snapshotInto(t, parent, low)
			snapshotInto(t, parent, high)
			audit(t, low)
			audit(t, high)
			together(t, low, high, fmt.Sprintf("cut %#x", cut))

			for _, entries := range cuts {
				k := uint32(sharding.ByObject(entries[0].path))
				owner, other := high, low
				if k <= cut {
					owner, other = low, high
				}
				for _, e := range entries {
					live, complete := objectRow(t, owner, e.path) != nil, slices.Contains(deletablePaths(t, owner), e.path)
					wasLive, wasComplete := objectRow(t, parent, e.path) != nil, slices.Contains(deletablePaths(t, parent), e.path)
					require.Equal(t, wasLive, live, "%s: live in the half of its route", e.path)
					require.Equal(t, wasComplete, complete, "%s: complete in the half of its route", e.path)
					require.Nil(t, objectRow(t, other, e.path), e.path)
					require.NotContains(t, deletablePaths(t, other), e.path)
				}
			}

			merged := newCoreOn(t, store, append(prefix[:3:3], 3), 0, full)
			require.NoError(t, restoreFrom(t, merged, low, high))
			require.Equal(t, snapshotBytes(t, parent), snapshotBytes(t, merged), "a merge of the halves is the parent")
			require.NoError(t, restoreFrom(t, merged, high, low))
			require.Equal(t, snapshotBytes(t, parent), snapshotBytes(t, merged), "in the other order")
		})
	}

	t.Run("a half answers a retry of a batch of its route as the whole did, and refuses the other", func(t *testing.T) {
		low := newCoreOn(t, store, []byte{0xab, 2, 0, 1}, lowHalfLo, lowHalfHi)
		high := newCoreOn(t, store, []byte{0xab, 2, 0, 2}, highHalfLo, highHalfHi)
		snapshotInto(t, parent, low)
		snapshotInto(t, parent, high)
		for i, entries := range cuts {
			whole := newCoreOn(t, store, []byte{0xab, 2, byte(1 + i), 3}, 0, full)
			snapshotInto(t, parent, whole)
			owner, other := low, high
			if i%2 == 1 {
				owner, other = high, low
			}
			want := registerBatch(t, whole, 999, entries...)
			require.Equal(t, want, registerBatch(t, owner, 999, entries...), "route %d", i)
			e := registerWithError(t, other, requests(entries)...)
			require.Equal(t, "range_mismatch", errReason(e), "route %d", i)
		}
		// the retry of the batch with a dropped object registered that one again, and only that one
		require.Equal(t, []bool{true, false, true, true}, registerBatch(t, newCoreFrom(t, store, []byte{0xab, 3, 0, 1}, parent), 999, cuts[1]...))
		require.Equal(t, []bool{true, true, true, false}, registerBatch(t, newCoreFrom(t, store, []byte{0xab, 3, 0, 2}, parent), 999, cuts[4]...))
	})
}

// newCoreFrom is a core over the whole key space on a store, under a replica prefix, restored from another core.
func newCoreFrom(t *testing.T, badger *store.BadgerStore, prefix []byte, from *Core) *Core {
	t.Helper()
	copyOf := newCoreOn(t, badger, prefix, 0, full)
	snapshotInto(t, from, copyOf)
	return copyOf
}

// A path whose hash is the first or the last key of the bounds is the core's, and one just outside is not.
func TestCore_RestoreBoundsAreInclusive(t *testing.T) {
	from := newCore(t)
	live, done := "edge-live", "edge-done"
	registerNew(t, from, live, 1, synthetic(10, 5))
	registerNew(t, from, done, 1, synthetic(10, 6))
	finish(t, from, done)
	require.NotEqual(t, sharding.ByObject(live), sharding.ByObject(done))

	for _, tc := range []struct {
		path string
		live bool
	}{{live, true}, {done, false}} {
		k := sharding.ByObject(tc.path)
		keeps := func(lo, hi cluster.ShardKey) bool {
			to := newCoreWithBounds(t, lo, hi)
			require.NoError(t, restoreFrom(t, to, from))
			audit(t, to)
			return slices.Contains(livePaths(t, to), tc.path) || slices.Contains(deletablePaths(t, to), tc.path)
		}
		require.True(t, keeps(k, k), "%s: a core of the one key", tc.path)
		require.True(t, keeps(k, full), "%s: the key is the first of the bounds", tc.path)
		require.True(t, keeps(0, k), "%s: the key is the last of the bounds", tc.path)
		if k > 0 {
			require.False(t, keeps(0, k-1), "%s: just below", tc.path)
		}
		if k < full {
			require.False(t, keeps(k+1, full), "%s: just above", tc.path)
		}
		if tc.live {
			to := newCoreWithBounds(t, k, k)
			require.NoError(t, restoreFrom(t, to, from))
			require.Equal(t, []string{tc.path}, livePaths(t, to))
			require.Equal(t, []string{"0/" + tc.path}, pendingRows(t, to), "and its pending row")
			require.NotNil(t, marksRow(t, to, tc.path))
		}
	}
}

// The check of a restored core notices a pending index that is not what the marks say.
func TestCore_VerifyRestoredNoticesAWrongPendingIndex(t *testing.T) {
	setup := func(t *testing.T) *Core {
		c := newCore(t)
		registerNew(t, c, "a", 1, synthetic(6, 0, 5))
		registerNew(t, c, "ab", 1, synthetic(6, 5))
		require.NoError(t, c.verifyRestored())
		return c
	}
	t.Run("a missing row, of an object whose path starts the path of another that has its row", func(t *testing.T) {
		c := setup(t)
		// "ab" still has its row in block 5, and "a" has none
		tamper(t, c, func(txn *store.Txn) { must(t, c.marks.pending.Delete(txn, pendingKey(5, "a"))) })
		err := c.verifyRestored()
		require.Error(t, err)
		require.Contains(t, err.Error(), `object "a" has no pending row for block 5`)
	})
	t.Run("a row that nothing explains", func(t *testing.T) {
		c := setup(t)
		tamper(t, c, func(txn *store.Txn) { must(t, c.marks.pending.Add(txn, pendingKey(9, "a"))) })
		err := c.verifyRestored()
		require.Error(t, err)
		require.Contains(t, err.Error(), "pending index has")
	})
	t.Run("a row of an object that is not there", func(t *testing.T) {
		c := setup(t)
		tamper(t, c, func(txn *store.Txn) { must(t, c.marks.pending.Add(txn, pendingKey(0, "nobody"))) })
		require.Error(t, c.verifyRestored())
	})
}

// A row that comes twice in a snapshot, in the one table, contradicts it: whatever table it is of.
func TestTables_RestoreRefusesARowTwice(t *testing.T) {
	from := newCore(t)
	fixture(t, from)
	bounds := honey.ShardRange{Lower: 0, Upper: full}
	for i, sec := range from.snapshotSections() {
		var key, value []byte
		view := from.badgerStore.View()
		must(t, sec.Table.EachEntity(view, func(k []byte, v []byte) (bool, error) {
			key, value = bytes.Clone(k), bytes.Clone(v)
			return false, nil
		}))
		view.Discard()
		require.NotEmpty(t, value, sec.Name)

		to := newCore(t)
		table := to.snapshotSections()[i].Table
		txn := to.badgerStore.Store().Update()
		kept, err := table.RestoreEntity(txn, key, value, bounds)
		require.NoError(t, err, sec.Name)
		require.True(t, kept, sec.Name)
		_, err = table.RestoreEntity(txn, key, value, bounds)
		require.Error(t, err, sec.Name)
		require.Contains(t, err.Error(), "twice", sec.Name)
		txn.Discard()
	}
}

// The names of the sections, and their order, are the contract of the snapshot stream.
func TestCore_SnapshotSections(t *testing.T) {
	c := newCore(t)
	fixture(t, c)
	snap := string(snapshotBytes(t, c))
	objects, marks, deletable := strings.Index(snap, "Objects"), strings.Index(snap, "Marks"), strings.Index(snap, "Deletable")
	require.True(t, objects >= 0 && objects < marks && marks < deletable, "Objects, Marks, Deletable: %d %d %d", objects, marks, deletable)
	for _, other := range []string{"Counters", "Paths", "Pending"} {
		require.NotContains(t, snap, other)
	}
}

func TestCore_RestoreRefusesUnknownSnapshots(t *testing.T) {
	t.Run("garbage", func(t *testing.T) {
		c := newCore(t)
		require.Error(t, c.Restore(io.NopCloser(bytes.NewReader([]byte("this is not a snapshot")))))
	})

	t.Run("a table that is not a section", func(t *testing.T) {
		for _, name := range []string{"Counters", "Paths", "Pending", "Other"} {
			c := newCore(t)
			err := c.Restore(io.NopCloser(bytes.NewReader(craftSnapshot(t, map[string][]rawRow{name: {{[]byte("k"), []byte("v")}}}))))
			require.Error(t, err, name)
			require.Contains(t, err.Error(), "unknown snapshot table", name)
		}
	})

	t.Run("an empty snapshot restores an empty core", func(t *testing.T) {
		from := newCore(t)
		to := newCore(t)
		registerNew(t, to, "x", 1, synthetic(10, 1))
		snapshotInto(t, from, to)
		require.Zero(t, countRows(t, to))
	})
}

// rawRow is a row of a hand-made snapshot.
type rawRow struct{ key, value []byte }

// fakeTable is a section made of the given rows.
type fakeTable struct{ rows []rawRow }

func (f fakeTable) EachEntity(txn *store.Txn, fn func(key []byte, value []byte) (bool, error)) error {
	for _, r := range f.rows {
		if cont, err := fn(r.key, r.value); err != nil || !cont {
			return err
		}
	}
	return nil
}
func (f fakeTable) RestoreEntity(*store.Txn, []byte, []byte, honey.ShardRange) (bool, error) {
	return false, nil
}
func (f fakeTable) Clear(*store.BadgerStore) error { return nil }

// craftSnapshot writes a snapshot with the rows given for the tables, in the order of the names.
func craftSnapshot(t *testing.T, tables map[string][]rawRow) []byte {
	t.Helper()
	var names []string
	for n := range tables {
		names = append(names, n)
	}
	sort.Strings(names)
	var sections []honey.Section
	for _, n := range names {
		sections = append(sections, honey.Section{Name: n, Table: fakeTable{tables[n]}})
	}
	s := newStore(t)
	txn := s.View()
	defer txn.Discard()
	var buf bytes.Buffer
	require.NoError(t, honey.WriteSnapshot(&buf, txn, "CowboyStagingService", sections))
	return buf.Bytes()
}

// tamper changes the rows of a core as they are stored, behind the back of its write paths, so that
// a snapshot of it is one that contradicts itself.
func tamper(t *testing.T, c *Core, f func(txn *store.Txn)) {
	t.Helper()
	txn := c.badgerStore.Store().Update()
	defer txn.Discard()
	f(txn)
	require.NoError(t, txn.Commit())
}

func must(t *testing.T, err error) {
	t.Helper()
	require.NoError(t, err)
}

// restoreError is what restoring a snapshot of the core into a new core says, which must be an error.
func restoreError(t *testing.T, from *Core, bounds ...cluster.ShardKey) error {
	t.Helper()
	lo, hi := cluster.ShardKey(0), full
	if len(bounds) == 2 {
		lo, hi = bounds[0], bounds[1]
	}
	to := newCoreWithBounds(t, lo, hi)
	return to.Restore(io.NopCloser(bytes.NewReader(snapshotBytes(t, from))))
}

func TestCore_RestoreRefusesSnapshotsThatContradictThemselves(t *testing.T) {
	// the rows of an object, changed and written back behind the back of the write paths, so that a
	// snapshot of the core is one that contradicts itself
	setRows := func(t *testing.T, c *Core, o *corepb.StagedObject, m *corepb.ObjectMarks) {
		tamper(t, c, func(txn *store.Txn) {
			if o != nil {
				must(t, c.objects.Put(txn, o))
			}
			if m != nil {
				must(t, c.marks.table.Set(txn, pathKey(m.Path), m))
			}
		})
	}
	type tweak struct {
		name  string
		words string // what the error says
		which int    // the object of the fixture, 3 unless it says
		f     func(o *corepb.StagedObject, m *corepb.ObjectMarks)
	}
	tweaks := []tweak{
		{"a bucket index that is not what the marks need", "keys its marks need", 3, func(o *corepb.StagedObject, m *corepb.ObjectMarks) { m.Needed = m.Needed[:1] }},
		{"a bucket index of other bits than the marks", "keys its marks need", 3, func(o *corepb.StagedObject, m *corepb.ObjectMarks) { o.Bits = 10 }},
		{"a dropped bucket index with keys that are not adopted", "bucket index dropped", 3, func(o *corepb.StagedObject, m *corepb.ObjectMarks) { o.Buckets = nil }},
		{"a dropped bucket index with the last key not adopted", "bucket index dropped", 6, func(o *corepb.StagedObject, m *corepb.ObjectMarks) { o.Buckets = nil }},
		{"a bucket index that is still there when every key is adopted", "bucket index dropped", 5, func(o *corepb.StagedObject, m *corepb.ObjectMarks) { o.Buckets = synthetic(16, 5, 40000).index }},
		{"flushed keys that are not adopted", "not adopted", 3, func(o *corepb.StagedObject, m *corepb.ObjectMarks) { m.Flushed = spansOf(t, "0-ff") }},
		{"flushed keys that are only partly adopted", "not adopted", 4, func(o *corepb.StagedObject, m *corepb.ObjectMarks) { m.Flushed = spansOf(t, "5000000-5400000") }},
		{"nothing needed", "nothing is needed", 3, func(o *corepb.StagedObject, m *corepb.ObjectMarks) { m.Needed = nil }},
		{"an object that is complete and still live", "still live", 3, func(o *corepb.StagedObject, m *corepb.ObjectMarks) { m.Adopted, m.Flushed = m.Needed, m.Needed }},
		{"needed spans that are adjacent", "needed spans", 3, func(o *corepb.StagedObject, m *corepb.ObjectMarks) {
			m.Needed = []*corepb.KeySpan{{Lo: 0, Hi: 5}, {Lo: 6, Hi: 9}}
		}},
		{"adopted spans that overlap", "adopted spans", 3, func(o *corepb.StagedObject, m *corepb.ObjectMarks) {
			m.Adopted = []*corepb.KeySpan{{Lo: 0, Hi: 5}, {Lo: 4, Hi: 9}}
		}},
		{"flushed spans that are not sorted", "flushed spans", 3, func(o *corepb.StagedObject, m *corepb.ObjectMarks) {
			m.Flushed = []*corepb.KeySpan{{Lo: 10, Hi: 12}, {Lo: 0, Hi: 5}}
		}},
		{"a span the wrong way round", "needed spans", 3, func(o *corepb.StagedObject, m *corepb.ObjectMarks) {
			m.Needed = []*corepb.KeySpan{{Lo: 9, Hi: 3}}
		}},
		{"a span after the top key", "adopted spans", 3, func(o *corepb.StagedObject, m *corepb.ObjectMarks) {
			m.Adopted = []*corepb.KeySpan{{Lo: 0, Hi: 0xffffffff}, {Lo: 0, Hi: 0}}
		}},
		{"0 bits", "bucket bits", 3, func(o *corepb.StagedObject, m *corepb.ObjectMarks) { o.Bits = 0 }},
		{"5 bits", "bucket bits", 3, func(o *corepb.StagedObject, m *corepb.ObjectMarks) { o.Bits = 5 }},
		{"17 bits", "bucket bits", 3, func(o *corepb.StagedObject, m *corepb.ObjectMarks) { o.Bits = 17 }},
		{"a bucket beyond the bits", "beyond", 3, func(o *corepb.StagedObject, m *corepb.ObjectMarks) { o.Buckets = bucketRanges(1, 64) }},
		{"buckets out of order", "not above", 3, func(o *corepb.StagedObject, m *corepb.ObjectMarks) { o.Buckets = bucketRanges(5, 2) }},
		{"a repeated bucket", "not above", 3, func(o *corepb.StagedObject, m *corepb.ObjectMarks) { o.Buckets = bucketRanges(5, 5) }},
	}

	// every case starts from the fixture, changes the rows of one object, and expects the restore of
	// its snapshot to be refused with a message that has the words
	type raw struct {
		name  string
		words string
		f     func(t *testing.T, c *Core, p fixturePaths)
	}
	raws := []raw{
		{"marks that have no object", "have no object", func(t *testing.T, c *Core, p fixturePaths) {
			tamper(t, c, func(txn *store.Txn) { must(t, c.objects.Delete(txn, p.p[4])) })
		}},
		{"an object that has no marks", "has no marks", func(t *testing.T, c *Core, p fixturePaths) {
			tamper(t, c, func(txn *store.Txn) { must(t, c.marks.table.Delete(txn, pathKey(p.p[4]))) })
		}},
		{"a deletable object that is live", "both live and deletable", func(t *testing.T, c *Core, p fixturePaths) {
			tamper(t, c, func(txn *store.Txn) {
				must(t, c.deletable.Set(txn, &corepb.DeletableObject{Path: p.p[3], CompletedAt: 5}))
			})
		}},
		{"an object under another key", "does not match", func(t *testing.T, c *Core, p fixturePaths) {
			tamper(t, c, func(txn *store.Txn) {
				must(t, c.objects.table.Set(txn, []byte("somewhere else"), objectRow(t, c, p.p[3])))
			})
		}},
		{"marks under another key", "does not match", func(t *testing.T, c *Core, p fixturePaths) {
			tamper(t, c, func(txn *store.Txn) {
				must(t, c.marks.table.Set(txn, []byte("somewhere else"), marksRow(t, c, p.p[3])))
			})
		}},
		{"a deletable row under another key", "does not match", func(t *testing.T, c *Core, p fixturePaths) {
			tamper(t, c, func(txn *store.Txn) {
				must(t, c.deletable.table.Set(txn, []byte("somewhere else"), &corepb.DeletableObject{Path: p.p[0], CompletedAt: 1}))
			})
		}},
		{"a row of the layout that numbered the objects", "does not match", func(t *testing.T, c *Core, p fixturePaths) {
			tamper(t, c, func(txn *store.Txn) {
				must(t, c.objects.table.Set(txn, []byte{0, 0, 0, 0, 0, 0, 0, 7}, objectRow(t, c, p.p[3])))
			})
		}},
		{"an object without a path", "path", func(t *testing.T, c *Core, p fixturePaths) {
			tamper(t, c, func(txn *store.Txn) {
				must(t, c.objects.table.Set(txn, nil, &corepb.StagedObject{Bits: 10, Buckets: bucketRanges(1)}))
			})
		}},
		{"an object with a path that is too long", "path", func(t *testing.T, c *Core, p fixturePaths) {
			tamper(t, c, func(txn *store.Txn) {
				must(t, c.objects.Put(txn, &corepb.StagedObject{Path: strings.Repeat("p", corepb.MaxPathLen+1), Bits: 10, Buckets: bucketRanges(1)}))
			})
		}},
		{"marks without a path", "path", func(t *testing.T, c *Core, p fixturePaths) {
			tamper(t, c, func(txn *store.Txn) {
				must(t, c.marks.table.Set(txn, nil, &corepb.ObjectMarks{Needed: spansOf(t, "0-5")}))
			})
		}},
		{"a deletable row without a path", "path", func(t *testing.T, c *Core, p fixturePaths) {
			tamper(t, c, func(txn *store.Txn) {
				must(t, c.deletable.table.Set(txn, nil, &corepb.DeletableObject{CompletedAt: 1}))
			})
		}},
	}
	for _, tc := range tweaks {
		tc := tc
		raws = append(raws, raw{tc.name, tc.words, func(t *testing.T, c *Core, p fixturePaths) {
			path := p.p[tc.which]
			o, m := objectRow(t, c, path), marksRow(t, c, path)
			tc.f(o, m)
			setRows(t, c, o, m)
		}})
	}
	for _, tc := range raws {
		t.Run(tc.name, func(t *testing.T) {
			c := newCore(t)
			p := fixture(t, c)
			tc.f(t, c, p)
			err := restoreError(t, c)
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.words)
		})
	}

	t.Run("the same snapshot without the corruption is fine", func(t *testing.T) {
		c := newCore(t)
		fixture(t, c)
		require.NoError(t, restoreError(t, c))
	})

	t.Run("a row that is not this core's is checked all the same", func(t *testing.T) {
		c := newCore(t)
		p := fixture(t, c)
		m := marksRow(t, c, p.p[4]) // in the low half
		m.Flushed = spansOf(t, "0-ff")
		tamper(t, c, func(txn *store.Txn) { must(t, c.marks.table.Set(txn, pathKey(p.p[4]), m)) })
		require.Error(t, restoreError(t, c, highHalfLo, highHalfHi))
		require.Error(t, restoreError(t, c, lowHalfLo, lowHalfHi))
	})

	t.Run("an object twice, from two snapshots", func(t *testing.T) {
		c := newCore(t)
		fixture(t, c)
		to := newCore(t)
		err := restoreFrom(t, to, c, c)
		require.Error(t, err)
		require.Contains(t, err.Error(), "twice")
	})

	t.Run("a half and the parent have the rows of the half twice", func(t *testing.T) {
		c := newCore(t)
		fixture(t, c)
		low := newCoreWithBounds(t, lowHalfLo, lowHalfHi)
		snapshotInto(t, c, low)
		to := newCore(t)
		err := restoreFrom(t, to, low, c)
		require.Error(t, err)
		require.Contains(t, err.Error(), "twice")
	})
}

func TestCore_ReplicaPrefixesIsolateCores(t *testing.T) {
	store := newStore(t)
	a := newCoreOn(t, store, []byte{0x1d, 0, 0, 1}, 0, full)
	b := newCoreOn(t, store, []byte{0x1d, 0, 0, 2}, 0, full)
	fa := fixture(t, a)
	registerNew(t, b, "mine", 1, synthetic(10, 1))
	rowsB := countRows(t, b)
	snapB := snapshotBytes(t, b)

	// restoring a (from a copy of itself) leaves b alone
	c := newCoreOn(t, store, []byte{0x1d, 0, 0, 3}, 0, full)
	snapshotInto(t, a, c)
	require.Equal(t, snapB, snapshotBytes(t, b))
	require.Equal(t, rowsB, countRows(t, b))

	// and restoring b over c leaves a alone
	snapA := snapshotBytes(t, a)
	snapshotInto(t, b, c)
	require.Equal(t, snapA, snapshotBytes(t, a))
	require.Nil(t, objectRow(t, c, fa.p[3]))
	require.Equal(t, []string{"mine"}, livePaths(t, c))
}

func TestCore_SnapshotIsolatedFromLaterUpdates(t *testing.T) {
	c := newCore(t)
	f := fixture(t, c)
	want := snapshotBytes(t, c)

	s := c.Snapshot()
	defer s.Release()
	// updates after the snapshot was taken are not in it
	registerNew(t, c, "late", 999, synthetic(10, 3))
	finish(t, c, f.p[3], f.p[4])
	drop(t, c, f.p[0])
	var buf bytes.Buffer
	require.NoError(t, s.Write(&buf))
	require.Equal(t, want, buf.Bytes())
	require.NotEqual(t, want, snapshotBytes(t, c))
}

func TestCore_SnapshotIsDeterministic(t *testing.T) {
	// the same operations on two cores on two stores give the same bytes
	a, b := newCore(t), newCore(t)
	fixture(t, a)
	fixture(t, b)
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, b))
	// written twice, the same
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, a))
	// restored, then written, the same
	c := newCore(t)
	snapshotInto(t, a, c)
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, c))
	// whatever the prefix of the replica
	d := newCoreOn(t, newStore(t), []byte{9, 9, 9, 9}, 0, full)
	snapshotInto(t, a, d)
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, d))
	// and what it holds is what the three tables hold, with no pending index in it
	require.NotContains(t, string(snapshotBytes(t, a)), "Pending")
}

// A snapshot taken and restored after every step of random operations gives a core that reads, and
// goes on, like the one it came from.
func TestCore_SnapshotRoundTripAtEveryStep(t *testing.T) {
	for seed := int64(1); seed <= 4; seed++ {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			w := newWorld(t, seed+500, map[string]int{})
			c := newCore(t)
			w.cores = []*Core{c}
			for i := 0; i < 60; i++ {
				w.op()
				copyOf := newCore(t)
				snapshotInto(t, c, copyOf)
				audit(t, copyOf)
				require.Equal(t, snapshotBytes(t, c), snapshotBytes(t, copyOf), "step %d", i)
				require.Equal(t, dumpAll(t, c), dumpAll(t, copyOf), "step %d", i)
			}
		})
	}
}

// A stream that is cut off is an error and not a partial success, wherever it is cut.
func TestCore_RestoreRefusesATruncatedSnapshot(t *testing.T) {
	c := newCore(t)
	fixture(t, c)
	snap := snapshotBytes(t, c)
	for cut := 0; cut < len(snap); cut += 11 {
		to := newCore(t)
		require.Error(t, to.Restore(io.NopCloser(bytes.NewReader(snap[:cut]))), "cut at %d of %d", cut, len(snap))
	}
	require.NoError(t, newCore(t).Restore(io.NopCloser(bytes.NewReader(snap))))
}
