package ingester

import (
	"bytes"
	"fmt"
	"io"
	"math/rand"
	"sort"
	"testing"

	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/evrblk/yellowstone-common/honey"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
)

// splitFixture is a parent core over the whole keyspace in the middle of its work, with the
// slices placed relative to the split point 0x80000000. The slices are numbered in the order
// they were adopted in, and are of the objects auto/1 to auto/13:
//
//	seq 1  G  [0x50000000, 0x50000001]  finalized at 5000 (low)
//	seq 2  Y  [0x00000040, 0x00000041]  finalized at 5001 (low)
//	seq 3  Z  [0xb0000000, 0xb0000001]  finalized at 5001 (high)
//	seq 4  V  [0x7fffff80, 0x80000080]  finalized at 5001 (straddles the split)
//	seq 5  A  [0x00000000, 0x3fffffff]  adopted (low)
//	seq 6  B  [0xc0000000, 0xffffffff]  adopted (high)
//	seq 7  S  [0x7ffffff0, 0x80000010]  adopted (straddles the split)
//	seq 8  C  [0x00000010, 0x00000020]  adopted (low)
//	seq 9  D  [0x90000000, 0x90000001]  adopted (high)
//	seq 10 E  [0x00000001, 0x00000002]  adopted (low)
//	seq 11 H  [0x00000030, 0x00000031]  adopted (low)
//	seq 12 I  [0xa0000000, 0xa0000001]  adopted (high)
//	seq 13 X  [0x7fffff00, 0x80000100]  adopted (straddles the split)
//
// The next number is 14. Every slice owes the adopted mark and every finalized slice the
// flushed one; the marks of Y are acknowledged, both, and so are the adopted marks of G, Z and V,
// whose adoption the StagingService has heard of. So what is owed is the flushed marks of G, Z
// and V (ids 3, 7 and 9) and the adopted marks of the slices 5 to 13 (ids 10 to 26, the even ones).
func splitFixture(t *testing.T, badgerStore *store.BadgerStore) *Core {
	t.Helper()
	parent := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x01}, 0, full)

	addSliceKeys(t, parent, 100, 0x50000000, 0x50000001)
	addSliceKeys(t, parent, 101, 0x00000040, 0x00000041)
	addSliceKeys(t, parent, 102, 0xb0000000, 0xb0000001)
	addSliceKeys(t, parent, 103, 0x7fffff80, 0x80000080)
	addSliceKeys(t, parent, 104, 0x00000000, 0x3fffffff)
	addSliceKeys(t, parent, 105, 0xc0000000, 0xffffffff)
	addSliceKeys(t, parent, 106, 0x7ffffff0, 0x80000010)
	addSliceKeys(t, parent, 107, 0x00000010, 0x00000020)
	addSliceKeys(t, parent, 108, 0x90000000, 0x90000001)
	addSliceKeys(t, parent, 109, 0x00000001, 0x00000002)
	require.EqualValues(t, 11, addSliceKeys(t, parent, 110, 0x00000030, 0x00000031))
	require.EqualValues(t, 12, addSliceKeys(t, parent, 111, 0xa0000000, 0xa0000001))
	require.EqualValues(t, 13, addSliceKeys(t, parent, 112, 0x7fffff00, 0x80000100))

	require.EqualValues(t, 1, finalizeThrough(t, parent, 5000, 1))
	require.EqualValues(t, 3, finalizeThrough(t, parent, 5001, 4))
	ackReports(t, parent, 4, 5)    // Y, both
	ackReports(t, parent, 2, 6, 8) // the adopted marks of G, Z and V
	require.Equal(t, []uint64{3, 7, 9, 10, 12, 14, 16, 18, 20, 22, 24, 26}, reportIDs(t, parent))
	audit(t, parent)
	requireLastSeq(t, parent, 13)
	return parent
}

// splitHalves is the fixture, restored into the two halves of a split.
func splitHalves(t *testing.T) (parent, low, high *Core) {
	t.Helper()
	badgerStore := newStore(t)
	parent = splitFixture(t, badgerStore)
	low = newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x02}, 0x00000000, 0x7fffffff)
	high = newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x03}, 0x80000000, full)
	parentRows := countRows(t, parent)
	snapshotInto(t, parent, low)
	snapshotInto(t, parent, high)
	audit(t, low)
	audit(t, high)
	require.Equal(t, parentRows, countRows(t, parent), "the parent is not touched")
	return parent, low, high
}

// autoPaths is the object paths of the slices with these numbers, as the fixture made them.
func autoPaths(seqs ...uint64) []string {
	var out []string
	for _, seq := range seqs {
		out = append(out, autoPath(seq))
	}
	sort.Strings(out)
	return out
}

func TestCore_RestoreIntoNarrowerBounds(t *testing.T) {
	t.Run("low", func(t *testing.T) {
		_, low, _ := splitHalves(t)
		require.Equal(t, []uint64{5, 7, 8, 10, 11, 13}, listSeqs(t, low, 0), "A, S, C, E, H and X; G, Y and V are finalized")
		require.Equal(t, []uint64{1, 2, 4, 5, 7, 8, 10, 11, 13}, allSeqs(t, low), "and the finalized G, Y and V")
		for _, seq := range []uint64{3, 6, 9, 12} {
			require.Nil(t, sliceRow(t, low, seq), "slice %d is high's", seq)
		}
		for seq, at := range map[uint64]int64{1: 5000, 2: 5001, 4: 5001} {
			require.EqualValues(t, at, sliceRow(t, low, seq).FinalizedAt, "a finalized slice is kept as it was")
		}

		// the numbering is the parent's
		requireLastSeq(t, low, 13)

		// the path index holds the paths of the slices that are kept, and nothing of high's
		require.Equal(t, autoPaths(1, 2, 4, 5, 7, 8, 10, 11, 13), pathIndex(t, low))

		// the reports whose range touches the shard, whole: 4 reaches beyond it
		require.Equal(t, []reportRow{
			reportOf(1, flushedKind, autoPath(1), 0x50000000, 0x50000001),
			reportOf(4, flushedKind, autoPath(4), 0x7fffff80, 0x80000080),
			reportOf(5, adoptedKind, autoPath(5), 0x00000000, 0x3fffffff),
			reportOf(7, adoptedKind, autoPath(7), 0x7ffffff0, 0x80000010),
			reportOf(8, adoptedKind, autoPath(8), 0x00000010, 0x00000020),
			reportOf(10, adoptedKind, autoPath(10), 0x00000001, 0x00000002),
			reportOf(11, adoptedKind, autoPath(11), 0x00000030, 0x00000031),
			reportOf(13, adoptedKind, autoPath(13), 0x7fffff00, 0x80000100),
		}, reportRows(t, low, 0), "G's flushed mark is owed, Y's were acknowledged, and so were the adopted marks of the finalized slices")
	})

	t.Run("high", func(t *testing.T) {
		_, _, high := splitHalves(t)
		require.Equal(t, []uint64{6, 7, 9, 12, 13}, listSeqs(t, high, 0), "B, S, D, I and X")
		require.Equal(t, []uint64{3, 4, 6, 7, 9, 12, 13}, allSeqs(t, high), "and the finalized Z and V")
		for _, seq := range []uint64{1, 2, 5, 8, 10, 11} {
			require.Nil(t, sliceRow(t, high, seq), "slice %d is low's", seq)
		}
		requireLastSeq(t, high, 13)
		require.Equal(t, autoPaths(3, 4, 6, 7, 9, 12, 13), pathIndex(t, high))
		require.Equal(t, []reportRow{
			reportOf(3, flushedKind, autoPath(3), 0xb0000000, 0xb0000001),
			reportOf(4, flushedKind, autoPath(4), 0x7fffff80, 0x80000080),
			reportOf(6, adoptedKind, autoPath(6), 0xc0000000, 0xffffffff),
			reportOf(7, adoptedKind, autoPath(7), 0x7ffffff0, 0x80000010),
			reportOf(9, adoptedKind, autoPath(9), 0x90000000, 0x90000001),
			reportOf(12, adoptedKind, autoPath(12), 0xa0000000, 0xa0000001),
			reportOf(13, adoptedKind, autoPath(13), 0x7fffff00, 0x80000100),
		}, reportRows(t, high, 0), "the reports whose range touches the shard, whole")
	})

	t.Run("low goes on from the next number, and finalizes in order", func(t *testing.T) {
		_, low, _ := splitHalves(t)
		adoptOK(t, low, 3000, stagedKeys(16, 0x1, 0x2))
		require.EqualValues(t, 14, seqOfPath(t, low, object(16)), "the number after the parent's last, whatever it was that low kept")
		r := adopt(t, low, 3000, stagedKeys(17, 0x90000000, 0x90000001))
		require.Equal(t, "range_mismatch", errReason(r.ApplicationError), "D's range is not this shard's")
		requireLastSeq(t, low, 14)

		require.EqualValues(t, 4, finalizeThrough(t, low, 3000, 10), "A, S, C and E")
		require.Equal(t, []uint64{11, 13, 14}, listSeqs(t, low, 0))
		require.EqualValues(t, 0, finalizeThrough(t, low, 3001, 10))
		require.EqualValues(t, 3, finalizeThrough(t, low, 3002, 14), "H, X and the new one")
		require.Empty(t, listSeqs(t, low, 0))
		rows := reportRows(t, low, 0)
		require.Equal(t, reportRow{ID: 29, Kind: flushedKind, Path: object(16), KeyLo: 0x1, KeyHi: 0x2}, rows[len(rows)-1])
		require.Len(t, rows, 16, "the eight that were owed, the adopted mark of the new slice, and a flushed mark for each of the seven finalized here")
		audit(t, low)
	})

	t.Run("high goes on, and finalizes the slices it holds although the ones between are low's", func(t *testing.T) {
		_, _, high := splitHalves(t)
		require.EqualValues(t, 5, finalizeThrough(t, high, 4000, 13), "B, S, D, I and X; H is low's")
		require.Empty(t, listSeqs(t, high, 0))
		require.Equal(t, []uint64{3, 4, 6, 7, 9, 12, 13}, allSeqs(t, high))
		audit(t, high)
	})

	t.Run("each half knows the objects it holds, and only those", func(t *testing.T) {
		_, low, high := splitHalves(t)
		require.EqualValues(t, 0, adoptCount(t, low, 3000, autoStaged(5, 0, 0x3fffffff), autoStaged(1, 0x50000000, 0x50000001), autoStaged(13, 0x7fffff00, 0x7fffffff)),
			"the slices low restored are skipped, finalized or not: the path index is rebuilt")
		require.EqualValues(t, 1, adoptCount(t, low, 3001, autoStaged(6, 0, 0x10)),
			"and an object that is high's is not low's: nothing says low has it")
		require.EqualValues(t, 14, seqOfPath(t, low, autoPath(6)))
		require.EqualValues(t, 0, adoptCount(t, high, 3002, autoStaged(6, 0x80000000, 0x80000001), autoStaged(3, 0xb0000000, 0xb0000001)))
		require.EqualValues(t, 1, adoptCount(t, high, 3003, autoStaged(5, 0x80000000, 0x80000001)), "and the other way round")
		require.EqualValues(t, 14, seqOfPath(t, high, autoPath(5)), "it is the first new slice of high, and gets 14 as low's new slice did")
		audit(t, low)
		audit(t, high)
	})

	t.Run("a slice that spans the split is in both halves, and goes on separately", func(t *testing.T) {
		_, low, high := splitHalves(t)
		for _, c := range []*Core{low, high} {
			for _, seq := range []uint64{7, 13} {
				s := sliceRow(t, c, seq)
				require.NotNil(t, s)
				require.EqualValues(t, 100, s.Length)
				require.Zero(t, s.FinalizedAt)
			}
			require.EqualValues(t, 0x7ffffff0, sliceRow(t, c, 7).KeyLo)
			require.EqualValues(t, 0x80000010, sliceRow(t, c, 7).KeyHi)
			require.EqualValues(t, 0x7fffff00, sliceRow(t, c, 13).KeyLo)
			require.EqualValues(t, 0x80000100, sliceRow(t, c, 13).KeyHi)
		}

		require.EqualValues(t, 2, finalizeThrough(t, low, 6000, 7), "A and S")
		require.Zero(t, sliceRow(t, high, 7).FinalizedAt, "high has not flushed S")
		spanning := func(kind corepb.ReportKind) reportRow {
			return reportOf(7, kind, autoPath(7), 0x7ffffff0, 0x80000010)
		}
		require.Contains(t, reportRows(t, low, 0), spanning(flushedKind))
		require.NotContains(t, reportRows(t, high, 0), spanning(flushedKind), "and does not owe it")
		require.Contains(t, reportRows(t, high, 0), spanning(adoptedKind), "though both owe the adopted mark of it")
		require.Contains(t, reportRows(t, low, 0), spanning(adoptedKind))
		require.EqualValues(t, 2, finalizeThrough(t, high, 6001, 7), "B and S")
		require.Contains(t, reportRows(t, high, 0), spanning(flushedKind))
		require.EqualValues(t, 6000, sliceRow(t, low, 7).FinalizedAt)
		require.EqualValues(t, 6001, sliceRow(t, high, 7).FinalizedAt)
		audit(t, low)
		audit(t, high)
	})

	t.Run("a finalized slice that spans the split is in both halves, and owes nothing new in either", func(t *testing.T) {
		_, low, high := splitHalves(t)
		for _, c := range []*Core{low, high} {
			marks := reportRows(t, c, 0)
			v := sliceRow(t, c, 4)
			require.NotNil(t, v)
			require.EqualValues(t, 5001, v.FinalizedAt)
			require.EqualValues(t, 0x7fffff80, v.KeyLo)
			require.EqualValues(t, 0x80000080, v.KeyHi)
			require.EqualValues(t, 0, finalizeThrough(t, c, 9000, 4), "it cannot be finalized again in either")
			require.NotContains(t, listSeqs(t, c, 0), uint64(4))
			require.Equal(t, marks, reportRows(t, c, 0), "and owes nothing new for it")
			require.EqualValues(t, 0, adoptCount(t, c, 9001, autoStaged(4, 0x7fffff80, 0x80000080)), "nor is it adopted again")
		}
	})

	t.Run("finalized slices are purged by GC in the halves, and the numbering does not care", func(t *testing.T) {
		_, low, high := splitHalves(t)
		lowLast, highLast := progress(t, low).LastSeq, progress(t, high).LastSeq
		lowMarks, highMarks := reportRows(t, low, 0), reportRows(t, high, 0)
		require.EqualValues(t, 3, runGC(t, low, 6000, 0).PurgedSlices, "G, Y and V are due in low")
		require.Nil(t, sliceRow(t, low, 2))
		require.Nil(t, sliceRow(t, low, 4))
		require.EqualValues(t, 2, runGC(t, high, 6000, 0).PurgedSlices, "Z and V are due in high")
		require.Nil(t, sliceRow(t, high, 3))
		require.Nil(t, sliceRow(t, high, 4))
		require.Equal(t, lowLast, progress(t, low).LastSeq)
		require.Equal(t, highLast, progress(t, high).LastSeq)
		require.Equal(t, lowMarks, reportRows(t, low, 0), "the reports of the purged slices are left")
		require.Equal(t, highMarks, reportRows(t, high, 0))
		require.Equal(t, autoPaths(1, 4, 5, 7, 8, 10, 11, 13), pathIndex(t, low),
			"the paths of the purged slices whose marks are owed stay (G's and V's flushed marks), and Y's, whose marks were acknowledged, is gone")
		require.Equal(t, autoPaths(3, 4, 6, 7, 9, 12, 13), pathIndex(t, high), "and Z's and V's stay in high")
		require.EqualValues(t, 0, adoptCount(t, low, 6001, autoStaged(1, 0x50000000, 0x50000001), autoStaged(4, 0x7fffff80, 0x80000080)), "so they are not adopted again")
		require.EqualValues(t, 1, adoptCount(t, low, 6002, autoStaged(2, 0x40, 0x41)), "and Y, which owes nothing, is")
		audit(t, low)
		audit(t, high)
	})
}

func TestCore_RestoreKeepsOnlyWhatIntersectsTheBounds(t *testing.T) {
	parent := newCore(t)
	for i, r := range [][2]uint32{
		{0x00000000, 0x0000000f}, // 1: below
		{0x00000000, 0x0000001f}, // 2: ends in the lower edge
		{0x00000010, 0x0000001f}, // 3: starts at the lower edge
		{0x00000015, 0x00000018}, // 4: inside
		{0x00000020, 0x0000002f}, // 5: ends at the upper edge
		{0x0000002f, 0x00000030}, // 6: starts at the upper edge
		{0x00000030, 0x00000040}, // 7: above
		{0x00000000, 0xffffffff}, // 8: covers everything
	} {
		addSliceKeys(t, parent, int64(i+1), r[0], r[1])
	}
	// 1 to 3 are finalized at one time, 4 to 6 at another, 7 and 8 are only adopted: what is kept is
	// kept as it was
	finalizeThrough(t, parent, 1000, 3)
	finalizeThrough(t, parent, 2000, 6)
	child := newCoreOn(t, newStore(t), replicaPrefix, 0x10, 0x2f)
	snapshotInto(t, parent, child)
	require.Equal(t, []uint64{2, 3, 4, 5, 6, 8}, allSeqs(t, child), "a range that touches the bounds is kept, one that does not is not")
	require.Equal(t, []uint64{8}, listSeqs(t, child, 0), "the rest are finalized")
	for seq, at := range map[uint64]int64{2: 1000, 3: 1000, 4: 2000, 5: 2000, 6: 2000} {
		require.EqualValues(t, at, sliceRow(t, child, seq).FinalizedAt, "slice %d", seq)
	}
	requireLastSeq(t, child, 8, "the numbering is kept whole")
	require.Equal(t, autoPaths(2, 3, 4, 5, 6, 8), pathIndex(t, child))
	var want []reportRow
	for _, c := range []struct {
		seq    uint64
		lo, hi uint32
	}{{2, 0x00, 0x1f}, {3, 0x10, 0x1f}, {4, 0x15, 0x18}, {5, 0x20, 0x2f}, {6, 0x2f, 0x30}} { // 6 reaches past the upper edge, and is not clipped
		want = append(want, reportOf(c.seq, adoptedKind, autoPath(c.seq), c.lo, c.hi), reportOf(c.seq, flushedKind, autoPath(c.seq), c.lo, c.hi))
	}
	want = append(want, reportOf(8, adoptedKind, autoPath(8), 0, 0xffffffff))
	require.Equal(t, want, reportRows(t, child, 0), "the reports of the slices that are kept, whole")
	audit(t, child)

	// a child of nothing but slices that are not its own has none
	away := newCoreOn(t, newStore(t), replicaPrefix, 0x100, 0x1ff)
	snapshotInto(t, parent, away)
	require.Equal(t, []uint64{8}, allSeqs(t, away), "only the one that covers everything")
	require.Equal(t, []reportRow{autoAdopted(8)}, reportRows(t, away, 0), "which is only adopted, and owes the adopted mark only")
	away2 := newCoreOn(t, newStore(t), replicaPrefix, 0x50, 0x60)
	snapshotInto(t, parent, away2)
	require.Equal(t, []uint64{8}, allSeqs(t, away2))
	requireLastSeq(t, away2, 8)
	require.Equal(t, autoPaths(8), pathIndex(t, away2))
}

func TestCore_RestoreMergesTwoSnapshots(t *testing.T) {
	badgerStore := newStore(t)
	parent := splitFixture(t, badgerStore)
	low := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x02}, 0x00000000, 0x7fffffff)
	high := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x03}, 0x80000000, full)
	snapshotInto(t, parent, low)
	snapshotInto(t, parent, high)
	adoptOK(t, low, 7000, stagedKeys(40, 0x5, 0x6)) // low went on to adopt a new slice, high did not
	require.EqualValues(t, 4, finalizeThrough(t, low, 7001, 10), "and flushed A, S, C and E, high did not")
	require.EqualValues(t, 7001, clockOf(t, low))
	require.EqualValues(t, 5001, clockOf(t, high), "and low's clock is ahead of high's")

	merged := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x04}, 0x00000000, full)
	require.NoError(t, merged.Restore(snapshotReader(t, low), snapshotReader(t, high)))
	audit(t, merged)

	require.Equal(t, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14}, allSeqs(t, merged), "the union, with the straddling slices once")
	// S is in both: the later half's slice is the one that is left, and high has not flushed it
	require.Equal(t, []uint64{6, 7, 9, 11, 12, 13, 14}, listSeqs(t, merged, 0),
		"A, C and E are finalized as low had them; S is not, as high had it; V was in both")
	require.Zero(t, sliceRow(t, merged, 7).FinalizedAt)
	require.NotZero(t, sliceRow(t, merged, 5).FinalizedAt)
	require.NotZero(t, sliceRow(t, merged, 4).FinalizedAt)
	require.Equal(t, append(autoPaths(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13), object(40)), pathIndex(t, merged), "every object once")

	// the union of the reports of the halves, with those of the slices in both once; the flushed
	// mark of S that low owed is not owed, because the slice that is left is not flushed. The
	// adopted marks are those that either half still owed: the slices of high (6, 9, 12), those of low
	// (5, 8, 10, 11 and the new 14) and the straddling ones (7, 13)
	require.Equal(t, []uint64{
		3,      // G, flushed
		7,      // Z, flushed
		9,      // V, flushed
		10, 11, // A, adopted and flushed
		12,     // B, adopted
		14,     // S, adopted
		16, 17, // C, adopted and flushed
		18,     // D, adopted
		20, 21, // E, adopted and flushed
		22, // H, adopted
		24, // I, adopted
		26, // X, adopted
		28, // the new slice, adopted
	}, reportIDs(t, merged))

	// the numbering is the larger of the two, and so is the clock
	requireLastSeq(t, merged, 14)
	require.EqualValues(t, 7001, clockOf(t, merged))
	adoptOK(t, merged, 4000, stagedKeys(41, 0x7, 0x8))
	require.EqualValues(t, 15, seqOfPath(t, merged, object(41)), "the number goes on from low's")
	require.EqualValues(t, 7001, sliceRow(t, merged, 15).AdoptedAt, "a request that is behind the clock is adopted at the clock")

	// it goes on from the front of what is not finalized, which is not a prefix of the slices any more
	require.EqualValues(t, 5, finalizeThrough(t, merged, 5000, 12), "B, S, D, H and I")
	require.Equal(t, []uint64{13, 14, 15}, listSeqs(t, merged, 0))
	require.EqualValues(t, 3, finalizeThrough(t, merged, 5001, 19))
	require.Empty(t, listSeqs(t, merged, 0))
	var flushed []uint64
	for _, r := range reportRows(t, merged, 0) {
		if r.Kind == flushedKind {
			flushed = append(flushed, r.ID/2)
		}
	}
	require.Equal(t, []uint64{1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}, flushed, "and owes S again, and every slice it finalized")
	audit(t, merged)
}

// Each half of a split numbers what it adopts on its own, so the numbers can meet when the halves
// are merged again, and an object that both halves adopted is two slices. What a merge should do
// then is not designed (DESIGN.md, Q16): the core refuses such a seed, rather than make the slice of
// one half disappear. These tests pin down what it does until then. What a merge never does is
// produce two slices of one object, or a flushed mark for a slice that is not finalized.
func TestCore_RestoreMergeOfHalvesThatBothWentOn(t *testing.T) {
	// halves builds the two halves of a split of one parent, in one store, and a core to merge them into
	halves := func(t *testing.T) (*Core, *Core, *Core) {
		badgerStore := newStore(t)
		parent := splitFixture(t, badgerStore)
		low := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x02}, 0x00000000, 0x7fffffff)
		high := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x03}, 0x80000000, full)
		snapshotInto(t, parent, low)
		snapshotInto(t, parent, high)
		merged := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x04}, 0, full)
		return low, high, merged
	}
	merge := func(merged, first, second *Core) error {
		return merged.Restore(snapshotReader(t, first), snapshotReader(t, second))
	}

	t.Run("the same number for two objects is refused, whichever half comes first", func(t *testing.T) {
		low, high, merged := halves(t)
		adoptOK(t, low, 7000, stagedKeys(40, 0x5, 0x6))
		adoptOK(t, high, 7000, stagedKeys(41, 0x80000005, 0x80000006))
		require.Equal(t, seqOfPath(t, low, object(40)), seqOfPath(t, high, object(41)), "both are 14")
		for _, order := range [][2]*Core{{low, high}, {high, low}} {
			err := merge(merged, order[0], order[1])
			require.Error(t, err)
			require.Contains(t, err.Error(), "two different slices")
		}
	})

	t.Run("one number, one object, two ranges is refused: it is two slices, and one would disappear", func(t *testing.T) {
		low, high, merged := halves(t)
		adoptOK(t, low, 7000, stagedKeys(40, 0x5, 0x6))
		adoptOK(t, high, 7000, stagedKeys(40, 0x80000010, 0x80000011))
		err := merge(merged, low, high)
		require.Error(t, err)
		require.Contains(t, err.Error(), "two different slices")
	})

	t.Run("one object under two numbers is refused", func(t *testing.T) {
		// low flushed S and purged it, and the StagingService listed it again, so S is slice 14 of low;
		// high still has S as slice 7
		low, high, merged := halves(t)
		finalizeThrough(t, low, 7000, 7)
		ackReports(t, low, 14, 15) // S's marks are delivered, so the purge lets the object go
		runGC(t, low, 7001, 0)
		require.Nil(t, sliceRow(t, low, 7))
		adoptOK(t, low, 7002, autoStaged(7, 0x7ffffff0, 0x80000010))
		require.EqualValues(t, 14, seqOfPath(t, low, autoPath(7)))
		for _, order := range [][2]*Core{{low, high}, {high, low}} {
			err := merge(merged, order[0], order[1])
			require.Error(t, err)
			require.Contains(t, err.Error(), "have the path")
		}
	})

	t.Run("an object that one half purged with a mark owed, and the other adopted again, is refused", func(t *testing.T) {
		low, high, merged := halves(t)
		// V is in both halves, finalized, with its flushed mark owed in both. Low delivers it, purges V, and the
		// StagingService lists V again, so it is slice 14 of low; high purges V and still owes the mark
		ackReports(t, low, 9)
		require.EqualValues(t, 3, runGC(t, low, 8000, 0).PurgedSlices)
		adoptOK(t, low, 8001, autoStaged(4, 0x7fffff80, 0x80000080))
		require.EqualValues(t, 14, seqOfPath(t, low, autoPath(4)))
		require.EqualValues(t, 2, runGC(t, high, 8000, 0).PurgedSlices)
		require.EqualValues(t, 4, seqOfPath(t, high, autoPath(4)), "high still knows V, by the mark it owes")
		for _, order := range [][2]*Core{{low, high}, {high, low}} {
			err := merge(merged, order[0], order[1])
			require.Error(t, err)
			require.Contains(t, err.Error(), "which is slice")
		}
	})

	t.Run("the same slice in both halves is one slice", func(t *testing.T) {
		low, high, merged := halves(t)
		// the object has data in a bucket that straddles the split, which both halves list as one range
		adoptOK(t, low, 7000, stagedKeys(40, 0x7ffffff0, 0x8000000f))
		adoptOK(t, high, 7100, stagedKeys(40, 0x7ffffff0, 0x8000000f))
		require.NoError(t, merge(merged, low, high))
		audit(t, merged)
		require.EqualValues(t, 14, seqOfPath(t, merged, object(40)))
		require.Len(t, onlySlice(reportRows(t, merged, 0), 14), 1, "and its adopted mark is owed once")
		requireLastSeq(t, merged, 14)
	})

	t.Run("a half that purged what the other still holds is no problem", func(t *testing.T) {
		low, high, merged := halves(t)
		require.EqualValues(t, 3, runGC(t, low, 8000, 0).PurgedSlices)
		require.NoError(t, merge(merged, low, high))
		audit(t, merged)
		require.NotNil(t, sliceRow(t, merged, 4), "V comes back from high, which had not purged it")
		require.Nil(t, sliceRow(t, merged, 2), "and Y, which only low held, is purged")
	})

	t.Run("the mark of a purged slice, and another object under its number in the other half, is refused", func(t *testing.T) {
		low, _, merged := halves(t)
		other := newCoreOn(t, low.badgerStore.Store(), []byte{0xaa, 0x00, 0x00, 0x05}, 0x80000000, full)
		adoptOK(t, other, 100, stagedKeys(90, 0x80000000, 0x80000001))
		finalizeThrough(t, other, 200, 1)
		runGC(t, other, 300, 0)
		require.Nil(t, sliceRow(t, other, 1), "purged, but its marks are owed")
		require.Error(t, merge(merged, low, other), "the mark of the purged slice 1 of one half is for another object than slice 1 of the other")
	})

	t.Run("whatever is merged, a merge never makes two slices of one object or an unsupported flushed mark", func(t *testing.T) {
		var merges, refusals int
		for seed := int64(1); seed <= 80; seed++ {
			rnd := rand.New(rand.NewSource(seed))
			low, high, merged := halves(t)
			// the halves go on separately: they adopt objects from a small pool, in their own ranges or on
			// the straddle (some of them adopt nothing new), finalize, purge and acknowledge
			for i, half := range []*Core{low, high} {
				adopts := rnd.Intn(3) > 0
				for step := 0; step < 4+rnd.Intn(8); step++ {
					at := int64(10_000+1000*i) + int64(step*10) - int64(rnd.Intn(15))
					switch rnd.Intn(5) {
					case 0, 1:
						if !adopts {
							continue
						}
						lo, hi := uint32(0x7ffffff0), uint32(0x80000010)
						if rnd.Intn(3) > 0 {
							lo = uint32(rnd.Intn(0x100)) + uint32(i)*0x80000000
							hi = lo + uint32(rnd.Intn(0x100))
						}
						adoptCount(t, half, at, stagedKeys(uint64(40+rnd.Intn(4)), lo, hi))
					case 2:
						finalizeThrough(t, half, at, uint64(1+rnd.Intn(18)))
					case 3:
						runGC(t, half, at, 0)
					case 4:
						ackReportsAt(t, half, at, uint64(2+rnd.Intn(34)))
					}
				}
			}
			var err error
			if seed%2 == 0 {
				err = merge(merged, low, high)
			} else {
				err = merge(merged, high, low)
			}
			if err != nil {
				refusals++
				continue
			}
			merges++
			audit(t, merged) // no two slices of one object, no flushed mark of a slice that is not finalized, the numbering above every slice
			for _, r := range reportRows(t, merged, corepb.MaxBatch) {
				if r.Kind == flushedKind {
					if s := sliceRow(t, merged, r.ID/2); s != nil {
						require.NotZero(t, s.FinalizedAt, "seed %d: a flushed mark for slice %d, which is not finalized", seed, r.ID/2)
					}
				}
			}
		}
		t.Logf("merges: %d, refusals: %d", merges, refusals)
		require.Positive(t, merges, "some merges are fine")
		require.Positive(t, refusals, "and some are refused")
	})
}

func TestCore_RestoreReplacesWhatWasThere(t *testing.T) {
	from := newCore(t)
	addSlice(t, from, 100)
	addSliceKeys(t, from, 101, 0, uint32(full))
	finalizeThrough(t, from, 102, 1)

	to := newCore(t)
	for i := 0; i < 5; i++ {
		addSlice(t, to, 100)
	}
	finalizeThrough(t, to, 1000, 2)
	requireLastSeq(t, to, 5)

	snapshotInto(t, from, to)
	audit(t, to)
	require.Equal(t, dumpReads(t, from), dumpReads(t, to))
	require.Equal(t, []reportRow{autoAdopted(1), autoFlushed(1), autoAdopted(2)}, reportRows(t, to, 0), "the reports that were there are gone, the marks of two slices and more")
	require.Equal(t, []uint64{2}, listSeqs(t, to, 0))
	require.Nil(t, sliceRow(t, to, 3), "what was there is gone")
	requireLastSeq(t, to, 2, "the numbering is the restored one, not the larger of both")
	require.EqualValues(t, 102, clockOf(t, to), "and so is the clock")
	require.Equal(t, autoPaths(1, 2), pathIndex(t, to), "and so is the path index: the paths of the slices that were there are gone")
	require.EqualValues(t, 1, adoptCount(t, to, 200, autoStaged(3, 0, uint32(full))), "an object that was a slice of the old state is new")
	require.EqualValues(t, 3, seqOfPath(t, to, autoPath(3)))
}

// Cores with different replica prefixes share a Badger store and must not see, or
// touch, each other's rows.
func TestCore_ReplicaPrefixesIsolateCores(t *testing.T) {
	badgerStore := newStore(t)
	x := newCoreOn(t, badgerStore, []byte{0x1d, 0x36, 0x00, 0x01}, 0, full)
	y := newCoreOn(t, badgerStore, []byte{0x1d, 0x36, 0x00, 0x02}, 0, full)

	fill := func(c *Core) {
		addSlice(t, c, 100)
		addSlice(t, c, 110)
		finalizeThrough(t, c, 1001, 2)
		addSlice(t, c, 1100)
		addSliceKeys(t, c, 1200, 0, uint32(full))
	}

	// x alone: y sees nothing of it
	fill(x)
	require.Empty(t, listSeqs(t, y, 0))
	require.Empty(t, reportRows(t, y, 0))
	requireLastSeq(t, y, 0)
	require.Nil(t, sliceRow(t, y, 1))
	require.Empty(t, pathIndex(t, y))
	require.Zero(t, countRows(t, y))

	// y gets the same numbers and the same objects on its own, and nothing is a conflict
	fill(y)
	require.Equal(t, []uint64{3, 4}, listSeqs(t, x, 0))
	require.Equal(t, []uint64{3, 4}, listSeqs(t, y, 0))
	require.Equal(t, reportRows(t, x, 0), reportRows(t, y, 0), "each has the same reports of its own")
	require.Len(t, reportRows(t, x, 0), 4+2)
	ackReports(t, x, 3)
	require.Len(t, reportRows(t, x, 0), 5, "x acknowledges the flushed mark of slice 1")
	require.Len(t, reportRows(t, y, 0), 6, "and y still owes it")
	requireLastSeq(t, x, 4)
	requireLastSeq(t, y, 4)
	audit(t, x)
	audit(t, y)

	// make them differ, to tell them apart
	adoptOK(t, x, 1300, staged(100), staged(101))
	finalizeThrough(t, y, 1400, 4)
	xBefore := dumpReads(t, x)
	yBefore := dumpReads(t, y)
	xRows := countRows(t, x)
	xPaths := pathIndex(t, x)
	require.NotEqual(t, xBefore, yBefore)
	require.NotContains(t, pathIndex(t, y), object(100), "the objects of x are not y's")

	// a snapshot of x holds nothing of y
	z := newCoreOn(t, badgerStore, []byte{0x1d, 0x36, 0x00, 0x03}, 0, full)
	snapshotInto(t, x, z)
	audit(t, z)
	require.Equal(t, xBefore, dumpReads(t, z))
	require.Equal(t, xPaths, pathIndex(t, z))
	require.Zero(t, sliceRow(t, z, 4).FinalizedAt)
	require.NotZero(t, sliceRow(t, y, 4).FinalizedAt)

	// restoring y from an empty core clears y and only y
	empty := newCoreOn(t, badgerStore, []byte{0x1d, 0x36, 0x00, 0x04}, 0, full)
	snapshotInto(t, empty, y)
	require.Empty(t, listSeqs(t, y, 0))
	require.Empty(t, reportRows(t, y, 0))
	require.Empty(t, pathIndex(t, y))
	require.Zero(t, countRows(t, y), "restoring an empty snapshot leaves nothing")
	require.Equal(t, xBefore, dumpReads(t, x), "x is as it was")
	require.Equal(t, xRows, countRows(t, x))
	require.Equal(t, xPaths, pathIndex(t, x))
	audit(t, x)
	require.Equal(t, xBefore, dumpReads(t, z), "and so is z")

	// and the cores keep working side by side
	adoptOK(t, x, 3000, staged(200))
	adoptOK(t, y, 3000, staged(100))
	requireLastSeq(t, x, 7)
	requireLastSeq(t, y, 1)
	require.EqualValues(t, 0, adoptCount(t, x, 3001, staged(100), staged(200)))
}

// Updates after Snapshot() are not in what the snapshot writes, even if it is written
// later: a snapshot is a pinned view.
func TestCore_SnapshotIsolatedFromLaterUpdates(t *testing.T) {
	a := newCore(t)
	addSlice(t, a, 100)
	addSlice(t, a, 110)
	addSlice(t, a, 120)
	addSliceKeys(t, a, 125, 0, uint32(full))
	finalizeThrough(t, a, 1000, 1)
	before := dumpReads(t, a)
	reportsBefore := reportRows(t, a, 0)
	requireLastSeq(t, a, 4)

	snapshot := a.Snapshot()

	// every kind of update
	addSlice(t, a, 3000)
	adoptOK(t, a, 3000, staged(50), staged(51), staged(52))
	finalizeThrough(t, a, 3002, 3)
	runGC(t, a, 3003, 0)
	ackReports(t, a, 2, 3, 4)
	require.NotEqual(t, before, dumpReads(t, a), "the updates did something")
	require.NotEqual(t, reportsBefore, reportRows(t, a, 0), "among them the reports")

	var buf bytes.Buffer
	require.NoError(t, snapshot.Write(&buf))
	snapshot.Release()

	b := newCore(t)
	require.NoError(t, b.Restore(io.NopCloser(&buf)))
	audit(t, b)
	require.Equal(t, before, dumpReads(t, b), "the snapshot is the state at Snapshot()")
	require.Equal(t, reportsBefore, reportRows(t, b, 0))
	require.Nil(t, sliceRow(t, b, 5))
	require.Zero(t, sliceRow(t, b, 4).FinalizedAt)
	require.Equal(t, []uint64{2, 3, 4}, listSeqs(t, b, 0))
	require.Equal(t, autoPaths(1, 2, 3, 4), pathIndex(t, b))
	requireLastSeq(t, b, 4)
	adoptOK(t, b, 4000, staged(50))
	require.EqualValues(t, 5, seqOfPath(t, b, object(50)))
}

func TestCore_SnapshotWrittenTwiceIsTheSame(t *testing.T) {
	a := newCore(t)
	addSlice(t, a, 100)
	addSliceKeys(t, a, 101, 0, uint32(full))
	finalizeThrough(t, a, 1000, 1)

	snapshot := a.Snapshot()
	defer snapshot.Release()
	var first, second bytes.Buffer
	require.NoError(t, snapshot.Write(&first))
	addSlice(t, a, 200)
	require.NoError(t, snapshot.Write(&second))
	require.Equal(t, first.Bytes(), second.Bytes())
}

// The same operations on two cores write the same snapshot, byte for byte, and a snapshot
// that is restored and written again does not change: nothing in it depends on the core
// that wrote it.
func TestCore_SnapshotsAreDeterministic(t *testing.T) {
	script := func(c *Core) {
		adoptOK(t, c, 100, staged(2), staged(4))
		require.EqualValues(t, 2, adoptCount(t, c, 150, staged(6), staged(7), staged(2), staged(6), staged(7)), "a repeat, and a path twice")
		finalizeThrough(t, c, 1002, 1)
		finalizeThrough(t, c, 1003, 2)
		runGC(t, c, 1003, 1)
		finalizeThrough(t, c, 1004, 3)
		ackReports(t, c, 4, 5, 99)
		require.EqualValues(t, 0, adoptCount(t, c, 1005, staged(2)), "the first slice is purged, and its marks are owed: the object is known")
		ackReports(t, c, 2, 3)
		adoptOK(t, c, 1006, staged(2)) // and now it is not: the object comes again
	}
	a, b := newCore(t), newCore(t)
	script(a)
	script(b)
	audit(t, a)
	require.Equal(t, []reportRow{
		reportOf(3, adoptedKind, object(6), 0, uint32(full)),
		reportOf(3, flushedKind, object(6), 0, uint32(full)),
		reportOf(4, adoptedKind, object(7), 0, uint32(full)),
		reportOf(5, adoptedKind, object(2), 0, uint32(full)),
	}, reportRows(t, a, 0), "slice 1 is purged and its marks acknowledged; 2's two marks were acknowledged; 3 is flushed; 4 and 5 are only adopted")
	require.Nil(t, sliceRow(t, a, 1), "purged")
	require.NotNil(t, sliceRow(t, a, 2))
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, b))

	restored := newCore(t)
	snapshotInto(t, a, restored)
	audit(t, restored)
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, restored))
	again := newCore(t)
	snapshotInto(t, restored, again)
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, again))
}

func TestCore_RestoreRefusesUnknownSnapshots(t *testing.T) {
	c := newCore(t)
	require.Error(t, c.Restore(io.NopCloser(bytes.NewReader([]byte("not a snapshot")))))
}

// rawRowsOf is a portable table that streams the given rows as they are, to write a snapshot
// by hand.
type rawRowsOf [][2][]byte

func (rows rawRowsOf) EachEntity(txn *store.Txn, fn func(key []byte, value []byte) (bool, error)) error {
	for _, r := range rows {
		if more, err := fn(r[0], r[1]); err != nil || !more {
			return err
		}
	}
	return nil
}

func (rows rawRowsOf) RestoreEntity(*store.Txn, []byte, []byte, honey.ShardRange) (bool, error) {
	panic("not restored")
}

func (rows rawRowsOf) Clear(*store.BadgerStore) error { return nil }

// A snapshot written by the design before this one has the sections Leases and Flushes. This
// core does not know them, and refuses the snapshot, like any unknown section.
func TestCore_RestoreRefusesTheSectionsOfAnEarlierDesign(t *testing.T) {
	source := newCore(t)
	addSlice(t, source, 100)
	addSliceKeys(t, source, 101, 0, uint32(full))

	for _, name := range []string{"Leases", "Flushes", "Pairs", "Totals"} {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			txn := source.badgerStore.View()
			defer txn.Discard()
			err := honey.WriteSnapshot(&buf, txn, "CowboyIngester", append(source.snapshotSections(),
				honey.Section{Name: name, Table: rawRowsOf{{utils.Uint64ToBytes(1), []byte{0x08, 0x01}}}}))
			require.NoError(t, err)

			c := newCore(t)
			err = c.Restore(io.NopCloser(&buf))
			require.Error(t, err)
			require.Contains(t, err.Error(), fmt.Sprintf("unknown snapshot table %q", name))
		})
	}

	// the sections of this design, on their own, are restored
	var buf bytes.Buffer
	txn := source.badgerStore.View()
	defer txn.Discard()
	require.NoError(t, honey.WriteSnapshot(&buf, txn, "CowboyIngester", source.snapshotSections()))
	c := newCore(t)
	require.NoError(t, c.Restore(io.NopCloser(&buf)))
	require.Equal(t, dumpReads(t, source), dumpReads(t, c))
}

func TestCore_SnapshotSectionsAreSlicesCountersReportsStreamProgressAndStreamShards(t *testing.T) {
	var names []string
	for _, s := range newCore(t).snapshotSections() {
		names = append(names, s.Name)
	}
	require.Equal(t, []string{"Slices", "Counters", "Reports", "StreamProgress", "StreamShards"}, names, "the existing sections come first, in their order")
}

// The numbering is in the snapshot, and not derived from the slices that are there: a slice that
// was purged does not give its number again, after a restore as before it.
func TestCore_RestoreKeepsTheNumbering(t *testing.T) {
	a := newCore(t)
	adoptOK(t, a, 100, staged(1), staged(2), staged(3))
	finalizeThrough(t, a, 200, 3)
	require.EqualValues(t, 3, runGC(t, a, 300, 0).PurgedSlices)
	require.Empty(t, sliceRows(t, a), "every slice is purged")
	requireLastSeq(t, a, 3)
	require.Len(t, reportRows(t, a, 0), 6, "and their marks are owed")

	b := newCore(t)
	snapshotInto(t, a, b)
	audit(t, b)
	requireLastSeq(t, b, 3)
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, b))
	require.Equal(t, dumpState(t, a), dumpState(t, b))
	require.EqualValues(t, 1, adoptCount(t, b, 400, staged(1), staged(4)), "the object of purged slice 1 is known, its marks being owed; the other is new")
	require.Equal(t, []uint64{4}, allSeqs(t, b), "4 and not 1: the numbers of the purged slices are not given again")
	ackReports(t, b, 2, 3)
	adoptOK(t, b, 401, staged(1))
	require.Equal(t, []uint64{4, 5}, allSeqs(t, b), "and 5 for the object whose slice was purged and whose marks are delivered")
	require.Equal(t, []uint64{4, 5, 6, 7, 8, 10}, reportIDs(t, b), "and the marks of the purged slices are not the new slices'")

	// a core of nothing: its counters row holds nothing, and its numbers start at 1
	empty := newCore(t)
	c := newCore(t)
	adoptOK(t, c, 1, staged(1))
	snapshotInto(t, empty, c)
	requireLastSeq(t, c, 0)
	adoptOK(t, c, 2, staged(5))
	require.Equal(t, []uint64{1}, allSeqs(t, c))
}

// A restored core knows the objects its slices are of, finalized ones too: the path index is
// rebuilt from the slices.
func TestCore_RestoreRebuildsThePathIndex(t *testing.T) {
	a := newCore(t)
	adoptOK(t, a, 100, staged(1), staged(2), staged(3), staged(4))
	finalizeThrough(t, a, 200, 2)
	ackReports(t, a, 2, 3) // the marks of slice 1 are delivered, those of 2 are not
	runGC(t, a, 200, 0)    // 1 and 2 are purged
	adoptOK(t, a, 300, staged(1))
	b := newCore(t)
	snapshotInto(t, a, b)
	audit(t, b)
	require.Equal(t, []string{"staging/1", "staging/2", "staging/3", "staging/4"}, pathIndex(t, b), "the purged 2 is known by the marks it owes, not by a slice")
	require.Equal(t, pathIndex(t, a), pathIndex(t, b))
	require.Equal(t, dumpState(t, a), dumpState(t, b))

	// the unfinalized and finalized slices both stop an object from being adopted again, and so does a
	// purged one's mark that is owed; one that is purged and owes nothing does not
	finalizeThrough(t, b, 400, 3)
	require.EqualValues(t, 0, adoptCount(t, b, 401, staged(1), staged(3), staged(4), staged(2)), "adopted, finalized, adopted again after its purge, and purged with marks owed")
	ackReports(t, b, 4, 5)
	require.EqualValues(t, 1, adoptCount(t, b, 402, staged(2)), "and now its marks are delivered")
	require.EqualValues(t, 5, seqOfPath(t, b, "staging/1"), "the object that was adopted again keeps the number it got")
	require.EqualValues(t, 6, seqOfPath(t, b, "staging/2"), "and the numbers go on from there")
}

// The object of a slice that is purged with a mark still owed stays known, and a restored core knows it as
// the original does: the path index is rebuilt from the reports of slices that are gone.
func TestCore_RestoreKeepsTheObjectsOfPurgedSlicesWhoseMarksAreOwed(t *testing.T) {
	// slice 1 is purged with its adopted mark owed, slice 2 with both marks owed, slice 3 with none, and
	// slice 4 is there, adopted only, and owes the adopted mark
	build := func(t *testing.T) *Core {
		t.Helper()
		parent := newCore(t)
		adoptOK(t, parent, 100, stagedKeys(1, 0x10, 0x20), stagedKeys(2, 0x30, 0x40), stagedKeys(3, 0x50, 0x60), stagedKeys(4, 0x70, 0x80))
		finalizeThrough(t, parent, 200, 3)
		ackReports(t, parent, 3)    // the flushed mark of 1
		ackReports(t, parent, 6, 7) // both marks of 3
		require.EqualValues(t, 3, runGC(t, parent, 300, 0).PurgedSlices)
		require.Equal(t, []uint64{4}, allSeqs(t, parent))
		require.Equal(t, []uint64{2, 4, 5, 8}, reportIDs(t, parent), "the adopted mark of 1, both marks of 2, the adopted mark of 4")
		require.Equal(t, []string{"staging/1", "staging/2", "staging/4"}, pathIndex(t, parent), "3 owes nothing and is forgotten")
		audit(t, parent)
		return parent
	}

	t.Run("a restored core has the same index, and behaves the same", func(t *testing.T) {
		parent := build(t)
		b := newCore(t)
		snapshotInto(t, parent, b)
		audit(t, b)
		require.Equal(t, pathIndex(t, parent), pathIndex(t, b))
		require.Equal(t, dumpState(t, parent), dumpState(t, b), "indexes included")
		require.Equal(t, snapshotBytes(t, parent), snapshotBytes(t, b))
		for _, c := range []*Core{parent, b} {
			require.EqualValues(t, 1, adoptCount(t, c, 400, staged(1), staged(2), staged(3), staged(4)), "only the object of slice 3, whose marks are delivered, is new")
			require.EqualValues(t, 5, seqOfPath(t, c, object(3)))
		}
		require.Equal(t, snapshotBytes(t, parent), snapshotBytes(t, b))

		// the marks go, and the objects with them, one slice at a time, in the original and the copy alike
		for _, c := range []*Core{parent, b} {
			ackReports(t, c, 2)
			require.Equal(t, []string{"staging/2", "staging/3", "staging/4"}, pathIndex(t, c), "slice 1's last mark is gone")
			ackReports(t, c, 4)
			require.Equal(t, []string{"staging/2", "staging/3", "staging/4"}, pathIndex(t, c), "slice 2 has its flushed mark still")
			ackReports(t, c, 5)
			require.Equal(t, []string{"staging/3", "staging/4"}, pathIndex(t, c))
			require.EqualValues(t, 2, adoptCount(t, c, 500, staged(1), staged(2), staged(3)), "1 and 2 are new, 3 is not")
			require.EqualValues(t, 6, seqOfPath(t, c, object(1)))
			require.EqualValues(t, 7, seqOfPath(t, c, object(2)))
			audit(t, c)
		}
		require.Equal(t, snapshotBytes(t, parent), snapshotBytes(t, b))
	})

	t.Run("a half keeps the objects of the marks it keeps", func(t *testing.T) {
		parent := build(t)
		low := newCoreOn(t, newStore(t), replicaPrefix, 0, 0x35)
		snapshotInto(t, parent, low)
		audit(t, low)
		require.Equal(t, []string{"staging/1", "staging/2"}, pathIndex(t, low), "slice 4's range is not low's; the marks of 1 and 2 are")
		require.EqualValues(t, 1, adoptCount(t, low, 400, staged(1), staged(2), staged(4)), "4 is new in low, 1 and 2 are not")

		high := newCoreOn(t, newStore(t), replicaPrefix, 0x31, full)
		snapshotInto(t, parent, high)
		audit(t, high)
		require.Equal(t, []string{"staging/2", "staging/4"}, pathIndex(t, high), "slice 2's range reaches it, slice 1's does not")
		require.EqualValues(t, 1, adoptCount(t, high, 400, staged(1), staged(2), staged(4)), "1 is new in high, 2 and 4 are not")
	})

	t.Run("an object whose marks are all delivered is not in a restored core", func(t *testing.T) {
		clean := newCore(t)
		adoptOK(t, clean, 100, staged(1))
		finalizeThrough(t, clean, 200, 1)
		ackReports(t, clean, 2, 3)
		runGC(t, clean, 300, 0)
		restored := newCore(t)
		snapshotInto(t, clean, restored)
		require.Empty(t, pathIndex(t, restored))
		require.Equal(t, dumpState(t, clean), dumpState(t, restored))
		require.EqualValues(t, 1, adoptCount(t, restored, 400, staged(1)))
	})
}

func TestSlicesTable_PutRebuildsIndexes(t *testing.T) {
	badgerStore := newStore(t)
	table := newSlicesTable(replicaPrefix)
	unfinalizedOf := func(txn *store.Txn) []uint64 {
		var seqs []uint64
		require.NoError(t, table.unfinalized.ListInRange(txn, nil, nil, func(item []byte) (bool, error) {
			seq, err := seqOfItem(item)
			require.NoError(t, err)
			seqs = append(seqs, seq)
			return true, nil
		}))
		return seqs
	}
	finalizedOf := func(txn *store.Txn) []string {
		var finalized []string
		require.NoError(t, table.EachFinalized(txn, func(at int64, seq uint64) (bool, error) {
			finalized = append(finalized, fmt.Sprint(at, "/", seq))
			return true, nil
		}))
		return finalized
	}
	pathsOf := func(txn *store.Txn) []string {
		var paths []string
		require.NoError(t, table.paths.EachEntry(txn, func(key []byte, value []byte) (bool, error) {
			paths = append(paths, fmt.Sprint(string(key), "=", utils.BytesToUint64(value)))
			return true, nil
		}))
		return paths
	}

	txn := badgerStore.Update()
	defer txn.Discard()
	require.Empty(t, unfinalizedOf(txn))
	require.Empty(t, pathsOf(txn))

	require.NoError(t, table.Put(txn, &corepb.Slice{Seq: 1, ObjectPath: "a"}))
	require.NoError(t, table.Put(txn, &corepb.Slice{Seq: 2, ObjectPath: "b"}))
	require.NoError(t, table.Put(txn, &corepb.Slice{Seq: 3, ObjectPath: "c"}))
	require.Equal(t, []uint64{1, 2, 3}, unfinalizedOf(txn), "a slice that is not done is unfinalized")
	require.Empty(t, finalizedOf(txn))
	require.Equal(t, []string{"a=1", "b=2", "c=3"}, pathsOf(txn))

	// the same sequence number again, as the same slice in another state
	require.NoError(t, table.Put(txn, &corepb.Slice{Seq: 1, ObjectPath: "a", FinalizedAt: 42}))
	require.Equal(t, []uint64{2, 3}, unfinalizedOf(txn), "seq 1 is no longer unfinalized")
	require.Equal(t, []string{"42/1"}, finalizedOf(txn))
	require.Equal(t, []string{"a=1", "b=2", "c=3"}, pathsOf(txn), "and the path is still there")

	// the slice that was finalized comes back as an adopted one: the other index follows
	require.NoError(t, table.Put(txn, &corepb.Slice{Seq: 1, ObjectPath: "a"}))
	require.Equal(t, []uint64{1, 2, 3}, unfinalizedOf(txn))
	require.Empty(t, finalizedOf(txn))

	// the same number for another object: the path of the old one is gone, and the new one is there
	require.NoError(t, table.Put(txn, &corepb.Slice{Seq: 3, ObjectPath: "z"}))
	require.Equal(t, []string{"a=1", "b=2", "z=3"}, pathsOf(txn))

	// a slice that is finalized is in the finalized index only, and leaves it when it is deleted
	require.NoError(t, table.Put(txn, &corepb.Slice{Seq: 4, ObjectPath: "d", FinalizedAt: 50}))
	require.Equal(t, []uint64{1, 2, 3}, unfinalizedOf(txn))
	require.Equal(t, []string{"50/4"}, finalizedOf(txn))
	s4, err := table.Get(txn, 4)
	require.NoError(t, err)
	require.NoError(t, table.Delete(txn, s4))
	require.Empty(t, finalizedOf(txn))
	require.Equal(t, []string{"a=1", "b=2", "d=4", "z=3"}, pathsOf(txn), "the path stays in the path index: that is for the caller to say (ForgetPath)")
	require.NoError(t, table.ForgetPath(txn, "d", 3))
	require.Equal(t, []string{"a=1", "b=2", "d=4", "z=3"}, pathsOf(txn), "an entry of another slice is left alone")
	require.NoError(t, table.ForgetPath(txn, "d", 4))
	require.NoError(t, table.ForgetPath(txn, "d", 4))
	require.NoError(t, table.ForgetPath(txn, "nothing", 4))
	require.Equal(t, []string{"a=1", "b=2", "z=3"}, pathsOf(txn), "and the right one goes")

	// Finalize keeps the indexes in step
	s2, err := table.Get(txn, 2)
	require.NoError(t, err)
	require.NoError(t, table.Finalize(txn, s2, 0))
	require.Equal(t, []uint64{1, 3}, unfinalizedOf(txn))
	require.Equal(t, []string{"1/2"}, finalizedOf(txn), "a finalize at time 0 is recorded as 1")
	require.Equal(t, []string{"a=1", "b=2", "z=3"}, pathsOf(txn), "it does not touch the path")

	// deleting leaves nothing behind but the paths, which go with ForgetPath
	for _, seq := range []uint64{1, 2, 3} {
		s, err := table.Get(txn, seq)
		require.NoError(t, err)
		require.NoError(t, table.Delete(txn, s))
	}
	require.Empty(t, unfinalizedOf(txn))
	require.Empty(t, finalizedOf(txn))
	require.Equal(t, []string{"a=1", "b=2", "z=3"}, pathsOf(txn))
	for path, seq := range map[string]uint64{"a": 1, "b": 2, "z": 3} {
		require.NoError(t, table.ForgetPath(txn, path, seq))
	}
	require.Empty(t, pathsOf(txn))
}

func TestSlicesTable_FinalizedIndexOrdersByTimeThenSeq(t *testing.T) {
	badgerStore := newStore(t)
	table := newSlicesTable(replicaPrefix)
	txn := badgerStore.Update()
	defer txn.Discard()
	for _, s := range []struct {
		seq uint64
		at  int64
	}{{1, 300}, {2, 100}, {3, 100}, {4, 256}, {5, -5}, {6, 1 << 40}} {
		require.NoError(t, table.Put(txn, &corepb.Slice{Seq: s.seq, ObjectPath: fmt.Sprint("p", s.seq), FinalizedAt: s.at}))
	}
	var got []string
	require.NoError(t, table.EachFinalized(txn, func(at int64, seq uint64) (bool, error) {
		got = append(got, fmt.Sprint(at, "/", seq))
		return true, nil
	}))
	require.Equal(t, []string{"-5/5", "100/2", "100/3", "256/4", "300/1", "1099511627776/6"}, got)
	var unfinalized []uint64
	require.NoError(t, table.unfinalized.ListInRange(txn, nil, nil, func(item []byte) (bool, error) {
		seq, err := seqOfItem(item)
		require.NoError(t, err)
		unfinalized = append(unfinalized, seq)
		return true, nil
	}))
	require.Empty(t, unfinalized, "none of them is unfinalized")
}

func TestTables_RestoreRefusesRowsThatContradictTheirKeys(t *testing.T) {
	badgerStore := newStore(t)
	slices := newSlicesTable(replicaPrefix)
	bounds := honey.ShardRange{Lower: 0, Upper: full}
	txn := badgerStore.Update()
	defer txn.Discard()

	marshal := func(m interface{ MarshalBinary() ([]byte, error) }) []byte {
		b, err := m.MarshalBinary()
		require.NoError(t, err)
		return b
	}

	_, err := slices.RestoreEntity(txn, utils.Uint64ToBytes(2), marshal(&corepb.Slice{Seq: 1, ObjectPath: "a"}), bounds)
	require.Error(t, err, "a slice under another slice's key")
	_, err = slices.RestoreEntity(txn, []byte{1}, marshal(&corepb.Slice{Seq: 1, ObjectPath: "a"}), bounds)
	require.Error(t, err, "a slice under a short key")
	_, err = slices.RestoreEntity(txn, nil, marshal(&corepb.Slice{Seq: 1, ObjectPath: "a"}), bounds)
	require.Error(t, err, "a slice under no key")
	_, err = slices.RestoreEntity(txn, append(utils.Uint64ToBytes(1), 0), marshal(&corepb.Slice{Seq: 1, ObjectPath: "a"}), bounds)
	require.Error(t, err, "a slice under a long key")
	_, err = slices.RestoreEntity(txn, utils.Uint64ToBytes(0), marshal(&corepb.Slice{Seq: 0, ObjectPath: "a"}), bounds)
	require.Error(t, err, "slices start at 1")
	_, err = slices.RestoreEntity(txn, utils.Uint64ToBytes(1), marshal(&corepb.Slice{Seq: 1}), bounds)
	require.Error(t, err, "a slice of no object")
	_, err = slices.RestoreEntity(txn, utils.Uint64ToBytes(1), marshal(&corepb.Slice{Seq: 1, ObjectPath: "a", KeyLo: 3, KeyHi: 2}), bounds)
	require.Error(t, err, "a key range upside down, whose report would be refused in turn")
	_, err = slices.RestoreEntity(txn, utils.Uint64ToBytes(1), []byte{0xff, 0xff, 0xff}, bounds)
	require.Error(t, err, "bytes that are not a slice")

	// and a row that is refused is refused whatever the bounds are, even outside them
	_, err = slices.RestoreEntity(txn, utils.Uint64ToBytes(1), marshal(&corepb.Slice{Seq: 1, ObjectPath: "a", FinalizedAt: 5, KeyLo: 0x300, KeyHi: 0x200}),
		honey.ShardRange{Lower: 0, Upper: 0xff})
	require.Error(t, err)

	for _, row := range []*corepb.Slice{
		{Seq: 1, ObjectPath: "a"},                 // adopted
		{Seq: 2, ObjectPath: "b", FinalizedAt: 5}, // finalized
		{Seq: 3, ObjectPath: "c", FinalizedAt: -5, KeyLo: 7, KeyHi: 7},
	} {
		kept, err := slices.RestoreEntity(txn, utils.Uint64ToBytes(row.Seq), marshal(row), bounds)
		require.NoError(t, err, row.String())
		require.True(t, kept, row.String())
	}
	all, err := slices.table.ListAll(txn, []byte{})
	require.NoError(t, err)
	require.Len(t, all, 3, "only the good ones were stored")

	_, err = newCountersTable(replicaPrefix).RestoreEntity(txn, []byte{1}, marshal(&corepb.Counters{}), bounds)
	require.Error(t, err, "counters under a key")
	_, err = newCountersTable(replicaPrefix).RestoreEntity(txn, nil, []byte{0xff, 0xff, 0xff}, bounds)
	require.Error(t, err, "bytes that are not counters")
}

// The rows of a snapshot that contradict each other are refused: a core that took them in would
// hand out a number twice, or send the StagingService a mark that nothing supports.
func TestSlicesTable_RestoreRefusesRowsThatContradictEachOther(t *testing.T) {
	badgerStore := newStore(t)
	slices := newSlicesTable(replicaPrefix)
	bounds := honey.ShardRange{Lower: 0, Upper: full}
	txn := badgerStore.Update()
	defer txn.Discard()
	restore := func(s *corepb.Slice, b honey.ShardRange) (bool, error) {
		value, err := s.MarshalBinary()
		require.NoError(t, err)
		return slices.RestoreEntity(txn, utils.Uint64ToBytes(s.Seq), value, b)
	}

	kept, err := restore(&corepb.Slice{Seq: 1, ObjectPath: "a", Offset: 5, Length: 9, KeyLo: 1, KeyHi: 2, AdoptedAt: 10}, bounds)
	require.NoError(t, err)
	require.True(t, kept)

	_, err = restore(&corepb.Slice{Seq: 2, ObjectPath: "a", Offset: 5, Length: 9, KeyLo: 1, KeyHi: 2}, bounds)
	require.Error(t, err, "one object, two numbers")
	_, err = restore(&corepb.Slice{Seq: 1, ObjectPath: "b", Offset: 5, Length: 9, KeyLo: 1, KeyHi: 2}, bounds)
	require.Error(t, err, "one number, two objects")
	_, err = restore(&corepb.Slice{Seq: 1, ObjectPath: "a", Offset: 6, Length: 9, KeyLo: 1, KeyHi: 2}, bounds)
	require.Error(t, err, "one number, one object, two byte ranges")
	_, err = restore(&corepb.Slice{Seq: 1, ObjectPath: "a", Offset: 5, Length: 10, KeyLo: 1, KeyHi: 2}, bounds)
	require.Error(t, err, "one number, one object, two lengths")
	_, err = restore(&corepb.Slice{Seq: 1, ObjectPath: "a", Offset: 5, Length: 9, KeyLo: 0, KeyHi: 2}, bounds)
	require.Error(t, err, "one number, one object, two key ranges")
	_, err = restore(&corepb.Slice{Seq: 1, ObjectPath: "a", Offset: 5, Length: 9, KeyLo: 1, KeyHi: 3}, bounds)
	require.Error(t, err, "one number, one object, two key ranges")

	// the same slice again, in another state, is the later half's, and the path is the same one
	kept, err = restore(&corepb.Slice{Seq: 1, ObjectPath: "a", Offset: 5, Length: 9, KeyLo: 1, KeyHi: 2, AdoptedAt: 12, FinalizedAt: 20}, bounds)
	require.NoError(t, err)
	require.True(t, kept)
	got, err := slices.Get(txn, 1)
	require.NoError(t, err)
	require.EqualValues(t, 20, got.FinalizedAt, "the later one replaces")
	var unfinalized []uint64
	require.NoError(t, slices.unfinalized.ListInRange(txn, nil, nil, func(item []byte) (bool, error) {
		seq, err := seqOfItem(item)
		require.NoError(t, err)
		unfinalized = append(unfinalized, seq)
		return true, nil
	}))
	require.Empty(t, unfinalized, "and the index follows")

	// what is outside the bounds is not looked at: it is not kept, and it is no contradiction
	kept, err = restore(&corepb.Slice{Seq: 1, ObjectPath: "other", KeyLo: 0x500, KeyHi: 0x600}, honey.ShardRange{Lower: 0, Upper: 0xff})
	require.NoError(t, err)
	require.False(t, kept)
}

// A snapshot stream with a bad row in the Slices section is refused by Restore as a whole.
func TestCore_RestoreRefusesASnapshotWithABadSlice(t *testing.T) {
	stream := func(t *testing.T, next uint64, rows ...*corepb.Slice) io.ReadCloser {
		t.Helper()
		return snapshotOf(t, next, rows, nil)
	}

	c := newCore(t)
	require.NoError(t, c.Restore(stream(t, 2, &corepb.Slice{Seq: 1, ObjectPath: "a", FinalizedAt: 9})))
	require.Equal(t, []uint64{1}, allSeqs(t, c), "the section is called Slices")
	require.Empty(t, listSeqs(t, c, 0), "and the slice is finalized")
	require.Equal(t, []string{"a"}, pathIndex(t, c))

	for name, rows := range map[string][]*corepb.Slice{
		"seq zero":                {{Seq: 1, ObjectPath: "a"}, {Seq: 0, ObjectPath: "b"}},
		"upside down":             {{Seq: 1, ObjectPath: "a"}, {Seq: 2, ObjectPath: "b", KeyLo: 2, KeyHi: 1}},
		"no object":               {{Seq: 1, ObjectPath: "a"}, {Seq: 2}},
		"one object twice":        {{Seq: 1, ObjectPath: "a"}, {Seq: 2, ObjectPath: "a"}},
		"above the next number":   {{Seq: 1, ObjectPath: "a"}, {Seq: 5, ObjectPath: "b"}},
		"at the next number":      {{Seq: 1, ObjectPath: "a"}, {Seq: 4, ObjectPath: "b"}},
		"a number for two slices": {{Seq: 1, ObjectPath: "a", Length: 1}, {Seq: 1, ObjectPath: "a", Length: 2}},
	} {
		c := newCore(t)
		require.Error(t, c.Restore(stream(t, 4, rows...)), name)
	}

	// what an earlier design wrote: slices numbered by the StagingService, and a counters row that
	// has no next number
	c = newCore(t)
	require.Error(t, c.Restore(stream(t, 0, &corepb.Slice{Seq: 7, ObjectPath: "a"})), "no next number: slices that were numbered by someone else")
	c = newCore(t)
	require.NoError(t, c.Restore(stream(t, 0)), "a snapshot of nothing")
}

// Snapshots that contradict themselves, written by hand.
func TestCore_RestoreRefusesASnapshotThatContradictsItself(t *testing.T) {
	adopted := func(seq uint64, path string) *corepb.Report {
		return &corepb.Report{Id: 2 * seq, Kind: adoptedKind, Path: path, KeyHi: 0xffffffff}
	}
	flushed := func(seq uint64, path string) *corepb.Report {
		return &corepb.Report{Id: 2*seq + 1, Kind: flushedKind, Path: path, KeyHi: 0xffffffff}
	}
	slice := func(seq uint64, path string, finalizedAt int64) *corepb.Slice {
		return &corepb.Slice{Seq: seq, ObjectPath: path, KeyHi: 0xffffffff, FinalizedAt: finalizedAt}
	}

	// the good one first: marks of slices that are there, and marks of slices that are purged
	c := newCore(t)
	require.NoError(t, c.Restore(snapshotOf(t, 5,
		[]*corepb.Slice{slice(1, "a", 0), slice(3, "c", 7)},
		[]*corepb.Report{adopted(1, "a"), adopted(2, "b"), flushed(2, "b"), flushed(3, "c"), adopted(4, "d")})))
	require.Equal(t, []uint64{2, 4, 5, 7, 8}, reportIDs(t, c), "a mark that is owed is owed, whether or not its slice is there: 2 and 4 are of slices that are purged")
	audit(t, c)

	for name, tc := range map[string]struct {
		slices  []*corepb.Slice
		reports []*corepb.Report
	}{
		"a flushed mark of a slice that is not finalized": {
			[]*corepb.Slice{slice(1, "a", 0)}, []*corepb.Report{flushed(1, "a")}},
		"a report of another object than its slice": {
			[]*corepb.Slice{slice(1, "a", 0)}, []*corepb.Report{adopted(1, "b")}},
		"a report of another range than its slice": {
			[]*corepb.Slice{slice(1, "a", 0)}, []*corepb.Report{{Id: 2, Kind: adoptedKind, Path: "a", KeyHi: 7}}},
		"a report of a slice that was never adopted": {
			nil, []*corepb.Report{adopted(5, "a")}},
		"a report of a slice the numbering has not got to": {
			nil, []*corepb.Report{flushed(7, "a")}},
		"a mark of a purged slice, for the object of a slice that is there": {
			[]*corepb.Slice{slice(1, "a", 0)}, []*corepb.Report{adopted(1, "a"), adopted(2, "a")}},
		"the marks of two purged slices, for one object": {
			nil, []*corepb.Report{adopted(2, "b"), adopted(3, "b")}},
		"the two marks of a purged slice, for two objects": {
			nil, []*corepb.Report{adopted(2, "b"), flushed(2, "c")}},
		"the two marks of a purged slice, for two key ranges": {
			nil, []*corepb.Report{adopted(2, "b"), {Id: 5, Kind: flushedKind, Path: "b", KeyHi: 7}}},
	} {
		c := newCore(t)
		require.Error(t, c.Restore(snapshotOf(t, 5, tc.slices, tc.reports)), name)
	}
}

// snapshotOf writes a snapshot by hand, with the next number of its counters, its slices and its
// reports.
func snapshotOf(t *testing.T, next uint64, slices []*corepb.Slice, reports []*corepb.Report) io.ReadCloser {
	t.Helper()
	var sliceRows rawRowsOf
	for _, r := range slices {
		value, err := r.MarshalBinary()
		require.NoError(t, err)
		sliceRows = append(sliceRows, [2][]byte{utils.Uint64ToBytes(r.Seq), value})
	}
	counters, err := (&corepb.Counters{NextSeq: next, Clock: 99}).MarshalBinary()
	require.NoError(t, err)
	var buf bytes.Buffer
	source := newStore(t)
	txn := source.View()
	defer txn.Discard()
	require.NoError(t, honey.WriteSnapshot(&buf, txn, "CowboyIngester", []honey.Section{
		{Name: "Slices", Table: sliceRows},
		{Name: "Counters", Table: rawRowsOf{{nil, counters}}},
		{Name: "Reports", Table: reportRowsOf(reports)},
	}))
	return io.NopCloser(&buf)
}

// The next number and the clock are merged each on its own: a counters row with the larger
// number is not the one with the larger clock.
func TestCountersTable_RestoreTakesTheLargest(t *testing.T) {
	badgerStore := newStore(t)
	table := newCountersTable(replicaPrefix)
	bounds := honey.ShardRange{Lower: 0, Upper: full}
	txn := badgerStore.Update()
	defer txn.Discard()

	got, err := table.Get(txn)
	require.NoError(t, err)
	require.EqualValues(t, 0, got.NextSeq, "nothing adopted yet")
	require.EqualValues(t, 1, nextSeq(got), "and the first slice is number 1")
	require.EqualValues(t, 0, got.Clock, "and no time seen")

	restore := func(c *corepb.Counters) {
		b, err := c.MarshalBinary()
		require.NoError(t, err)
		kept, err := table.RestoreEntity(txn, nil, b, bounds)
		require.NoError(t, err)
		require.True(t, kept, "counters belong to every shard")
	}
	restore(&corepb.Counters{NextSeq: 10, Clock: 5})
	restore(&corepb.Counters{NextSeq: 4, Clock: 50})
	restore(&corepb.Counters{})
	restore(&corepb.Counters{NextSeq: 7, Clock: 20})
	got, err = table.Get(txn)
	require.NoError(t, err)
	require.EqualValues(t, 10, got.NextSeq)
	require.EqualValues(t, 50, got.Clock)
	require.EqualValues(t, 10, nextSeq(got))
}

func TestCountersTable_Advance(t *testing.T) {
	badgerStore := newStore(t)
	table := newCountersTable(replicaPrefix)
	txn := badgerStore.Update()
	defer txn.Discard()

	advance := func(now int64) *corepb.Counters {
		counters, err := table.Advance(txn, now)
		require.NoError(t, err)
		stored, err := table.Get(txn)
		require.NoError(t, err)
		require.EqualValues(t, stored.Clock, counters.Clock, "what is returned is what is stored")
		return counters
	}
	require.EqualValues(t, 0, advance(0).Clock)
	require.EqualValues(t, 0, advance(-3).Clock, "the clock starts at 0")
	require.EqualValues(t, 10, advance(10).Clock)
	require.EqualValues(t, 10, advance(9).Clock)
	require.EqualValues(t, 10, advance(10).Clock)
	require.EqualValues(t, 11, advance(11).Clock)

	// the next number is left as it is
	require.NoError(t, table.Set(txn, &corepb.Counters{NextSeq: 8, Clock: 11}))
	got := advance(12)
	require.EqualValues(t, 8, got.NextSeq)
	require.EqualValues(t, 12, got.Clock)
}

// ---------------------------------------------------------------- helpers

// snapshotReader is the portable snapshot of a core, ready to be restored from.
func snapshotReader(t *testing.T, c *Core) io.ReadCloser {
	t.Helper()
	var buf bytes.Buffer
	s := c.Snapshot()
	defer s.Release()
	require.NoError(t, s.Write(&buf))
	return io.NopCloser(&buf)
}

// countRows counts the physical rows of the core in the store: every table and index.
func countRows(t *testing.T, c *Core) int {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()

	count := 0
	for _, p := range tablePrefixes {
		err := txn.EachPrefixKeys(utils.ConcatBytes(c.replicaPrefix, p.prefix), func(key []byte) (bool, error) {
			count++
			return true, nil
		})
		require.NoError(t, err)
	}
	return count
}
