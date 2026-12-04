package ingester

import (
	"bytes"
	"io"
	"math"
	"testing"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/evrblk/yellowstone-common/honey"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

// The outbox: the adopted and the flushed marks the shard owes the StagingService, kept in the
// reports table until they are acknowledged.

func TestCore_AdoptOwesReports(t *testing.T) {
	t.Run("a new slice owes the adopted mark, with the id 2 * its number", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, stagedKeys(9, 0x10, 0x20), staged(4), stagedKeys(7, 0x30, 0x40))
		require.Equal(t, []reportRow{
			{ID: 2, Kind: adoptedKind, Path: "staging/9", KeyLo: 0x10, KeyHi: 0x20},
			{ID: 4, Kind: adoptedKind, Path: "staging/4", KeyLo: 0, KeyHi: 0xffffffff},
			{ID: 6, Kind: adoptedKind, Path: "staging/7", KeyLo: 0x30, KeyHi: 0x40},
		}, reportRows(t, c, 0), "the id is the number of the slice, not of the object, and a mark is the range of its slice as adopted")
		audit(t, c)
	})

	t.Run("a slice that is skipped owes nothing", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2))
		marks := reportRows(t, c, 0)
		require.EqualValues(t, 1, adoptCount(t, c, 101, staged(2), staged(3), staged(3), staged(1)))
		require.Equal(t, append(marks, owedAdopted(3)), reportRows(t, c, 0), "only the slice that is new")
		audit(t, c)
	})

	t.Run("a slice that is adopted again after its purge owes a mark of its own", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1))
		finalizeThrough(t, c, 200, 1)
		ackReports(t, c, 2, 3)
		runGC(t, c, 300, 0)
		require.Empty(t, reportRows(t, c, 0))

		require.EqualValues(t, 1, adoptCount(t, c, 400, staged(1)))
		require.Equal(t, []reportRow{reportOf(2, adoptedKind, "staging/1", 0, 0xffffffff)}, reportRows(t, c, 0),
			"the adopted mark of slice 2, which is the object 1 again; the acknowledged ones are not owed again")
		finalizeThrough(t, c, 500, 2)
		require.Equal(t, []reportRow{
			reportOf(2, adoptedKind, "staging/1", 0, 0xffffffff),
			reportOf(2, flushedKind, "staging/1", 0, 0xffffffff),
		}, reportRows(t, c, 0))
		audit(t, c)
	})

	t.Run("it is owed before the slice is finalized, and does not wait for it", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2))
		require.Equal(t, outbox([]uint64{1, 2}, nil), reportRows(t, c, 0))
		require.Equal(t, []uint64{1, 2}, listSeqs(t, c, 0), "both are adopted only")
	})

	t.Run("the ids of the two kinds never meet, and list in the order the slices were adopted in", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3))
		finalizeThrough(t, c, 200, 3)
		adoptOK(t, c, 300, staged(4))
		require.Equal(t, []uint64{2, 3, 4, 5, 6, 7, 8}, reportIDs(t, c),
			"the adopted mark of a slice, then its flushed mark, then the next slice's: the ids of the slice n are 2n and 2n+1")
		require.Equal(t, []corepb.ReportKind{adoptedKind, flushedKind, adoptedKind, flushedKind, adoptedKind, flushedKind, adoptedKind},
			kindsOf(reportRows(t, c, 0)))
		audit(t, c)
	})
}

func TestCore_FinalizeOwesReports(t *testing.T) {
	for _, tc := range []struct {
		name  string
		steps func(t *testing.T, c *Core)
		want  []reportRow
	}{
		{
			name: "a slice that is finalized owes the flushed mark, next to the adopted one",
			steps: func(t *testing.T, c *Core) {
				adoptOK(t, c, 100, staged(1))
				require.EqualValues(t, 1, finalizeThrough(t, c, 1000, 1))
			},
			want: []reportRow{owedAdopted(1), owedFlushed(1)},
		},
		{
			name: "a slice that is only adopted owes only the adopted mark",
			steps: func(t *testing.T, c *Core) {
				adoptOK(t, c, 100, staged(1), staged(2), staged(3))
			},
			want: outbox([]uint64{1, 2, 3}, nil),
		},
		{
			name: "a seq that reaches no slice owes nothing new",
			steps: func(t *testing.T, c *Core) {
				adoptOK(t, c, 100, staged(2), staged(3))
				require.EqualValues(t, 0, finalizeThrough(t, c, 1000, 0))
				ackReports(t, c, 2, 4)
			},
			want: nil,
		},
		{
			name: "a request makes a flushed mark for each slice it finalizes, and for no other",
			steps: func(t *testing.T, c *Core) {
				adoptOK(t, c, 100, staged(1), staged(2), staged(3), staged(4))
				require.EqualValues(t, 3, finalizeThrough(t, c, 1000, 3))
			},
			want: outbox([]uint64{1, 2, 3, 4}, []uint64{1, 2, 3}),
		},
		{
			name: "a finalize again owes nothing, and does not bring back a mark that was acknowledged",
			steps: func(t *testing.T, c *Core) {
				adoptOK(t, c, 100, staged(1), staged(2))
				finalizeThrough(t, c, 1000, 2)
				ackReports(t, c, 2, 3, 4)
				require.EqualValues(t, 0, finalizeThrough(t, c, 1001, 2), "a retry")
				require.EqualValues(t, 0, finalizeThrough(t, c, 1002, 1))
				require.EqualValues(t, 0, finalizeThrough(t, c, 1003, 99))
			},
			want: []reportRow{owedFlushed(2)},
		},
		{
			name: "a slice that is finalized, acknowledged and purged is not owed again",
			steps: func(t *testing.T, c *Core) {
				addSlice(t, c, 100)
				finalizeThrough(t, c, 1002, 1)
				ackReports(t, c, 2, 3)
				runGC(t, c, 2000, 0)
				require.Nil(t, sliceRow(t, c, 1))
				require.EqualValues(t, 0, finalizeThrough(t, c, 3000, 1))
			},
			want: nil,
		},
		{
			name: "finalized at time zero is a finalize",
			steps: func(t *testing.T, c *Core) {
				addSlice(t, c, 100)
				require.EqualValues(t, 1, finalizeThrough(t, c, 0, 1))
			},
			want: []reportRow{autoAdopted(1), autoFlushed(1)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCore(t)
			tc.steps(t, c)
			require.Equal(t, tc.want, reportRows(t, c, 0))
			audit(t, c)
		})
	}

	t.Run("the mark is of the slice's own object and key range, as adopted, and not narrowed to the shard", func(t *testing.T) {
		low := newCoreWithBounds(t, 0, 0x7fffffff)
		adoptOK(t, low, 100,
			stagedKeys(1, 0x7ffffff0, 0x80000010), // straddles the upper edge of the shard
			stagedKeys(2, 0x00000010, 0x00000020), // inside
			stagedKeys(3, 0x00000000, 0xffffffff)) // wider than the shard on both sides
		require.Equal(t, []reportRow{
			{ID: 2, Kind: adoptedKind, Path: "staging/1", KeyLo: 0x7ffffff0, KeyHi: 0x80000010},
			{ID: 4, Kind: adoptedKind, Path: "staging/2", KeyLo: 0x10, KeyHi: 0x20},
			{ID: 6, Kind: adoptedKind, Path: "staging/3", KeyLo: 0, KeyHi: 0xffffffff},
		}, reportRows(t, low, 0), "the adopted marks are not narrowed either")

		finalizeThrough(t, low, 8002, 3)
		require.Equal(t, []reportRow{
			{ID: 2, Kind: adoptedKind, Path: "staging/1", KeyLo: 0x7ffffff0, KeyHi: 0x80000010},
			{ID: 3, Kind: flushedKind, Path: "staging/1", KeyLo: 0x7ffffff0, KeyHi: 0x80000010},
			{ID: 4, Kind: adoptedKind, Path: "staging/2", KeyLo: 0x10, KeyHi: 0x20},
			{ID: 5, Kind: flushedKind, Path: "staging/2", KeyLo: 0x10, KeyHi: 0x20},
			{ID: 6, Kind: adoptedKind, Path: "staging/3", KeyLo: 0, KeyHi: 0xffffffff},
			{ID: 7, Kind: flushedKind, Path: "staging/3", KeyLo: 0, KeyHi: 0xffffffff},
		}, reportRows(t, low, 0))
		audit(t, low)
	})

	t.Run("it is owed for each slice that is finalized, and only for those", func(t *testing.T) {
		c := newCore(t)
		for i := 0; i < 5; i++ {
			addSlice(t, c, int64(100+i))
		}
		require.EqualValues(t, 3, finalizeThrough(t, c, 1002, 3))
		require.Equal(t, []reportRow{
			autoAdopted(1), autoFlushed(1), autoAdopted(2), autoFlushed(2), autoAdopted(3), autoFlushed(3),
			autoAdopted(4), autoAdopted(5),
		}, reportRows(t, c, 0))

		require.EqualValues(t, 2, finalizeThrough(t, c, 2002, 5))
		require.Equal(t, []reportRow{
			autoAdopted(1), autoFlushed(1), autoAdopted(2), autoFlushed(2), autoAdopted(3), autoFlushed(3),
			autoAdopted(4), autoFlushed(4), autoAdopted(5), autoFlushed(5),
		}, reportRows(t, c, 0))
		audit(t, c)
	})

	t.Run("a finalize that finalizes nothing owes nothing and brings nothing back", func(t *testing.T) {
		c := newCore(t)
		addSlice(t, c, 100)
		finalizeThrough(t, c, 1002, 1)
		ackReports(t, c, 2, 3)
		require.Empty(t, reportRows(t, c, 0))

		finalizeThrough(t, c, 1003, 1)
		finalizeThrough(t, c, 1004, 99)
		finalizeThrough(t, c, 1005, 0)
		require.Empty(t, reportRows(t, c, 0), "the marks that were acknowledged stay acknowledged")
		audit(t, c)
	})
}

func TestCore_ListReports(t *testing.T) {
	t.Run("in ascending order of id", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3), staged(4), staged(5))
		finalizeThrough(t, c, 1000, 2)
		finalizeThrough(t, c, 1001, 5)
		require.Equal(t, outbox([]uint64{1, 2, 3, 4, 5}, []uint64{1, 2, 3, 4, 5}), reportRows(t, c, 0))
		ids := reportIDs(t, c)
		require.True(t, sortedAscending(ids), "%v", ids)
		require.Equal(t, []uint64{2, 3, 4, 5, 6, 7, 8, 9, 10, 11}, ids)
	})

	t.Run("in ascending order of id whatever the order they became owed in", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2))
		finalizeThrough(t, c, 110, 1)
		adoptOK(t, c, 120, staged(3))
		finalizeThrough(t, c, 130, 3)
		require.Equal(t, []uint64{2, 3, 4, 5, 6, 7}, reportIDs(t, c), "the flushed mark of 1 came before the adopted one of 3, and the ids say it all the same")
	})

	t.Run("a limit", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3), staged(4), staged(6))
		finalizeThrough(t, c, 1000, 6)
		ids := func(limit int32) []uint64 {
			var out []uint64
			for _, r := range reportRows(t, c, limit) {
				out = append(out, r.ID)
			}
			return out
		}
		all := []uint64{2, 3, 4, 5, 6, 7, 8, 9, 10, 11}
		require.Equal(t, all, ids(0), "no limit means the default")
		require.Equal(t, all[:1], ids(1))
		require.Equal(t, all[:2], ids(2))
		require.Equal(t, all[:3], ids(3))
		require.Equal(t, all[:9], ids(9), "as many as there are less one")
		require.Equal(t, all, ids(10), "as many as there are")
		require.Equal(t, all, ids(11))
		require.Equal(t, all, ids(corepb.MaxBatch))
		require.Equal(t, all, ids(-1), "the core takes a limit below zero for none")
	})

	t.Run("the default limit is 1000", func(t *testing.T) {
		c := newCore(t)
		const n = 505
		var slices []*corepb.StagedSlice
		for seq := uint64(1); seq <= n; seq++ {
			slices = append(slices, staged(seq))
		}
		adoptOK(t, c, 100, slices...)
		require.EqualValues(t, n, finalizeThrough(t, c, 1000, n))

		rows := reportRows(t, c, 0)
		require.Len(t, rows, 1000, "the default, of the 1010 that are owed")
		require.EqualValues(t, 2, rows[0].ID)
		require.EqualValues(t, 1001, rows[999].ID)
		require.Len(t, reportRows(t, c, 2*n), 2*n)
		require.Len(t, reportRows(t, c, 10), 10)
	})

	t.Run("a worker works through the reports in order and is done when the list is empty", func(t *testing.T) {
		c := newCore(t)
		for i := 0; i < 7; i++ {
			addSlice(t, c, int64(100+i))
		}
		finalizeThrough(t, c, 1000, 7)
		var seen []uint64
		for round := 0; ; round++ {
			rows := reportRows(t, c, 3)
			if len(rows) == 0 {
				break
			}
			require.Less(t, round, 10, "it must end")
			for _, r := range rows {
				seen = append(seen, r.ID)
				ackReports(t, c, r.ID)
			}
		}
		require.Equal(t, []uint64{2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}, seen)
		require.Zero(t, countReports(t, c))
	})

	t.Run("it is a read: it changes nothing", func(t *testing.T) {
		c := newCore(t)
		addSlice(t, c, 100)
		addSlice(t, c, 110)
		finalizeThrough(t, c, 1002, 1)
		before := dumpReads(t, c)
		rows := countRows(t, c)
		bytesBefore := snapshotBytes(t, c)
		want := []reportRow{autoAdopted(1), autoFlushed(1), autoAdopted(2)}
		for i := 0; i < 3; i++ {
			require.Equal(t, want, reportRows(t, c, 0))
		}
		require.Equal(t, before, dumpReads(t, c))
		require.Equal(t, rows, countRows(t, c))
		require.Equal(t, bytesBefore, snapshotBytes(t, c))
	})
}

// ListReports pages with after_id: the reports with an id above it, in order, as many as the limit.
func TestCore_ListReportsAfter(t *testing.T) {
	// seven marks are owed, in this order, the pairs of one slice next to each other: 2 and 3 are
	// slice 1, 4 and 5 slice 2, 6 and 7 slice 3, and 8 is the adopted mark of slice 4
	setup := func(t *testing.T) *Core {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3), staged(4))
		finalizeThrough(t, c, 200, 3)
		require.Equal(t, []uint64{2, 3, 4, 5, 6, 7, 8}, reportIDs(t, c))
		return c
	}
	ids := func(rows []reportRow) []uint64 {
		var out []uint64
		for _, r := range rows {
			out = append(out, r.ID)
		}
		return out
	}

	t.Run("after 0 is the whole outbox, as ever", func(t *testing.T) {
		c := setup(t)
		require.Equal(t, reportRows(t, c, 0), reportRowsAfter(t, c, 0, 0))
		require.Equal(t, outbox([]uint64{1, 2, 3, 4}, []uint64{1, 2, 3}), reportRowsAfter(t, c, 0, 0))
		require.Equal(t, []uint64{2, 3}, ids(reportRowsAfter(t, c, 0, 2)), "and the limit is the limit")
	})

	t.Run("a page starts above after_id, whether or not after_id is a report that is owed", func(t *testing.T) {
		c := setup(t)
		for after, want := range map[uint64][]uint64{
			1: {2, 3, 4, 5, 6, 7, 8},
			2: {3, 4, 5, 6, 7, 8},
			3: {4, 5, 6, 7, 8},
			5: {6, 7, 8},
			7: {8},
			8: nil,
			9: nil,
		} {
			require.Equal(t, want, ids(reportRowsAfter(t, c, after, 0)), "after %d", after)
		}
	})

	t.Run("after_id past the last id, or at it, is an empty page, whatever the limit", func(t *testing.T) {
		c := setup(t)
		for _, after := range []uint64{8, 9, 100, 1 << 40, math.MaxUint64 - 1, math.MaxUint64} {
			for _, limit := range []int32{0, 1, 5, corepb.MaxBatch} {
				require.Empty(t, reportRowsAfter(t, c, after, limit), "after %d, limit %d", after, limit)
			}
		}
		require.Len(t, reportRows(t, c, 0), 7, "and nothing was changed")
	})

	t.Run("pages of any size, which end inside the pair of a slice and in between, add up to the outbox", func(t *testing.T) {
		c := setup(t)
		all := reportRows(t, c, 0)
		for size := int32(1); size <= 9; size++ {
			require.Equal(t, all, reportRowsPaged(t, c, size), "pages of %d", size)
		}

		// the boundaries: a page of 1 or 3 ends after the adopted mark of a slice, with the flushed one next
		require.Equal(t, []uint64{2}, ids(reportRowsAfter(t, c, 0, 1)))
		require.Equal(t, []uint64{3}, ids(reportRowsAfter(t, c, 2, 1)), "the flushed mark of slice 1, which a page of 1 got to by the adopted one")
		require.Equal(t, []uint64{4, 5}, ids(reportRowsAfter(t, c, 3, 2)), "a page that starts in the middle of a pair, and ends at the end of the next")
		require.Equal(t, []uint64{5, 6}, ids(reportRowsAfter(t, c, 4, 2)), "one that starts at the flushed mark of 2, and ends at the adopted mark of 3")
		require.Equal(t, []uint64{2, 3, 4}, ids(reportRowsAfter(t, c, 0, 3)))
		require.Equal(t, []uint64{5, 6, 7}, ids(reportRowsAfter(t, c, 4, 3)))
		require.Equal(t, []uint64{8}, ids(reportRowsAfter(t, c, 7, 3)))
		require.Equal(t, []reportRow{owedFlushed(1)}, reportRowsAfter(t, c, 2, 1), "a page carries the whole report")
	})

	t.Run("the default limit is 1000 after an id too", func(t *testing.T) {
		c := newCore(t)
		const n = 1100
		var slices []*corepb.StagedSlice
		for seq := uint64(1); seq <= n; seq++ {
			slices = append(slices, staged(seq))
		}
		adoptOK(t, c, 100, slices...)
		page := reportRowsAfter(t, c, 10, 0)
		require.Len(t, page, 1000, "of the 1094 that are above 10")
		require.EqualValues(t, 12, page[0].ID)
		require.EqualValues(t, 12+2*999, page[999].ID)
		require.Len(t, reportRowsAfter(t, c, 10, 5), 5)
		require.Len(t, reportRowsAfter(t, c, 10, -1), 1000, "a negative limit is no limit")
		require.Len(t, reportRowsAfter(t, c, 2*n-10, 0), 5, "and the last page is what is left")
	})

	t.Run("an acknowledged report is skipped, wherever the page starts", func(t *testing.T) {
		c := setup(t)
		ackReports(t, c, 3, 4, 7) // F1, A2, F3
		require.Equal(t, []uint64{2, 5, 6, 8}, reportIDs(t, c))
		require.Equal(t, []uint64{5, 6, 8}, ids(reportRowsAfter(t, c, 2, 0)), "after 2: 3 and 4 are gone")
		require.Equal(t, []uint64{5, 6}, ids(reportRowsAfter(t, c, 3, 2)), "after 3, which is not owed any more")
		require.Equal(t, []uint64{6, 8}, ids(reportRowsAfter(t, c, 5, 5)))
		require.Equal(t, []uint64{8}, ids(reportRowsAfter(t, c, 6, 5)), "7 is acknowledged")
		require.Equal(t, []uint64{2, 5, 6, 8}, reportIDsPaged(t, c, 1))
		ackReports(t, c, 2, 5, 6, 8)
		require.Empty(t, reportRowsAfter(t, c, 0, 0))
		require.Empty(t, reportRowsAfter(t, c, 1, 0))
	})

	t.Run("a page after a purge: the marks of purged slices are listed, and the new ones come after", func(t *testing.T) {
		c := setup(t)
		require.EqualValues(t, 3, runGC(t, c, 300, 0).PurgedSlices, "slices 1 to 3")
		require.Equal(t, []uint64{4}, allSeqs(t, c))
		require.Equal(t, []uint64{4, 5, 6, 7, 8}, ids(reportRowsAfter(t, c, 3, 0)), "the marks of slices that are gone are owed, and are paged like any")
		require.Equal(t, []uint64{5, 6}, ids(reportRowsAfter(t, c, 4, 2)))
		require.EqualValues(t, 0, adoptCount(t, c, 350, staged(1)), "their objects are known while they are owed")

		// an object of a purged slice comes again, its marks being delivered: a new slice, a new number, an id above the rest
		ackReports(t, c, 2, 3)
		adoptOK(t, c, 400, staged(1))
		require.EqualValues(t, 5, seqOfPath(t, c, object(1)))
		require.Equal(t, []uint64{10}, ids(reportRowsAfter(t, c, 8, 0)))
		require.Equal(t, []uint64{8, 10}, ids(reportRowsAfter(t, c, 7, 0)))
		require.Equal(t, []uint64{4, 5, 6, 7, 8, 10}, reportIDsPaged(t, c, 3))
		audit(t, c)
	})

	t.Run("a mark that becomes owed behind the cursor is not on the next page, and is on the next pass", func(t *testing.T) {
		c := setup(t)
		first := reportRowsAfter(t, c, 0, 5)
		require.Equal(t, []uint64{2, 3, 4, 5, 6}, ids(first))
		require.EqualValues(t, 1, finalizeThrough(t, c, 300, 4), "slice 4 is flushed while the worker pages: its flushed mark is 9, above the cursor")
		adoptOK(t, c, 310, staged(5)) // and a new slice: 10
		second := reportRowsAfter(t, c, first[len(first)-1].ID, 5)
		require.Equal(t, []uint64{7, 8, 9, 10}, ids(second), "the page goes on from the cursor, and sees what came after it")
		ackReports(t, c, 2, 3, 4, 5, 6, 7, 8, 9, 10)
		require.Empty(t, reportRowsAfter(t, c, 0, 0))

		// a mark that comes behind the cursor of a worker that has paged past: the next pass from 0 finds it
		c2 := newCore(t)
		adoptOK(t, c2, 100, staged(1), staged(2))
		cursor := reportRowsAfter(t, c2, 0, 0)[1].ID // the adopted mark of 2, which is the end of the outbox
		require.EqualValues(t, 4, cursor)
		finalizeThrough(t, c2, 200, 1) // the flushed mark of 1, id 3: below the cursor
		require.Empty(t, reportRowsAfter(t, c2, cursor, 0), "a page that starts at the cursor does not see it")
		require.Equal(t, []uint64{2, 3, 4}, reportIDs(t, c2), "and the next pass does")
	})

	t.Run("it is a read: it changes nothing, and moves no clock", func(t *testing.T) {
		c := setup(t)
		before := dumpReads(t, c)
		bytesBefore := snapshotBytes(t, c)
		r, err := c.ListReports(&coreapis.ListReportsRequest{Now: 99999, Payload: &corepb.ListReportsRequest{AfterId: 3, Limit: 2}}, nil)
		require.NoError(t, err)
		require.Len(t, r.Payload.Reports, 2)
		require.Equal(t, before, dumpReads(t, c))
		require.Equal(t, bytesBefore, snapshotBytes(t, c))
	})

	t.Run("after a restore", func(t *testing.T) {
		c := setup(t)
		ackReports(t, c, 3)
		b := newCore(t)
		snapshotInto(t, c, b)
		for after := uint64(0); after <= 9; after++ {
			require.Equal(t, reportRowsAfter(t, c, after, 2), reportRowsAfter(t, b, after, 2), "after %d", after)
		}
	})
}

// reportIDsPaged is every id that is owed, read in pages of the given size.
func reportIDsPaged(t *testing.T, c *Core, size int32) []uint64 {
	t.Helper()
	var out []uint64
	for _, r := range reportRowsPaged(t, c, size) {
		out = append(out, r.ID)
	}
	return out
}

// The table starts its page at the key after the id, and takes the limit after that.
func TestReportsTable_ListAfter(t *testing.T) {
	badgerStore := newStore(t)
	table := newReportsTable(replicaPrefix)
	txn := badgerStore.Update()
	defer txn.Discard()
	for _, id := range []uint64{2, 3, 6, 7, 40, 1 << 33} {
		kind := adoptedKind
		if id%2 == 1 {
			kind = flushedKind
		}
		require.NoError(t, table.save(txn, &corepb.Report{Id: id, Kind: kind, Path: "p"}))
	}
	idsAfter := func(after uint64, limit int) []uint64 {
		reports, err := table.ListAfter(txn, after, limit)
		require.NoError(t, err)
		var out []uint64
		for _, r := range reports {
			out = append(out, r.Id)
		}
		return out
	}
	require.Equal(t, []uint64{2, 3, 6, 7, 40, 1 << 33}, idsAfter(0, 100))
	require.Equal(t, []uint64{3, 6, 7, 40, 1 << 33}, idsAfter(2, 100), "above, not at")
	require.Equal(t, []uint64{3, 6}, idsAfter(2, 2), "the limit is of what is above the id")
	require.Equal(t, []uint64{6, 7}, idsAfter(3, 2))
	require.Equal(t, []uint64{6, 7}, idsAfter(4, 2))
	require.Equal(t, []uint64{40}, idsAfter(7, 1))
	require.Equal(t, []uint64{1 << 33}, idsAfter(40, 100))
	require.Empty(t, idsAfter(1<<33, 100))
	require.Empty(t, idsAfter(math.MaxUint64, 100), "and there is no id above the last number, nor one that wraps around to the first")
	require.Empty(t, idsAfter(0, 0))
	require.Empty(t, idsAfter(0, -1))
	require.Empty(t, idsAfter(5, 0))

	// the scan starts at the key after the id: what is before it is not read, not even to be skipped. A
	// row that no report can be made of, below the id, does not stop a page above it, and does stop one
	// that starts at it
	require.NoError(t, txn.Set(utils.ConcatBytes(table.table.TableId(), reportKey(4)), []byte{0xff, 0xff, 0xff}))
	require.Equal(t, []uint64{6, 7}, idsAfter(5, 2), "a page that starts above the damaged row")
	require.Equal(t, []uint64{6, 7}, idsAfter(4, 2), "or at it")
	_, err := table.ListAfter(txn, 3, 2)
	require.Error(t, err, "and one that starts below it reads it")
}

func TestCore_AckReports(t *testing.T) {
	// four slices: all adopted, so they owe the adopted mark (the ids 2, 4, 6 and 8), and 1, 2 and 3
	// are flushed and owe the flushed mark (3, 5 and 7); 4 owes no flushed mark
	setup := func(t *testing.T) *Core {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3), staged(4))
		finalizeThrough(t, c, 8002, 3)
		require.Equal(t, outbox([]uint64{1, 2, 3, 4}, []uint64{1, 2, 3}), reportRows(t, c, 0))
		return c
	}
	initial := outbox([]uint64{1, 2, 3, 4}, []uint64{1, 2, 3})
	without := func(ids ...uint64) []reportRow {
		var out []reportRow
	rows:
		for _, r := range initial {
			for _, id := range ids {
				if r.ID == id {
					continue rows
				}
			}
			out = append(out, r)
		}
		return out
	}

	for _, tc := range []struct {
		name string
		ids  []uint64
		want []reportRow
	}{
		{"one report", []uint64{4}, without(4)},
		{"several reports in one request", []uint64{7, 2}, without(2, 7)},
		{"the same id twice in a request", []uint64{7, 7}, without(7)},
		{"the adopted mark of a slice leaves its flushed one", []uint64{4}, without(4)},
		{"the flushed mark of a slice leaves its adopted one", []uint64{5}, without(5)},
		{"the flushed mark of a slice that is not finalized is not owed, and is ignored", []uint64{9}, initial},
		{"an id nobody owes", []uint64{99}, initial},
		{"an id that never existed, and zero and one", []uint64{0, 1, 1 << 63}, initial},
		{"no ids", nil, initial},
		{"marks and ids that are not owed together", []uint64{99, 4, 9, 0}, without(4)},
		{"both kinds of a slice", []uint64{6, 7}, without(6, 7)},
		{"everything", []uint64{2, 3, 4, 5, 6, 7, 8, 9}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := setup(t)
			ackReports(t, c, tc.ids...)
			require.Equal(t, tc.want, reportRows(t, c, 0))
			audit(t, c)

			// idempotent: the same request again changes nothing
			state := dumpReads(t, c)
			rows := countRows(t, c)
			ackReports(t, c, tc.ids...)
			require.Equal(t, tc.want, reportRows(t, c, 0))
			require.Equal(t, state, dumpReads(t, c))
			require.Equal(t, rows, countRows(t, c))
		})
	}

	t.Run("acknowledging one kind of a slice leaves the other, each way, and the slice", func(t *testing.T) {
		c := setup(t)
		ackReports(t, c, 2) // the adopted mark of slice 1
		require.Equal(t, []reportRow{owedFlushed(1)}, onlySlice(reportRows(t, c, 0), 1))
		ackReports(t, c, 3) // and then its flushed one
		require.Empty(t, onlySlice(reportRows(t, c, 0), 1))

		ackReports(t, c, 5) // the flushed mark of slice 2 first
		require.Equal(t, []reportRow{owedAdopted(2)}, onlySlice(reportRows(t, c, 0), 2))
		require.NotNil(t, sliceRow(t, c, 2), "the slice is not touched")
		audit(t, c)
	})

	t.Run("it clears the reports and nothing else", func(t *testing.T) {
		c := setup(t)
		slicesBefore := sliceStates(t, c)
		listBefore := listSeqs(t, c, 0)
		last := progress(t, c).LastSeq
		ackReports(t, c, 2, 3, 4, 5, 6, 7, 8, 9)
		require.Empty(t, reportRows(t, c, 0))
		require.Equal(t, slicesBefore, sliceStates(t, c))
		require.Equal(t, listBefore, listSeqs(t, c, 0))
		require.Equal(t, last, progress(t, c).LastSeq)
		require.Equal(t, []string{"staging/1", "staging/2", "staging/3", "staging/4"}, pathIndex(t, c), "and the path index: an acknowledged mark does not make the object new")
		require.EqualValues(t, 0, adoptCount(t, c, 9000, staged(1), staged(4)))
		require.Zero(t, countReports(t, c))
		audit(t, c)
	})

	t.Run("a report that became owed after the list was read is not cleared", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2))
		finalizeThrough(t, c, 1000, 1)

		// the worker reads what is owed ...
		read := reportRows(t, c, 0)
		require.Equal(t, outbox([]uint64{1, 2}, []uint64{1}), read)
		// ... while it delivers the marks, the next slice is flushed ...
		finalizeThrough(t, c, 1002, 2)
		require.Equal(t, outbox([]uint64{1, 2}, []uint64{1, 2}), reportRows(t, c, 0))
		// ... and acknowledges what it read
		var ids []uint64
		for _, r := range read {
			ids = append(ids, r.ID)
		}
		ackReports(t, c, ids...)
		require.Equal(t, []reportRow{owedFlushed(2)}, reportRows(t, c, 0), "the flushed mark of slice 2 is still owed")

		// the next round reads it, delivers it, and is done
		read = reportRows(t, c, 0)
		ackReports(t, c, read[0].ID)
		require.Empty(t, reportRows(t, c, 0))
		audit(t, c)
	})

	t.Run("a mark acknowledged before it is owed does not cancel it", func(t *testing.T) {
		c := newCore(t)
		addSlice(t, c, 100)
		ackReports(t, c, 3) // the flushed mark of a slice that is not finalized
		require.Equal(t, []reportRow{autoAdopted(1)}, reportRows(t, c, 0))
		finalizeThrough(t, c, 1002, 1)
		require.Equal(t, []reportRow{autoAdopted(1), autoFlushed(1)}, reportRows(t, c, 0))
		ackReports(t, c, 4) // the adopted mark of a slice that does not exist yet
		addSlice(t, c, 1100)
		require.Equal(t, []reportRow{autoAdopted(1), autoFlushed(1), autoAdopted(2)}, reportRows(t, c, 0))
		audit(t, c)
	})

	t.Run("the marks of a slice that is purged are acknowledged as any", func(t *testing.T) {
		c := newCore(t)
		addSlice(t, c, 100)
		finalizeThrough(t, c, 1002, 1)
		runGC(t, c, 5000, 0)
		require.Nil(t, sliceRow(t, c, 1))
		require.Equal(t, []reportRow{autoAdopted(1), autoFlushed(1)}, reportRows(t, c, 0))
		ackReports(t, c, 2)
		require.Equal(t, []reportRow{autoFlushed(1)}, reportRows(t, c, 0))
		ackReports(t, c, 3)
		require.Empty(t, reportRows(t, c, 0))
		require.Zero(t, countReports(t, c), "and no row is left")
	})
}

// A slice that is purged while a mark for it is still owed keeps its object known: the StagingService
// has not heard of the adoption or the flush, so it still lists the object, and an object that the core
// forgot would be adopted again as a new slice, which could never be downloaded once the marks of the old
// one let the object be deleted. The object is new again when the slice is gone and neither of its marks
// is owed, whichever of the purge and the last acknowledgement comes last.
func TestCore_PurgedSliceKeepsItsObjectWhileAMarkIsOwed(t *testing.T) {
	// two slices; slice 1 is finalized and purged; the marks of slice 1 that are owed are the ones named
	setup := func(t *testing.T, acked ...uint64) *Core {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2))
		require.EqualValues(t, 1, finalizeThrough(t, c, 200, 1))
		if len(acked) > 0 {
			ackReports(t, c, acked...)
		}
		require.EqualValues(t, 1, runGC(t, c, 300, 0).PurgedSlices)
		require.Nil(t, sliceRow(t, c, 1))
		return c
	}

	t.Run("an adopted mark owed: the object is skipped, and the numbering does not move", func(t *testing.T) {
		c := setup(t, 3) // the flushed mark is delivered, the adopted one is not
		require.Equal(t, []string{"staging/1", "staging/2"}, pathIndex(t, c), "the purged slice's object is still known")
		require.EqualValues(t, 1, adoptCount(t, c, 400, staged(1), staged(3), staged(1)))
		require.EqualValues(t, 3, seqOfPath(t, c, object(3)), "the object that is new is number 3: the skipped one took no number")
		requireLastSeq(t, c, 3)
		require.Equal(t, []reportRow{owedAdopted(1), owedAdopted(2), owedAdopted(3)}, reportRows(t, c, 0), "and owes nothing new")
		require.Equal(t, []uint64{2, 3}, allSeqs(t, c))
		audit(t, c)

		// delivered: the object is new again, and gets a number of its own
		ackReports(t, c, 2)
		require.Equal(t, []string{"staging/2", "staging/3"}, pathIndex(t, c), "the last mark is acknowledged and the slice is gone")
		require.EqualValues(t, 1, adoptCount(t, c, 500, staged(1)))
		require.EqualValues(t, 4, seqOfPath(t, c, object(1)), "a new number, not the old one")
		requireLastSeq(t, c, 4)
		audit(t, c)
	})

	t.Run("a flushed mark owed: the same", func(t *testing.T) {
		c := setup(t, 2) // the adopted mark is delivered, the flushed one is not
		require.Equal(t, []reportRow{owedFlushed(1), owedAdopted(2)}, reportRows(t, c, 0))
		require.EqualValues(t, 0, adoptCount(t, c, 400, staged(1)))
		requireLastSeq(t, c, 2)
		ackReports(t, c, 3)
		require.Equal(t, []string{"staging/2"}, pathIndex(t, c))
		require.EqualValues(t, 1, adoptCount(t, c, 500, staged(1)))
		require.EqualValues(t, 3, seqOfPath(t, c, object(1)))
		audit(t, c)
	})

	t.Run("both marks owed: the entry stays until the second is acknowledged, in either order", func(t *testing.T) {
		for name, order := range map[string][]uint64{"adopted first": {2, 3}, "flushed first": {3, 2}} {
			t.Run(name, func(t *testing.T) {
				c := setup(t)
				require.Equal(t, []string{"staging/1", "staging/2"}, pathIndex(t, c))
				ackReports(t, c, order[0])
				require.Equal(t, []string{"staging/1", "staging/2"}, pathIndex(t, c), "one mark is acknowledged, the other is owed")
				require.EqualValues(t, 0, adoptCount(t, c, 400, staged(1)))
				requireLastSeq(t, c, 2)
				audit(t, c)
				ackReports(t, c, order[1])
				require.Equal(t, []string{"staging/2"}, pathIndex(t, c))
				require.EqualValues(t, 1, adoptCount(t, c, 500, staged(1)))
				require.EqualValues(t, 3, seqOfPath(t, c, object(1)))
				audit(t, c)
			})
		}
	})

	t.Run("both marks in one request, and the same one twice", func(t *testing.T) {
		c := setup(t)
		ackReports(t, c, 3, 3, 3)
		require.Equal(t, []string{"staging/1", "staging/2"}, pathIndex(t, c), "the same mark twice is one mark")
		ackReports(t, c, 2, 3, 2)
		require.Equal(t, []string{"staging/2"}, pathIndex(t, c))
		audit(t, c)
		c = setup(t)
		ackReports(t, c, 2, 3)
		require.Equal(t, []string{"staging/2"}, pathIndex(t, c))
	})

	t.Run("no mark owed: the purge forgets the object at once", func(t *testing.T) {
		c := setup(t, 2, 3)
		require.Equal(t, []string{"staging/2"}, pathIndex(t, c))
		require.EqualValues(t, 1, adoptCount(t, c, 400, staged(1)))
		require.EqualValues(t, 3, seqOfPath(t, c, object(1)))
		audit(t, c)
	})

	t.Run("the marks of a slice that is not purged do not let its object go", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1))
		finalizeThrough(t, c, 200, 1)
		ackReports(t, c, 2, 3)
		require.Equal(t, []string{"staging/1"}, pathIndex(t, c), "the slice is there")
		require.EqualValues(t, 0, adoptCount(t, c, 300, staged(1)))
		require.EqualValues(t, 1, runGC(t, c, 400, 0).PurgedSlices)
		require.Empty(t, pathIndex(t, c), "and when it is purged, with nothing owed, the object goes at once")
		require.EqualValues(t, 1, adoptCount(t, c, 500, staged(1)))
		require.EqualValues(t, 2, seqOfPath(t, c, object(1)))
		audit(t, c)
	})

	t.Run("an acknowledgement of nothing, or of another slice's mark, lets nothing go", func(t *testing.T) {
		c := setup(t, 3)
		ackReports(t, c, 3, 99, 7, 0, 5) // 3 is acknowledged already; 99 and 7 are nobody's; 5 is slice 2's flushed mark, which is not owed
		require.Equal(t, []string{"staging/1", "staging/2"}, pathIndex(t, c), "the mark of slice 1 is owed still")
		ackReports(t, c, 4) // the adopted mark of slice 2, which is there
		require.Equal(t, []string{"staging/1", "staging/2"}, pathIndex(t, c), "and slice 2 is there")
		require.EqualValues(t, 0, adoptCount(t, c, 400, staged(1), staged(2)))
		audit(t, c)
	})

	t.Run("an entry that belongs to another slice is left alone", func(t *testing.T) {
		// a state that nothing makes (an object is known by one slice at a time), to see that the
		// acknowledgement does not take what is not its slice's
		c := newCore(t)
		txn := c.badgerStore.Store().Update()
		require.NoError(t, c.reports.save(txn, &corepb.Report{Id: 2, Kind: adoptedKind, Path: "x", KeyHi: 1}))
		require.NoError(t, c.slices.RememberPath(txn, "x", 9))
		require.NoError(t, txn.Commit())
		ackReports(t, c, 2)
		require.Equal(t, []string{"x"}, pathIndex(t, c), "the entry is slice 9's")
		require.EqualValues(t, 9, seqOfPath(t, c, "x"))
		require.Empty(t, reportRows(t, c, 0))
	})

	t.Run("ForgetPath leaves the entry of another slice alone", func(t *testing.T) {
		table := newSlicesTable(replicaPrefix)
		badgerStore := newStore(t)
		txn := badgerStore.Update()
		defer txn.Discard()
		require.NoError(t, table.RememberPath(txn, "x", 9))
		require.NoError(t, table.ForgetPath(txn, "x", 1))
		seq, found, err := table.SeqByPath(txn, "x")
		require.NoError(t, err)
		require.True(t, found)
		require.EqualValues(t, 9, seq)
	})

	t.Run("a purge sees the marks as they are when it runs", func(t *testing.T) {
		// two slices purged by one GC: one has a mark owed, the other has none
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3))
		finalizeThrough(t, c, 200, 2)
		ackReports(t, c, 4, 5)
		require.EqualValues(t, 2, runGC(t, c, 300, 0).PurgedSlices)
		require.Equal(t, []string{"staging/1", "staging/3"}, pathIndex(t, c), "1 is purged and owes its marks; 2 is purged and owes none; 3 is there")
		audit(t, c)
	})

	t.Run("a mark that is acknowledged and a purge that follows, and the other way round, end in the same place", func(t *testing.T) {
		purgeFirst := setup(t)
		ackReports(t, purgeFirst, 2, 3)
		ackFirst := newCore(t)
		adoptOK(t, ackFirst, 100, staged(1), staged(2))
		finalizeThrough(t, ackFirst, 200, 1)
		ackReports(t, ackFirst, 2, 3)
		runGC(t, ackFirst, 300, 0)
		require.Equal(t, snapshotBytes(t, purgeFirst), snapshotBytes(t, ackFirst), "the state is the same")
		require.Equal(t, dumpState(t, purgeFirst), dumpState(t, ackFirst), "indexes included")
	})
}

func TestCore_RunGCLeavesTheReports(t *testing.T) {
	t.Run("purging a slice leaves its reports, both kinds", func(t *testing.T) {
		c := newCore(t)
		addSlice(t, c, 100)
		addSlice(t, c, 100)
		finalizeThrough(t, c, 1002, 1)
		want := []reportRow{autoAdopted(1), autoFlushed(1), autoAdopted(2)}
		require.Equal(t, want, reportRows(t, c, 0))

		require.EqualValues(t, 1, runGC(t, c, 1002, 0).PurgedSlices)
		require.Nil(t, sliceRow(t, c, 1), "the slice is gone")
		require.Equal(t, want, reportRows(t, c, 0), "its reports are not")
		audit(t, c)
	})

	t.Run("the reports of a slice that is purged survive, however many times GC runs, until they are acknowledged", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3))
		finalizeThrough(t, c, 2002, 2)
		want := outbox([]uint64{1, 2, 3}, []uint64{1, 2})

		for i := 0; i < 3; i++ {
			runGC(t, c, 10_000+int64(i), 0)
			require.Equal(t, want, reportRows(t, c, 0))
		}
		require.Equal(t, []uint64{3}, allSeqs(t, c), "slices 1 and 2 are purged, slice 3 is only adopted")

		ackReports(t, c, 2, 3)
		runGC(t, c, 20_000, 0)
		require.Equal(t, outbox([]uint64{2, 3}, []uint64{2}), reportRows(t, c, 0))
		ackReports(t, c, 4, 5, 6)
		require.Empty(t, reportRows(t, c, 0))
		audit(t, c)
	})

	t.Run("the retain period is for the slices, the reports are not on a clock", func(t *testing.T) {
		c := newCore(t)
		addSlice(t, c, 100)
		finalizeThrough(t, c, 1002, 1)
		const retain = 60_000_000_000
		require.EqualValues(t, 0, runGC(t, c, 1002+retain-1, retain).PurgedSlices)
		require.EqualValues(t, 1, runGC(t, c, 1002+retain, retain).PurgedSlices)
		runGC(t, c, 1002+int64(1000*retain), retain)
		require.Equal(t, []reportRow{autoAdopted(1), autoFlushed(1)}, reportRows(t, c, 0))
	})

	t.Run("a slice that is not finalized is not purged, and owes only the adopted mark", func(t *testing.T) {
		c := newCore(t)
		addSlice(t, c, 100)
		runGC(t, c, 1_000_000, 0)
		require.NotNil(t, sliceRow(t, c, 1))
		require.Equal(t, []reportRow{autoAdopted(1)}, reportRows(t, c, 0))
	})
}

// ---------------------------------------------------------------- restore

func TestCore_RestoreKeepsTheReports(t *testing.T) {
	// reports of every kind: of a slice that is there, and of one that is gone; marks that are
	// acknowledged, and slices that owe no flushed mark
	parent := newCore(t)
	adoptOK(t, parent, 100, staged(1), staged(2), staged(3), staged(4), staged(5), staged(6), staged(7))
	finalizeThrough(t, parent, 5000, 1)
	require.EqualValues(t, 1, runGC(t, parent, 5000, 0).PurgedSlices, "slice 1")
	finalizeThrough(t, parent, 7000, 4)
	ackReports(t, parent, 4, 5) // both marks of slice 2
	ackReports(t, parent, 6)    // and the adopted mark of 3
	addSlice(t, parent, 100)
	want := []reportRow{
		owedAdopted(1), owedFlushed(1), owedFlushed(3), owedAdopted(4), owedFlushed(4),
		owedAdopted(5), owedAdopted(6), owedAdopted(7), autoAdopted(8),
	}
	require.Equal(t, want, reportRows(t, parent, 0))
	require.Nil(t, sliceRow(t, parent, 1), "the slice of the reports 2 and 3 was purged")
	audit(t, parent)

	child := newCore(t)
	snapshotInto(t, parent, child)
	audit(t, child)
	require.Equal(t, want, reportRows(t, child, 0), "every report comes back")
	require.Equal(t, dumpReads(t, parent), dumpReads(t, child))
	require.Equal(t, snapshotBytes(t, parent), snapshotBytes(t, child))
	require.Equal(t, countRows(t, parent), countRows(t, child))

	// and it goes on: the restored core owes what the parent would, and acknowledges the same
	require.EqualValues(t, 2, finalizeThrough(t, child, 9000, 6))
	ackReports(t, child, 3, 7, 2)
	require.Equal(t, []reportRow{
		owedAdopted(4), owedFlushed(4), owedAdopted(5), owedFlushed(5), owedAdopted(6), owedFlushed(6), owedAdopted(7), autoAdopted(8),
	}, reportRows(t, child, 0))
	audit(t, child)
	require.Equal(t, want, reportRows(t, parent, 0), "the parent is not touched")

	// a core that was full of reports of its own has none of them afterwards
	other := newCore(t)
	addSlice(t, other, 100)
	finalizeThrough(t, other, 1000, 1)
	require.Len(t, reportRows(t, other, 0), 2)
	snapshotInto(t, parent, other)
	require.Equal(t, want, reportRows(t, other, 0), "restore replaces: the old reports are gone, only the restored ones are")
}

func TestCore_RestoreKeepsReportsByTheirKeyRangeWhole(t *testing.T) {
	// slices at ranges around a child that owns [0x10, 0x2f]; slices 1 to 8 are flushed and
	// purged, so what is left of them is the reports alone
	ranges := [][2]uint32{
		{0x00000000, 0x0000000f}, // 1: below
		{0x00000000, 0x0000001f}, // 2: ends inside, past the lower edge
		{0x00000010, 0x0000001f}, // 3: starts at the lower edge
		{0x00000015, 0x00000018}, // 4: inside
		{0x00000020, 0x0000002f}, // 5: ends at the upper edge
		{0x0000002f, 0x00000030}, // 6: starts at the upper edge, ends outside
		{0x00000030, 0x00000040}, // 7: above
		{0x00000000, 0xffffffff}, // 8: covers everything
		{0x00000005, 0x00000030}, // 9: covers the whole child and more, slice still there
		{0x0000000a, 0x0000000f}, // 10: below, slice still there
	}
	parent := newCore(t)
	for i, r := range ranges {
		seq := addSliceKeys(t, parent, int64(100+i), r[0], r[1])
		require.EqualValues(t, i+1, seq)
	}
	require.EqualValues(t, 8, finalizeThrough(t, parent, 6002, 8))
	require.EqualValues(t, 8, runGC(t, parent, 6002, 0).PurgedSlices)
	require.EqualValues(t, 2, finalizeThrough(t, parent, 6003, 10))
	ackReports(t, parent, 14, 15) // 7: both delivered, and its slice is gone
	parentRows := reportRows(t, parent, 0)
	require.Len(t, parentRows, 18, "an adopted and a flushed mark for each of the ten slices, less the two that were acknowledged")

	kept := map[uint64]bool{2: true, 3: true, 4: true, 5: true, 6: true, 8: true, 9: true}
	var want []reportRow
	for _, r := range parentRows {
		if kept[r.ID/2] {
			want = append(want, r)
		}
	}
	require.Len(t, want, 14)

	child := newCoreOn(t, newStore(t), replicaPrefix, 0x10, 0x2f)
	snapshotInto(t, parent, child)
	require.Equal(t, want, reportRows(t, child, 0), "a report whose range touches the bounds is kept as it is, whatever its slice, and the others are not")
	for _, r := range reportRows(t, child, 0) {
		require.Equal(t, ranges[r.ID/2-1], [2]uint32{r.KeyLo, r.KeyHi}, "report %d is not clipped to the shard", r.ID)
		require.Equal(t, autoPath(r.ID/2), r.Path, "and has the object of its slice")
	}
	audit(t, child)

	// the same by the edges: a shard that ends where one report starts, and one that starts after it
	for _, tc := range []struct {
		lower, upper uint32
		seqs         []uint64
	}{
		{0x00, 0x04, []uint64{1, 2, 8}},
		{0x0f, 0x0f, []uint64{1, 2, 8, 9, 10}},
		{0x30, 0x30, []uint64{6, 8, 9}},
		{0x31, 0x40, []uint64{8}},
		{0x41, 0xffff, []uint64{8}},
	} {
		edge := newCoreOn(t, newStore(t), replicaPrefix, cluster.ShardKey(tc.lower), cluster.ShardKey(tc.upper))
		snapshotInto(t, parent, edge)
		var got []uint64
		for _, r := range reportRows(t, edge, 0) {
			if len(got) == 0 || got[len(got)-1] != r.ID/2 {
				got = append(got, r.ID/2)
			}
		}
		require.Equal(t, tc.seqs, got, "[%#x, %#x]", tc.lower, tc.upper)
	}
}

func TestCore_RestoreRefusesBadReports(t *testing.T) {
	badgerStore := newStore(t)
	table := newReportsTable(replicaPrefix)
	bounds := honey.ShardRange{Lower: 0, Upper: full}
	txn := badgerStore.Update()
	defer txn.Discard()

	marshal := func(r *corepb.Report) []byte {
		b, err := r.MarshalBinary()
		require.NoError(t, err)
		return b
	}
	key := utils.Uint64ToBytes
	good := &corepb.Report{Id: 2, Kind: adoptedKind, Path: "p", KeyLo: 1, KeyHi: 2}

	kept, err := table.RestoreEntity(txn, key(2), marshal(good), bounds)
	require.NoError(t, err)
	require.True(t, kept)
	kept, err = table.RestoreEntity(txn, key(3), marshal(&corepb.Report{Id: 3, Kind: flushedKind, Path: "p", KeyLo: 5, KeyHi: 5}), bounds)
	require.NoError(t, err, "one key, and the flushed kind")
	require.True(t, kept)
	kept, err = table.RestoreEntity(txn, key(4), marshal(&corepb.Report{Id: 4, Kind: adoptedKind, Path: "q", KeyHi: 0xffffffff}), bounds)
	require.NoError(t, err)
	require.True(t, kept)

	for _, tc := range []struct {
		name  string
		key   []byte
		value []byte
	}{
		{"a report under another report's key", key(4), marshal(good)},
		{"a report under a short key", []byte{2}, marshal(good)},
		{"a report under no key", nil, marshal(good)},
		{"a report under a long key", append(key(2), 0), marshal(good)},
		{"id zero", key(0), marshal(&corepb.Report{Id: 0, Kind: adoptedKind, Path: "p", KeyLo: 1, KeyHi: 2})},
		{"id one, which would be the flushed mark of slice 0", key(1), marshal(&corepb.Report{Id: 1, Kind: flushedKind, Path: "p", KeyLo: 1, KeyHi: 2})},
		{"no kind", key(6), marshal(&corepb.Report{Id: 6, Path: "p", KeyLo: 1, KeyHi: 2})},
		{"an unknown kind", key(6), marshal(&corepb.Report{Id: 6, Kind: 9, Path: "p", KeyLo: 1, KeyHi: 2})},
		{"an adopted mark with the id of a flushed one", key(7), marshal(&corepb.Report{Id: 7, Kind: adoptedKind, Path: "p", KeyLo: 1, KeyHi: 2})},
		{"a flushed mark with the id of an adopted one", key(8), marshal(&corepb.Report{Id: 8, Kind: flushedKind, Path: "p", KeyLo: 1, KeyHi: 2})},
		{"no object path", key(8), marshal(&corepb.Report{Id: 8, Kind: adoptedKind, KeyLo: 1, KeyHi: 2})},
		{"key_lo above key_hi", key(10), marshal(&corepb.Report{Id: 10, Kind: adoptedKind, Path: "p", KeyLo: 3, KeyHi: 2})},
		{"bytes that are not a report", key(12), []byte{0xff, 0xff, 0xff}},
		{"the id of a mark that is there, for another object", key(2), marshal(&corepb.Report{Id: 2, Kind: adoptedKind, Path: "other", KeyLo: 1, KeyHi: 2})},
		{"the id of a mark that is there, for another range", key(2), marshal(&corepb.Report{Id: 2, Kind: adoptedKind, Path: "p", KeyLo: 1, KeyHi: 3})},
	} {
		_, err := table.RestoreEntity(txn, tc.key, tc.value, bounds)
		require.Error(t, err, tc.name)
	}

	// the same mark twice is one mark: the two halves of a slice that straddled the split both held it
	kept, err = table.RestoreEntity(txn, key(2), marshal(good), bounds)
	require.NoError(t, err)
	require.True(t, kept)

	// outside the shard is not an error, it is not kept
	kept, err = table.RestoreEntity(txn, key(14), marshal(&corepb.Report{Id: 14, Kind: adoptedKind, Path: "p", KeyLo: 0x100, KeyHi: 0x200}),
		honey.ShardRange{Lower: 0, Upper: 0xff})
	require.NoError(t, err)
	require.False(t, kept)
	// and a row that is refused is refused whatever the bounds are, even outside them
	_, err = table.RestoreEntity(txn, key(16), marshal(&corepb.Report{Id: 16, Kind: adoptedKind, Path: "p", KeyLo: 0x300, KeyHi: 0x200}),
		honey.ShardRange{Lower: 0, Upper: 0xff})
	require.Error(t, err)

	got, err := table.ListAfter(txn, 0, 100)
	require.NoError(t, err)
	require.Len(t, got, 3, "only the good ones were stored")
}

// A snapshot stream with a bad row in the Reports section is refused by Restore as a whole.
// The sections are named in the stream, so this also checks that the core reads "Reports".
func TestCore_RestoreRefusesASnapshotWithABadReport(t *testing.T) {
	stream := func(t *testing.T, rows ...*corepb.Report) io.ReadCloser {
		t.Helper()
		var buf bytes.Buffer
		source := newStore(t)
		txn := source.View()
		defer txn.Discard()
		err := honey.WriteSnapshot(&buf, txn, "CowboyIngester", []honey.Section{{Name: "Reports", Table: reportRowsOf(rows)}})
		require.NoError(t, err)
		return io.NopCloser(&buf)
	}
	row := func(id uint64, kind corepb.ReportKind) *corepb.Report {
		return &corepb.Report{Id: id, Kind: kind, Path: "staging/x", KeyLo: 1, KeyHi: 2}
	}

	// a report is of a slice, and a snapshot of reports alone has none: the numbering has not got to any
	c := newCore(t)
	require.Error(t, c.Restore(stream(t, row(4, adoptedKind))), "a report of a slice the numbering has not got to")

	// the section is called Reports, and is read: with a counters row above the report it is restored
	ok := func(t *testing.T, extra ...*corepb.Report) io.ReadCloser {
		t.Helper()
		var buf bytes.Buffer
		source := newCore(t)
		adoptOK(t, source, 100, staged(1), staged(2))
		txn := source.badgerStore.View()
		defer txn.Discard()
		sections := source.snapshotSections()
		sections[2].Table = reportRowsOf(append([]*corepb.Report{
			{Id: 2, Kind: adoptedKind, Path: "staging/1", KeyHi: 0xffffffff},
			{Id: 4, Kind: adoptedKind, Path: "staging/2", KeyHi: 0xffffffff},
		}, extra...))
		require.NoError(t, honey.WriteSnapshot(&buf, txn, "CowboyIngester", sections))
		return io.NopCloser(&buf)
	}
	c = newCore(t)
	require.NoError(t, c.Restore(ok(t)))
	require.Equal(t, []reportRow{owedAdopted(1), owedAdopted(2)}, reportRows(t, c, 0), "the section is called Reports")

	for name, bad := range map[string]*corepb.Report{
		"id zero":                      row(0, adoptedKind),
		"upside down":                  {Id: 6, Kind: adoptedKind, Path: "p", KeyLo: 2, KeyHi: 1},
		"a kind that does not fit":     row(6, flushedKind),
		"no path":                      {Id: 6, Kind: adoptedKind},
		"of a slice not adopted":       row(6, adoptedKind),
		"flushed, its slice is not":    {Id: 5, Kind: flushedKind, Path: "staging/2", KeyHi: 0xffffffff},
		"of another object than slice": {Id: 3, Kind: flushedKind, Path: "staging/other", KeyHi: 0xffffffff},
	} {
		c := newCore(t)
		require.Error(t, c.Restore(ok(t, bad)), name)
	}
}

// reportRowsOf is a portable table that streams the given rows, to write a snapshot by hand.
type reportRowsOf []*corepb.Report

func (rows reportRowsOf) EachEntity(txn *store.Txn, fn func(key []byte, value []byte) (bool, error)) error {
	for _, r := range rows {
		value, err := r.MarshalBinary()
		if err != nil {
			return err
		}
		if more, err := fn(utils.Uint64ToBytes(r.Id), value); err != nil || !more {
			return err
		}
	}
	return nil
}

func (rows reportRowsOf) RestoreEntity(*store.Txn, []byte, []byte, honey.ShardRange) (bool, error) {
	panic("not restored")
}

func (rows reportRowsOf) Clear(*store.BadgerStore) error { return nil }

// Two halves that both hold a slice that straddled the split are merged: a mark that either
// half still owes is owed, and a flushed mark that the slice that survives does not support is
// not, whichever half the surviving slice is from.
func TestCore_RestoreMergeUnitesTheMarksOfTheHalves(t *testing.T) {
	const lo, hi = 0x7ffffff0, 0x80000010
	mark := func(seq uint64, kind corepb.ReportKind) reportRow {
		return reportOf(seq, kind, object(seq), lo, hi)
	}

	// halves builds the two halves of a split, in one store. Each holds the same five slices, which
	// straddled the split, and did its part differently: low flushed 1 to 3, high 1 and 2. Low
	// acknowledged the adopted marks of 1, 2, 4 and 5 and the flushed mark of 2, so it still owes
	// the adopted mark of 3 and the flushed marks of 1 and 3; high acknowledged the adopted marks
	// of 1, 2 and 3 and the flushed mark of 1, so it still owes the adopted marks of 4 and 5 and the
	// flushed mark of 2. If purge is set both then purged what they flushed.
	halves := func(t *testing.T, purge bool) (*store.BadgerStore, *Core, *Core) {
		badgerStore := newStore(t)
		low := newCoreOn(t, badgerStore, []byte{0xbb, 0x00, 0x00, 0x01}, 0x00000000, 0x7fffffff)
		high := newCoreOn(t, badgerStore, []byte{0xbb, 0x00, 0x00, 0x02}, 0x80000000, full)
		var slices []*corepb.StagedSlice
		for n := uint64(1); n <= 5; n++ {
			slices = append(slices, stagedKeys(n, lo, hi))
		}
		adoptOK(t, low, 100, slices...)
		adoptOK(t, high, 100, slices...)
		finalizeThrough(t, low, 6002, 3)
		finalizeThrough(t, high, 6002, 2)
		ackReports(t, low, 2, 4, 8, 10, 5)
		ackReports(t, high, 2, 4, 6, 3)
		require.Equal(t, []reportRow{mark(1, flushedKind), mark(3, adoptedKind), mark(3, flushedKind)}, reportRows(t, low, 0))
		require.Equal(t, []reportRow{mark(2, flushedKind), mark(4, adoptedKind), mark(5, adoptedKind)}, reportRows(t, high, 0))
		if purge {
			require.EqualValues(t, 3, runGC(t, low, 7000, 0).PurgedSlices)
			require.EqualValues(t, 2, runGC(t, high, 7000, 0).PurgedSlices)
		}
		return badgerStore, low, high
	}

	for _, tc := range []struct {
		name     string
		purge    bool
		lowLater bool // the half whose slices replace the other's
	}{
		{"the later half is high", false, false},
		{"the later half is low", false, true},
		{"the slices are purged, the later half is high", true, false},
		{"the slices are purged, the later half is low", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			badgerStore, low, high := halves(t, tc.purge)
			merged := newCoreOn(t, badgerStore, []byte{0xbb, 0x00, 0x00, 0x03}, 0, full)
			if tc.lowLater {
				require.NoError(t, merged.Restore(snapshotReader(t, high), snapshotReader(t, low)))
			} else {
				require.NoError(t, merged.Restore(snapshotReader(t, low), snapshotReader(t, high)))
			}
			audit(t, merged)

			// what the slices are: the later half's, as always. Low alone flushed slice 3 and high
			// alone holds it as it is after the purge, so slice 3 is finalized if it is from low and
			// was not purged
			if tc.purge {
				require.Equal(t, []uint64{3, 4, 5}, allSeqs(t, merged), "1 and 2 are purged in both, 3 is purged in low")
			} else {
				require.Equal(t, []uint64{1, 2, 3, 4, 5}, allSeqs(t, merged))
				require.NotZero(t, sliceRow(t, merged, 1).FinalizedAt)
				require.NotZero(t, sliceRow(t, merged, 2).FinalizedAt)
			}
			slice3Finalized := tc.lowLater && !tc.purge
			require.Equal(t, slice3Finalized, sliceRow(t, merged, 3).FinalizedAt != 0, "slice 3 is flushed by low only")
			requireLastSeq(t, merged, 5)

			// what is owed: what either half owed (the flushed marks of 1 by low and 2 by high, the
			// adopted mark of 3 by low and those of 4 and 5 by high), those of slices that are gone
			// included; and the flushed mark of 3 that low owed only if the slice that is left is
			// flushed (otherwise the shard flushes slice 3 again, and owes it then)
			want := []reportRow{mark(1, flushedKind), mark(2, flushedKind), mark(3, adoptedKind)}
			if slice3Finalized {
				want = append(want, mark(3, flushedKind))
			}
			want = append(want, mark(4, adoptedKind), mark(5, adoptedKind))
			require.Equal(t, want, reportRows(t, merged, 0))

			// it works: the merged core flushes what is left, and then owes every flushed mark
			wantFinalized := int32(3)
			if slice3Finalized {
				wantFinalized = 2
			}
			require.EqualValues(t, wantFinalized, finalizeThrough(t, merged, 7002, 5), "slices 4 and 5, and 3 if it is not flushed")
			require.Equal(t, []reportRow{
				mark(1, flushedKind), mark(2, flushedKind), mark(3, adoptedKind), mark(3, flushedKind),
				mark(4, adoptedKind), mark(4, flushedKind), mark(5, adoptedKind), mark(5, flushedKind),
			}, reportRows(t, merged, 0))
			require.Empty(t, listSeqs(t, merged, 0))
			audit(t, merged)
		})
	}
}

// ---------------------------------------------------------------- helpers

// countReports is the number of report rows.
func countReports(t *testing.T, c *Core) int {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	reports, err := c.reports.table.ListAll(txn, []byte{})
	require.NoError(t, err)
	return len(reports)
}

// kindsOf is the kind of each report.
func kindsOf(rows []reportRow) []corepb.ReportKind {
	var out []corepb.ReportKind
	for _, r := range rows {
		out = append(out, r.Kind)
	}
	return out
}

// onlySlice is the reports of one slice.
func onlySlice(rows []reportRow, seq uint64) []reportRow {
	var out []reportRow
	for _, r := range rows {
		if r.ID/2 == seq {
			out = append(out, r)
		}
	}
	return out
}

// sortedAscending reports whether the ids are in strictly ascending order.
func sortedAscending(ids []uint64) bool {
	for i := 1; i < len(ids); i++ {
		if ids[i] <= ids[i-1] {
			return false
		}
	}
	return true
}
