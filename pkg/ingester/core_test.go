package ingester

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

const full = cluster.ShardKey(0xffffffff)

func TestCore_AdoptSlices(t *testing.T) {
	t.Run("a slice is stored as adopted, under the next number, and owes its adopted mark", func(t *testing.T) {
		c := newCore(t)
		r := adopt(t, c, 4321, &corepb.StagedSlice{
			Path: "staging/o7", Offset: 7, Length: 11, KeyLo: 5, KeyHi: 9, RegisteredAt: 1,
		})
		require.Nil(t, r.ApplicationError)
		require.EqualValues(t, 1, r.Payload.Adopted)

		s := sliceRow(t, c, 1)
		require.NotNil(t, s)
		require.EqualValues(t, 1, s.Seq, "the key is the number the core gave it, not anything of the object")
		require.Equal(t, "staging/o7", s.ObjectPath)
		require.EqualValues(t, 7, s.Offset)
		require.EqualValues(t, 11, s.Length)
		require.EqualValues(t, 5, s.KeyLo)
		require.EqualValues(t, 9, s.KeyHi)
		require.EqualValues(t, 4321, s.AdoptedAt, "adopted_at is the clock, which the first request sets to its time, not registered_at")
		require.Zero(t, s.FinalizedAt)
		require.Equal(t, []reportRow{
			{ID: 2, Kind: adoptedKind, Path: "staging/o7", KeyLo: 5, KeyHi: 9},
		}, reportRows(t, c, 0), "an adopted slice owes the adopted mark, with the range of the slice, and not the flushed one")
		requireLastSeq(t, c, 1)
		audit(t, c)
	})

	t.Run("the numbers are dense, from 1, in the order of the request", func(t *testing.T) {
		c := newCore(t)
		// the objects are not in order of their own numbers: the slices are numbered as asked
		require.EqualValues(t, 3, adoptCount(t, c, 100, staged(30), staged(10), staged(20)))
		require.Equal(t, []string{"staging/30", "staging/10", "staging/20"}, slicePaths(t, c))
		require.Equal(t, []uint64{1, 2, 3}, allSeqs(t, c))
		requireLastSeq(t, c, 3)

		require.EqualValues(t, 2, adoptCount(t, c, 100, staged(5), staged(40)))
		require.Equal(t, []string{"staging/30", "staging/10", "staging/20", "staging/5", "staging/40"}, slicePaths(t, c))
		require.Equal(t, []uint64{1, 2, 3, 4, 5}, allSeqs(t, c), "no gap")
		requireLastSeq(t, c, 5)
		audit(t, c)
	})

	t.Run("a path the core has is skipped, and does not use a number", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2))
		require.EqualValues(t, 2, adoptCount(t, c, 110, staged(2), staged(3), staged(1), staged(4)))
		require.Equal(t, []string{"staging/1", "staging/2", "staging/3", "staging/4"}, slicePaths(t, c))
		require.EqualValues(t, 3, seqOfPath(t, c, "staging/3"), "3 follows 2: the skipped ones took no number")
		require.EqualValues(t, 4, seqOfPath(t, c, "staging/4"))
		require.EqualValues(t, 110, sliceRow(t, c, 3).AdoptedAt)
		require.EqualValues(t, 100, sliceRow(t, c, 2).AdoptedAt, "and the skipped one is as it was")
		requireLastSeq(t, c, 4)
		audit(t, c)
	})

	t.Run("a repeated request changes nothing, and adopts nothing", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3))
		finalizeThrough(t, c, 150, 1)
		before := dumpReads(t, c)
		rows := countRows(t, c)
		bytesBefore := snapshotBytes(t, c)

		for _, slices := range [][]*corepb.StagedSlice{
			{staged(1), staged(2), staged(3)},
			{staged(3)},
			{staged(2), staged(1)},
			{staged(1), staged(1)},
			nil,
		} {
			// the time of a request that is not later than the clock moves nothing, the clock included
			r := adopt(t, c, 120, slices...)
			require.Nil(t, r.ApplicationError)
			require.EqualValues(t, 0, r.Payload.Adopted)
		}
		require.Equal(t, before, dumpReads(t, c))
		require.Equal(t, rows, countRows(t, c), "no row was written")
		require.Equal(t, bytesBefore, snapshotBytes(t, c), "and none was changed")
		require.Equal(t, []uint64{1, 2, 3}, allSeqs(t, c))
		require.EqualValues(t, 100, sliceRow(t, c, 1).AdoptedAt, "the slice that was there is untouched")
		audit(t, c)
	})

	t.Run("a slice is adopted once, whichever poller sent it first", func(t *testing.T) {
		// two pollers that overlap: one lists objects 1 to 3, the other 2 to 4, and the core gets
		// the requests in either order
		for name, order := range map[string][][]uint64{
			"the first poller first":  {{1, 2, 3}, {2, 3, 4}},
			"the second poller first": {{2, 3, 4}, {1, 2, 3}},
		} {
			t.Run(name, func(t *testing.T) {
				c := newCore(t)
				var adopted int32
				for i, objs := range order {
					var slices []*corepb.StagedSlice
					for _, obj := range objs {
						slices = append(slices, staged(obj))
					}
					adopted += adoptCount(t, c, int64(100+i), slices...)
				}
				require.EqualValues(t, 4, adopted, "four objects, however many times they were listed")
				require.Len(t, slicePaths(t, c), 4)
				require.ElementsMatch(t, []string{"staging/1", "staging/2", "staging/3", "staging/4"}, slicePaths(t, c))
				require.Equal(t, []uint64{1, 2, 3, 4}, allSeqs(t, c), "numbered in the order the core got them")
				require.Len(t, reportRows(t, c, 0), 4, "one adopted mark for each")
				audit(t, c)
			})
		}
	})

	t.Run("the same path twice in one request is adopted once, the first one", func(t *testing.T) {
		c := newCore(t)
		first := stagedKeys(1, 5, 6)
		again := stagedKeys(1, 7, 8)
		again.Offset = 900
		require.EqualValues(t, 2, adoptCount(t, c, 100, first, staged(2), again, staged(2)))
		require.Equal(t, []string{"staging/1", "staging/2"}, slicePaths(t, c))
		s := sliceRow(t, c, 1)
		require.EqualValues(t, 5, s.KeyLo, "the first one, as it was sent")
		require.EqualValues(t, 6, s.KeyHi)
		require.Zero(t, s.Offset)
		require.Len(t, reportRows(t, c, 0), 2)
		require.Nil(t, sliceRow(t, c, 3))
		requireLastSeq(t, c, 2)
		audit(t, c)
	})

	t.Run("a path that is finalized and not purged yet is skipped; once purged, with no mark owed, it is adopted again, as a new slice", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2))
		require.EqualValues(t, 1, finalizeThrough(t, c, 1000, 1))
		ackReports(t, c, 2, 3) // both marks of slice 1 are delivered
		marks := reportRows(t, c, 0)

		require.EqualValues(t, 0, adoptCount(t, c, 1001, staged(1)), "finalized, waiting for GC: the core has it")
		require.Equal(t, []uint64{1, 2}, allSeqs(t, c))
		require.Equal(t, marks, reportRows(t, c, 0), "and nothing is owed for it again")
		requireLastSeq(t, c, 2)

		require.EqualValues(t, 1, runGC(t, c, 1002, 0).PurgedSlices)
		require.Nil(t, sliceRow(t, c, 1))
		require.EqualValues(t, 1, adoptCount(t, c, 2000, staged(1)), "purged, and nothing owed for it: nothing says the core has it")
		require.Equal(t, []uint64{2, 3}, allSeqs(t, c))
		s := sliceRow(t, c, 3)
		require.Equal(t, "staging/1", s.ObjectPath, "the object is a new slice, with the next number, not the old one")
		require.Zero(t, s.FinalizedAt)
		require.EqualValues(t, 2000, s.AdoptedAt)
		require.Equal(t, []uint64{2, 3}, listSeqs(t, c, 0))
		requireLastSeq(t, c, 3)
		require.Equal(t, []reportRow{
			owedAdopted(2),
			reportOf(3, adoptedKind, "staging/1", 0, uint32(full)),
		}, reportRows(t, c, 0), "the marks of the slice that was purged were delivered, and the new one owes its own")
		audit(t, c)

		// and it is skipped again, the new one being there
		require.EqualValues(t, 0, adoptCount(t, c, 2001, staged(1)))
		require.Equal(t, []uint64{2, 3}, allSeqs(t, c))
	})

	t.Run("a slice that is not finalized is not purged, and so keeps its path", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1))
		require.EqualValues(t, 0, runGC(t, c, 1_000_000, 0).PurgedSlices)
		require.EqualValues(t, 0, adoptCount(t, c, 1_000_001, staged(1)))
		require.Equal(t, []uint64{1}, allSeqs(t, c))
	})

	t.Run("a request that adopts nothing moves the clock, as any update does", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2))
		require.EqualValues(t, 0, adoptCount(t, c, 400, staged(2), staged(1)))
		require.EqualValues(t, 400, clockOf(t, c), "all of them skipped, and the clock moved")
		require.EqualValues(t, 0, adoptCount(t, c, 500), "no slices at all")
		require.EqualValues(t, 500, clockOf(t, c))
		require.EqualValues(t, 0, adoptCount(t, c, 450), "a time behind the clock")
		require.EqualValues(t, 500, clockOf(t, c))
		requireLastSeq(t, c, 2, "and no number was used")
		require.Equal(t, []uint64{1, 2}, allSeqs(t, c))
		audit(t, c)

		fresh := newCore(t)
		require.EqualValues(t, 0, adoptCount(t, fresh, 77))
		require.EqualValues(t, 77, clockOf(t, fresh))
		requireLastSeq(t, fresh, 0)
		require.Zero(t, countSlices(t, fresh))
		require.Equal(t, 1, countRows(t, fresh), "the clock is all that was written")
		adoptOK(t, fresh, 78, staged(1))
		require.EqualValues(t, 1, seqOfPath(t, fresh, "staging/1"), "the first slice of a core that has taken a request gets number 1")
	})

	t.Run("a range outside the shard applies nothing, the clock included", func(t *testing.T) {
		half := newCoreWithBounds(t, 0, 0x7fffffff)
		for _, tc := range []struct {
			name   string
			lo, hi uint32
		}{
			{"both ends out", 0x80000000, 0x80000001},
			{"low end out, the range starts above", 0x80000000, 0xffffffff},
			{"all of it above", 0xf0000000, 0xffffffff},
		} {
			// the good slice comes first: it must not be half-applied
			r := adopt(t, half, 500, stagedKeys(1, 0, 0x10), stagedKeys(2, tc.lo, tc.hi))
			require.Nil(t, r.Payload, tc.name)
			require.Equal(t, mrpc.InvalidRequest, r.ApplicationError.Code, tc.name)
			require.Equal(t, "range_mismatch", errReason(r.ApplicationError), tc.name)
		}
		require.Empty(t, listSeqs(t, half, 0))
		requireLastSeq(t, half, 0, "no number was used")
		require.Zero(t, countRows(t, half), "nothing was written")
		require.EqualValues(t, 0, clockOf(t, half), "the time of a request that was rejected did not move the clock")

		// a slice that reaches into the shard is the shard's, whichever way it extends
		adoptOK(t, half, 1, stagedKeys(1, 0x7fffffff, 0x80000000), // the edge itself is inside
			stagedKeys(2, 0x7ffffff0, 0xffffffff),
			stagedKeys(3, 0, 0xffffffff))
		require.Equal(t, []uint64{1, 2, 3}, listSeqs(t, half, 0))
		audit(t, half)

		// the whole request is looked at before any slice is skipped: a path that is there is no excuse
		bytesBefore := snapshotBytes(t, half)
		r := adopt(t, half, 9000, stagedKeys(1, 0x90000000, 0x90000001))
		require.Equal(t, "range_mismatch", errReason(r.ApplicationError), "the path is the core's, the range is not")
		r = adopt(t, half, 9000, staged(1), stagedKeys(9, 0xa0000000, 0xa0000001))
		require.Equal(t, "range_mismatch", errReason(r.ApplicationError))
		require.Equal(t, bytesBefore, snapshotBytes(t, half), "and nothing was applied, the clock included")
	})

	t.Run("a bad slice applies nothing", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1))
		bytesBefore := snapshotBytes(t, c)
		for name, slices := range map[string][]*corepb.StagedSlice{
			"a missing slice":       {staged(2), nil},
			"no path":               {staged(2), {Length: 5, KeyHi: 9}},
			"key_lo above key_hi":   {staged(2), {Path: "x", Length: 5, KeyLo: 9, KeyHi: 8}},
			"the bad one comes 1st": {{Path: "x", KeyLo: 9, KeyHi: 8}, staged(2)},
		} {
			r := adopt(t, c, 5000, slices...)
			require.NotNil(t, r.ApplicationError, name)
			require.Equal(t, mrpc.InvalidRequest, r.ApplicationError.Code, name)
			require.Nil(t, r.Payload, name)
		}
		require.Equal(t, bytesBefore, snapshotBytes(t, c), "nothing was applied, the clock included")
		require.Equal(t, []uint64{1}, allSeqs(t, c))
		audit(t, c)
	})

	t.Run("adopted slices are listed", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, stagedKeys(1, 3, 4), stagedKeys(3, 0, uint32(full)))
		r, err := c.ListSlices(&coreapis.ListSlicesRequest{Payload: &corepb.ListSlicesRequest{}}, nil)
		require.NoError(t, err)
		require.Len(t, r.Payload.Slices, 2)
		s := r.Payload.Slices[0]
		require.EqualValues(t, 1, s.Seq)
		require.Equal(t, "staging/1", s.ObjectPath)
		require.EqualValues(t, 100, s.Length)
		require.EqualValues(t, 3, s.KeyLo)
		require.EqualValues(t, 4, s.KeyHi)
		require.EqualValues(t, 100, s.AdoptedAt)
		s = r.Payload.Slices[1]
		require.EqualValues(t, 2, s.Seq, "the number is the core's, not the object's")
		require.Equal(t, "staging/3", s.ObjectPath)
		audit(t, c)
	})

	t.Run("the numbers are used up", func(t *testing.T) {
		c := newCore(t)
		txn := c.badgerStore.Store().Update()
		require.NoError(t, c.counters.Set(txn, &corepb.Counters{NextSeq: maxSeq}))
		require.NoError(t, txn.Commit())
		requireLastSeq(t, c, maxSeq-1)

		adoptOK(t, c, 100, staged(1))
		require.NotNil(t, sliceRow(t, c, maxSeq))
		require.EqualValues(t, 1, finalizeThrough(t, c, 200, math.MaxUint64))
		require.Equal(t, []uint64{math.MaxUint64 - 1, math.MaxUint64}, reportIDs(t, c), "the two ids of the last slice are the last two ids, and do not wrap around")
		bytesBefore := snapshotBytes(t, c)

		_, err := c.AdoptSlices(&coreapis.AdoptSlicesRequest{Now: 300, Payload: &corepb.AdoptSlicesRequest{Slices: []*corepb.StagedSlice{staged(2)}}}, nil)
		require.Error(t, err, "there is no number left, and a report id would wrap around")
		require.Equal(t, bytesBefore, snapshotBytes(t, c), "and nothing was applied")
		require.EqualValues(t, 0, adoptCount(t, c, 300, staged(1)), "a path the core has needs no number")
	})
}

// GetProgress is how far the numbering has gone: the number of the last slice adopted.
func TestCore_GetProgress(t *testing.T) {
	t.Run("before any adoption", func(t *testing.T) {
		c := newCore(t)
		requireLastSeq(t, c, 0)
	})

	t.Run("it is the number of the last slice, and the rest does not move it", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(3), staged(4))
		requireLastSeq(t, c, 2, "the numbers are the core's: two slices, 1 and 2, whatever the objects are")

		adoptCount(t, c, 101, staged(3), staged(4))
		requireLastSeq(t, c, 2, "slices that were adopted already take no number")

		finalizeThrough(t, c, 1002, 2)
		requireLastSeq(t, c, 2, "finalized")
		ackReports(t, c, 2, 3, 4, 5) // the marks of both are delivered
		runGC(t, c, 1_000_000, 0)
		requireLastSeq(t, c, 2, "purged: its number is not given again")
		require.Zero(t, countSlices(t, c))

		adoptOK(t, c, 2000, staged(7))
		requireLastSeq(t, c, 3)
		require.EqualValues(t, 1, adoptCount(t, c, 2001, staged(3)), "an object whose slice was purged is a new slice")
		requireLastSeq(t, c, 4)
		audit(t, c)
	})

	t.Run("it is what the response carries", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(2), staged(5), staged(9))
		r, err := c.GetProgress(&coreapis.GetProgressRequest{Payload: &corepb.GetProgressRequest{}}, nil)
		require.NoError(t, err)
		require.Nil(t, r.ApplicationError)
		require.EqualValues(t, 3, r.Payload.LastSeq)
	})

	t.Run("it is a read: it changes nothing", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1))
		bytesBefore := snapshotBytes(t, c)
		for i := 0; i < 3; i++ {
			requireLastSeq(t, c, 1)
		}
		require.Equal(t, bytesBefore, snapshotBytes(t, c))
	})
}

// FinalizeThrough finalizes the adopted slices up to a number, in order: a slice then
// leaves the list that ListSlices returns (the unfinalized index) and waits for GC.
func TestCore_FinalizeThrough(t *testing.T) {
	t.Run("finalizes the slices up to seq, at the clock", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3), staged(4), staged(5))
		require.EqualValues(t, 2, finalizeThrough(t, c, 7000, 2))

		require.Equal(t, []uint64{3, 4, 5}, listSeqs(t, c, 0), "1 and 2 are not listed any more")
		for _, seq := range []uint64{1, 2} {
			s := sliceRow(t, c, seq)
			require.EqualValues(t, 7000, s.FinalizedAt, "finalized at the clock, which req.Now has moved")
			require.EqualValues(t, 100, s.AdoptedAt)
		}
		require.Zero(t, sliceRow(t, c, 3).FinalizedAt, "3 is above seq")
		requireLastSeq(t, c, 5)
		require.Equal(t, 5, countSlices(t, c), "finalized slices stay until GC")
		audit(t, c)
	})

	t.Run("a slice is finalized when seq reaches it", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(3), staged(4))
		require.Equal(t, []uint64{1, 2}, listSeqs(t, c, 0))
		require.EqualValues(t, 1, finalizeThrough(t, c, 1000, 1))
		require.Equal(t, []uint64{2}, listSeqs(t, c, 0), "seq 1 reaches slice 1 and not slice 2")
		require.EqualValues(t, 1, finalizeThrough(t, c, 1001, 2))
		require.Empty(t, listSeqs(t, c, 0))

		runGC(t, c, 1_000_000, 0)
		require.Empty(t, listSeqs(t, c, 0), "a purged slice is gone")
		require.Zero(t, countSlices(t, c))
		audit(t, c)
	})

	t.Run("it changes only what a finalize changes", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 4321, stagedKeys(1, 5, 9))
		require.EqualValues(t, 1, finalizeThrough(t, c, 9999, 1))

		s := sliceRow(t, c, 1)
		require.EqualValues(t, 9999, s.FinalizedAt)
		require.EqualValues(t, 4321, s.AdoptedAt, "finalizing does not touch the time of adoption")
		require.Equal(t, "staging/1", s.ObjectPath)
		require.EqualValues(t, 100, s.Length)
		require.EqualValues(t, 5, s.KeyLo)
		require.EqualValues(t, 9, s.KeyHi)
		requireLastSeq(t, c, 1)
		audit(t, c)
	})

	t.Run("slices above seq are not finalized", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3), staged(4))
		require.EqualValues(t, 2, finalizeThrough(t, c, 5000, 2), "up to and including seq")
		require.Equal(t, []uint64{3, 4}, listSeqs(t, c, 0))
		require.Zero(t, sliceRow(t, c, 3).FinalizedAt)
		require.Zero(t, sliceRow(t, c, 4).FinalizedAt)
		require.Equal(t, outbox([]uint64{1, 2, 3, 4}, []uint64{1, 2}), reportRows(t, c, 0), "and owe no flushed mark")
		audit(t, c)
	})

	t.Run("it owes the flushed mark of each slice, with the path and the range of the slice", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, stagedKeys(1, 0x10, 0x20), staged(2), staged(3))
		require.EqualValues(t, 3, finalizeThrough(t, c, 5000, 3))
		require.Equal(t, []reportRow{
			reportOf(1, adoptedKind, "staging/1", 0x10, 0x20), reportOf(1, flushedKind, "staging/1", 0x10, 0x20),
			owedAdopted(2), owedFlushed(2),
			owedAdopted(3), owedFlushed(3),
		}, reportRows(t, c, 0))
		audit(t, c)
	})

	t.Run("idempotent and monotone", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3), staged(4), staged(5))
		require.EqualValues(t, 3, finalizeThrough(t, c, 5000, 3))
		done := dumpReads(t, c)
		rows := countRows(t, c)
		bytesBefore := snapshotBytes(t, c)

		for _, seq := range []uint64{3, 2, 1, 3, 0} {
			// at a time that is not later than the clock, so that nothing is written
			require.EqualValues(t, 0, finalizeThrough(t, c, 4000, seq), "seq %d: not above what is done", seq)
		}
		require.Equal(t, done, dumpReads(t, c))
		require.Equal(t, rows, countRows(t, c))
		require.Equal(t, bytesBefore, snapshotBytes(t, c), "nothing was written")
		require.EqualValues(t, 5000, sliceRow(t, c, 3).FinalizedAt, "finalized_at is the clock at the call that finalized it")

		require.EqualValues(t, 2, finalizeThrough(t, c, 9001, 5), "a larger seq finalizes what is left")
		require.EqualValues(t, 0, finalizeThrough(t, c, 9002, 5))
		require.EqualValues(t, 0, finalizeThrough(t, c, 9003, 4), "and a smaller one after it is a no-op")
		require.EqualValues(t, 9001, sliceRow(t, c, 4).FinalizedAt)
		audit(t, c)
	})

	t.Run("a seq above every slice", func(t *testing.T) {
		c := newCore(t)
		require.EqualValues(t, 0, finalizeThrough(t, c, 1000, 5), "no slices at all")
		require.EqualValues(t, 0, finalizeThrough(t, c, 1000, math.MaxUint64))

		adoptOK(t, c, 100, staged(1), staged(2), staged(3), staged(4))
		require.EqualValues(t, 4, finalizeThrough(t, c, 2000, math.MaxUint64), "everything that is adopted")
		require.Empty(t, listSeqs(t, c, 0))

		adoptOK(t, c, 100, staged(5), staged(6))
		require.EqualValues(t, 2, finalizeThrough(t, c, 3000, 6+1000), "above the last number")
		require.Empty(t, listSeqs(t, c, 0))
		requireLastSeq(t, c, 6, "a seq above the last number does not move it")
		audit(t, c)
	})

	t.Run("a seq below every slice", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(5), staged(6), staged(7), staged(8))
		finalizeThrough(t, c, 110, 2)
		runGC(t, c, 120, 0)
		require.Equal(t, []uint64{3, 4}, allSeqs(t, c), "1 and 2 are purged")
		before := dumpReads(t, c)
		for _, seq := range []uint64{0, 1, 2} {
			require.EqualValues(t, 0, finalizeThrough(t, c, 50, seq), "seq %d", seq)
		}
		require.Equal(t, before, dumpReads(t, c))
		audit(t, c)
	})

	t.Run("slices that are purged are not there to finalize", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3), staged(4))
		finalizeThrough(t, c, 1000, 2)
		require.EqualValues(t, 2, runGC(t, c, 1000, 0).PurgedSlices)
		require.Equal(t, []uint64{3, 4}, listSeqs(t, c, 0))
		owed := reportRows(t, c, 0)
		require.Len(t, owed, 6, "the marks of the purged slices are still owed: both kinds of 1 and 2, and the adopted ones of 3 and 4")

		require.EqualValues(t, 0, finalizeThrough(t, c, 2000, 2), "slices 1 and 2 are gone, and are not brought back")
		require.Nil(t, sliceRow(t, c, 1))
		require.Nil(t, sliceRow(t, c, 2))
		require.Equal(t, owed, reportRows(t, c, 0), "and owe nothing new")
		require.EqualValues(t, 2, finalizeThrough(t, c, 2001, 4))
		require.Empty(t, listSeqs(t, c, 0))
		require.Equal(t, 2, countSlices(t, c))
		audit(t, c)
	})

	t.Run("finalized at time zero is recorded as 1", func(t *testing.T) {
		c := newCore(t)
		addSlice(t, c, 0) // the clock is 0 still
		require.EqualValues(t, 1, finalizeThrough(t, c, 0, 1))
		require.Empty(t, listSeqs(t, c, 0), "a finalize at 0 is a finalize")
		require.EqualValues(t, 1, sliceRow(t, c, 1).FinalizedAt, "0 would read as not finalized")
		require.Equal(t, []reportRow{autoAdopted(1), autoFlushed(1)}, reportRows(t, c, 0))
		require.EqualValues(t, 1, runGC(t, c, 1, 0).PurgedSlices)
		audit(t, c)
	})

	t.Run("ordering with adoption in between", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2))
		require.EqualValues(t, 1, finalizeThrough(t, c, 1000, 1))
		adoptOK(t, c, 110, staged(3))
		require.EqualValues(t, 2, finalizeThrough(t, c, 1001, 3), "2 and 3: 1 is done already")
		require.Empty(t, listSeqs(t, c, 0))
		adoptOK(t, c, 120, staged(4))
		require.EqualValues(t, 0, finalizeThrough(t, c, 1002, 3), "4 is above seq")
		require.Equal(t, []uint64{4}, listSeqs(t, c, 0))
		require.EqualValues(t, 1, finalizeThrough(t, c, 1003, 4))
		require.Empty(t, listSeqs(t, c, 0))
		require.Equal(t, outbox([]uint64{1, 2, 3, 4}, []uint64{1, 2, 3, 4}), reportRows(t, c, 0))
		for seq, at := range map[uint64]int64{1: 1000, 2: 1001, 3: 1001, 4: 1003} {
			require.EqualValues(t, at, sliceRow(t, c, seq).FinalizedAt, "slice %d", seq)
		}
		audit(t, c)
	})

	t.Run("a slice that is adopted after a finalize waits for its own", func(t *testing.T) {
		c := newCore(t)
		addSlice(t, c, 100)
		finalizeThrough(t, c, 1000, 10)
		adoptOK(t, c, 200, staged(2))
		require.Equal(t, []uint64{2}, listSeqs(t, c, 0), "an earlier call with a high seq does not finalize a slice that came later")
		audit(t, c)
	})

	t.Run("many slices in one call", func(t *testing.T) {
		c := newCore(t)
		for i := 0; i < 300; i++ {
			addSlice(t, c, int64(i))
		}
		require.EqualValues(t, 300, finalizeThrough(t, c, 1000, 300))
		require.Empty(t, listSeqs(t, c, 0), "the list walks only what is not finalized")
		require.Equal(t, 300, countSlices(t, c))
		addSlice(t, c, 5000)
		require.Equal(t, []uint64{301}, listSeqs(t, c, 0))
		require.Len(t, reportRows(t, c, 1000), 601, "an adopted and a flushed mark for each of the 300, and the adopted one of the 301st")
		audit(t, c)
	})
}

func TestCore_ListSlices(t *testing.T) {
	c := newCore(t)
	adoptOK(t, c, 100, staged(1), staged(2), staged(3), staged(5), staged(6))
	list := func(after uint64, limit int32) []uint64 {
		r, err := c.ListSlices(&coreapis.ListSlicesRequest{Payload: &corepb.ListSlicesRequest{AfterSeq: after, Limit: limit}}, nil)
		require.NoError(t, err)
		var out []uint64
		for _, s := range r.Payload.Slices {
			out = append(out, s.Seq)
		}
		return out
	}
	require.Equal(t, []uint64{1, 2, 3, 4, 5}, list(0, 0), "no limit means the default")
	require.Equal(t, []uint64{1, 2}, list(0, 2))
	require.Equal(t, []uint64{3, 4}, list(2, 2))
	require.Equal(t, []uint64{4, 5}, list(3, 5), "after a seq that is there")
	require.Equal(t, []uint64{5}, list(4, 5))
	require.Equal(t, []uint64{5}, list(4, 2))
	require.Empty(t, list(5, 2))
	require.Empty(t, list(6, 2), "and after one that is not")
	require.Empty(t, list(^uint64(0), 2))
	require.Empty(t, list(^uint64(0)-1, 2))

	// finalized slices are not listed, wherever they are
	require.EqualValues(t, 2, finalizeThrough(t, c, 1002, 2))
	require.Equal(t, []uint64{3, 4, 5}, list(0, 0))
	require.Equal(t, []uint64{3, 4}, list(1, 2))

	// a slice is described to the worker by where its bytes are, under the number the core gave it
	r, err := c.ListSlices(&coreapis.ListSlicesRequest{Payload: &corepb.ListSlicesRequest{AfterSeq: 2, Limit: 2}}, nil)
	require.NoError(t, err)
	require.Len(t, r.Payload.Slices, 2)
	s := r.Payload.Slices[0]
	require.EqualValues(t, 3, s.Seq)
	require.Equal(t, "staging/3", s.ObjectPath)
	require.EqualValues(t, 100, s.Length)
	require.EqualValues(t, 100, s.AdoptedAt)
	require.EqualValues(t, uint32(full), s.KeyHi)
	s = r.Payload.Slices[1]
	require.EqualValues(t, 4, s.Seq)
	require.Equal(t, "staging/5", s.ObjectPath, "the fourth slice is the object 5: the numbers are not the objects'")
}

func TestCore_RunGC(t *testing.T) {
	t.Run("purges in finalization order and only past the retain period", func(t *testing.T) {
		c := newCore(t)
		for i := 1; i <= 3; i++ {
			addSlice(t, c, 100)
		}
		// finalize 1 at 1000, then 2 at 2000, then 3 at 3000: GC goes by finalized_at
		for _, f := range []struct {
			seq uint64
			at  int64
		}{{1, 1000}, {2, 2000}, {3, 3000}} {
			finalizeThrough(t, c, f.at, f.seq)
		}
		require.Empty(t, listSeqs(t, c, 0))
		require.EqualValues(t, 1000, sliceRow(t, c, 1).FinalizedAt)
		require.EqualValues(t, 2000, sliceRow(t, c, 2).FinalizedAt)

		// the clock is 3000: a slice is due when it is as old as the retain period
		require.EqualValues(t, 0, runGC(t, c, 3000, 2001).PurgedSlices, "nothing is old enough yet")
		require.EqualValues(t, 1, runGC(t, c, 3000, 2000).PurgedSlices, "slice 1 first")
		require.Nil(t, sliceRow(t, c, 1))
		require.NotNil(t, sliceRow(t, c, 2))
		require.NotNil(t, sliceRow(t, c, 3))
		require.EqualValues(t, 1, runGC(t, c, 3000, 1000).PurgedSlices, "then slice 2")
		require.NotNil(t, sliceRow(t, c, 3))
		require.EqualValues(t, 1, runGC(t, c, 1_000_000, 10).PurgedSlices, "the rest")
		require.Equal(t, 0, countSlices(t, c))
		requireLastSeq(t, c, 3)
		audit(t, c)
	})

	t.Run("the boundary is now - finalized_at >= retain", func(t *testing.T) {
		c := newCore(t)
		addSlice(t, c, 100)
		finalizeThrough(t, c, 1002, 1)
		retain := time.Minute
		require.EqualValues(t, 0, runGC(t, c, 1002+int64(retain)-1, retain).PurgedSlices)
		require.NotNil(t, sliceRow(t, c, 1))
		require.EqualValues(t, 1, runGC(t, c, 1002+int64(retain), retain).PurgedSlices)
		require.Nil(t, sliceRow(t, c, 1))
		audit(t, c)

		addSlice(t, c, 100)
		finalizeThrough(t, c, 5000, 2)
		require.EqualValues(t, 1, runGC(t, c, 5000, 0).PurgedSlices, "a retain period of 0 purges at once")
	})

	t.Run("a slice that is not finalized is never purged, however old", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3))
		require.EqualValues(t, 0, runGC(t, c, 1_000_000_000, 0).PurgedSlices)
		require.Equal(t, 3, countSlices(t, c), "adopted slices stay, whatever their age")
		require.Equal(t, []uint64{1, 2, 3}, listSeqs(t, c, 0))

		finalizeThrough(t, c, 300, 2)
		require.EqualValues(t, 2, runGC(t, c, 1_000_000_000, 0).PurgedSlices, "slices 1 and 2")
		require.NotNil(t, sliceRow(t, c, 3), "slice 3 is not finalized")
		require.Equal(t, []uint64{3}, listSeqs(t, c, 0))
		audit(t, c)
	})

	t.Run("it purges nothing when nothing is finalized, and nothing when there is nothing", func(t *testing.T) {
		c := newCore(t)
		require.EqualValues(t, 0, runGC(t, c, 1000, 0).PurgedSlices)
		addSlice(t, c, 100)
		require.EqualValues(t, 0, runGC(t, c, 1_000_000, 0).PurgedSlices)
		audit(t, c)
	})

	t.Run("a purged slice with no mark owed leaves the path index, and only its own path", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3))
		finalizeThrough(t, c, 200, 2)
		ackReports(t, c, 2, 3, 4, 5) // the marks of 1 and 2 are delivered
		require.ElementsMatch(t, []string{"staging/1", "staging/2", "staging/3"}, pathIndex(t, c))
		require.EqualValues(t, 2, runGC(t, c, 200, 0).PurgedSlices)
		require.Equal(t, []string{"staging/3"}, pathIndex(t, c), "the paths of the purged slices are gone, the one that is left is not")
		require.EqualValues(t, 2, adoptCount(t, c, 300, staged(1), staged(2), staged(3)), "so the two are adopted again, and the third is not")
		require.ElementsMatch(t, []string{"staging/1", "staging/2", "staging/3"}, pathIndex(t, c))
		audit(t, c)
	})

	t.Run("a purged slice with a mark owed keeps its path, until the last mark goes", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3))
		finalizeThrough(t, c, 200, 2)
		ackReports(t, c, 2, 3) // the marks of 1 are delivered, those of 2 are not
		require.EqualValues(t, 2, runGC(t, c, 200, 0).PurgedSlices)
		require.ElementsMatch(t, []string{"staging/2", "staging/3"}, pathIndex(t, c), "slice 2 is purged and keeps its path: its marks are owed; slice 1 does not")
		audit(t, c)
	})
}

func TestCore_ValidatingWrapperRejectsBadRequests(t *testing.T) {
	core := newCore(t)
	c := coreapis.NewCowboyIngesterValidatingCore(core)

	// AdoptSlices: the validators of the request decide, and the core is not reached
	tooMany := make([]*corepb.StagedSlice, corepb.MaxBatch+1)
	for i := range tooMany {
		tooMany[i] = stagedKeys(uint64(i+1), 0, 1)
	}
	for name, slices := range map[string][]*corepb.StagedSlice{
		"no slices":           nil,
		"a missing slice":     {staged(1), nil},
		"no path":             {{Length: 5, KeyHi: 9}},
		"a path too long":     {{Path: strings.Repeat("p", corepb.MaxPathLen+1), Length: 5, KeyHi: 9}},
		"a negative offset":   {{Path: "x", Offset: -1, Length: 5, KeyHi: 9}},
		"an empty byte range": {{Path: "x", Length: 0, KeyHi: 9}},
		"key_lo above key_hi": {{Path: "x", Length: 5, KeyLo: 9, KeyHi: 8}},
		"more than a batch":   tooMany,
	} {
		r, err := c.AdoptSlices(&coreapis.AdoptSlicesRequest{Now: 9000, Payload: &corepb.AdoptSlicesRequest{Slices: slices}}, nil)
		require.NoError(t, err, name)
		require.NotNil(t, r.ApplicationError, name)
		require.Nil(t, r.Payload, name)
	}
	require.Empty(t, listSeqs(t, core, 0), "nothing was adopted")
	require.EqualValues(t, 0, clockOf(t, core), "and the core was not reached: its clock did not move")

	// and good ones pass through, a path that is there, a repeated one and a slice of the longest path among them
	long := &corepb.StagedSlice{Path: strings.Repeat("p", corepb.MaxPathLen), Length: 1, KeyHi: 1}
	r4, err := c.AdoptSlices(&coreapis.AdoptSlicesRequest{Now: 1, Payload: &corepb.AdoptSlicesRequest{Slices: []*corepb.StagedSlice{staged(1), staged(2), staged(3), staged(1), long}}}, nil)
	require.NoError(t, err)
	require.Nil(t, r4.ApplicationError)
	require.EqualValues(t, 4, r4.Payload.Adopted)

	// FinalizeThrough: seq 0 is rejected, and a good seq goes through
	f0, err := c.FinalizeThrough(&coreapis.FinalizeThroughRequest{Now: 5, Payload: &corepb.FinalizeThroughRequest{Seq: 0}}, nil)
	require.NoError(t, err)
	require.NotNil(t, f0.ApplicationError, "seq 0")
	require.Nil(t, f0.Payload)
	require.Equal(t, []uint64{1, 2, 3, 4}, listSeqs(t, core, 0), "nothing was finalized")
	f1, err := c.FinalizeThrough(&coreapis.FinalizeThroughRequest{Now: 5, Payload: &corepb.FinalizeThroughRequest{Seq: 2}}, nil)
	require.NoError(t, err)
	require.Nil(t, f1.ApplicationError)
	require.EqualValues(t, 2, f1.Payload.Finalized)
	require.Equal(t, []uint64{3, 4}, listSeqs(t, core, 0))

	r6, err := c.GetProgress(&coreapis.GetProgressRequest{Payload: &corepb.GetProgressRequest{}}, nil)
	require.NoError(t, err)
	require.EqualValues(t, 4, r6.Payload.LastSeq)

	// ListSlices: a bad limit is rejected
	for _, limit := range []int32{-1, corepb.MaxBatch + 1} {
		l, err := c.ListSlices(&coreapis.ListSlicesRequest{Payload: &corepb.ListSlicesRequest{Limit: limit}}, nil)
		require.NoError(t, err)
		require.NotNil(t, l.ApplicationError, "limit %d", limit)
	}

	// the outbox: a bad limit is rejected
	for _, limit := range []int32{-1, corepb.MaxBatch + 1} {
		r7, err := c.ListReports(&coreapis.ListReportsRequest{Payload: &corepb.ListReportsRequest{Limit: limit}}, nil)
		require.NoError(t, err)
		require.NotNil(t, r7.ApplicationError, "limit %d", limit)
	}
	r9, err := c.ListReports(&coreapis.ListReportsRequest{Payload: &corepb.ListReportsRequest{}}, nil)
	require.NoError(t, err)
	require.Nil(t, r9.ApplicationError)
	require.Len(t, r9.Payload.Reports, 4+2, "the adopted marks of the four slices, and the flushed ones of the two that were finalized")
	// after_id is any id, and the limit is checked as before
	for after, want := range map[uint64]int{0: 6, 3: 4, 5: 2, 1 << 62: 0, math.MaxUint64: 0} {
		ra, err := c.ListReports(&coreapis.ListReportsRequest{Payload: &corepb.ListReportsRequest{AfterId: after, Limit: 100}}, nil)
		require.NoError(t, err)
		require.Nil(t, ra.ApplicationError, "after %d", after)
		require.Len(t, ra.Payload.Reports, want, "after %d", after)
	}
	rb, err := c.ListReports(&coreapis.ListReportsRequest{Payload: &corepb.ListReportsRequest{AfterId: 3, Limit: -1}}, nil)
	require.NoError(t, err)
	require.NotNil(t, rb.ApplicationError, "a bad limit with an after_id")

	// and so is an acknowledgement that names nothing, or an id of 0, or more than a batch: nothing is
	// acknowledged, the ids before the bad one included
	tooManyIDs := make([]uint64, corepb.MaxBatch+1)
	for i := range tooManyIDs {
		tooManyIDs[i] = uint64(i + 1)
	}
	for name, ids := range map[string][]uint64{"no ids": nil, "id 0": {2, 0, 3}, "more than a batch": tooManyIDs} {
		r8, err := c.AckReports(&coreapis.AckReportsRequest{Now: 1, Payload: &corepb.AckReportsRequest{Ids: ids}}, nil)
		require.NoError(t, err)
		require.NotNil(t, r8.ApplicationError, name)
		require.Nil(t, r8.Payload, name)
		require.Len(t, reportRows(t, core, 0), 6, name)
	}
	r10, err := c.AckReports(&coreapis.AckReportsRequest{Now: 1, Payload: &corepb.AckReportsRequest{Ids: []uint64{2, 3}}}, nil)
	require.NoError(t, err)
	require.Nil(t, r10.ApplicationError)
	require.Equal(t, []uint64{4, 5, 6, 8}, reportIDs(t, core), "the adopted and the flushed mark of slice 1 are gone, and nothing else is")
	r11, err := c.ListReports(&coreapis.ListReportsRequest{Payload: &corepb.ListReportsRequest{}}, nil)
	require.NoError(t, err)
	require.Len(t, r11.Payload.Reports, 4)

	g, err := c.RunGC(&coreapis.RunGCRequest{Now: 1_000_000, Payload: &corepb.RunGCRequest{RetainNanos: -1}}, nil)
	require.NoError(t, err)
	require.NotNil(t, g.ApplicationError, "a negative retain period")
	require.Equal(t, 4, countSlices(t, core), "and nothing was purged")
	g, err = c.RunGC(&coreapis.RunGCRequest{Now: 1_000_000, Payload: &corepb.RunGCRequest{}}, nil)
	require.NoError(t, err)
	require.Nil(t, g.ApplicationError)
	require.EqualValues(t, 2, g.Payload.PurgedSlices)
}

// Run the same random operations on a core and on a restored copy of it. Responses
// must be identical: no hidden nondeterminism, and restore rebuilds every index and keeps the
// clock and the numbering. The times of the requests jump around, back and forth, and the clock
// must not.
func TestCore_ReplayEquivalenceAfterRestore(t *testing.T) {
	var total replayStats
	for seed := int64(1); seed <= 16; seed++ {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			total.add(replayEquivalence(t, seed))
		})
	}
	// the seeds have to get somewhere: a test that never finalizes or purges proves little
	t.Logf("what the seeds did: %+v", total)
	require.Positive(t, total.finalizedAtRestore, "finalized slices at the restore point")
	require.Positive(t, total.adoptedAtRestore, "adopted slices at the restore point")
	require.Positive(t, total.reportsAtRestore, "reports owed at the restore point")
	require.Positive(t, total.orphansAtRestore, "reports owed for a slice that is purged at the restore point")
	require.Positive(t, total.skipped, "slices that were skipped, their path being there")
	require.Positive(t, total.skippedOwed, "slices that were skipped, their object being of a slice that is purged with a mark still owed")
	require.Positive(t, total.duplicates, "slices that were skipped, their path being earlier in the same request")
	require.Positive(t, total.nothingNew, "requests in which every slice was skipped")
	require.Positive(t, total.readopted, "objects that were adopted again after their slice was purged")
	require.Positive(t, total.adopted, "slices adopted")
	require.Positive(t, total.finalized, "slices finalized")
	require.Positive(t, total.noop, "finalizes that finalized nothing")
	require.Positive(t, total.above, "finalizes with a seq above every slice")
	require.Positive(t, total.purged, "purges")
	require.Positive(t, total.ackedAdopted, "acknowledgements of adopted marks that were owed")
	require.Positive(t, total.ackedFlushed, "acknowledgements of flushed marks that were owed")
	require.Positive(t, total.reacked, "acknowledgements of ids that were not owed")
	require.Positive(t, total.listed, "listings of reports")
	require.Positive(t, total.listedAfter, "listings of reports that start after an id, and find some")
	require.Positive(t, total.listedPastTheEnd, "listings of reports that start after an id, and find none")
	require.Positive(t, total.ticks, "ticks")
	require.Positive(t, total.clockMoved, "updates that moved the clock")
	require.Positive(t, total.behind, "updates with a time behind the clock")
	require.Positive(t, total.adoptedBehind, "slices adopted by a request with a time behind the clock")
	require.Positive(t, total.finalizedBehind, "slices finalized by a request with a time behind the clock")
	require.Positive(t, total.purgedBehind, "slices purged by a request with a time behind the clock, which the clock made due")
	require.Positive(t, total.clockListed, "listings of slices, with the clock")
}

// replayStats counts what a replay did, to see that it did enough.
type replayStats struct {
	finalizedAtRestore, adoptedAtRestore, reportsAtRestore, orphansAtRestore   int
	adopted, skipped, duplicates, nothingNew, readopted, skippedOwed           int
	finalized, noop, above, purged                                             int
	ackedAdopted, ackedFlushed, reacked, listed, listedAfter, listedPastTheEnd int
	ticks, clockMoved, behind, clockListed                                     int
	adoptedBehind, finalizedBehind, purgedBehind                               int
}

func (s *replayStats) add(o replayStats) {
	s.finalizedAtRestore += o.finalizedAtRestore
	s.adoptedAtRestore += o.adoptedAtRestore
	s.reportsAtRestore += o.reportsAtRestore
	s.orphansAtRestore += o.orphansAtRestore
	s.adopted += o.adopted
	s.skipped += o.skipped
	s.skippedOwed += o.skippedOwed
	s.duplicates += o.duplicates
	s.nothingNew += o.nothingNew
	s.readopted += o.readopted
	s.finalized += o.finalized
	s.noop += o.noop
	s.above += o.above
	s.purged += o.purged
	s.ackedAdopted += o.ackedAdopted
	s.ackedFlushed += o.ackedFlushed
	s.reacked += o.reacked
	s.listed += o.listed
	s.listedAfter += o.listedAfter
	s.listedPastTheEnd += o.listedPastTheEnd
	s.ticks += o.ticks
	s.clockMoved += o.clockMoved
	s.behind += o.behind
	s.clockListed += o.clockListed
	s.adoptedBehind += o.adoptedBehind
	s.finalizedBehind += o.finalizedBehind
	s.purgedBehind += o.purgedBehind
}

// The operations of the replay test.
const (
	opAdopt = iota
	opFinalize
	opGC
	opProgress
	opListSlices
	opList
	opAck
	opTick
)

// updates reports whether an operation of the replay test is an update, which moves the clock.
func updates(kind int) bool {
	switch kind {
	case opAdopt, opFinalize, opGC, opAck, opTick:
		return true
	}
	return false
}

// replayObjects is how many objects the adoptions of the replay test draw from: few enough that
// an object comes again, in the same request and after its slice was purged.
const replayObjects = 7

func replayEquivalence(t *testing.T, seed int64) (stats replayStats) {
	rnd := rand.New(rand.NewSource(seed))
	a := newCore(t)
	const epoch = int64(1_000_000_000_000)
	now := epoch                // the time of the request: it goes back and forth, as the times of leaders do
	wantClock := int64(0)       // what the clock of every core has to be: the largest time any update carried
	var adopted []uint64        // the number of every slice the first core adopted, purged ones too
	var listed []*corepb.Report // what the last ListReports of the first core said: a worker acknowledges what it read, which may be stale by then
	var lastFinalize uint64     // the seq of the last FinalizeThrough, to retry
	owed := &outboxModel{}      // the marks that are owed, worked out from the slices
	model := map[uint64]sliceState{}
	everAdopted := map[string]bool{} // the objects that some slice was made of, purged or not
	nextNumber := uint64(1)          // the number the next new slice gets
	// the operations, with the weight they get
	kinds := []int{
		opAdopt, opAdopt, opAdopt, opFinalize, opFinalize, opFinalize,
		opGC, opProgress, opListSlices, opList, opList, opAck, opAck, opAck, opTick, opTick,
	}

	step := 0
	op := func(cores ...*Core) {
		step++
		// every random choice is made once per operation, before any core runs it
		// the time of the request: usually a little after the clock, sometimes a lot, the same
		// as the last request, or behind the clock, as when the leader changes to a replica whose
		// wall clock is behind
		base := max(wantClock, epoch)
		switch rnd.Intn(10) {
		case 0, 1:
			now = base - int64(rnd.Intn(90))*int64(time.Second)
		case 2:
			// the same time again
		case 3:
			now = base + int64(time.Minute)
		default:
			now = base + int64(rnd.Intn(6))*int64(time.Second)
		}
		kind := kinds[rnd.Intn(len(kinds))]
		retain := time.Duration(rnd.Intn(180)) * time.Second
		howMany := rnd.Intn(5) // slices in an adoption, 0 to 4
		var objects [4]uint64  // which objects: from a few, so that they come again
		var spans [4][2]uint32 // the key range of each slice of an adoption
		for i := range objects {
			objects[i] = uint64(1 + rnd.Intn(replayObjects))
			lo := uint32(rnd.Intn(1 << 30))
			spans[i] = [2]uint32{lo, lo + uint32(rnd.Intn(1<<30))}
		}
		finalizePick := rnd.Intn(1 << 20)
		listLimit := int32(rnd.Intn(4))
		listAfter := (nextNumber - 1) * uint64(rnd.Intn(3)) / 3 // after no slice, or after a third or two thirds of them
		ackN := 1 + rnd.Intn(3)
		ackPicks := [3]int{rnd.Intn(1 << 20), rnd.Intn(1 << 20), rnd.Intn(1 << 20)}
		listAfterID := uint64(rnd.Intn(int(2*nextNumber) + 3)) // after no report, or after an id that is owed, was acknowledged or is beyond them all
		if rnd.Intn(3) == 0 {
			listAfterID = 0
		}
		pageSize := int32(1 + rnd.Intn(4))

		// the clock after the operation: an update moves it to the time of its request if that is
		// later, and nothing else does
		clockBefore := wantClock
		behind := false
		if updates(kind) {
			wantClock = max(wantClock, now)
			behind = now < clockBefore
			if behind {
				stats.behind++
			}
			if wantClock > clockBefore {
				stats.clockMoved++
			}
		}

		var slices []*corepb.StagedSlice
		for i := 0; i < howMany; i++ {
			slices = append(slices, stagedKeys(objects[i], spans[i][0], spans[i][1]))
		}

		// what is flushed through: mostly a seq among the slices, sometimes none of them, below,
		// above all of them or the last one again, which is a retry
		finalizeSeq := uint64(0)
		if kind == opFinalize {
			last := nextNumber - 1
			switch r := finalizePick % 10; {
			case r == 0:
				finalizeSeq = 0
			case r == 1:
				finalizeSeq = last + 1 + uint64(finalizePick/10%3)
			case r == 2:
				finalizeSeq = math.MaxUint64
			case r == 3:
				finalizeSeq = lastFinalize
			default:
				finalizeSeq = uint64(finalizePick/10) % (last + 1)
			}
		}

		// what a worker acknowledges: mostly marks it read, from a listing that may be stale by
		// now, sometimes the id of a mark that is not owed (of a slice that owes the other kind, or
		// whose mark was acknowledged already) or one that does not exist
		var acks []uint64
		if kind == opAck {
			for i := 0; i < ackN; i++ {
				switch {
				case ackPicks[i]%10 == 9 || (len(listed) == 0 && len(adopted) == 0):
					acks = append(acks, 2*nextNumber+500)
				case len(adopted) > 0 && (ackPicks[i]%10 == 8 || len(listed) == 0):
					acks = append(acks, 2*adopted[(ackPicks[i]/10)%len(adopted)]+uint64(ackPicks[i]/1000%2))
				default:
					acks = append(acks, listed[(ackPicks[i]/10)%len(listed)].Id)
				}
			}
		}
		slicesBefore := sliceStates(t, cores[0])
		require.Equal(t, model, slicesBefore, "seed %d: the slices are what the model says before op kind %d", seed, kind)

		// what the operation must do, worked out from the slices before it, and from the clock
		var wantFinalized []uint64
		var wantPurged int32
		var wantNew []*corepb.StagedSlice
		wantDuplicates, wantOwedSkips := 0, 0
		switch kind {
		case opFinalize:
			wantFinalized = finalizable(slicesBefore, finalizeSeq)
		case opGC:
			for _, s := range slicesBefore {
				if s.finalized && wantClock-s.finalizedAt >= int64(retain) {
					wantPurged++
				}
			}
		case opAdopt:
			// a slice is new if no slice that is there, no slice that was purged and has a mark still owed, and
			// no slice earlier in the request, has its path
			known := map[string]bool{}
			for _, s := range slicesBefore {
				known[s.path] = true
			}
			owedObjects := map[string]bool{}
			for _, row := range owed.list() {
				if _, there := slicesBefore[row.ID/2]; !there {
					owedObjects[row.Path] = true
					known[row.Path] = true
				}
			}
			inRequest := map[string]bool{}
			for _, s := range slices {
				if owedObjects[s.Path] && !inRequest[s.Path] {
					wantOwedSkips++
				}
				if !known[s.Path] {
					wantNew = append(wantNew, s)
				}
				if inRequest[s.Path] {
					wantDuplicates++
				}
				known[s.Path] = true
				inRequest[s.Path] = true
			}
		}

		var outs []string
		for _, c := range cores {
			var out string
			switch kind {
			case opAdopt:
				r, err := c.AdoptSlices(&coreapis.AdoptSlicesRequest{Now: now, Payload: &corepb.AdoptSlicesRequest{Slices: slices}}, nil)
				require.NoError(t, err)
				out = dump(r.Payload, r.ApplicationError)
				require.Nil(t, r.ApplicationError)
				require.EqualValues(t, len(wantNew), r.Payload.Adopted, "seed %d: slices adopted", seed)
				if c == cores[0] {
					stats.adopted += len(wantNew)
					stats.skipped += len(slices) - len(wantNew)
					stats.duplicates += wantDuplicates
					stats.skippedOwed += wantOwedSkips
					if len(slices) > 0 && len(wantNew) == 0 {
						stats.nothingNew++
					}
					for _, s := range wantNew {
						if everAdopted[s.Path] {
							stats.readopted++
						}
						everAdopted[s.Path] = true
						adopted = append(adopted, nextNumber)
						model[nextNumber] = sliceState{lo: s.KeyLo, hi: s.KeyHi, adoptedAt: wantClock, path: s.Path}
						nextNumber++
						if behind {
							stats.adoptedBehind++
						}
					}
				}
			case opFinalize:
				r, err := c.FinalizeThrough(&coreapis.FinalizeThroughRequest{Now: now, Payload: &corepb.FinalizeThroughRequest{Seq: finalizeSeq}}, nil)
				require.NoError(t, err)
				out = dump(r.Payload, r.ApplicationError)
				require.Nil(t, r.ApplicationError)
				require.EqualValues(t, len(wantFinalized), r.Payload.Finalized, "seed %d: slices finalized through %d", seed, finalizeSeq)
				if c == cores[0] {
					lastFinalize = finalizeSeq
					for _, seq := range wantFinalized {
						s := model[seq]
						s.finalized, s.finalizedAt = true, wantClock
						model[seq] = s
						if behind {
							stats.finalizedBehind++
						}
					}
					stats.finalized += len(wantFinalized)
					if len(wantFinalized) == 0 {
						stats.noop++
					}
					if finalizeSeq > nextNumber-1 {
						stats.above++
					}
				}
			case opGC:
				r, err := c.RunGC(&coreapis.RunGCRequest{Now: now, Payload: &corepb.RunGCRequest{RetainNanos: int64(retain)}}, nil)
				require.NoError(t, err)
				out = dump(r.Payload, r.ApplicationError)
				require.Equal(t, wantPurged, r.Payload.PurgedSlices, "seed %d: slices purged", seed)
				if c == cores[0] {
					stats.purged += int(r.Payload.PurgedSlices)
					for seq, s := range model {
						if s.finalized && wantClock-s.finalizedAt >= int64(retain) {
							delete(model, seq)
							// due by the clock, and not by the time of the request
							if now-s.finalizedAt < int64(retain) {
								stats.purgedBehind++
							}
						}
					}
				}
			case opProgress:
				out = dumpProgress(t, c)
				require.EqualValues(t, nextNumber-1, progress(t, c).LastSeq, "seed %d: the last number", seed)
			case opListSlices:
				r, err := c.ListSlices(&coreapis.ListSlicesRequest{Payload: &corepb.ListSlicesRequest{AfterSeq: listAfter, Limit: listLimit}}, nil)
				require.NoError(t, err)
				out = dump(r.Payload, r.ApplicationError)
				// the clock comes with the slices, and is at least the time of every one of them
				require.EqualValues(t, wantClock, r.Payload.Clock, "seed %d: the clock that ListSlices reports", seed)
				for _, s := range r.Payload.Slices {
					require.Equal(t, model[s.Seq].adoptedAt, s.AdoptedAt, "seed %d: slice %d is listed with its adoption time", seed, s.Seq)
					require.Equal(t, model[s.Seq].path, s.ObjectPath, "seed %d: slice %d is listed with its path", seed, s.Seq)
					require.LessOrEqual(t, s.AdoptedAt, r.Payload.Clock, "seed %d: slice %d", seed, s.Seq)
				}
				if c == cores[0] {
					stats.clockListed++
				}
			case opList:
				r, err := c.ListReports(&coreapis.ListReportsRequest{Now: now, Payload: &corepb.ListReportsRequest{Limit: listLimit, AfterId: listAfterID}}, nil)
				require.NoError(t, err)
				out = dump(r.Payload, r.ApplicationError)
				// the page is what the model says: the marks that are owed above after_id, the first ones
				var wantPage []reportRow
				for _, row := range owed.list() {
					if row.ID > listAfterID && (listLimit == 0 || len(wantPage) < int(listLimit)) {
						wantPage = append(wantPage, row)
					}
				}
				require.Equal(t, wantPage, rowsOfReports(r.Payload.Reports), "seed %d: the page after %d, limit %d", seed, listAfterID, listLimit)
				if c == cores[0] {
					listed = r.Payload.Reports
					stats.listed++
					if listAfterID > 0 && len(wantPage) > 0 {
						stats.listedAfter++
					}
					if listAfterID > 0 && len(wantPage) == 0 {
						stats.listedPastTheEnd++
					}
				}
			case opAck:
				r, err := c.AckReports(&coreapis.AckReportsRequest{Now: now, Payload: &corepb.AckReportsRequest{Ids: acks}}, nil)
				require.NoError(t, err)
				out = dump(r.Payload, r.ApplicationError)
			case opTick:
				r, err := c.Tick(&coreapis.TickRequest{Now: now, Payload: &corepb.TickRequest{}}, nil)
				require.NoError(t, err)
				out = dump(r.Payload, r.ApplicationError)
				require.Nil(t, r.ApplicationError)
				require.EqualValues(t, wantClock, r.Payload.Clock, "seed %d: the clock after a tick", seed)
				if c == cores[0] {
					stats.ticks++
				}
			}
			require.EqualValues(t, wantClock, clockOf(t, c), "seed %d: the clock after op kind %d at %d", seed, kind, now)
			// read the state after each operation as well, and audit the indexes now and then
			outs = append(outs, out+"|"+dumpReads(t, c))
			if step%10 == 0 {
				audit(t, c)
			}
		}
		for i := 1; i < len(outs); i++ {
			if outs[0] != outs[i] {
				t.Fatalf("seed %d diverged after op kind %d:\n  A: %.800s\n  B: %.800s", seed, kind, outs[0], outs[i])
			}
		}

		// the slices are what the model says, whichever core is asked
		slicesAfter := sliceStates(t, cores[0])
		require.Equal(t, model, slicesAfter, "seed %d: the slices after op kind %d", seed, kind)
		requireFinalizedFirst(t, slicesAfter)
		requireAdoptionTimesGrow(t, slicesAfter, wantClock)
		requireOnePath(t, slicesAfter)

		// the marks that are owed are the ones the slices say, less what was acknowledged: a slice
		// that was adopted owes the adopted mark, a slice that was finalized the flushed one, and
		// nothing else makes or loses one
		owed.observe(slicesBefore, slicesAfter)
		for _, id := range acks {
			switch row, ok := owed.rows[id]; {
			case !ok:
				stats.reacked++
			case row.Kind == adoptedKind:
				stats.ackedAdopted++
			default:
				stats.ackedFlushed++
			}
		}
		owed.ack(acks)
		require.Equal(t, owed.list(), reportRows(t, cores[0], corepb.MaxBatch), "seed %d: the reports owed after op kind %d", seed, kind)
		for _, c := range cores {
			require.Equal(t, owed.list(), reportRowsPaged(t, c, pageSize), "seed %d: the reports owed after op kind %d, read in pages of %d", seed, kind, pageSize)
		}
	}
	before, after := 40+rnd.Intn(80), 100+rnd.Intn(60)
	// the random ops draw from rnd once per call, so call them with all cores at once
	for i := 0; i < before; i++ {
		op(a)
	}
	// whatever the seed did, the snapshot holds slices that are only adopted
	beforeRestorePoint := sliceStates(t, a)
	adoptOK(t, a, now, stagedKeys(100, 0, uint32(full)), stagedKeys(101, 0, uint32(full)))
	wantClock = max(wantClock, now)
	for _, obj := range []uint64{100, 101} {
		model[nextNumber] = sliceState{hi: uint32(full), adoptedAt: wantClock, path: object(obj)}
		adopted = append(adopted, nextNumber)
		nextNumber++
	}
	owed.observe(beforeRestorePoint, sliceStates(t, a))

	// the copy is restored under another replica prefix, in the same store
	b := newCoreOn(t, a.badgerStore.Store(), []byte{0x1d, 0x36, 0x00, 0x77}, 0, full)
	states := sliceStates(t, a)
	for _, s := range states {
		if s.finalized {
			stats.finalizedAtRestore++
		} else {
			stats.adoptedAtRestore++
		}
	}
	for _, r := range reportRows(t, a, corepb.MaxBatch) {
		stats.reportsAtRestore++
		if _, ok := states[r.ID/2]; !ok {
			stats.orphansAtRestore++
		}
	}
	snapshotInto(t, a, b)
	audit(t, b)
	require.EqualValues(t, wantClock, clockOf(t, a), "seed %d: the clock before the restore", seed)
	require.EqualValues(t, wantClock, clockOf(t, b), "seed %d: and the restored core has it", seed)
	require.EqualValues(t, nextNumber-1, progress(t, b).LastSeq, "seed %d: and the numbering", seed)
	require.Equal(t, dumpReads(t, a), dumpReads(t, b), "seed %d: a restored core reads the same", seed)
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, b), "seed %d: and writes the same snapshot", seed)
	require.Equal(t, dumpState(t, a), dumpState(t, b), "seed %d: and holds the same rows, indexes included", seed)
	for i := 0; i < after; i++ {
		op(a, b)
	}
	audit(t, a)
	audit(t, b)
	require.Equal(t, dumpReads(t, a), dumpReads(t, b), "seed %d: and still does", seed)
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, b), "seed %d: and still writes the same snapshot", seed)
	require.Equal(t, dumpState(t, a), dumpState(t, b), "seed %d: and still holds the same rows", seed)
	return stats
}

// finalizable is what FinalizeThrough has to finalize, worked out from the slices as they are:
// the slices that are not finalized, in order, up to seq.
func finalizable(slices map[uint64]sliceState, seq uint64) []uint64 {
	var out []uint64
	for _, s := range unfinalizedSeqs(slices) {
		if s > seq {
			break
		}
		out = append(out, s)
	}
	return out
}

// unfinalizedSeqs is the sequence number of every slice that is not finalized, in order.
func unfinalizedSeqs(slices map[uint64]sliceState) []uint64 {
	var out []uint64
	for seq, s := range slices {
		if !s.finalized {
			out = append(out, seq)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// requireAdoptionTimesGrow checks that the adoption times of the slices do not go back with the
// sequence numbers, and are not above the clock: the slices are adopted in order, and the clock
// does not go back whatever the times of the requests do.
func requireAdoptionTimesGrow(t *testing.T, slices map[uint64]sliceState, clock int64) {
	t.Helper()
	var seqs []uint64
	for seq := range slices {
		seqs = append(seqs, seq)
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	var last int64
	for _, seq := range seqs {
		at := slices[seq].adoptedAt
		require.GreaterOrEqual(t, at, last, "slice %d was adopted before the slice before it", seq)
		require.LessOrEqual(t, at, clock, "slice %d was adopted after the clock", seq)
		last = at
	}
}

// requireOnePath checks that no two slices are of one object.
func requireOnePath(t *testing.T, slices map[uint64]sliceState) {
	t.Helper()
	seen := map[string]uint64{}
	for seq, s := range slices {
		other, dup := seen[s.path]
		require.False(t, dup, "slices %d and %d are of one object, %s", other, seq, s.path)
		seen[s.path] = seq
	}
}

// requireFinalizedFirst checks that every finalized slice comes before every slice that is not
// finalized, as it does in a core that has not been merged with another: slices are adopted in
// order, and FinalizeThrough finalizes from the front.
func requireFinalizedFirst(t *testing.T, slices map[uint64]sliceState) {
	t.Helper()
	unfinalized := unfinalizedSeqs(slices)
	if len(unfinalized) == 0 {
		return
	}
	for seq, s := range slices {
		if s.finalized {
			require.Less(t, seq, unfinalized[0], "slice %d is finalized behind slice %d, which is not", seq, unfinalized[0])
		}
	}
}

// ---------------------------------------------------------------- helpers

// replicaPrefix is the replica prefix of the cores of the tests, unless they need several.
var replicaPrefix = []byte{0x1d, 0x36, 0x00, 0x00}

// The kinds of a report, short.
const (
	adoptedKind = corepb.ReportKind_REPORT_KIND_ADOPTED
	flushedKind = corepb.ReportKind_REPORT_KIND_FLUSHED
)

// newCore builds a core over the whole keyspace, on a store of its own.
func newCore(t *testing.T) *Core {
	t.Helper()
	return newCoreWithBounds(t, 0x00000000, full)
}

// newCoreWithBounds builds a core over [lower, upper], on a store of its own.
func newCoreWithBounds(t *testing.T, lower, upper cluster.ShardKey) *Core {
	t.Helper()
	return newCoreOn(t, newStore(t), replicaPrefix, lower, upper)
}

// newCoreOn builds a core on a given store.
func newCoreOn(t *testing.T, badgerStore *store.BadgerStore, prefix []byte, lower, upper cluster.ShardKey) *Core {
	t.Helper()
	return NewCore(badgerStore, prefix, lower, upper)
}

func newStore(t *testing.T) *store.BadgerStore {
	t.Helper()
	badgerStore, err := store.NewBadgerInMemoryStore()
	require.NoError(t, err)
	t.Cleanup(badgerStore.Close)
	return badgerStore
}

func errReason(e *mrpc.Error) string {
	if e == nil {
		return ""
	}
	for _, c := range e.Context {
		if c.Key == "reason" {
			return c.Value
		}
	}
	return ""
}

// object is the path of staged object n.
func object(n uint64) string { return fmt.Sprintf("staging/%d", n) }

// staged is the slice of staged object n that covers the whole keyspace. The number of the
// object is its own: the core numbers the slices it adopts as it likes, and the first slice
// adopted is number 1, whichever object it is of.
func staged(n uint64) *corepb.StagedSlice { return stagedKeys(n, 0, uint32(full)) }

// stagedKeys is the slice of staged object n that covers the keys [lo, hi].
func stagedKeys(n uint64, lo, hi uint32) *corepb.StagedSlice {
	return &corepb.StagedSlice{Path: object(n), Offset: 0, Length: 100, KeyLo: lo, KeyHi: hi, RegisteredAt: int64(n)}
}

// adopt sends AdoptSlices and returns the whole response; it fails only on an error that is
// not the core's own.
func adopt(t *testing.T, c *Core, at int64, slices ...*corepb.StagedSlice) *coreapis.AdoptSlicesResponse {
	t.Helper()
	r, err := c.AdoptSlices(&coreapis.AdoptSlicesRequest{Now: at, Payload: &corepb.AdoptSlicesRequest{Slices: slices}}, nil)
	require.NoError(t, err)
	return r
}

// adoptCount adopts slices, requires that the core took the request, and returns how many were new.
func adoptCount(t *testing.T, c *Core, at int64, slices ...*corepb.StagedSlice) int32 {
	t.Helper()
	r := adopt(t, c, at, slices...)
	require.Nil(t, r.ApplicationError, "%v", r.ApplicationError)
	require.NotNil(t, r.Payload)
	return r.Payload.Adopted
}

// adoptOK adopts slices and requires that every one of them was new.
func adoptOK(t *testing.T, c *Core, at int64, slices ...*corepb.StagedSlice) {
	t.Helper()
	require.EqualValues(t, len(slices), adoptCount(t, c, at, slices...), "every slice is new")
}

// finalizeThrough says that everything up to seq is flushed, at the time at, and returns how
// many slices were finalized.
func finalizeThrough(t *testing.T, c *Core, at int64, seq uint64) int32 {
	t.Helper()
	r, err := c.FinalizeThrough(&coreapis.FinalizeThroughRequest{Now: at, Payload: &corepb.FinalizeThroughRequest{Seq: seq}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError, "%v", r.ApplicationError)
	return r.Payload.Finalized
}

// allSeqs is the number of every slice row, finalized or not.
func allSeqs(t *testing.T, c *Core) []uint64 {
	t.Helper()
	var out []uint64
	for _, s := range sliceRows(t, c) {
		out = append(out, s.Seq)
	}
	return out
}

// sliceRows is every slice row, finalized or not, in order of number.
func sliceRows(t *testing.T, c *Core) []*corepb.Slice {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	slices, err := c.slices.table.ListAll(txn, []byte{})
	require.NoError(t, err)
	return slices
}

// slicePaths is the object path of every slice row, in order of number.
func slicePaths(t *testing.T, c *Core) []string {
	t.Helper()
	var out []string
	for _, s := range sliceRows(t, c) {
		out = append(out, s.ObjectPath)
	}
	return out
}

// seqOfPath is the number of the slice of an object, which must be there.
func seqOfPath(t *testing.T, c *Core, path string) uint64 {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	seq, found, err := c.slices.SeqByPath(txn, path)
	require.NoError(t, err)
	require.True(t, found, "no slice of %s", path)
	return seq
}

// pathIndex is every path the path index holds, in order of path.
func pathIndex(t *testing.T, c *Core) []string {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	var out []string
	require.NoError(t, c.slices.paths.EachEntry(txn, func(key []byte, value []byte) (bool, error) {
		out = append(out, string(key))
		return true, nil
	}))
	return out
}

// requireLastSeq checks the number of the last slice that the core says it adopted.
func requireLastSeq(t *testing.T, c *Core, seq uint64, msgAndArgs ...any) {
	t.Helper()
	require.EqualValues(t, seq, progress(t, c).LastSeq, msgAndArgs...)
}

// clockOf is the clock the core reports, in the response that carries it with the slices.
func clockOf(t *testing.T, c *Core) int64 {
	t.Helper()
	r, err := c.ListSlices(&coreapis.ListSlicesRequest{Payload: &corepb.ListSlicesRequest{Limit: 1}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return r.Payload.Clock
}

// tick sends Tick at the time at and returns the clock it answers with.
func tick(t *testing.T, c *Core, at int64) int64 {
	t.Helper()
	r, err := c.Tick(&coreapis.TickRequest{Now: at, Payload: &corepb.TickRequest{}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return r.Payload.Clock
}

func progress(t *testing.T, c *Core) *corepb.GetProgressResponse {
	t.Helper()
	r, err := c.GetProgress(&coreapis.GetProgressRequest{Payload: &corepb.GetProgressRequest{}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return r.Payload
}

// addSlice adopts a new object as a slice that covers the whole keyspace. It returns the
// number of the slice, which is the last one the core has given. The object is named after the
// number, in a namespace of its own, so that the tests that name their objects and the ones that
// just add slices do not meet.
func addSlice(t *testing.T, c *Core, at int64) uint64 {
	t.Helper()
	return addSliceKeys(t, c, at, 0, uint32(full))
}

// addSliceKeys is addSlice for a slice that covers the keys [lo, hi].
func addSliceKeys(t *testing.T, c *Core, at int64, lo, hi uint32) uint64 {
	t.Helper()
	seq := progress(t, c).LastSeq + 1
	adoptOK(t, c, at, &corepb.StagedSlice{Path: autoPath(seq), Length: 100, KeyLo: lo, KeyHi: hi})
	require.EqualValues(t, seq, progress(t, c).LastSeq)
	return seq
}

// autoPath is the path of the object that addSlice made slice seq of.
func autoPath(seq uint64) string { return fmt.Sprintf("auto/%d", seq) }

// autoStaged is the slice of the object that addSlice made slice seq of, as the StagingService
// would list it again: the key range is the one that was adopted if the caller says so.
func autoStaged(seq uint64, lo, hi uint32) *corepb.StagedSlice {
	return &corepb.StagedSlice{Path: autoPath(seq), Length: 100, KeyLo: lo, KeyHi: hi}
}

func listSeqs(t *testing.T, c *Core, after uint64) []uint64 {
	t.Helper()
	r, err := c.ListSlices(&coreapis.ListSlicesRequest{Payload: &corepb.ListSlicesRequest{AfterSeq: after}}, nil)
	require.NoError(t, err)
	var out []uint64
	for _, s := range r.Payload.Slices {
		out = append(out, s.Seq)
	}
	return out
}

func runGC(t *testing.T, c *Core, at int64, retain time.Duration) *corepb.RunGCResponse {
	t.Helper()
	r, err := c.RunGC(&coreapis.RunGCRequest{Now: at, Payload: &corepb.RunGCRequest{RetainNanos: int64(retain)}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return r.Payload
}

// reportRow is a Report as a plain value, to compare.
type reportRow struct {
	ID    uint64
	Kind  corepb.ReportKind
	Path  string
	KeyLo uint32
	KeyHi uint32
}

// reportOf is the report with the id that the mark of a kind for slice seq has.
func reportOf(seq uint64, kind corepb.ReportKind, path string, lo, hi uint32) reportRow {
	id := 2 * seq
	if kind == flushedKind {
		id++
	}
	return reportRow{ID: id, Kind: kind, Path: path, KeyLo: lo, KeyHi: hi}
}

// owedAdopted is the adopted mark of slice seq, if it is of the staged object of the same
// number, and covers the whole keyspace.
func owedAdopted(seq uint64) reportRow {
	return reportOf(seq, adoptedKind, object(seq), 0, uint32(full))
}

// owedFlushed is the flushed mark of slice seq, if it is of the staged object of the same
// number, and covers the whole keyspace.
func owedFlushed(seq uint64) reportRow {
	return reportOf(seq, flushedKind, object(seq), 0, uint32(full))
}

// autoAdopted and autoFlushed are the marks of a slice that addSlice made.
func autoAdopted(seq uint64) reportRow {
	return reportOf(seq, adoptedKind, autoPath(seq), 0, uint32(full))
}

func autoFlushed(seq uint64) reportRow {
	return reportOf(seq, flushedKind, autoPath(seq), 0, uint32(full))
}

// outbox is the marks that are owed for slices that are of the staged objects of the same
// numbers and cover the whole keyspace: an adopted mark for each of the slices in adopted and
// a flushed one for each in flushed, in order of id.
func outbox(adopted, flushed []uint64) []reportRow {
	var out []reportRow
	for _, seq := range adopted {
		out = append(out, owedAdopted(seq))
	}
	for _, seq := range flushed {
		out = append(out, owedFlushed(seq))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// reportRows is what ListReports returns, as plain values.
func reportRows(t *testing.T, c *Core, limit int32) []reportRow {
	t.Helper()
	r, err := c.ListReports(&coreapis.ListReportsRequest{Payload: &corepb.ListReportsRequest{Limit: limit}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return rowsOfReports(r.Payload.Reports)
}

// reportRowsAfter is what ListReports returns for a page that starts after an id, as plain values.
func reportRowsAfter(t *testing.T, c *Core, afterID uint64, limit int32) []reportRow {
	t.Helper()
	r, err := c.ListReports(&coreapis.ListReportsRequest{Payload: &corepb.ListReportsRequest{Limit: limit, AfterId: afterID}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return rowsOfReports(r.Payload.Reports)
}

// rowsOfReports is reports as plain values.
func rowsOfReports(reports []*corepb.Report) []reportRow {
	var out []reportRow
	for _, x := range reports {
		out = append(out, reportRow{x.Id, x.Kind, x.Path, x.KeyLo, x.KeyHi})
	}
	return out
}

// reportRowsPaged reads the whole outbox the way a worker does that pages: each page starts after
// the last id of the one before, until a page comes back empty. No page is longer than pageSize.
func reportRowsPaged(t *testing.T, c *Core, pageSize int32) []reportRow {
	t.Helper()
	var out []reportRow
	after := uint64(0)
	for pages := 0; ; pages++ {
		require.Less(t, pages, 100_000, "paging must end")
		page := reportRowsAfter(t, c, after, pageSize)
		if len(page) == 0 {
			return out
		}
		require.LessOrEqual(t, len(page), int(pageSize))
		require.Greater(t, page[0].ID, after, "a page starts above after_id")
		out = append(out, page...)
		after = page[len(page)-1].ID
	}
}

// reportIDs is the id of every report that is owed, in the order they are listed in.
func reportIDs(t *testing.T, c *Core) []uint64 {
	t.Helper()
	var out []uint64
	for _, r := range reportRows(t, c, corepb.MaxBatch) {
		out = append(out, r.ID)
	}
	return out
}

// ackReports acknowledges marks and requires that the core took the request.
func ackReports(t *testing.T, c *Core, ids ...uint64) {
	t.Helper()
	ackReportsAt(t, c, 0, ids...)
}

// sliceState is what a test needs of a slice to tell which marks it owes, and what has become
// of it.
type sliceState struct {
	finalized   bool
	adoptedAt   int64
	finalizedAt int64
	lo, hi      uint32
	path        string
}

// sliceStates is the state of every slice row, by sequence number.
func sliceStates(t *testing.T, c *Core) map[uint64]sliceState {
	t.Helper()
	slices := sliceRows(t, c)
	out := make(map[uint64]sliceState, len(slices))
	for _, s := range slices {
		out[s.Seq] = sliceState{finalized: s.FinalizedAt != 0, adoptedAt: s.AdoptedAt, finalizedAt: s.FinalizedAt, lo: s.KeyLo, hi: s.KeyHi, path: s.ObjectPath}
	}
	return out
}

// outboxModel is the marks a shard owes, worked out from outside the core: from what the
// slices went through, and from what was acknowledged, not from the reports table.
type outboxModel struct {
	rows map[uint64]reportRow
}

// observe adds the marks owed for the slices that came into being between the two states (the
// adopted mark), and for those that became finalized (the flushed one).
func (m *outboxModel) observe(before, after map[uint64]sliceState) {
	if m.rows == nil {
		m.rows = map[uint64]reportRow{}
	}
	for seq, a := range after {
		b, existed := before[seq]
		if !existed {
			m.rows[2*seq] = reportRow{ID: 2 * seq, Kind: adoptedKind, Path: a.path, KeyLo: a.lo, KeyHi: a.hi}
		}
		if a.finalized && !(existed && b.finalized) {
			m.rows[2*seq+1] = reportRow{ID: 2*seq + 1, Kind: flushedKind, Path: a.path, KeyLo: a.lo, KeyHi: a.hi}
		}
	}
}

// ack removes the rows with the named ids.
func (m *outboxModel) ack(ids []uint64) {
	for _, id := range ids {
		delete(m.rows, id)
	}
}

// list is the rows in order of id.
func (m *outboxModel) list() []reportRow {
	var out []reportRow
	for _, row := range m.rows {
		out = append(out, row)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// countSlices is the number of slice rows, finalized or not.
func countSlices(t *testing.T, c *Core) int {
	t.Helper()
	return len(sliceRows(t, c))
}

// sliceRow is the stored row of a slice, or nil if there is none.
func sliceRow(t *testing.T, c *Core, seq uint64) *corepb.Slice {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	s, err := c.slices.Get(txn, seq)
	if err != nil {
		require.ErrorIs(t, err, store.ErrNotFound)
		return nil
	}
	return s
}

// snapshotInto copies the state of one core into another through a portable snapshot.
func snapshotInto(t *testing.T, from *Core, to *Core) {
	t.Helper()
	var buf bytes.Buffer
	s := from.Snapshot()
	require.NoError(t, s.Write(&buf))
	s.Release()
	require.NoError(t, to.Restore(io.NopCloser(&buf)))
}

// snapshotBytes is the portable snapshot of a core, as written.
func snapshotBytes(t *testing.T, c *Core) []byte {
	t.Helper()
	var buf bytes.Buffer
	s := c.Snapshot()
	defer s.Release()
	require.NoError(t, s.Write(&buf))
	return buf.Bytes()
}

func dump(v any, e *mrpc.Error) string {
	b, _ := json.Marshal(v)
	if e != nil {
		return string(b) + "|err:" + e.Code.String() + ":" + e.Message + ":" + errReason(e)
	}
	return string(b)
}

func dumpProgress(t *testing.T, c *Core) string {
	t.Helper()
	r, err := c.GetProgress(&coreapis.GetProgressRequest{Payload: &corepb.GetProgressRequest{}}, nil)
	require.NoError(t, err)
	return dump(r.Payload, r.ApplicationError)
}

// dumpReads is everything the core can be asked, as one string.
func dumpReads(t *testing.T, c *Core) string {
	t.Helper()
	var parts []string
	ls, err := c.ListSlices(&coreapis.ListSlicesRequest{Payload: &corepb.ListSlicesRequest{Limit: corepb.MaxBatch}}, nil)
	require.NoError(t, err)
	parts = append(parts, dump(ls.Payload, ls.ApplicationError))
	parts = append(parts, dumpProgress(t, c))
	rs, err := c.ListReports(&coreapis.ListReportsRequest{Payload: &corepb.ListReportsRequest{Limit: corepb.MaxBatch}}, nil)
	require.NoError(t, err)
	parts = append(parts, dump(rs.Payload, rs.ApplicationError))
	return fmt.Sprint(parts)
}

// tablePrefixes is every table of the core with the name it is shown by.
var tablePrefixes = []struct {
	name   string
	prefix []byte
}{
	{"slices", tablePrefixSlices},
	{"finalized", tablePrefixFinalized},
	{"counters", tablePrefixCounters},
	{"unfinalized", tablePrefixUnfinalized},
	{"reports", tablePrefixReports},
	{"paths", tablePrefixPaths},
	{"streams", tablePrefixStreamProgress},
	{"streams by through", tablePrefixStreamProgressByThrough},
}

// dumpState is every row the core holds in the store, tables and indexes, as text, without the
// replica prefix: two cores in the same state under different prefixes have the same dump.
func dumpState(t *testing.T, c *Core) string {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	var lines []string
	for _, p := range tablePrefixes {
		prefix := utils.ConcatBytes(c.replicaPrefix, p.prefix)
		err := txn.EachPrefix(prefix, func(key []byte, value []byte) (bool, error) {
			lines = append(lines, fmt.Sprintf("%s/%s=%s", p.name, hex.EncodeToString(key[len(prefix):]), hex.EncodeToString(value)))
			return true, nil
		})
		require.NoError(t, err)
	}
	return strings.Join(lines, "\n")
}

// retiredPrefixes are the table prefixes of earlier designs, which nothing writes any more.
var retiredPrefixes = [][]byte{{0x00}, {0x01}, {0x03}, {0x04}, {0x06}, {0x07}, {0x08}, {0x0b}}

// audit checks that everything derived in the core agrees with the primary rows: the
// finalized index with finalized_at, the unfinalized index with the slices that are not
// finalized, the path index with the slices, the numbering with the slices, the reports
// with the slices they were made for, and the stream progress with the slices and its index.
func audit(t *testing.T, c *Core) {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()

	slices, err := c.slices.table.ListAll(txn, []byte{})
	require.NoError(t, err)
	counters, err := c.counters.Get(txn)
	require.NoError(t, err)

	type finalizedItem struct {
		at  int64
		seq uint64
	}
	var wantFinalized []finalizedItem
	var wantUnfinalized []uint64
	wantPaths := map[string]uint64{}
	for _, s := range slices {
		require.NotZero(t, s.Seq)
		require.Less(t, s.Seq, nextSeq(counters), "slice %d is not below the number the next slice gets", s.Seq)
		require.LessOrEqual(t, s.AdoptedAt, counters.Clock, "slice %d was adopted after the clock", s.Seq)
		require.LessOrEqual(t, s.FinalizedAt, max(counters.Clock, 1), "slice %d was finalized after the clock", s.Seq) // a finalize at time 0 is recorded as 1
		require.LessOrEqual(t, s.KeyLo, s.KeyHi, "slice %d", s.Seq)
		require.NotEmpty(t, s.ObjectPath, "slice %d", s.Seq)
		other, dup := wantPaths[s.ObjectPath]
		require.False(t, dup, "slices %d and %d are of one object, %s", other, s.Seq, s.ObjectPath)
		wantPaths[s.ObjectPath] = s.Seq

		if s.FinalizedAt != 0 {
			wantFinalized = append(wantFinalized, finalizedItem{s.FinalizedAt, s.Seq})
		} else {
			wantUnfinalized = append(wantUnfinalized, s.Seq)
		}
	}

	// the finalized index holds exactly the slices that are finalized, in the order of finalized_at
	sort.Slice(wantFinalized, func(i, j int) bool {
		if wantFinalized[i].at != wantFinalized[j].at {
			return wantFinalized[i].at < wantFinalized[j].at
		}
		return wantFinalized[i].seq < wantFinalized[j].seq
	})
	var gotFinalized []finalizedItem
	require.NoError(t, c.slices.EachFinalized(txn, func(at int64, seq uint64) (bool, error) {
		gotFinalized = append(gotFinalized, finalizedItem{at, seq})
		return true, nil
	}))
	require.Equal(t, wantFinalized, gotFinalized, "the finalized index disagrees with finalized_at")

	// the unfinalized index holds exactly the slices that are not finalized, in order
	var gotUnfinalized []uint64
	require.NoError(t, c.slices.unfinalized.ListInRange(txn, nil, nil, func(item []byte) (bool, error) {
		seq, err := seqOfItem(item)
		require.NoError(t, err)
		gotUnfinalized = append(gotUnfinalized, seq)
		return true, nil
	}))
	require.Equal(t, wantUnfinalized, gotUnfinalized, "the unfinalized index disagrees with the slices")

	// the path index holds exactly the paths of the slices, each with the number of its slice, and the
	// paths of the slices that are purged while a mark for them is owed: the object stays known until
	// the last mark is acknowledged
	reports, err := c.reports.table.ListAll(txn, []byte{})
	require.NoError(t, err)
	liveSlices := map[uint64]bool{}
	for _, s := range slices {
		liveSlices[s.Seq] = true
	}
	for _, r := range reports {
		if liveSlices[r.Id/2] {
			continue
		}
		other, dup := wantPaths[r.Path]
		require.False(t, dup && other != r.Id/2, "the mark %d of a purged slice is of the object %s, which is slice %d's", r.Id, r.Path, other)
		wantPaths[r.Path] = r.Id / 2
	}
	gotPaths := map[string]uint64{}
	require.NoError(t, c.slices.paths.EachEntry(txn, func(key []byte, value []byte) (bool, error) {
		gotPaths[string(key)] = utils.BytesToUint64(value)
		return true, nil
	}))
	require.Equal(t, wantPaths, gotPaths, "the path index disagrees with the slices")

	// nothing is left in the tables of the earlier designs
	for _, prefix := range retiredPrefixes {
		rows := 0
		err := txn.EachPrefixKeys(utils.ConcatBytes(c.replicaPrefix, prefix), func(key []byte) (bool, error) {
			rows++
			return true, nil
		})
		require.NoError(t, err)
		require.Zero(t, rows, "rows under the retired table prefix %#x", prefix)
	}

	// the last number that is reported is the one in the counters, and so is the clock
	r, err := c.GetProgress(&coreapis.GetProgressRequest{Payload: &corepb.GetProgressRequest{}}, nil)
	require.NoError(t, err)
	require.Equal(t, nextSeq(counters)-1, r.Payload.LastSeq)
	require.Equal(t, counters.Clock, clockOf(t, c))

	auditReports(t, c, txn, slices, nextSeq(counters))
	auditStreams(t, c, txn, slices, nextSeq(counters)-1)
}

// auditReports checks the outbox against the slices. A report has a sane key range, an id that
// says its kind, and is for a slice that was adopted. What it claims, its slice supports: the
// flushed mark is owed only for a slice that is finalized, and the path and the key range are the
// slice's own. A slice that is gone was purged, which only a finalized slice is, and its report is
// not constrained.
func auditReports(t *testing.T, c *Core, txn *store.Txn, slices []*corepb.Slice, next uint64) {
	t.Helper()
	bySeq := map[uint64]*corepb.Slice{}
	for _, s := range slices {
		bySeq[s.Seq] = s
	}
	reports, err := c.reports.table.ListAll(txn, []byte{})
	require.NoError(t, err)
	var last uint64
	for _, r := range reports {
		require.Greater(t, r.Id, last, "reports are in order of id")
		last = r.Id
		require.LessOrEqual(t, r.KeyLo, r.KeyHi, "report %d", r.Id)
		require.NotEmpty(t, r.Path, "report %d", r.Id)
		require.Less(t, r.Id/2, next, "report %d is of a slice that was never adopted", r.Id)
		require.GreaterOrEqual(t, r.Id, uint64(2), "report %d", r.Id)
		switch r.Kind {
		case adoptedKind:
			require.Zero(t, r.Id%2, "report %d is an adopted mark, with the id of a flushed one", r.Id)
		case flushedKind:
			require.EqualValues(t, 1, r.Id%2, "report %d is a flushed mark, with the id of an adopted one", r.Id)
		default:
			t.Fatalf("report %d has the kind %v", r.Id, r.Kind)
		}
		s, ok := bySeq[r.Id/2]
		if !ok {
			continue
		}
		require.Equal(t, [3]any{s.ObjectPath, s.KeyLo, s.KeyHi}, [3]any{r.Path, r.KeyLo, r.KeyHi}, "report %d is of the object and the key range of its slice", r.Id)
		if r.Kind == flushedKind {
			require.NotZero(t, s.FinalizedAt, "report %d owes the flushed mark but its slice is not finalized", r.Id)
		}
	}
}
