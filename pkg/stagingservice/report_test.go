package stagingservice

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"

	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
)

func TestCore_ReportSlices_AdoptedAndFlushed(t *testing.T) {
	// x has buckets 3, 5 (block 0) and 20 (block 1) of 10 bits
	newX := func(t *testing.T) *Core {
		c := newCore(t)
		registerNew(t, c, "x", 1, synthetic(10, 3, 5, 20))
		require.Equal(t, []string{"0/x", "1/x"}, pendingRows(t, c))
		return c
	}

	t.Run("an adopted mark adds to adopted and to nothing else", func(t *testing.T) {
		c := newX(t)
		require.EqualValues(t, 0, adopt(t, c, bucketMark("x", 10, 3, 3)))
		m := liveMarks(t, c, "x")
		require.Equal(t, "c00000-ffffff", spansStr(m.Adopted))
		require.Empty(t, m.Flushed)
		require.Equal(t, "c00000-ffffff,1400000-17fffff,5000000-53fffff", spansStr(m.Needed))
		require.Equal(t, []string{"0/x", "1/x"}, pendingRows(t, c), "bucket 5 of block 0 is not adopted: the row stays")
		audit(t, c)
	})

	t.Run("the pending row of a block goes when every needed key of the block is adopted, and not before", func(t *testing.T) {
		c := newX(t)
		adopt(t, c, bucketMark("x", 10, 3, 3))
		require.Equal(t, []string{"0/x", "1/x"}, pendingRows(t, c))
		// all of bucket 5 but its last key
		adopt(t, c, mark("x", 5<<22, 6<<22-2))
		require.Equal(t, []string{"0/x", "1/x"}, pendingRows(t, c), "one needed key is left in block 0")
		require.Equal(t, []string{"x"}, listedPaths(t, c, 6<<22-1, 6<<22-1))
		// keys that nobody needs do not count
		adopt(t, c, mark("x", 6<<22, 15<<22))
		require.Equal(t, []string{"0/x", "1/x"}, pendingRows(t, c))
		adopt(t, c, mark("x", 6<<22-1, 6<<22-1))
		require.Equal(t, []string{"1/x"}, pendingRows(t, c), "block 0 is adopted")
		require.NotEmpty(t, objectRow(t, c, "x").Buckets, "block 1 is not: the index stays")
		require.Equal(t, []string{"x"}, listedPaths(t, c, 0, 0xffffffff))
		require.Empty(t, listedPaths(t, c, 0, 16<<22-1), "and block 0 lists nothing")
		audit(t, c)

		// block 1: needed keys are bucket 20 only
		adopt(t, c, bucketMark("x", 10, 16, 19))
		require.Equal(t, []string{"1/x"}, pendingRows(t, c), "bucket 20 is not adopted")
		adopt(t, c, bucketMark("x", 10, 20, 20))
		require.Empty(t, pendingRows(t, c))
		require.Empty(t, objectRow(t, c, "x").Buckets, "every needed key is adopted: the index is gone")
		require.Empty(t, listedPaths(t, c, 0, 0xffffffff))
		require.NotNil(t, objectRow(t, c, "x"), "but the object is live: nothing is flushed")
		audit(t, c)
	})

	t.Run("a mark across a block edge adopts both sides", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "x", 1, synthetic(10, 15, 16)) // the last bucket of block 0 and the first of block 1
		require.Equal(t, []string{"0/x", "1/x"}, pendingRows(t, c))
		adopt(t, c, mark("x", 15<<22, 16<<22-1))
		require.Equal(t, []string{"1/x"}, pendingRows(t, c))
		adopt(t, c, mark("x", 16<<22, 17<<22-1))
		require.Empty(t, pendingRows(t, c))
		audit(t, c)
	})

	t.Run("a flushed mark is adopted too, and flushed is always within adopted", func(t *testing.T) {
		c := newX(t)
		flush(t, c, bucketMark("x", 10, 3, 3))
		m := liveMarks(t, c, "x")
		require.Equal(t, "c00000-ffffff", spansStr(m.Flushed))
		require.Equal(t, "c00000-ffffff", spansStr(m.Adopted))
		flush(t, c, bucketMark("x", 10, 5, 5))
		m = liveMarks(t, c, "x")
		require.Equal(t, "c00000-ffffff,1400000-17fffff", spansStr(m.Flushed))
		require.Equal(t, spansStr(m.Flushed), spansStr(m.Adopted))
		require.Equal(t, []string{"1/x"}, pendingRows(t, c), "a flushed mark alone removes the pending row of block 0")
		audit(t, c)
	})

	t.Run("adopted and flushed arrive in any order and any request, with the same result", func(t *testing.T) {
		adopted := []*corepb.SliceMark{mark("x", 3<<22, 6<<22-1), mark("x", 20<<22, 21<<22-1)}
		flushed := []*corepb.SliceMark{mark("x", 3<<22, 4<<22-1)}
		type step struct{ adopted, flushed []*corepb.SliceMark }
		var reference []byte
		for name, steps := range map[string][]step{
			"adopted then flushed":    {{adopted, nil}, {nil, flushed}},
			"flushed then adopted":    {{nil, flushed}, {adopted, nil}},
			"both in one request":     {{adopted, flushed}},
			"one mark at a time":      {{adopted[:1], nil}, {nil, flushed}, {adopted[1:], nil}},
			"the flushed one repeats": {{nil, flushed}, {adopted, flushed}, {nil, flushed}},
			"the adopted one lost":    {{adopted[1:], flushed}, {adopted[:1], nil}},
		} {
			c := newX(t)
			for _, s := range steps {
				reportAt(t, c, t0, s.adopted, s.flushed)
			}
			m := liveMarks(t, c, "x")
			require.Equal(t, "c00000-17fffff,5000000-53fffff", spansStr(m.Adopted), name)
			require.Equal(t, "c00000-ffffff", spansStr(m.Flushed), name)
			require.Empty(t, pendingRows(t, c), name)
			audit(t, c)
			if reference == nil {
				reference = snapshotBytes(t, c)
			}
			require.Equal(t, reference, snapshotBytes(t, c), name)
		}
	})

	t.Run("a flushed mark that was never reported adopted still takes the object off the list", func(t *testing.T) {
		c := newX(t)
		flush(t, c, bucketMark("x", 10, 3, 5)) // bucket 4 is not needed
		require.Equal(t, []string{"1/x"}, pendingRows(t, c))
		require.Empty(t, listedPaths(t, c, 0, blockKeys-1), "block 0 is adopted")
		require.Equal(t, []string{"x"}, listedPaths(t, c, 0, 0xffffffff), "block 1 is not")
		m := liveMarks(t, c, "x")
		require.Equal(t, "c00000-17fffff", spansStr(m.Adopted))
		require.Equal(t, "c00000-17fffff", spansStr(m.Flushed))
		require.EqualValues(t, 1, flush(t, c, bucketMark("x", 10, 20, 20)))
		require.Empty(t, pendingRows(t, c))
	})
}

func TestCore_ReportSlices_TheBucketIndexIsDroppedWhenEveryNeededKeyIsAdopted(t *testing.T) {
	t.Run("not one key too early", func(t *testing.T) {
		c := newCore(t)
		o := synthetic(10, 1, 2, 1023)
		registerNew(t, c, "x", 77, o)
		adopt(t, c, mark("x", 1<<22, 3<<22-1))
		require.Equal(t, o.index, objectRow(t, c, "x").Buckets, "bucket 1023 is not adopted")
		adopt(t, c, mark("x", 0xffc00000, 0xfffffffe))
		require.Equal(t, o.index, objectRow(t, c, "x").Buckets, "the top key is not")
		require.Equal(t, []string{"x"}, listedPaths(t, c, 0xffffffff, 0xffffffff))
		require.Equal(t, 1, len(pendingRows(t, c)))

		adopt(t, c, mark("x", 0xffffffff, 0xffffffff))
		row := objectRow(t, c, "x")
		require.NotNil(t, row, "the object is live")
		require.Empty(t, row.Buckets, "every needed key is adopted: the index is gone")
		require.Equal(t, "x", row.Path)
		require.EqualValues(t, o.size, row.Size, "the rest of the record stays")
		require.EqualValues(t, 77, row.RegisteredAt)
		require.EqualValues(t, 10, row.Bits)
		require.Empty(t, pendingRows(t, c))
		for _, rg := range [][2]uint32{{0, 0xffffffff}, {0, 0}, {1 << 22, 3<<22 - 1}, {0xffffffff, 0xffffffff}, {0x7fffffff, 0x80000000}} {
			require.Empty(t, listedPaths(t, c, rg[0], rg[1]), "nobody lists it again: %x-%x", rg[0], rg[1])
		}
		audit(t, c)

		// the object is still flushed to completion, without the index
		flush(t, c, mark("x", 1<<22, 3<<22-1))
		require.NotNil(t, objectRow(t, c, "x"))
		require.EqualValues(t, 1, flush(t, c, mark("x", 0xffc00000, 0xffffffff)))
		require.Nil(t, objectRow(t, c, "x"))
		require.Equal(t, []string{"x"}, deletablePaths(t, c))
		audit(t, c)
	})

	t.Run("a mark wider than what is needed drops it as well", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "x", 1, synthetic(10, 100))
		adopt(t, c, mark("x", 0, 0xffffffff))
		require.Empty(t, objectRow(t, c, "x").Buckets)
		require.Equal(t, "0-ffffffff", spansStr(liveMarks(t, c, "x").Adopted), "marks are kept as they were reported, not cut to what is needed")
		audit(t, c)
	})

	t.Run("a flushed mark counts as adopted for it: the two kinds together drop it, and a flushed one that completes the object takes the record along", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "a", 1, synthetic(10, 1, 2))
		registerNew(t, c, "b", 1, synthetic(10, 1, 2))
		registerNew(t, c, "c", 1, synthetic(10, 1, 2))
		adopt(t, c, bucketMark("a", 10, 2, 2))
		require.NotEmpty(t, objectRow(t, c, "a").Buckets)
		flush(t, c, bucketMark("a", 10, 1, 1))
		require.Empty(t, objectRow(t, c, "a").Buckets, "adopted 2 and flushed 1: every needed key is adopted")
		require.Equal(t, "400000-7fffff", spansStr(liveMarks(t, c, "a").Flushed), "and not every one is flushed")

		flush(t, c, bucketMark("b", 10, 1, 1))
		require.NotEmpty(t, objectRow(t, c, "b").Buckets)
		require.EqualValues(t, 1, flush(t, c, bucketMark("b", 10, 2, 2)))
		require.Nil(t, objectRow(t, c, "b"), "complete: no record at all")

		require.EqualValues(t, 1, reportAt(t, c, 3, []*corepb.SliceMark{bucketMark("c", 10, 1, 1)}, []*corepb.SliceMark{bucketMark("c", 10, 1, 2)}))
		require.Nil(t, objectRow(t, c, "c"), "the index is not written on the way to completing")
		audit(t, c)
	})

	t.Run("by several shards, whatever their layouts", func(t *testing.T) {
		c := newCore(t)
		o := synthetic(10, 0, 512, 1023)
		registerNew(t, c, "x", 1, o)
		// shards of 4: [0], [1], [2], [3] quarters; the first and the last hold data, so does the third of buckets 512
		ranges := shardRanges(4)
		adopt(t, c, mark("x", ranges[0][0], ranges[0][1]))
		require.Equal(t, o.index, objectRow(t, c, "x").Buckets)
		adopt(t, c, mark("x", ranges[3][0], ranges[3][1]))
		require.Equal(t, o.index, objectRow(t, c, "x").Buckets, "bucket 512 is at 0x80000000, in the third shard")
		adopt(t, c, mark("x", ranges[1][0], ranges[1][1]))
		require.Equal(t, o.index, objectRow(t, c, "x").Buckets, "the second shard holds no data, and the third has not reported")
		adopt(t, c, mark("x", ranges[2][0], ranges[2][1]))
		require.Empty(t, objectRow(t, c, "x").Buckets)
		audit(t, c)
	})
}

func TestCore_ReportSlices_CompletionRule(t *testing.T) {
	t.Run("an object completes when flushed covers every needed key, and not while one is missing", func(t *testing.T) {
		// needed: bucket 3 (c00000-ffffff), bucket 5 (1400000-17fffff), bucket 1023 (ffc00000-ffffffff)
		for _, tc := range []struct {
			name    string
			flushed [][2]uint32
			done    bool
		}{
			{"nothing", nil, false},
			{"the first needed span only", [][2]uint32{{3 << 22, 4<<22 - 1}}, false},
			{"the last needed span only", [][2]uint32{{0xffc00000, 0xffffffff}}, false},
			{"the middle span only", [][2]uint32{{5 << 22, 6<<22 - 1}}, false},
			{"all but the first key", [][2]uint32{{3<<22 + 1, 4<<22 - 1}, {5 << 22, 6<<22 - 1}, {0xffc00000, 0xffffffff}}, false},
			{"all but the last key of the middle span", [][2]uint32{{3 << 22, 4<<22 - 1}, {5 << 22, 6<<22 - 2}, {0xffc00000, 0xffffffff}}, false},
			{"all but the top key", [][2]uint32{{3 << 22, 4<<22 - 1}, {5 << 22, 6<<22 - 1}, {0xffc00000, 0xfffffffe}}, false},
			{"each span exactly", [][2]uint32{{3 << 22, 4<<22 - 1}, {5 << 22, 6<<22 - 1}, {0xffc00000, 0xffffffff}}, true},
			{"the whole key space", [][2]uint32{{0, 0xffffffff}}, true},
			{"everything from the first needed key to the top: it covers the gaps too", [][2]uint32{{3 << 22, 0xffffffff}}, true},
			{"everything from key 0 to the top key but one", [][2]uint32{{0, 0xfffffffe}}, false},
			{"everything from key 1", [][2]uint32{{1, 0xffffffff}}, true},
			{"in many small pieces", func() [][2]uint32 {
				var out [][2]uint32
				for _, s := range [][2]uint32{{3 << 22, 4<<22 - 1}, {5 << 22, 6<<22 - 1}, {0xffc00000, 0xffffffff}} {
					for lo := s[0]; ; lo += 1 << 20 {
						out = append(out, [2]uint32{lo, lo + 1<<20 - 1})
						if lo+1<<20-1 == s[1] {
							break
						}
					}
				}
				return out
			}(), true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c := newCore(t)
				registerNew(t, c, "x", 1, synthetic(10, 3, 5, 1023))
				var marks []*corepb.SliceMark
				for _, rg := range tc.flushed {
					marks = append(marks, mark("x", rg[0], rg[1]))
				}
				completed := flush(t, c, marks...)
				if tc.done {
					require.EqualValues(t, 1, completed)
					require.Nil(t, objectRow(t, c, "x"))
					require.Nil(t, marksRow(t, c, "x"))
					require.Equal(t, []string{"x"}, deletablePaths(t, c))
					require.Empty(t, pendingRows(t, c), "a completed object leaves no pending row")
				} else {
					require.EqualValues(t, 0, completed)
					require.NotNil(t, marksRow(t, c, "x"))
					require.Empty(t, deletablePaths(t, c))
				}
				audit(t, c)
			})
		}
	})

	t.Run("an object does not complete on adopted marks, however much they cover", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "x", 1, synthetic(10, 3, 5))
		require.EqualValues(t, 0, adopt(t, c, mark("x", 0, 0xffffffff)))
		require.Empty(t, deletablePaths(t, c))
		require.NotNil(t, objectRow(t, c, "x"))
		require.EqualValues(t, 0, flush(t, c, bucketMark("x", 10, 3, 3)))
		require.EqualValues(t, 1, flush(t, c, bucketMark("x", 10, 5, 5)))
		audit(t, c)
	})

	t.Run("an object completes on the last flushed mark whichever it is, with the time of the request", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "x", 1, synthetic(10, 1, 2, 3))
		require.EqualValues(t, 0, reportAt(t, c, 100, nil, []*corepb.SliceMark{bucketMark("x", 10, 2, 2)}))
		require.EqualValues(t, 0, reportAt(t, c, 200, nil, []*corepb.SliceMark{bucketMark("x", 10, 3, 3)}))
		require.EqualValues(t, 1, reportAt(t, c, 300, []*corepb.SliceMark{mark("x", 0, 0)}, []*corepb.SliceMark{bucketMark("x", 10, 1, 1)}))
		rows := deletableRows(t, c)
		require.Len(t, rows, 1)
		require.Equal(t, "x", rows[0].Path)
		require.EqualValues(t, 300, rows[0].CompletedAt)
		audit(t, c)
	})

	t.Run("a mark that adds nothing completes nothing and writes nothing", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "x", 1, synthetic(10, 1, 2))
		flush(t, c, bucketMark("x", 10, 1, 1))
		before := snapshotBytes(t, c)
		require.EqualValues(t, 0, flush(t, c, bucketMark("x", 10, 1, 1)))
		require.EqualValues(t, 0, adopt(t, c, bucketMark("x", 10, 1, 1)))
		require.EqualValues(t, 0, adopt(t, c, mark("x", 1<<22+5, 1<<22+9)))
		require.EqualValues(t, 0, reportAt(t, c, 9999, []*corepb.SliceMark{mark("x", 1<<22, 2<<22-1)}, []*corepb.SliceMark{mark("x", 1<<22, 1<<22)}))
		require.Equal(t, before, snapshotBytes(t, c))
		// an empty request is not valid for the wrapper; for the core it is nothing
		require.EqualValues(t, 0, reportAt(t, c, 1, nil, nil))
		require.Equal(t, before, snapshotBytes(t, c))
	})

	t.Run("marks over keys that nobody needs change nothing for completion", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "x", 1, synthetic(10, 100))
		require.EqualValues(t, 0, flush(t, c, mark("x", 0, 100<<22-1), mark("x", 101<<22, 0xffffffff)))
		require.NotNil(t, objectRow(t, c, "x"))
		require.EqualValues(t, 1, flush(t, c, bucketMark("x", 10, 100, 100)))
	})

	t.Run("several objects in one request, some complete and some not", func(t *testing.T) {
		c := newCore(t)
		for i := 0; i < 5; i++ {
			registerNew(t, c, fmt.Sprintf("p%d", i), 1, synthetic(10, 1, 2))
		}
		completed := flush(t, c,
			bucketMark("p3", 10, 1, 2), bucketMark("p0", 10, 1, 1), bucketMark("p1", 10, 1, 2),
			bucketMark("p0", 10, 2, 2), bucketMark("p4", 10, 2, 2))
		require.EqualValues(t, 3, completed)
		require.Equal(t, []string{"p0", "p1", "p3"}, deletablePaths(t, c))
		require.Equal(t, []string{"p2", "p4"}, livePaths(t, c))
		audit(t, c)
	})

	t.Run("an object whose every key is needed", func(t *testing.T) {
		c := newCore(t)
		var all []uint32
		for i := uint32(0); i < 64; i++ {
			all = append(all, i)
		}
		registerNew(t, c, "x", 1, synthetic(6, all...))
		require.Equal(t, "0-ffffffff", spansStr(liveMarks(t, c, "x").Needed))
		require.Len(t, pendingRows(t, c), 64)
		require.EqualValues(t, 0, flush(t, c, mark("x", 0, 0xfffffffe)))
		require.EqualValues(t, 1, flush(t, c, mark("x", 0xffffffff, 0xffffffff)))
		require.Empty(t, pendingRows(t, c))
	})
}

// Key 0xffffffff is a key like any other: a span that ends there has no successor to merge with.
func TestCore_ReportSlices_TheTopOfTheKeySpace(t *testing.T) {
	t.Run("a span that ends at the top key is extended and covered", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "x", 1, synthetic(6, 63)) // fc000000-ffffffff
		require.EqualValues(t, 0, flush(t, c, mark("x", 0xfc000000, 0xfffffffe)))
		require.Equal(t, "fc000000-fffffffe", spansStr(liveMarks(t, c, "x").Flushed))
		require.EqualValues(t, 0, flush(t, c, mark("x", 0xfc000000, 0xfffffffe)))
		require.EqualValues(t, 1, flush(t, c, mark("x", 0xffffffff, 0xffffffff)))
		audit(t, c)
	})

	t.Run("the top key first, then the rest", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "x", 1, synthetic(6, 63))
		require.EqualValues(t, 0, flush(t, c, mark("x", 0xffffffff, 0xffffffff)))
		require.Equal(t, "ffffffff", spansStr(liveMarks(t, c, "x").Flushed))
		require.EqualValues(t, 0, flush(t, c, mark("x", 0xfc000001, 0xfffffffe)))
		require.Equal(t, "fc000001-ffffffff", spansStr(liveMarks(t, c, "x").Flushed), "the top key joins the span below it")
		require.EqualValues(t, 1, flush(t, c, mark("x", 0xfc000000, 0xfc000000)))
		audit(t, c)
	})

	t.Run("a range to the top, adopted twice in other pieces", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "x", 1, synthetic(16, 0, 65535))
		adopt(t, c, mark("x", 0x7fffffff, 0xffffffff), mark("x", 0xfff00000, 0xffffffff), mark("x", 0xffffffff, 0xffffffff))
		require.Equal(t, "7fffffff-ffffffff", spansStr(liveMarks(t, c, "x").Adopted))
		adopt(t, c, mark("x", 0, 0))
		adopt(t, c, mark("x", 1, 0xffff))
		require.Empty(t, objectRow(t, c, "x").Buckets)
		audit(t, c)
	})

	t.Run("key 0 and the bottom of the key space", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "x", 1, synthetic(6, 0))
		require.EqualValues(t, 0, flush(t, c, mark("x", 1, 0x3ffffff)))
		require.EqualValues(t, 1, flush(t, c, mark("x", 0, 0)))
	})
}

func TestCore_ReportSlices_ARetryChangesNothing(t *testing.T) {
	c := newCore(t)
	registerNew(t, c, "a", 1, synthetic(10, 1, 2, 500))
	registerNew(t, c, "b", 1, synthetic(6, 3))
	adopted := []*corepb.SliceMark{mark("a", 0, 0x7fffffff), mark("b", 0, 0xf)}
	flushed := []*corepb.SliceMark{mark("a", 0, 0x3fffff+1<<22), mark("a", 0x80000000, 0x90000000)}
	reportAt(t, c, 10, adopted, flushed)
	after := snapshotBytes(t, c)
	rows := countRows(t, c)
	for i := 0; i < 3; i++ {
		require.EqualValues(t, 0, reportAt(t, c, int64(100+i), adopted, flushed))
		require.Equal(t, after, snapshotBytes(t, c))
		require.Equal(t, rows, countRows(t, c))
	}
	// the retry of the request that completed an object finds the marks gone and ignores it
	everything := []*corepb.SliceMark{mark("a", 0, 0xffffffff)}
	require.EqualValues(t, 1, reportAt(t, c, 20, nil, everything))
	done := snapshotBytes(t, c)
	require.EqualValues(t, 0, reportAt(t, c, 21, nil, everything))
	require.Equal(t, done, snapshotBytes(t, c), "and the completion time stays the first")
	require.EqualValues(t, 20, deletableRows(t, c)[0].CompletedAt)
}

// Marks are idempotent and commutative: the same marks, in any order, repeated, and cut into any
// requests, give the same state, whatever the bits of the objects and the layouts the marks came from.
func TestCore_ReportSlices_AnyOrderAnyRepeatAnyBatchingGivesTheSameState(t *testing.T) {
	for seed := int64(1); seed <= 25; seed++ {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			r := rand.New(rand.NewSource(seed))
			type object struct {
				path string
				o    obj
			}
			var objects []object
			for i := 0; i < 4; i++ {
				bits := []int{6, 10, 12, 16}[r.Intn(4)]
				var buckets []uint32
				for j := 0; j < 1+r.Intn(5); j++ {
					buckets = append(buckets, uint32(r.Intn(1<<bits)))
				}
				objects = append(objects, object{fmt.Sprint("p", i), synthetic(bits, buckets...)})
			}

			// the marks: ranges of several layouts, aligned and not, adopted and flushed
			type tagged struct {
				m       *corepb.SliceMark
				flushed bool
			}
			var marks []tagged
			for i := 0; i < 25+r.Intn(40); i++ {
				ob := objects[r.Intn(len(objects))]
				var lo, hi uint32
				switch r.Intn(4) {
				case 0: // a shard of a layout
					n := 1 << r.Intn(9)
					rg := shardRanges(n)[r.Intn(n)]
					lo, hi = rg[0], rg[1]
				case 1: // part of a needed bucket
					l, h := keysOf(ob.o.bits, ob.o.buckets[r.Intn(len(ob.o.buckets))])
					lo = l + uint32(r.Int63n(int64(h-l)+1))
					hi = lo + uint32(r.Int63n(int64(h-lo)+1))
				case 2: // anything
					lo = r.Uint32() >> uint(r.Intn(20))
					hi = lo + uint32(r.Int63n(int64(0xffffffff-lo)+1)>>uint(r.Intn(30)))
				default: // the top or the bottom
					if r.Intn(2) == 0 {
						lo, hi = 0xffffffff-uint32(r.Intn(1<<22)), 0xffffffff
					} else {
						lo, hi = 0, uint32(r.Intn(1<<22))
					}
				}
				marks = append(marks, tagged{mark(ob.path, lo, hi), r.Intn(2) == 0})
			}

			run := func(order []tagged, batches int) []byte {
				c := newCore(t)
				for _, ob := range objects {
					registerNew(t, c, ob.path, 1, ob.o)
				}
				per := (len(order) + batches - 1) / batches
				for i := 0; i < len(order); i += per {
					var adopted, flushed []*corepb.SliceMark
					for _, tg := range order[i:min(i+per, len(order))] {
						if tg.flushed {
							flushed = append(flushed, tg.m)
						} else {
							adopted = append(adopted, tg.m)
						}
					}
					reportAt(t, c, 777, adopted, flushed)
				}
				audit(t, c)
				return snapshotBytes(t, c)
			}

			reference := run(marks, 1)
			for k := 0; k < 6; k++ {
				shuffled := append([]tagged(nil), marks...)
				r.Shuffle(len(shuffled), func(a, b int) { shuffled[a], shuffled[b] = shuffled[b], shuffled[a] })
				if k%2 == 1 { // repeat some
					for j := 0; j < 8; j++ {
						shuffled = append(shuffled, marks[r.Intn(len(marks))])
					}
					r.Shuffle(len(shuffled), func(a, b int) { shuffled[a], shuffled[b] = shuffled[b], shuffled[a] })
				}
				require.Equal(t, reference, run(shuffled, 1+r.Intn(len(shuffled))), "order %d", k)
			}
		})
	}
}

// layout is a partition of the key space into shard ranges, in order.
type layout [][2]uint32

func uniform(n int) layout { return layout(shardRanges(n)) }

// halves is a layout that has one layout of shards for the low half of the key space and another for
// the high half.
func halves(lowShards, highShards int) layout {
	var out layout
	for _, rg := range shardRanges(lowShards) {
		out = append(out, [2]uint32{rg[0] >> 1, rg[1] >> 1})
	}
	for _, rg := range shardRanges(highShards) {
		out = append(out, [2]uint32{0x80000000 | rg[0]>>1, 0x80000000 | rg[1]>>1})
	}
	return out
}

// walk plays the Ingester shards of a layout against the core, in the order given: each lists what is
// pending in its range (all pages), adopts the slices it was given (a mark for its range) and flushes
// them (the same mark). It returns the paths each step completed.
func walk(t *testing.T, c *Core, l layout, order []int, flushAt func(step int) bool) map[string]int {
	t.Helper()
	completedAt := map[string]int{}
	for step, i := range order {
		rg := l[i]
		slices, _ := listAll(t, c, rg[0], rg[1], 5)
		var marks []*corepb.SliceMark
		for _, s := range slices {
			marks = append(marks, mark(s.Path, rg[0], rg[1]))
		}
		before := livePaths(t, c)
		if len(marks) > 0 {
			adopt(t, c, marks...)
		}
		// a shard also flushes what it adopted before, which we do at once here
		if flushAt(step) && len(marks) > 0 {
			flush(t, c, marks...)
		}
		for _, p := range before {
			if objectRow(t, c, p) == nil {
				completedAt[p] = step
			}
		}
	}
	return completedAt
}

// A shard narrower than a bucket reads the whole frame and keeps its own streams: it marks only its
// own part, so an object completes only when all of the shards that share the bucket have reported.
func TestCore_ReportSlices_ShardsNarrowerThanABucket(t *testing.T) {
	path := "x"
	// bucket 5 of 10 bits is 0x1400000-0x17fffff: four quarters of 0x100000 keys
	quarters := [][2]uint32{{0x1400000, 0x14fffff}, {0x1500000, 0x15fffff}, {0x1600000, 0x16fffff}, {0x1700000, 0x17fffff}}

	t.Run("every quarter lists the bucket, and stops when it adopted its quarter", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, path, 9, synthetic(10, 5, 100))
		for _, q := range quarters {
			r := listPending(t, c, q[0], q[1], 0)
			require.Equal(t, []*corepb.StagedSlice{{Path: path, Offset: 8, Length: 10, KeyLo: 0x1400000, KeyHi: 0x17fffff, RegisteredAt: 9}}, r.Slices,
				"the slice is the whole bucket, wider than the quarter")
		}
		// the quarter adopts its own keys, not the whole bucket
		adopt(t, c, mark(path, quarters[0][0], quarters[0][1]))
		require.Empty(t, listedPaths(t, c, quarters[0][0], quarters[0][1]), "the first quarter has adopted")
		for _, q := range quarters[1:] {
			require.Equal(t, []string{path}, listedPaths(t, c, q[0], q[1]), "the other quarters have not")
		}
		require.Equal(t, []string{path}, listedPaths(t, c, 0x1400000, 0x17fffff), "nor has the bucket as a whole")
		require.Equal(t, []string{"0/x", "6/x"}, pendingRows(t, c))
		adopt(t, c, mark(path, quarters[1][0], quarters[1][1]), mark(path, quarters[3][0], quarters[3][1]))
		require.Equal(t, []string{path}, listedPaths(t, c, quarters[2][0], quarters[2][1]))
		require.Empty(t, listedPaths(t, c, quarters[3][0], quarters[3][1]))
		require.Equal(t, "1400000-15fffff,1700000-17fffff", spansStr(liveMarks(t, c, path).Adopted))
		require.Equal(t, []string{"0/x", "6/x"}, pendingRows(t, c), "the third quarter is not adopted: the row of block 0 stays")
		adopt(t, c, mark(path, quarters[2][0], quarters[2][1]))
		require.Equal(t, []string{"6/x"}, pendingRows(t, c), "the whole bucket is adopted: block 0 is done")
		require.NotEmpty(t, objectRow(t, c, path).Buckets, "bucket 100 is not")
		audit(t, c)
	})

	t.Run("the object completes only when all four quarters of the bucket reported flushed", func(t *testing.T) {
		for _, order := range [][]int{{0, 1, 2, 3}, {3, 2, 1, 0}, {1, 3, 0, 2}} {
			c := newCore(t)
			registerNew(t, c, path, 9, synthetic(10, 5))
			for k, i := range order {
				q := quarters[i]
				adopt(t, c, mark(path, q[0], q[1]))
				completed := flush(t, c, mark(path, q[0], q[1]))
				want := int32(0)
				if k == 3 {
					want = 1
				}
				require.EqualValues(t, want, completed, "order %v: after quarter %d", order, i)
			}
			require.Equal(t, []string{path}, deletablePaths(t, c), "order %v", order)
			audit(t, c)
		}
	})

	t.Run("a quarter that flushes without a mark of adopted counts as adopted", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, path, 9, synthetic(10, 5))
		for _, q := range quarters[:3] {
			flush(t, c, mark(path, q[0], q[1]))
		}
		require.Equal(t, []string{path}, listedPaths(t, c, quarters[3][0], quarters[3][1]))
		require.Empty(t, listedPaths(t, c, quarters[0][0], quarters[0][1]))
		require.EqualValues(t, 1, flush(t, c, mark(path, quarters[3][0], quarters[3][1])))
	})

	t.Run("a shard that claims more than its own range would complete the object early: it does not, because the marks are exact", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, path, 9, synthetic(10, 5))
		// one quarter reports its quarter: nothing completes, nothing is lost
		require.EqualValues(t, 0, flush(t, c, mark(path, quarters[0][0], quarters[0][1])))
		require.EqualValues(t, 0, flush(t, c, mark(path, quarters[0][0], quarters[0][1])))
		require.EqualValues(t, 0, flush(t, c, mark(path, quarters[1][0], quarters[1][1]-1)), "one key short")
		require.EqualValues(t, 0, flush(t, c, mark(path, quarters[2][0]+1, quarters[3][1])), "one key short at the other end")
		require.EqualValues(t, 1, flush(t, c, mark(path, quarters[1][0], quarters[1][1]), mark(path, quarters[2][0], quarters[2][0])))
	})

	t.Run("shards narrower than the buckets of two objects, in a walk of a whole layout", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "a", 1, synthetic(6, 0, 17)) // buckets are blocks of 2^26 keys
		registerNew(t, c, "b", 1, synthetic(10, 5))
		l := uniform(2048) // shards of 2^21 keys: two per bucket of 10 bits, 32 per bucket of 6 bits
		order := rand.New(rand.NewSource(3)).Perm(len(l))
		completedAt := walk(t, c, l, order, func(int) bool { return true })
		require.Len(t, completedAt, 2)
		// each completes at the last of the shards that have data of it
		lastOf := func(lo, hi uint32) int {
			last := -1
			for step, i := range order {
				if l[i][1] >= lo && l[i][0] <= hi {
					last = step
				}
			}
			return last
		}
		aLo0, aHi0 := keysOf(6, 0)
		aLo1, aHi1 := keysOf(6, 17)
		bLo, bHi := keysOf(10, 5)
		require.Equal(t, max(lastOf(aLo0, aHi0), lastOf(aLo1, aHi1)), completedAt["a"])
		require.Equal(t, lastOf(bLo, bHi), completedAt["b"])
		require.Equal(t, []string{"a", "b"}, deletablePaths(t, c))
		audit(t, c)
	})
}

// Objects of different bits live side by side, and one layout of Ingester shards completes them all.
func TestCore_ReportSlices_MixedBitsAndLayouts(t *testing.T) {
	setup := func(t *testing.T) (*Core, map[string]obj) {
		c := newCore(t)
		objects := map[string]obj{
			"six":     synthetic(6, 0, 1, 31, 32, 63),
			"ten":     synthetic(10, 0, 7, 8, 511, 512, 1000, 1023),
			"twelve":  synthetic(12, 5, 2048, 4095),
			"sixteen": synthetic(16, 0, 1, 40000, 65534, 65535),
		}
		for _, p := range []string{"six", "ten", "twelve", "sixteen"} {
			registerNew(t, c, p, 1, objects[p])
		}
		audit(t, c)
		return c, objects
	}
	// the shards that have data of an object, for the check of when it completes
	lastShard := func(l layout, order []int, o obj) int {
		last := -1
		for step, i := range order {
			for _, r := range neededRanges(o) {
				if l[i][1] >= r.lo && l[i][0] <= r.hi {
					last = step
				}
			}
		}
		return last
	}

	for name, l := range map[string]layout{
		"1 shard":                              uniform(1),
		"4 shards":                             uniform(4),
		"64 shards (the buckets of 6 bits)":    uniform(64),
		"1024 shards (the buckets of 10 bits)": uniform(1024),
		"4096 shards (narrower than the buckets of 6 and 10 bits)": uniform(4096),
		"a layout of 8 low and 256 high":                           halves(8, 256),
		"a layout of 2 low and 4096 high":                          halves(2, 4096),
	} {
		t.Run(name, func(t *testing.T) {
			for seed := int64(1); seed <= 3; seed++ {
				c, objects := setup(t)
				order := rand.New(rand.NewSource(seed)).Perm(len(l))
				completedAt := walk(t, c, l, order, func(int) bool { return true })
				require.Len(t, completedAt, 4, "every object completes")
				for p, o := range objects {
					require.Equal(t, lastShard(l, order, o), completedAt[p], "seed %d: %s completes at the last shard that has data of it", seed, p)
				}
				require.Equal(t, []string{"six", "sixteen", "ten", "twelve"}, deletablePaths(t, c))
				require.Empty(t, livePaths(t, c))
				require.Empty(t, pendingRows(t, c))
				audit(t, c)
			}
		})
	}

	t.Run("a shard that misses a poll keeps the object, and one that adopted and did not flush too", func(t *testing.T) {
		c, _ := setup(t)
		l := uniform(64)
		order := rand.New(rand.NewSource(11)).Perm(len(l))
		skipped := order[7]
		// walk all but one shard
		var rest []int
		for _, i := range order {
			if i != skipped {
				rest = append(rest, i)
			}
		}
		walk(t, c, l, rest, func(int) bool { return true })
		// the skipped shard has data of at least one object in its range, or every object completed
		left := livePaths(t, c)
		for _, p := range left {
			require.Contains(t, listedPaths(t, c, l[skipped][0], l[skipped][1]), p, "%s is not complete: the missing shard lists it", p)
		}
		walk(t, c, l, []int{skipped}, func(int) bool { return true })
		require.Empty(t, livePaths(t, c))
		audit(t, c)
	})

	t.Run("adopted, flushed later: nothing is lost on the way", func(t *testing.T) {
		c, _ := setup(t)
		l := uniform(256)
		order := rand.New(rand.NewSource(5)).Perm(len(l))
		// the first pass adopts only
		walk(t, c, l, order, func(int) bool { return false })
		require.Equal(t, []string{"six", "sixteen", "ten", "twelve"}, livePaths(t, c), "nothing is flushed")
		require.Empty(t, pendingRows(t, c), "everything is adopted")
		for _, p := range livePaths(t, c) {
			require.Empty(t, objectRow(t, c, p).Buckets, "%s: every needed key is adopted, the index is dropped", p)
		}
		require.Empty(t, listedPaths(t, c, 0, 0xffffffff))
		audit(t, c)
		// the second pass flushes: the shards know their slices from their own state, not from the list
		for _, i := range order {
			rg := l[i]
			var marks []*corepb.SliceMark
			for _, p := range livePaths(t, c) {
				marks = append(marks, mark(p, rg[0], rg[1]))
			}
			flush(t, c, marks...)
		}
		require.Empty(t, livePaths(t, c))
		require.Equal(t, []string{"six", "sixteen", "ten", "twelve"}, deletablePaths(t, c))
		audit(t, c)
	})

	t.Run("two layouts report on the same object: the old and the new one after a split", func(t *testing.T) {
		c, _ := setup(t)
		// the old layout of 4 reported the low half and left; the new layout of 16 reports the rest
		for _, rg := range shardRanges(4)[:2] {
			adopt(t, c, mark("ten", rg[0], rg[1]))
			flush(t, c, mark("ten", rg[0], rg[1]))
		}
		for _, rg := range shardRanges(16)[8:] {
			flush(t, c, mark("ten", rg[0], rg[1]))
		}
		require.Nil(t, objectRow(t, c, "ten"), "the two layouts between them cover the key space")
		require.NotNil(t, objectRow(t, c, "six"))
		audit(t, c)
	})
}

func TestCore_ReportSlices_BadRequestsAreRefusedWhole(t *testing.T) {
	low := newCoreWithBounds(t, lowHalfLo, lowHalfHi)
	high := newCoreWithBounds(t, highHalfLo, highHalfHi)
	a := pathIn(t, "a", lowHalfLo, lowHalfHi)
	b := pathIn(t, "b", lowHalfLo, lowHalfHi)
	foreign := pathIn(t, "c", highHalfLo, highHalfHi)
	registerNew(t, low, a, 1, synthetic(10, 1, 2))
	registerNew(t, low, b, 1, synthetic(10, 1, 2))
	registerNew(t, high, foreign, 1, synthetic(10, 1, 2))
	flush(t, low, bucketMark(a, 10, 1, 1))
	before := snapshotBytes(t, low)
	beforeRows := countRows(t, low)
	beforeReads := dumpAll(t, low)

	good := []*corepb.SliceMark{bucketMark(a, 10, 2, 2), bucketMark(b, 10, 1, 2)}
	for _, tc := range []struct {
		name    string
		adopted []*corepb.SliceMark
		flushed []*corepb.SliceMark
		reason  string
	}{
		{"a path of the other shard, adopted, last", good, []*corepb.SliceMark{mark(foreign, 0, 1)}, "range_mismatch"},
		{"a path of the other shard, flushed, first", nil, append([]*corepb.SliceMark{mark(foreign, 0, 1)}, good...), "range_mismatch"},
		{"a path of the other shard among the adopted", append([]*corepb.SliceMark{good[0], mark(foreign, 0, 1)}, good[1]), good, "range_mismatch"},
		{"a path of the other shard that is not registered at all", nil, append([]*corepb.SliceMark{mark(pathIn(t, "nobody", highHalfLo, highHalfHi), 0, 1)}, good...), "range_mismatch"},
		{"a range the wrong way round", nil, append([]*corepb.SliceMark{mark(a, 5, 4)}, good...), "bad_range"},
		{"a range the wrong way round among the adopted", append(append([]*corepb.SliceMark(nil), good...), mark(b, 0xffffffff, 0)), nil, "bad_range"},
		{"no path", nil, append(append([]*corepb.SliceMark(nil), good...), &corepb.SliceMark{KeyLo: 0, KeyHi: 1}), "bad_path"},
		{"a path that is too long to be one", nil, append(append([]*corepb.SliceMark(nil), good...), mark(strings.Repeat("p", corepb.MaxPathLen+1), 0, 1)), "bad_path"},
		{"a nil mark", nil, append(append([]*corepb.SliceMark(nil), good...), nil), "bad_path"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := reportWithError(t, low, tc.adopted, tc.flushed)
			require.Equal(t, mrpc.InvalidRequest, e.Code)
			require.Equal(t, tc.reason, errReason(e))
			require.Equal(t, before, snapshotBytes(t, low), "nothing is applied, not even the marks that are fine")
			require.Equal(t, beforeRows, countRows(t, low))
			require.Equal(t, beforeReads, dumpAll(t, low))
		})
	}

	t.Run("the same marks without the bad one are applied", func(t *testing.T) {
		require.EqualValues(t, 2, reportAt(t, low, 50, nil, good), "a completes (bucket 1 was flushed before), b is flushed whole")
		require.Equal(t, []string{a, b}, sortedStrings(deletablePaths(t, low)), "both completed")
	})

	t.Run("the other shard serves its own", func(t *testing.T) {
		e := reportWithError(t, high, nil, []*corepb.SliceMark{mark(a, 0, 1)})
		require.Equal(t, "range_mismatch", errReason(e))
		require.EqualValues(t, 0, flush(t, high, bucketMark(foreign, 10, 1, 1)))
		require.EqualValues(t, 1, flush(t, high, bucketMark(foreign, 10, 2, 2)))
	})
}

func sortedStrings(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}

func TestCore_ReportSlices_IgnoresWhatIsNotRegistered(t *testing.T) {
	t.Run("an unknown path", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "a", 1, synthetic(10, 1))
		before := snapshotBytes(t, c)
		require.EqualValues(t, 0, flush(t, c, mark("nobody", 0, 0xffffffff)))
		require.EqualValues(t, 0, adopt(t, c, mark("nobody", 0, 0xffffffff)))
		require.Equal(t, before, snapshotBytes(t, c))
		require.Equal(t, 3, countRows(t, c), "an unknown path leaves no row: the record, the marks and the pending row of a are the only ones")
	})

	t.Run("the known ones in the same request are applied", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "a", 1, synthetic(10, 1))
		require.EqualValues(t, 1, flush(t, c, mark("nobody", 0, 5), bucketMark("a", 10, 1, 1), mark("nobody2", 0, 5)))
		require.Equal(t, []string{"a"}, deletablePaths(t, c))
	})

	t.Run("an object that completed", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "a", 1, synthetic(10, 1))
		require.EqualValues(t, 1, reportAt(t, c, 5, nil, []*corepb.SliceMark{bucketMark("a", 10, 1, 1)}))
		before := snapshotBytes(t, c)
		require.EqualValues(t, 0, flush(t, c, mark("a", 0, 0xffffffff)))
		require.EqualValues(t, 0, adopt(t, c, mark("a", 0, 0xffffffff)))
		require.Equal(t, before, snapshotBytes(t, c), "the deletable row is as it was, and no marks come back")
		require.Nil(t, marksRow(t, c, "a"))
	})

	t.Run("an object that completed and was dropped", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "a", 1, synthetic(10, 1))
		finish(t, c, "a")
		require.EqualValues(t, 1, drop(t, c, "a"))
		require.EqualValues(t, 0, flush(t, c, mark("a", 0, 0xffffffff)))
		require.Zero(t, countRows(t, c), "a late mark makes nothing")
	})
}

func TestCore_ListDeletableObjects(t *testing.T) {
	t.Run("nothing", func(t *testing.T) {
		c := newCore(t)
		require.Empty(t, deletableList(t, c, "", 0))
		registerNew(t, c, "a", 1, synthetic(10, 1))
		require.Empty(t, deletableList(t, c, "", 0), "a live object is not deletable")
	})

	t.Run("in order of path, whatever the order they completed in", func(t *testing.T) {
		c := newCore(t)
		for _, p := range []string{"c", "a", "b", "d"} {
			registerNew(t, c, p, 1, synthetic(10, 1))
		}
		finish(t, c, "d")
		finish(t, c, "b")
		finish(t, c, "c")
		require.Equal(t, []string{"b", "c", "d"}, deletableList(t, c, "", 0))
		finish(t, c, "a")
		require.Equal(t, []string{"a", "b", "c", "d"}, deletableList(t, c, "", 0))
	})

	t.Run("after and limit", func(t *testing.T) {
		c := newCore(t)
		var paths []string
		for i := 0; i < 10; i++ {
			p := fmt.Sprintf("p%02d", i)
			paths = append(paths, p)
			registerNew(t, c, p, 1, synthetic(10, 1))
		}
		finish(t, c, paths...)
		require.Equal(t, paths, deletableList(t, c, "", 0))
		require.Equal(t, paths[:3], deletableList(t, c, "", 3))
		require.Equal(t, paths[3:6], deletableList(t, c, "p02", 3), "after is excluded")
		require.Equal(t, paths[3:], deletableList(t, c, "p02x", 0))
		require.Equal(t, paths[9:], deletableList(t, c, "p08", 5))
		require.Empty(t, deletableList(t, c, "p09", 5))
		require.Empty(t, deletableList(t, c, "zzz", 5))
		require.Equal(t, paths, deletableList(t, c, "p", 0), "a path before the first")
		require.Equal(t, paths, deletableList(t, c, "", -1), "a limit below zero means the default")
		// a walk by pages
		var walked []string
		after := ""
		for {
			page := deletableList(t, c, after, 4)
			if len(page) == 0 {
				break
			}
			walked = append(walked, page...)
			after = page[len(page)-1]
		}
		require.Equal(t, paths, walked)
	})

	t.Run("the default limit is 1000", func(t *testing.T) {
		c := newCore(t)
		var paths []string
		for i := 0; i < 1005; i++ {
			p := fmt.Sprintf("p%04d", i)
			paths = append(paths, p)
			registerNew(t, c, p, 1, synthetic(10, 1))
		}
		var marks []*corepb.SliceMark
		for _, p := range paths {
			marks = append(marks, mark(p, 0, 0xffffffff))
		}
		require.EqualValues(t, 1005, flush(t, c, marks...))
		require.Len(t, deletableList(t, c, "", 0), 1000)
		require.Equal(t, paths[1000:], deletableList(t, c, paths[999], 0))
		require.Len(t, deletableList(t, c, "", 1005), 1005)
	})

	t.Run("a path is no row until the object has completed, and no row after the drop", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "a", 1, synthetic(10, 1, 2))
		flush(t, c, bucketMark("a", 10, 1, 1))
		require.Empty(t, deletablePaths(t, c))
		flush(t, c, bucketMark("a", 10, 2, 2))
		require.Equal(t, []string{"a"}, deletablePaths(t, c))
		drop(t, c, "a")
		require.Empty(t, deletablePaths(t, c))
	})
}

func TestCore_DropObjects(t *testing.T) {
	setup := func(t *testing.T) *Core {
		c := newCore(t)
		for _, p := range []string{"a", "b", "c", "live"} {
			registerNew(t, c, p, 1, synthetic(10, 1, 2))
		}
		finish(t, c, "a", "b", "c")
		return c
	}

	t.Run("drops deletable objects only", func(t *testing.T) {
		c := setup(t)
		require.EqualValues(t, 2, drop(t, c, "a", "c"))
		require.Equal(t, []string{"b"}, deletablePaths(t, c))
		require.Equal(t, []string{"live"}, livePaths(t, c))
		audit(t, c)
	})

	t.Run("an object that is not complete is not dropped, however close it is", func(t *testing.T) {
		c := setup(t)
		flush(t, c, bucketMark("live", 10, 1, 1))
		require.EqualValues(t, 0, drop(t, c, "live", "nobody"))
		require.Equal(t, []string{"live"}, livePaths(t, c))
		require.NotNil(t, marksRow(t, c, "live"))
		require.Equal(t, []string{"a", "b", "c"}, deletablePaths(t, c))
	})

	t.Run("idempotent", func(t *testing.T) {
		c := setup(t)
		require.EqualValues(t, 3, drop(t, c, "a", "b", "c"))
		before := snapshotBytes(t, c)
		require.EqualValues(t, 0, drop(t, c, "a", "b", "c"))
		require.Equal(t, before, snapshotBytes(t, c))
	})

	t.Run("a path twice in one request is dropped once, and the order does not matter", func(t *testing.T) {
		c := setup(t)
		require.EqualValues(t, 3, drop(t, c, "c", "a", "c", "b", "a"))
		require.Empty(t, deletablePaths(t, c))
	})

	t.Run("a dropped object leaves nothing behind", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "a", 1, synthetic(10, 1, 900))
		finish(t, c, "a")
		require.Positive(t, countRows(t, c))
		drop(t, c, "a")
		require.Zero(t, countRows(t, c))
	})

	t.Run("a completed object leaves nothing but its deletable row", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "a", 1, synthetic(6, 0, 10, 63))
		require.Equal(t, 3+2, countRows(t, c), "the record, the marks and a pending row for each of the three blocks: five rows")
		finish(t, c, "a")
		require.Equal(t, 1, countRows(t, c))
	})

	t.Run("the path of an object that completed is free once it is dropped", func(t *testing.T) {
		c := setup(t)
		drop(t, c, "a")
		require.False(t, register(t, c, "a", 99, synthetic(10, 7)))
		require.EqualValues(t, 99, objectRow(t, c, "a").RegisteredAt)
		require.True(t, register(t, c, "b", 99, synthetic(10, 7)), "and the path of a deletable one is not")
	})
}
