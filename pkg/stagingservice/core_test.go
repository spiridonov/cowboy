package stagingservice

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"

	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/evrblk/monstera/store"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/staging"
)

// A batch of one object is what a Distributor that does not cut its buffer registers: everything the
// service did for one object is still true.
func TestCore_RegisterObjects_OneObject(t *testing.T) {
	t.Run("stores the record and the marks", func(t *testing.T) {
		c := newCore(t)
		o := synthetic(10, 3, 9)
		require.False(t, register(t, c, "staging/x", 1234, o))

		row := objectRow(t, c, "staging/x")
		require.NotNil(t, row)
		require.Equal(t, "staging/x", row.Path)
		require.EqualValues(t, o.size, row.Size)
		require.EqualValues(t, 1234, row.RegisteredAt, "registered_at is the clock of the request")
		require.EqualValues(t, 10, row.Bits)
		require.Equal(t, o.index, row.Buckets, "the bucket index is kept as it was sent")

		m := liveMarks(t, c, "staging/x")
		require.Equal(t, "staging/x", m.Path)
		require.Equal(t, "c00000-ffffff,2400000-27fffff", spansStr(m.Needed), "the keys of buckets 3 and 9")
		require.Empty(t, m.Adopted)
		require.Empty(t, m.Flushed)
		require.Empty(t, deletablePaths(t, c), "an object is not deletable when it is registered")
		audit(t, c)
	})

	t.Run("the needed spans are the keys of the non-empty buckets, consecutive ones merged, and a pending row for each block they meet", func(t *testing.T) {
		all := func(n int) []uint32 {
			var out []uint32
			for i := 0; i < n; i++ {
				out = append(out, uint32(i))
			}
			return out
		}
		for _, tc := range []struct {
			name    string
			bits    int
			buckets []uint32
			needed  string
			blocks  []int
		}{
			{"6 bits, bucket 0", 6, []uint32{0}, "0-3ffffff", []int{0}},
			{"6 bits, the last bucket", 6, []uint32{63}, "fc000000-ffffffff", []int{63}},
			{"6 bits, two consecutive buckets", 6, []uint32{10, 11}, "28000000-2fffffff", []int{10, 11}},
			{"6 bits, every bucket", 6, all(64), "0-ffffffff", func() []int {
				var b []int
				for i := 0; i < 64; i++ {
					b = append(b, i)
				}
				return b
			}()},
			{"10 bits, the first and the last", 10, []uint32{0, 1023}, "0-3fffff,ffc00000-ffffffff", []int{0, 63}},
			{"10 bits, a run across a block edge", 10, []uint32{15, 16}, "3c00000-43fffff", []int{0, 1}},
			{"10 bits, a gap of one bucket", 10, []uint32{3, 5}, "c00000-ffffff,1400000-17fffff", []int{0}},
			{"10 bits, one block", 10, []uint32{16, 17, 31}, "4000000-47fffff,7c00000-7ffffff", []int{1}},
			{"12 bits", 12, []uint32{0, 1, 2, 7, 9, 10, 4094, 4095}, "0-2fffff,700000-7fffff,900000-afffff,ffe00000-ffffffff", []int{0, 63}},
			{"16 bits, one bucket", 16, []uint32{1}, "10000-1ffff", []int{0}},
			{"16 bits, the last two buckets", 16, []uint32{65534, 65535}, "fffe0000-ffffffff", []int{63}},
			{"16 bits, buckets in four blocks", 16, []uint32{0, 1024, 30000, 65535}, "0-ffff,4000000-400ffff,75300000-7530ffff,ffff0000-ffffffff", []int{0, 1, 29, 63}},
			{"10 bits, every bucket", 10, all(1024), "0-ffffffff", func() []int {
				var b []int
				for i := 0; i < 64; i++ {
					b = append(b, i)
				}
				return b
			}()},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c := newCore(t)
				registerNew(t, c, "x", 1, synthetic(tc.bits, tc.buckets...))
				m := liveMarks(t, c, "x")
				require.Equal(t, tc.needed, spansStr(m.Needed))
				require.Empty(t, m.Adopted, "nothing is adopted yet")
				require.Empty(t, m.Flushed, "nothing is flushed yet")
				require.Equal(t, tc.blocks, pendingBlocksOf(t, c, "x"))
				require.Len(t, pendingRows(t, c), len(tc.blocks), "and no other row")
				audit(t, c)
			})
		}
	})

	t.Run("an object with no data in a block has no row there", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "x", 1, synthetic(10, 16, 48)) // blocks 1 and 3, not 2
		require.Equal(t, []string{"1/x", "3/x"}, pendingRows(t, c))
	})

	t.Run("idempotent by path, while it is live", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "a", 100, synthetic(10, 0))
		registerNew(t, c, "b", 200, synthetic(10, 5, 900))
		adopt(t, c, bucketMark("b", 10, 5, 5))
		before := snapshotBytes(t, c)
		dumped := dumpAll(t, c)

		// the retries carry other sizes, bits and buckets, and a later clock: all ignored
		for _, retry := range []obj{synthetic(10, 0), synthetic(6, 7), synthetic(16, 65535), synthetic(12, 1, 2, 3)} {
			require.True(t, register(t, c, "a", 999, retry))
			require.Equal(t, before, snapshotBytes(t, c), "a retry changes nothing")
		}
		bad := &corepb.ObjectRegistration{Path: "b", Size: 1}
		r, err := registerRequests(c, 1000, bad)
		require.NoError(t, err)
		require.Nil(t, r.ApplicationError, "a retry of a live path is answered whatever it carries")
		require.Equal(t, []bool{true}, r.Payload.Duplicate)
		require.Equal(t, before, snapshotBytes(t, c))
		require.Equal(t, dumped, dumpAll(t, c))

		registerNew(t, c, "c", 300, synthetic(10, 1))
		require.Equal(t, []string{"a", "b", "c"}, livePaths(t, c))
		audit(t, c)
	})

	t.Run("idempotent by path, while it is deletable", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "a", 100, synthetic(10, 0))
		require.EqualValues(t, 1, reportAt(t, c, 555, nil, []*corepb.SliceMark{mark("a", 0, 0xffffffff)}))
		require.Equal(t, []string{"a"}, deletablePaths(t, c))
		before := snapshotBytes(t, c)

		require.True(t, register(t, c, "a", 999, synthetic(6, 7)), "the staging object is still there until the collector drops it")
		require.Equal(t, before, snapshotBytes(t, c), "and nothing is registered")
		require.Empty(t, livePaths(t, c))
		require.Empty(t, pendingRows(t, c))
		rows := deletableRows(t, c)
		require.Len(t, rows, 1)
		require.EqualValues(t, 555, rows[0].CompletedAt, "the deletable row is the one that was made")
		audit(t, c)
	})

	t.Run("after DropObjects the path is forgotten and a late retry registers again", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "a", 100, synthetic(10, 0, 1023))
		finish(t, c, "a")
		require.EqualValues(t, 1, drop(t, c, "a"))
		require.Empty(t, deletablePaths(t, c))
		require.Zero(t, countRows(t, c), "a dropped object leaves nothing behind")

		// the documented limit: the retry cannot tell, and the staging object is registered once more
		require.False(t, register(t, c, "a", 5000, synthetic(10, 7)))
		require.Equal(t, []string{"a"}, livePaths(t, c))
		require.EqualValues(t, 5000, objectRow(t, c, "a").RegisteredAt)
		require.Equal(t, []string{"0/a"}, pendingRows(t, c))
		audit(t, c)
	})

	t.Run("a path outside the bounds is refused and nothing is applied", func(t *testing.T) {
		low := newCoreWithBounds(t, lowHalfLo, lowHalfHi)
		high := newCoreWithBounds(t, highHalfLo, highHalfHi)
		inLow := pathIn(t, "p", lowHalfLo, lowHalfHi)
		inHigh := pathIn(t, "p", highHalfLo, highHalfHi)
		empty := snapshotBytes(t, low)

		e := registerWithError(t, low, synthetic(10, 1).request(inHigh))
		require.Equal(t, mrpc.InvalidRequest, e.Code)
		require.Equal(t, "range_mismatch", errReason(e))
		require.Equal(t, empty, snapshotBytes(t, low))
		require.Zero(t, countRows(t, low))
		e = registerWithError(t, high, synthetic(10, 1).request(inLow))
		require.Equal(t, "range_mismatch", errReason(e))

		registerNew(t, low, inLow, 1, synthetic(10, 1))
		registerNew(t, high, inHigh, 1, synthetic(10, 1))
		// the duplicate check does not come first: a path of another shard is no duplicate, it is an error
		e = registerWithError(t, low, synthetic(10, 1).request(inHigh))
		require.Equal(t, "range_mismatch", errReason(e))
		audit(t, low)
		audit(t, high)
	})

	t.Run("the bounds are inclusive", func(t *testing.T) {
		// a shard whose only key is the key of the path
		p := "edge"
		k := sharding.ByObject(p)
		c := newCoreWithBounds(t, k, k)
		registerNew(t, c, p, 1, synthetic(10, 1))
		c = newCoreWithBounds(t, k+1, full)
		e := registerWithError(t, c, synthetic(10, 1).request(p))
		require.Equal(t, "range_mismatch", errReason(e))
		if k > 0 {
			c = newCoreWithBounds(t, 0, k-1)
			e = registerWithError(t, c, synthetic(10, 1).request(p))
			require.Equal(t, "range_mismatch", errReason(e))
		}
	})

	t.Run("an object that cannot be one is refused and nothing is applied", func(t *testing.T) {
		good := synthetic(10, 1, 2)
		for _, tc := range []struct {
			name string
			req  *corepb.ObjectRegistration
		}{
			{"5 bits", &corepb.ObjectRegistration{Path: "x", Size: 100, Bits: 5, Buckets: good.index}},
			{"17 bits", &corepb.ObjectRegistration{Path: "x", Size: 100, Bits: 17, Buckets: good.index}},
			{"no bits", &corepb.ObjectRegistration{Path: "x", Size: 100, Buckets: good.index}},
			{"no buckets", &corepb.ObjectRegistration{Path: "x", Size: 100, Bits: 10}},
			{"a bucket beyond the bits", &corepb.ObjectRegistration{Path: "x", Size: 100, Bits: 10, Buckets: bucketRanges(1, 1024)}},
			{"a bucket of 16 bits at 6 bits", &corepb.ObjectRegistration{Path: "x", Size: 100, Bits: 6, Buckets: bucketRanges(64)}},
			{"buckets out of order", &corepb.ObjectRegistration{Path: "x", Size: 100, Bits: 10, Buckets: bucketRanges(5, 3)}},
			{"a repeated bucket", &corepb.ObjectRegistration{Path: "x", Size: 100, Bits: 10, Buckets: bucketRanges(3, 3)}},
			{"a nil bucket", &corepb.ObjectRegistration{Path: "x", Size: 100, Bits: 10, Buckets: []*corepb.BucketRange{nil}}},
			{"no path", &corepb.ObjectRegistration{Size: 100, Bits: 10, Buckets: good.index}},
			{"a path that is too long", &corepb.ObjectRegistration{Path: strings.Repeat("p", corepb.MaxPathLen+1), Size: 100, Bits: 10, Buckets: good.index}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c := newCore(t)
				before := snapshotBytes(t, c)
				e := registerWithError(t, c, tc.req)
				require.Equal(t, mrpc.InvalidRequest, e.Code)
				require.Equal(t, "bad_object", errReason(e))
				require.Equal(t, before, snapshotBytes(t, c))
				require.Zero(t, countRows(t, c))
			})
		}
	})

	t.Run("the longest path is fine", func(t *testing.T) {
		c := newCore(t)
		path := strings.Repeat("p", corepb.MaxPathLen)
		registerNew(t, c, path, 1, synthetic(10, 1))
		require.EqualValues(t, 0, adopt(t, c, mark(path, 0, 0)), "marks of that path are accepted too")
		require.Equal(t, "0", spansStr(liveMarks(t, c, path).Adopted))
		audit(t, c)
	})

	t.Run("paths that look alike are different paths", func(t *testing.T) {
		c := newCore(t)
		for _, p := range []string{"a", "ab", "a/b", "a/", "A", "a\x00", "a\x00b"} {
			registerNew(t, c, p, 1, synthetic(10, 0))
		}
		require.Len(t, livePaths(t, c), 7)
		require.Len(t, pendingRows(t, c), 7)
		audit(t, c)

		// a path that is the start of another is no row of it: "a" is adopted, "ab" is not
		adopt(t, c, mark("a", 0, 0x3fffff))
		require.Empty(t, pendingBlocksOf(t, c, "a"))
		require.Equal(t, []int{0}, pendingBlocksOf(t, c, "ab"))
		require.Equal(t, []int{0}, pendingBlocksOf(t, c, "a/b"))
		require.Len(t, pendingRows(t, c), 6)
		require.NotContains(t, listedPaths(t, c, 0, 0xffffffff), "a")
		audit(t, c)
	})
}

// A staging object as the Distributor builds it: its slices decode to the streams of a shard.
func TestCore_ListPending_RealObjects(t *testing.T) {
	for _, bits := range []int{6, 10, 12, 16} {
		t.Run(fmt.Sprintf("%d bits", bits), func(t *testing.T) {
			c := newCore(t)
			var objects []*built
			for i, n := range []int{1, 7, 60} {
				b := buildObject(t, int64(10*bits+i), bits, n)
				objects = append(objects, b)
				registerAll(t, c, int64(100*(i+1)), &corepb.ObjectRegistration{
					Path: fmt.Sprintf("staging/%d", i), Size: int64(len(b.obj.Data)), Buckets: b.obj.BucketRanges(), Bits: uint32(bits),
				})
			}
			audit(t, c)

			// for every power-of-two layout, the slice a shard range gets of each object decodes to
			// the streams of the object whose keys are in the range
			for _, nShards := range []int{1, 2, 4, 16, 64, 1024, 4096, 65536} {
				seen := make([]int, len(objects)) // streams per object, summed over the shards
				ranges := shardRanges(nShards)
				if nShards == 65536 {
					ranges = ranges[:64] // enough: as narrow as a bucket of 16 bits
				}
				for _, rg := range ranges {
					resp := listPending(t, c, rg[0], rg[1], 1000)
					require.Empty(t, resp.Next)
					bySlice := map[string]*corepb.StagedSlice{}
					for _, s := range resp.Slices {
						bySlice[s.Path] = s
						require.LessOrEqual(t, s.KeyLo, rg[0], "the slice covers the range")
						require.GreaterOrEqual(t, s.KeyHi, rg[1])
						shift := uint(32 - bits)
						require.Zero(t, s.KeyLo&(1<<shift-1), "and starts at a bucket")
						require.EqualValues(t, 1<<shift-1, s.KeyHi&(1<<shift-1), "and ends at one")
					}
					for i, b := range objects {
						s, has := bySlice[fmt.Sprintf("staging/%d", i)]
						wantStreams := b.streamsIn(rg[0], rg[1])
						// there is a slice if a bucket that meets the range has a frame
						shift := uint(32 - bits)
						meets := false
						for _, m := range b.members {
							if m.key>>shift >= rg[0]>>shift && m.key>>shift <= rg[1]>>shift {
								meets = true
							}
						}
						require.Equal(t, meets, has, "%d shards, range %#x, object %d: a slice iff a bucket of the range has data", nShards, rg[0], i)
						if len(wantStreams) > 0 {
							require.True(t, has, "an object with streams in the range has a slice")
						}
						if !has {
							continue
						}
						require.EqualValues(t, 100*(i+1), s.RegisteredAt)
						frames, err := staging.Decode(b.obj.Data[s.Offset : s.Offset+s.Length])
						require.NoError(t, err)
						got := map[string][]staging.Entry{}
						for _, sd := range frames {
							if k := keyOf(b, sd); k >= rg[0] && k <= rg[1] {
								got[fmt.Sprintf("%s/%d", sd.Tenant, sd.ID)] = sd.Entries
							}
						}
						require.Equal(t, wantStreams, got, "%d shards, range %#x, object %d", nShards, rg[0], i)
						seen[i] += len(got)
					}
				}
				if nShards <= 4096 {
					for i, b := range objects {
						require.Len(t, b.members, seen[i], "%d shards: the shards between them read every stream of object %d once", nShards, i)
					}
				}
			}
		})
	}
}

func TestCore_ListPending(t *testing.T) {
	t.Run("lists the objects that have data in the range, by block and path", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "a", 10, synthetic(10, 0))        // block 0
		registerNew(t, c, "b", 20, synthetic(10, 100))      // block 6
		registerNew(t, c, "c", 30, synthetic(10, 0, 1023))  // blocks 0 and 63
		registerNew(t, c, "d", 40, synthetic(10, 300, 301)) // block 18

		whole := listPending(t, c, 0, 0xffffffff, 0)
		require.Equal(t, []string{"a", "c", "b", "d"}, pendingPaths(whole.Slices), "block 0 (a, c), block 6 (b), block 18 (d); c is not listed again at block 63")
		require.Empty(t, whole.Next)
		byPath := map[string]*corepb.StagedSlice{}
		for _, s := range whole.Slices {
			byPath[s.Path] = s
		}
		require.Equal(t, &corepb.StagedSlice{Path: "a", Offset: 8, Length: 10, KeyLo: 0, KeyHi: 0xffffffff, RegisteredAt: 10}, byPath["a"],
			"the slice of the whole key space covers the buckets that meet it: the keys of the range, not of the frames")
		require.Equal(t, &corepb.StagedSlice{Path: "c", Offset: 8, Length: 20, KeyLo: 0, KeyHi: 0xffffffff, RegisteredAt: 30}, byPath["c"])
		require.Equal(t, &corepb.StagedSlice{Path: "d", Offset: 8, Length: 20, KeyLo: 0, KeyHi: 0xffffffff, RegisteredAt: 40}, byPath["d"])

		// the first bucket: a and c
		first := listPending(t, c, 0, 0x3fffff, 0)
		require.Equal(t, []string{"a", "c"}, pendingPaths(first.Slices))
		require.Equal(t, &corepb.StagedSlice{Path: "c", Offset: 8, Length: 10, KeyLo: 0, KeyHi: 0x3fffff, RegisteredAt: 30}, first.Slices[1], "only the frame of bucket 0")
		// the last bucket: c, its second frame
		last := listPending(t, c, 0xffc00000, 0xffffffff, 0)
		require.Equal(t, []*corepb.StagedSlice{{Path: "c", Offset: 18, Length: 10, KeyLo: 0xffc00000, KeyHi: 0xffffffff, RegisteredAt: 30}}, last.Slices)
		// the bucket of b
		mid := listPending(t, c, 100<<22, 100<<22|0x3fffff, 0)
		require.Equal(t, []*corepb.StagedSlice{{Path: "b", Offset: 8, Length: 10, KeyLo: 100 << 22, KeyHi: 100<<22 | 0x3fffff, RegisteredAt: 20}}, mid.Slices)
		// nothing there
		require.Empty(t, listPending(t, c, 500<<22, 600<<22, 0).Slices)
		require.Equal(t, []string{"c"}, pendingPaths(listPending(t, c, 0xffffffff, 0xffffffff, 0).Slices), "the last key is in bucket 1023 of c: it has a frame, so c is listed")
	})

	t.Run("an object with data in several blocks is listed once, at its first block in the range", func(t *testing.T) {
		c := newCore(t)
		// bits 6: bucket b is block b. Data in blocks 0, 5, 20, 63.
		registerNew(t, c, "x", 1, synthetic(6, 0, 5, 20, 63))
		require.Equal(t, []string{"0/x", "20/x", "5/x", "63/x"}, sortedRows(pendingRows(t, c)))

		all := listPending(t, c, 0, 0xffffffff, 0)
		require.Len(t, all.Slices, 1)
		require.Equal(t, &corepb.StagedSlice{Path: "x", Offset: 8, Length: 40, KeyLo: 0, KeyHi: 0xffffffff, RegisteredAt: 1}, all.Slices[0])

		// from block 1 on: the row of block 5 is the first, and the slice covers the frames of blocks 5 to 63
		from1 := listPending(t, c, blockKeys, 0xffffffff, 0)
		require.Len(t, from1.Slices, 1)
		require.Equal(t, &corepb.StagedSlice{Path: "x", Offset: 18, Length: 30, KeyLo: blockKeys, KeyHi: 0xffffffff, RegisteredAt: 1}, from1.Slices[0])

		// one row per page: the object is on the first page that has its first row, and on no other
		var pages [][]string
		var after []byte
		for {
			r := listPage(t, c, 0, 0xffffffff, after, 1)
			pages = append(pages, pendingPaths(r.Slices))
			if len(r.Next) == 0 {
				break
			}
			after = r.Next
		}
		require.Equal(t, [][]string{{"x"}, nil, nil, nil}, pages, "four rows examined, one slice")

		// a range that starts in block 6: only the rows of blocks 20 and 63 are scanned, the first one gives the slice
		r := listPending(t, c, 6*blockKeys, 0xffffffff, 1)
		require.Equal(t, []string{"x"}, pendingPaths(r.Slices))
		require.Equal(t, pendingKey(20, "x"), r.Next, "the row of block 20 was examined, the one of block 63 is next")
		r = listPage(t, c, 6*blockKeys, 0xffffffff, r.Next, 1)
		require.Empty(t, r.Slices)
		require.Empty(t, r.Next)

		// a range that ends in block 4: the row of block 0 is the only one
		require.Equal(t, []string{"x"}, pendingPaths(listPending(t, c, 0, 5*blockKeys-1, 0).Slices))
		// between two blocks that have data: nothing
		require.Empty(t, listPending(t, c, 6*blockKeys, 20*blockKeys-1, 0).Slices)
	})

	t.Run("a block row that is not the first of the object in the range is skipped, the first may be earlier than the range", func(t *testing.T) {
		c := newCore(t)
		// bits 10: block 0 holds buckets 0 to 15. The object has data in buckets 1 and 20 (block 1).
		registerNew(t, c, "x", 1, synthetic(10, 1, 20))
		// the range starts in the middle of block 0, after the data of bucket 1: the row of block 0 is
		// examined and gives nothing, the row of block 1 gives the slice
		lo := uint32(2 << 22)
		r := listPending(t, c, lo, 0xffffffff, 0)
		require.Equal(t, []*corepb.StagedSlice{{Path: "x", Offset: 18, Length: 10, KeyLo: lo, KeyHi: 0xffffffff, RegisteredAt: 1}}, r.Slices)
		r = listPending(t, c, lo, 0xffffffff, 1)
		require.Empty(t, r.Slices, "the row of block 0 was examined: it is not a row of this range")
		require.Equal(t, pendingKey(0, "x"), r.Next)
		r = listPage(t, c, lo, 0xffffffff, r.Next, 1)
		require.Len(t, r.Slices, 1)
		require.Empty(t, r.Next)
	})

	t.Run("paging: limit, after and next", func(t *testing.T) {
		c := newCore(t)
		for i := 0; i < 5; i++ {
			registerNew(t, c, fmt.Sprintf("p%d", i), int64(i), synthetic(10, 0))
		}
		page := func(after []byte, limit int32) ([]string, []byte) {
			r := listPage(t, c, 0, 0xffffffff, after, limit)
			return pendingPaths(r.Slices), r.Next
		}

		paths, next := page(nil, 2)
		require.Equal(t, []string{"p0", "p1"}, paths)
		require.Equal(t, pendingKey(0, "p1"), next, "the token is the key of the last row examined")
		paths, next = page(next, 2)
		require.Equal(t, []string{"p2", "p3"}, paths)
		require.Equal(t, pendingKey(0, "p3"), next)
		paths, next = page(next, 2)
		require.Equal(t, []string{"p4"}, paths)
		require.Empty(t, next, "the last page has no next")

		// a page that ends exactly at the end of the rows has no next either
		paths, next = page(nil, 5)
		require.Len(t, paths, 5)
		require.Empty(t, next, "there is no row after the fifth")
		paths, next = page(nil, 4)
		require.Equal(t, []string{"p0", "p1", "p2", "p3"}, paths)
		require.Equal(t, pendingKey(0, "p3"), next, "there is one more row, so there is a next")
		paths, next = page(next, 4)
		require.Equal(t, []string{"p4"}, paths)
		require.Empty(t, next)
		paths, next = page(nil, 6)
		require.Len(t, paths, 5)
		require.Empty(t, next)
		paths, next = page(nil, 1)
		require.Equal(t, []string{"p0"}, paths)
		require.Equal(t, pendingKey(0, "p0"), next)

		// the token needs no row: it is a place in the order
		paths, _ = page(pendingKey(0, "p1x"), 0)
		require.Equal(t, []string{"p2", "p3", "p4"}, paths, "after a path between two rows")
		paths, _ = page(pendingKey(0, "p1"), 0)
		require.Equal(t, []string{"p2", "p3", "p4"}, paths, "after a row")
		paths, _ = page(pendingKey(0, "p0\x00"), 0)
		require.Equal(t, []string{"p1", "p2", "p3", "p4"}, paths, "after the smallest path above p0")
		paths, _ = page(pendingKey(0, "p"), 0)
		require.Len(t, paths, 5, "after a path before the first")
		paths, next = page([]byte{0}, 0)
		require.Len(t, paths, 5, "a token of a block alone is before every row of it")
		require.Empty(t, next)
		paths, next = page(pendingKey(0, "p4"), 0)
		require.Empty(t, paths, "after the last row")
		require.Empty(t, next)
		paths, next = page(pendingKey(1, ""), 0)
		require.Empty(t, paths, "after the block")
		require.Empty(t, next)
		paths, next = page(pendingKey(255, "zzz"), 0)
		require.Empty(t, paths, "a token beyond every block")
		require.Empty(t, next)

		// the pages of a walk are the rows once each, whatever the limit
		for limit := int32(1); limit <= 6; limit++ {
			all, pages := listAll(t, c, 0, 0xffffffff, limit)
			require.Equal(t, []string{"p0", "p1", "p2", "p3", "p4"}, pendingPaths(all), "limit %d", limit)
			require.Equal(t, (5+int(limit)-1)/int(limit), pages, "limit %d", limit)
		}
	})

	t.Run("a token before the range starts at the range, one past its end gives nothing", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "a", 1, synthetic(6, 3)) // block 3
		registerNew(t, c, "b", 1, synthetic(6, 7)) // block 7
		registerNew(t, c, "c", 1, synthetic(6, 9)) // block 9
		r := listPage(t, c, 7*blockKeys, 9*blockKeys, pendingKey(1, "zzz"), 0)
		require.Equal(t, []string{"b", "c"}, pendingPaths(r.Slices), "a token of block 1 is before the range, which starts at block 7")
		r = listPage(t, c, 7*blockKeys, 9*blockKeys, pendingKey(9, "c"), 0)
		require.Empty(t, r.Slices)
		r = listPage(t, c, 7*blockKeys, 8*blockKeys, pendingKey(8, "zzz"), 0)
		require.Empty(t, r.Slices)
		require.Empty(t, r.Next)
		r = listPage(t, c, 7*blockKeys, 8*blockKeys, pendingKey(20, "a"), 0)
		require.Empty(t, r.Slices, "a token past the range: nothing, and no next")
		require.Empty(t, r.Next)
	})

	t.Run("the limit counts the rows examined, not the slices returned", func(t *testing.T) {
		c := newCore(t)
		// every object has data in buckets 0 and 1 of block 0; the range is bucket 1
		for i := 0; i < 6; i++ {
			registerNew(t, c, fmt.Sprintf("p%d", i), 1, synthetic(10, 0, 1))
		}
		adopt(t, c, bucketMark("p1", 10, 1, 1), bucketMark("p3", 10, 1, 1))
		lo, hi := uint32(1<<22), uint32(2<<22-1)

		r := listPending(t, c, lo, hi, 2)
		require.Equal(t, []string{"p0"}, pendingPaths(r.Slices), "p1 was examined and has nothing to adopt in the range")
		require.Equal(t, pendingKey(0, "p1"), r.Next)
		r = listPage(t, c, lo, hi, r.Next, 2)
		require.Equal(t, []string{"p2"}, pendingPaths(r.Slices))
		require.Equal(t, pendingKey(0, "p3"), r.Next)
		r = listPage(t, c, lo, hi, r.Next, 2)
		require.Equal(t, []string{"p4", "p5"}, pendingPaths(r.Slices))
		require.Empty(t, r.Next)

		// and a page of rows that give nothing is a page without slices and with a next
		adopt(t, c, bucketMark("p0", 10, 1, 1), bucketMark("p2", 10, 1, 1))
		r = listPending(t, c, lo, hi, 2)
		require.Empty(t, r.Slices)
		require.NotEmpty(t, r.Next)
		all, pages := listAll(t, c, lo, hi, 2)
		require.Equal(t, []string{"p4", "p5"}, pendingPaths(all))
		require.Equal(t, 3, pages)
		// the bucket 0 is not adopted by anyone: it lists all six
		all, _ = listAll(t, c, 0, 1<<22-1, 4)
		require.Len(t, all, 6)
	})

	t.Run("the default limit is 100 rows", func(t *testing.T) {
		c := newCore(t)
		for i := 0; i < 150; i++ {
			registerNew(t, c, fmt.Sprintf("p%03d", i), 1, synthetic(10, 0))
		}
		r := listPending(t, c, 0, 0xffffffff, 0)
		require.Len(t, r.Slices, 100)
		require.Equal(t, pendingKey(0, "p099"), r.Next)
		r = listPage(t, c, 0, 0xffffffff, r.Next, 0)
		require.Len(t, r.Slices, 50)
		require.Empty(t, r.Next)
		r = listPending(t, c, 0, 0xffffffff, -3)
		require.Len(t, r.Slices, 100, "a limit below zero means the default")
		r = listPending(t, c, 0, 0xffffffff, 150)
		require.Len(t, r.Slices, 150)
		require.Empty(t, r.Next)
	})

	t.Run("the range need not be aligned: the slice covers whole buckets", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "x", 1, synthetic(10, 5))      // keys 0x1400000 to 0x17fffff
		registerNew(t, c, "y", 2, synthetic(10, 2, 7))   // keys of buckets 2 and 7
		registerNew(t, c, "z", 3, synthetic(12, 21, 22)) // 12 bits: 21 is in bucket 5 of 10 bits

		// a quarter of the bucket
		lo, hi := uint32(0x1500000), uint32(0x15fffff)
		r := listPending(t, c, lo, hi, 0)
		require.Equal(t, []*corepb.StagedSlice{
			{Path: "x", Offset: 8, Length: 10, KeyLo: 0x1400000, KeyHi: 0x17fffff, RegisteredAt: 1},
			{Path: "z", Offset: 8, Length: 10, KeyLo: 0x1500000, KeyHi: 0x15fffff, RegisteredAt: 3},
		}, r.Slices, "the buckets of the object, not of the range; z has 12 bits, its bucket 21 is exactly this range")

		// one key
		r = listPending(t, c, 0x1400000, 0x1400000, 0)
		require.Equal(t, []string{"x"}, pendingPaths(r.Slices), "z has nothing in bucket 20")
		// from the middle of bucket 6 to the middle of bucket 7: the frame of y's bucket 7 only
		r = listPending(t, c, 6<<22+0x1234, 7<<22+0x10, 0)
		require.Equal(t, []*corepb.StagedSlice{{Path: "y", Offset: 18, Length: 10, KeyLo: 6 << 22, KeyHi: 7<<22 | 0x3fffff, RegisteredAt: 2}}, r.Slices,
			"y has data in bucket 7, which the range meets; the keys are those of the buckets of the ends of the range")
		// from bucket 1 to bucket 8: every object has data in it, and y both of its frames; z has 12 bits
		r = listPending(t, c, 1<<22+5, 8<<22+9, 0)
		require.Equal(t, []*corepb.StagedSlice{
			{Path: "x", Offset: 8, Length: 10, KeyLo: 1 << 22, KeyHi: 8<<22 | 0x3fffff, RegisteredAt: 1},
			{Path: "y", Offset: 8, Length: 20, KeyLo: 1 << 22, KeyHi: 8<<22 | 0x3fffff, RegisteredAt: 2},
			{Path: "z", Offset: 8, Length: 20, KeyLo: 1 << 22, KeyHi: 32<<20 | 0xfffff, RegisteredAt: 3},
		}, r.Slices)
		// between two buckets that have data
		require.Empty(t, listPending(t, c, 3<<22, 4<<22+0x3fffff, 0).Slices)
	})

	t.Run("the top of the key space", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "x", 1, synthetic(10, 1023))
		for _, rg := range [][2]uint32{{0xffffffff, 0xffffffff}, {0xffc00000, 0xffffffff}, {0xfffffff0, 0xffffffff}, {0, 0xffffffff}, {0xffc00000, 0xffc00000}} {
			r := listPending(t, c, rg[0], rg[1], 0)
			require.Equal(t, []*corepb.StagedSlice{{Path: "x", Offset: 8, Length: 10, KeyLo: rg[0] &^ (1<<22 - 1), KeyHi: 0xffffffff, RegisteredAt: 1}}, r.Slices, "%x-%x: the keys of the bucket of the start of the range", rg[0], rg[1])
		}
		// the shard of the top key adopts all but the top key itself: it is still pending for the top key
		adopt(t, c, mark("x", 0xffc00000, 0xfffffffe))
		require.Equal(t, []string{"x"}, listedPaths(t, c, 0xffffffff, 0xffffffff))
		require.Empty(t, listedPaths(t, c, 0xffc00000, 0xfffffffe))
		require.Equal(t, []string{"x"}, listedPaths(t, c, 0, 0xffffffff))
		require.Equal(t, "ffc00000-fffffffe", spansStr(liveMarks(t, c, "x").Adopted))
		adopt(t, c, mark("x", 0xffffffff, 0xffffffff))
		require.Empty(t, listedPaths(t, c, 0, 0xffffffff))
		require.Equal(t, "ffc00000-ffffffff", spansStr(liveMarks(t, c, "x").Adopted), "the top key joins the span below it")
		audit(t, c)
	})

	t.Run("nothing is listed when nothing is pending", func(t *testing.T) {
		c := newCore(t)
		r := listPending(t, c, 0, 0xffffffff, 0)
		require.Empty(t, r.Slices)
		require.Empty(t, r.Next)
	})

	t.Run("an object that is adopted or complete is not listed", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "a", 1, synthetic(10, 0))
		registerNew(t, c, "b", 1, synthetic(10, 0))
		registerNew(t, c, "c", 1, synthetic(10, 0))
		adopt(t, c, mark("a", 0, 0x3fffff))
		finish(t, c, "b")
		require.Equal(t, []string{"c"}, listedPaths(t, c, 0, 0xffffffff))
		require.Equal(t, []string{"c"}, pendingPaths(listPending(t, c, 0, 0xffffffff, 0).Slices))
	})

	t.Run("a range that is the wrong way round is an error", func(t *testing.T) {
		c := newCore(t)
		e := listPendingWithError(t, c, &corepb.ListPendingRequest{KeyLo: 9, KeyHi: 1})
		require.Equal(t, mrpc.InvalidRequest, e.Code)
		require.Equal(t, "bad_range", errReason(e))
		// one key is a range
		require.Empty(t, listPending(t, c, 7, 7, 0).Slices)
	})

	t.Run("a pending row that no marks or no record stand behind is skipped and the scan goes on", func(t *testing.T) {
		c := newCore(t)
		for _, p := range []string{"a", "b", "c", "d"} {
			registerNew(t, c, p, 1, synthetic(10, 0))
		}
		// not a state the core makes: rows behind its back
		tamper(t, c, func(txn *store.Txn) {
			must(t, c.marks.table.Delete(txn, pathKey("a")))
			must(t, c.objects.Delete(txn, "c"))
		})
		require.Equal(t, []string{"b", "d"}, pendingPaths(listPending(t, c, 0, 0xffffffff, 0).Slices))
		all, pages := listAll(t, c, 0, 0xffffffff, 1)
		require.Equal(t, []string{"b", "d"}, pendingPaths(all))
		require.Equal(t, 4, pages, "the stale rows count as examined")
	})

	t.Run("a read changes nothing and is the same every time", func(t *testing.T) {
		c := newCore(t)
		for i := 0; i < 10; i++ {
			registerNew(t, c, fmt.Sprintf("p%d", i), int64(i), synthetic(10, uint32(i*50), uint32(i*50+1)))
		}
		before := snapshotBytes(t, c)
		rows := countRows(t, c)
		first := dumpReads(t, c)
		for i := 0; i < 3; i++ {
			require.Equal(t, first, dumpReads(t, c))
		}
		require.Equal(t, before, snapshotBytes(t, c))
		require.Equal(t, rows, countRows(t, c))
	})
}

func sortedRows(rows []string) []string {
	out := append([]string(nil), rows...)
	sort.Strings(out)
	return out
}

func TestCore_ValidatingWrapperRejectsBadRequests(t *testing.T) {
	core := newCore(t)
	v := coreapis.NewCowboyStagingServiceValidatingCore(core)
	good := synthetic(10, 3, 4)

	reg := func(objects ...*corepb.ObjectRegistration) *coreapis.RegisterObjectsResponse {
		r, err := v.RegisterObjects(&coreapis.RegisterObjectsRequest{Now: t0, Payload: &corepb.RegisterObjectsRequest{Objects: objects}}, nil)
		require.NoError(t, err)
		return r
	}
	report := func(adopted, flushed []*corepb.SliceMark) *coreapis.ReportSlicesResponse {
		resp, err := v.ReportSlices(&coreapis.ReportSlicesRequest{Now: t0, Payload: &corepb.ReportSlicesRequest{Adopted: adopted, Flushed: flushed}}, nil)
		require.NoError(t, err)
		return resp
	}
	list := func(req *corepb.ListPendingRequest) *coreapis.ListPendingResponse {
		resp, err := v.ListPending(&coreapis.ListPendingRequest{Now: t0, Payload: req}, nil)
		require.NoError(t, err)
		return resp
	}

	for name, req := range map[string]*corepb.ObjectRegistration{
		"no path":                  {Size: good.size, Bits: 10, Buckets: good.index},
		"no size":                  {Path: "x", Bits: 10, Buckets: good.index},
		"no buckets":               {Path: "x", Size: 100, Bits: 10},
		"5 bits":                   {Path: "x", Size: good.size, Bits: 5, Buckets: good.index},
		"17 bits":                  {Path: "x", Size: good.size, Bits: 17, Buckets: good.index},
		"no bits":                  {Path: "x", Size: good.size, Buckets: good.index},
		"a bucket beyond the bits": {Path: "x", Size: 100, Bits: 6, Buckets: bucketRanges(64)},
		"buckets out of order":     {Path: "x", Size: 100, Bits: 10, Buckets: bucketRanges(5, 3)},
		"a gap between frames":     {Path: "x", Size: 100, Bits: 10, Buckets: []*corepb.BucketRange{{Bucket: 1, Offset: 8, Length: 10}, {Bucket: 2, Offset: 20, Length: 10}}},
		"frames beyond the object": {Path: "x", Size: 9, Bits: 10, Buckets: good.index},
		"an empty frame":           {Path: "x", Size: 100, Bits: 10, Buckets: []*corepb.BucketRange{{Bucket: 1, Offset: 8}}},
	} {
		r := reg(req)
		require.NotNil(t, r.ApplicationError, name)
		require.Equal(t, mrpc.InvalidRequest, r.ApplicationError.Code, name)
	}
	require.Empty(t, livePaths(t, core), "nothing was applied")

	r := reg(good.request("x"))
	require.Nil(t, r.ApplicationError)
	require.Equal(t, []bool{false}, r.Payload.Duplicate)
	require.Equal(t, []string{"x"}, livePaths(t, core))

	for name, req := range map[string]*corepb.ListPendingRequest{
		"the wrong way round": {KeyLo: 9, KeyHi: 1},
		"a negative limit":    {KeyHi: 1, Limit: -1},
		"a limit too big":     {KeyHi: 1, Limit: corepb.MaxBatch + 1},
		"a token too long":    {KeyHi: 1, After: make([]byte, corepb.MaxPathLen+2)},
	} {
		l := list(req)
		require.NotNil(t, l.ApplicationError, name)
		require.Equal(t, mrpc.InvalidRequest, l.ApplicationError.Code, name)
	}
	l := list(&corepb.ListPendingRequest{KeyHi: 0xffffffff, Limit: corepb.MaxBatch, After: make([]byte, corepb.MaxPathLen+1)})
	require.Nil(t, l.ApplicationError, "the longest token and the biggest limit are fine")
	l = list(&corepb.ListPendingRequest{KeyHi: 0xffffffff})
	require.Nil(t, l.ApplicationError)
	require.Len(t, l.Payload.Slices, 1)

	tooMany := make([]*corepb.SliceMark, corepb.MaxBatch+1)
	for i := range tooMany {
		tooMany[i] = mark("x", 0, 1)
	}
	for name, resp := range map[string]*coreapis.ReportSlicesResponse{
		"no marks":            report(nil, nil),
		"an empty path":       report(nil, []*corepb.SliceMark{{KeyHi: 1}}),
		"a path too long":     report(nil, []*corepb.SliceMark{mark(strings.Repeat("p", corepb.MaxPathLen+1), 0, 1)}),
		"the wrong way round": report([]*corepb.SliceMark{mark("x", 5, 4)}, nil),
		"a nil mark":          report([]*corepb.SliceMark{nil}, nil),
		"too many":            report(tooMany, nil),
		"too many together":   report(tooMany[:corepb.MaxBatch], tooMany[:1]),
	} {
		require.NotNil(t, resp.ApplicationError, name)
		require.Equal(t, mrpc.InvalidRequest, resp.ApplicationError.Code, name)
	}
	require.Empty(t, liveMarks(t, core, "x").Adopted, "nothing was applied")
	require.Equal(t, "", errReason(report(nil, nil).ApplicationError), "the wrapper's errors have no reason: they are not the core's")

	// an unaligned mark is fine: marks are key ranges
	resp := report([]*corepb.SliceMark{mark("x", 1, 0x000fffff)}, []*corepb.SliceMark{mark("x", 3<<22+7, 3<<22+8)})
	require.Nil(t, resp.ApplicationError)
	require.EqualValues(t, 0, resp.Payload.Completed)
	require.Equal(t, "1-fffff,c00007-c00008", spansStr(liveMarks(t, core, "x").Adopted))
	require.Equal(t, "c00007-c00008", spansStr(liveMarks(t, core, "x").Flushed))
	resp = report([]*corepb.SliceMark{mark("x", 0, 0xffffffff)}, []*corepb.SliceMark{mark("x", 0, 0xffffffff)})
	require.Nil(t, resp.ApplicationError)
	require.EqualValues(t, 1, resp.Payload.Completed)

	d := func(req *corepb.DropObjectsRequest) *coreapis.DropObjectsResponse {
		resp, err := v.DropObjects(&coreapis.DropObjectsRequest{Now: t0, Payload: req}, nil)
		require.NoError(t, err)
		return resp
	}
	manyPaths := make([]string, corepb.MaxBatch+1)
	for i := range manyPaths {
		manyPaths[i] = "x"
	}
	for name, resp := range map[string]*coreapis.DropObjectsResponse{
		"a drop of nothing": d(&corepb.DropObjectsRequest{}),
		"an empty path":     d(&corepb.DropObjectsRequest{Paths: []string{"x", ""}}),
		"a path too long":   d(&corepb.DropObjectsRequest{Paths: []string{strings.Repeat("p", corepb.MaxPathLen+1)}}),
		"too many":          d(&corepb.DropObjectsRequest{Paths: manyPaths}),
	} {
		require.NotNil(t, resp.ApplicationError, name)
		require.Equal(t, mrpc.InvalidRequest, resp.ApplicationError.Code, name)
	}
	require.Equal(t, []string{"x"}, deletablePaths(t, core), "nothing was dropped")

	for name, req := range map[string]*corepb.ListDeletableObjectsRequest{
		"a negative limit": {Limit: -1},
		"a limit too big":  {Limit: corepb.MaxBatch + 1},
		"a token too long": {After: strings.Repeat("p", corepb.MaxPathLen+1)},
	} {
		ld, err := v.ListDeletableObjects(&coreapis.ListDeletableObjectsRequest{Now: t0, Payload: req}, nil)
		require.NoError(t, err)
		require.NotNil(t, ld.ApplicationError, name)
		require.Equal(t, mrpc.InvalidRequest, ld.ApplicationError.Code, name)
	}
	ld, err := v.ListDeletableObjects(&coreapis.ListDeletableObjectsRequest{Now: t0, Payload: &corepb.ListDeletableObjectsRequest{}}, nil)
	require.NoError(t, err)
	require.Nil(t, ld.ApplicationError)
	require.Equal(t, []string{"x"}, ld.Payload.Paths)
	require.EqualValues(t, 1, d(&corepb.DropObjectsRequest{Paths: []string{"x"}}).Payload.Dropped)

	// a path too long to be marked is refused by the validator, and by the core itself when it is called without it
	long := good.request(strings.Repeat("p", corepb.MaxPathLen+1))
	r = reg(long)
	require.NotNil(t, r.ApplicationError)
	require.Equal(t, mrpc.InvalidRequest, r.ApplicationError.Code)
	require.Equal(t, "bad_object", errReason(registerWithError(t, core, long)))
}

// ---------------------------------------------------------------- real objects

// built is a real staging object, with the streams it was built from.
type built struct {
	obj     *staging.Object
	members []member
}

// member is a stream of a built object.
type member struct {
	tenant  string
	id      ids.StreamID
	key     uint32
	entries []staging.Entry
}

func (m member) name() string { return fmt.Sprintf("%s/%d", m.tenant, m.id) }

// buildObject builds a staging object of n streams of three tenants with lines of random timestamps,
// with staging.Builder, so that its bucket index is a realistic one.
func buildObject(t *testing.T, seed int64, bits int, n int) *built {
	t.Helper()
	r := rand.New(rand.NewSource(seed))
	b := staging.NewBuilder(bits)
	out := &built{}
	for i := 0; i < n; i++ {
		tenant := fmt.Sprintf("t%d", i%3)
		_, canon := ids.Canonical(map[string]string{"app": fmt.Sprintf("a%d-%d", seed, i), "tenant": tenant})
		id := ids.Hash(canon)
		key := sharding.ByStream(tenant, id, 32)
		var es []staging.Entry
		for j := 0; j < 1+r.Intn(4); j++ {
			es = append(es, staging.Entry{Ts: 1_700_000_000_000_000_000 + r.Int63n(1e12), Line: fmt.Sprintf("line %d of stream %d", j, i)})
		}
		b.Add(tenant, id, key, es)
		out.members = append(out.members, member{tenant: tenant, id: id, key: uint32(key), entries: es})
	}
	o, err := b.Finish()
	require.NoError(t, err)
	require.Equal(t, bits, o.Bits)
	out.obj = o
	return out
}

// streamsIn is the streams of the object whose key is in [lo, hi], with their lines.
func (b *built) streamsIn(lo, hi uint32) map[string][]staging.Entry {
	out := map[string][]staging.Entry{}
	for _, m := range b.members {
		if m.key >= lo && m.key <= hi {
			out[m.name()] = m.entries
		}
	}
	return out
}

// keyOf is the shard key of a decoded stream of a built object.
func keyOf(b *built, sd staging.StreamData) uint32 {
	for _, m := range b.members {
		if m.tenant == sd.Tenant && m.id == sd.ID {
			return m.key
		}
	}
	panic("a stream that is not in the object")
}
