package staging

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/evrblk/monstera/cluster"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// allBits is every bucket width an object may have.
func allBits() []int {
	var out []int
	for b := sharding.MinKeyBucketBits; b <= sharding.MaxKeyBucketBits; b++ {
		out = append(out, b)
	}
	return out
}

// someBits are the widths most tests run at: the two ends of the range, the default and 12.
var someBits = []int{6, 10, 12, 16}

// stream is a test stream. Its shard key is the low 32 bits of its ID (sharding.ByStream with 32 key bits), so
// a decoded stream still tells which key it was placed by.
type stream struct {
	tenant  string
	id      ids.StreamID
	entries []Entry
}

func (s stream) key() uint32 { return uint32(s.id) }

func (s stream) name() string { return nameOf(s.tenant, s.id) }

func nameOf(tenant string, id ids.StreamID) string { return fmt.Sprintf("%s/%d", tenant, id) }

// streamAt is the i-th stream of a test, placed at the key.
func streamAt(i int, key uint32) stream {
	return stream{
		tenant:  fmt.Sprintf("t%d", i%3),
		id:      ids.StreamID(uint64(i+1)<<32 | uint64(key)),
		entries: []Entry{{Ts: int64(1_000_000 + i), Line: fmt.Sprintf("line of stream %d at key %#x", i, key)}, {Ts: int64(1_000_005 + i), Line: "second"}},
	}
}

// randomStreams is n streams at random keys, plus the keys that sit on the edges of buckets of every width.
func randomStreams(n int, seed int64) []stream {
	r := rand.New(rand.NewSource(seed))
	var keys []uint32
	for i := 0; i < n; i++ {
		keys = append(keys, r.Uint32())
	}
	keys = append(keys, 0, 1, math.MaxUint32, math.MaxUint32-1, 1<<31, 1<<31-1, 1<<26, 1<<26-1, 1<<22, 1<<22-1, 1<<16, 1<<16-1)
	out := make([]stream, len(keys))
	for i, k := range keys {
		out[i] = streamAt(i, k)
		for j := 0; j < r.Intn(4); j++ {
			out[i].entries = append(out[i].entries, Entry{Ts: r.Int63n(1e12), Line: fmt.Sprintf("extra %d", j)})
		}
	}
	return out
}

// buildObject writes the streams into an object of bits-wide buckets, in the given order (nil: as listed).
func buildObject(t testing.TB, bits int, ss []stream, order []int) *Object {
	t.Helper()
	b := NewBuilder(bits)
	if order == nil {
		for i := range ss {
			order = append(order, i)
		}
	}
	for _, i := range order {
		s := ss[i]
		b.Add(s.tenant, s.id, cluster.ShardKey(s.key()), s.entries)
	}
	o, err := b.Finish()
	require.NoError(t, err)
	require.Equal(t, bits, o.Bits)
	return o
}

func wantOf(ss []stream) map[string][]Entry {
	out := map[string][]Entry{}
	for _, s := range ss {
		out[s.name()] = s.entries
	}
	return out
}

func flatten(ss []StreamData) map[string][]Entry {
	out := map[string][]Entry{}
	for _, s := range ss {
		out[nameOf(s.Tenant, s.ID)] = s.Entries
	}
	return out
}

// bucketOf is the bucket of a key, computed here and not by the code under test.
func bucketOf(key uint32, bits int) uint16 { return uint16(key >> (32 - uint(bits))) }

// keysOf is the first and the last key of a bucket, computed here and not by the code under test.
func keysOf(bucket uint16, bits int) (lo, hi uint32) {
	w := uint64(1) << (32 - uint(bits))
	return uint32(uint64(bucket) * w), uint32(uint64(bucket)*w + w - 1)
}

// inRange selects the streams whose key is in [lo, hi].
func inRange(ss []stream, lo, hi uint32) []stream {
	var out []stream
	for _, s := range ss {
		if s.key() >= lo && s.key() <= hi {
			out = append(out, s)
		}
	}
	return out
}

// decodeAlone decodes one frame of an object from a copy of its bytes, as a shard that read only that range would.
func decodeAlone(t testing.TB, o *Object, g Group) []StreamData {
	t.Helper()
	frame := append([]byte(nil), o.Data[g.Offset:g.Offset+g.Length]...)
	ss, err := Decode(frame)
	require.NoError(t, err)
	return ss
}

func TestRoundTripWholeObject(t *testing.T) {
	for _, bits := range someBits {
		t.Run(fmt.Sprint(bits), func(t *testing.T) {
			ss := randomStreams(250, int64(bits))
			o := buildObject(t, bits, ss, nil)
			hbits, hdr, err := ReadHeader(o.Data)
			require.NoError(t, err)
			require.Equal(t, bits, hbits, "the header carries the bits")
			require.Equal(t, o.Groups, hdr)

			got, err := Decode(o.Data[o.Groups[0].Offset:])
			require.NoError(t, err)
			require.Equal(t, wantOf(ss), flatten(got))
			require.Len(t, got, len(ss), "every stream comes back once")
		})
	}
}

// The header is the magic, the bits, the number of groups and one entry per frame, and the frames follow it with no
// gap: the first frame starts right after the header and the last ends with the object.
func TestHeaderLayout(t *testing.T) {
	for _, bits := range allBits() {
		ss := randomStreams(40, int64(bits))
		o := buildObject(t, bits, ss, nil)
		require.Equal(t, "CPB4", string(o.Data[:4]))
		require.EqualValues(t, bits, o.Data[4], "the byte after the magic is the bits")
		require.EqualValues(t, len(o.Groups), binary.BigEndian.Uint32(o.Data[5:9]))
		hdrLen := int64(9 + 14*len(o.Groups))
		require.Equal(t, hdrLen, o.Groups[0].Offset)
		end := hdrLen
		for i, g := range o.Groups {
			require.Equal(t, end, g.Offset, "frame %d follows the previous one", i)
			end += g.Length
			if i > 0 {
				require.Greater(t, g.Bucket, o.Groups[i-1].Bucket, "groups ascend by bucket")
			}
			// the frame names its bucket too, so it is self-describing
			require.EqualValues(t, g.Bucket, binary.BigEndian.Uint16(o.Data[g.Offset:]))
			require.Less(t, int(g.Bucket), 1<<bits)
		}
		require.EqualValues(t, len(o.Data), end)
	}
}

// Each shard reads one contiguous range, and the shards together cover everything exactly once, for every bucket width
// and every Ingester layout, whether a shard is made of whole buckets or lies inside one. This is the property the
// whole write path depends on.
func TestShardRangesPartitionTheObject(t *testing.T) {
	ss := randomStreams(500, 2)
	for _, bits := range someBits {
		o := buildObject(t, bits, ss, nil)
		layouts := []int{1, 2, 4, 16, 64, 1024, 4096}
		if bits == 16 {
			layouts = append(layouts, 1<<16) // a shard is exactly a bucket
		}
		for _, nShards := range layouts {
			t.Run(fmt.Sprintf("bits%d/shards%d", bits, nShards), func(t *testing.T) {
				seen := map[string][]Entry{}
				size := uint64(1) << 32 / uint64(nShards)
				for i := 0; i < nShards; i++ {
					lo, hi := uint32(uint64(i)*size), uint32(uint64(i+1)*size-1)
					off, length, keyLo, keyHi, ok := o.Range(lo, hi)
					require.LessOrEqual(t, keyLo, lo)
					require.GreaterOrEqual(t, keyHi, hi)
					if nShards <= 1<<bits {
						require.Equal(t, [2]uint32{lo, hi}, [2]uint32{keyLo, keyHi}, "a shard of whole buckets reads exactly its keys")
					} else {
						require.Greater(t, keyHi-keyLo, hi-lo, "a shard inside a bucket reads the bucket")
					}
					if !ok {
						require.Empty(t, inRange(ss, keyLo, keyHi), "no frame, yet streams in the buckets")
						continue
					}
					got, err := Decode(o.Data[off : off+length])
					require.NoError(t, err)
					for _, s := range got {
						k := uint32(sharding.ByStream(s.Tenant, s.ID, 32))
						require.True(t, k >= keyLo && k <= keyHi, "stream key %#x outside the buckets %#x..%#x", k, keyLo, keyHi)
						if nShards <= 1<<bits {
							require.True(t, k >= lo && k <= hi, "stream key %#x outside shard %#x..%#x", k, lo, hi)
						}
						if k < lo || k > hi {
							continue // read with the bucket, belongs to the shard next to it
						}
						_, dup := seen[nameOf(s.Tenant, s.ID)]
						require.False(t, dup, "stream %s/%d in two shards", s.Tenant, s.ID)
						seen[nameOf(s.Tenant, s.ID)] = s.Entries
					}
				}
				require.Equal(t, wantOf(ss), seen)
			})
		}
	}
}

func TestDeterministicAndMergesSameStream(t *testing.T) {
	mk := func(bits int, order []int) []byte {
		b := NewBuilder(bits)
		for _, i := range order {
			_, canon := ids.Canonical(map[string]string{"s": fmt.Sprint(i)})
			id := ids.Hash(canon)
			b.Add("t", id, sharding.ByStream("t", id, 32), []Entry{{Ts: int64(i), Line: "x"}})
		}
		o, err := b.Finish()
		require.NoError(t, err)
		return o.Data
	}
	for _, bits := range someBits {
		require.Equal(t, mk(bits, []int{1, 2, 3, 4}), mk(bits, []int{4, 3, 2, 1}), "bits %d: stream order within a frame must not depend on insertion order", bits)
	}
	require.NotEqual(t, mk(10, []int{1, 2, 3, 4}), mk(12, []int{1, 2, 3, 4}), "the bits are part of the object")

	b := NewBuilder(sharding.DefaultKeyBucketBits)
	id := ids.Hash("{a=\"b\"}")
	k := sharding.ByStream("t", id, 32)
	b.Add("t", id, k, []Entry{{Ts: 1, Line: "a"}})
	b.Add("t", id, k, []Entry{{Ts: 2, Line: "b"}})
	o, _ := b.Finish()
	ss, err := Decode(o.Data[o.Groups[0].Offset:])
	require.NoError(t, err)
	require.Len(t, ss, 1)
	require.Equal(t, []Entry{{Ts: 1, Line: "a"}, {Ts: 2, Line: "b"}}, ss[0].Entries)
}

// The same input gives the same bytes, however it is added, at every width.
func TestDeterminismAtEveryBits(t *testing.T) {
	ss := randomStreams(120, 7)
	r := rand.New(rand.NewSource(8))
	for _, bits := range []int{6, 10, 16} {
		base := buildObject(t, bits, ss, nil)
		for round := 0; round < 3; round++ {
			order := r.Perm(len(ss))
			again := buildObject(t, bits, ss, order)
			// the entries of one stream keep their order; the order of streams does not matter
			require.Equal(t, base.Data, again.Data, "bits %d", bits)
			require.Equal(t, base.Groups, again.Groups)
		}
		require.Equal(t, base.Data, buildObject(t, bits, ss, nil).Data)
	}
}

func TestNegativeAndOutOfOrderTimestamps(t *testing.T) {
	for _, bits := range []int{6, 10, 16} {
		b := NewBuilder(bits)
		id := ids.Hash("{a=\"b\"}")
		es := []Entry{{Ts: 100, Line: "later"}, {Ts: -5, Line: "negative"}, {Ts: 100, Line: "dup ts"}, {Ts: 1 << 62, Line: ""}}
		b.Add("t", id, sharding.ByStream("t", id, 32), es)
		o, _ := b.Finish()
		ss, err := Decode(o.Data[o.Groups[0].Offset:])
		require.NoError(t, err)
		require.Equal(t, es, ss[0].Entries)
	}
}

func TestDecodeRejectsCorruption(t *testing.T) {
	o := buildObject(t, 10, randomStreams(50, 4), nil)
	body := o.Data[o.Groups[0].Offset:]
	// (a cut at the end of a frame is a range of whole frames, which is not an error; the middle of the body can be one, so it is moved by a byte)
	for _, cut := range []int{1, 5, 9, 11, len(body)/2 + 1, len(body) - 1} {
		_, err := Decode(body[:cut])
		require.Error(t, err, "truncated at %d", cut)
	}
	bad := append([]byte(nil), body...)
	bad[len(bad)-1] ^= 0xff // a byte of the body of the last record: its checksum does not match
	_, err := Decode(bad)
	require.Error(t, err)
	// a frame that claims an absurd size must not allocate it
	huge := append([]byte(nil), body[:frameHeader]...)
	huge[2], huge[3], huge[4], huge[5] = 0xff, 0xff, 0xff, 0xff
	_, err = Decode(huge)
	require.Error(t, err)
}

// ReadHeader reads the bits and the groups back, and refuses what is not a current object.
func TestReadHeader(t *testing.T) {
	for _, bits := range allBits() {
		o := buildObject(t, bits, randomStreams(30, int64(bits)), nil)
		hbits, groups, err := ReadHeader(o.Data)
		require.NoError(t, err)
		require.Equal(t, bits, hbits)
		require.Equal(t, o.Groups, groups)
	}

	// an object with nothing in it is a header
	empty, err := NewBuilder(12).Finish()
	require.NoError(t, err)
	require.Len(t, empty.Data, 9)
	hbits, groups, err := ReadHeader(empty.Data)
	require.NoError(t, err)
	require.Equal(t, 12, hbits)
	require.Empty(t, groups)
	_, _, _, _, ok := empty.Range(0, math.MaxUint32)
	require.False(t, ok)

	o := buildObject(t, 10, randomStreams(30, 1), nil)

	t.Run("bad magic", func(t *testing.T) {
		for _, data := range [][]byte{nil, {}, []byte("nope"), []byte("CPB4"), []byte("CPB3\x0a\x00\x00\x00"), bytes.Repeat([]byte{0}, 64), []byte("XPB3" + string(o.Data[4:]))} {
			_, _, err := ReadHeader(data)
			require.Error(t, err)
		}
		for _, magic := range []string{"cpb3", "CPB3", "CPB0", "CPB\x00", "PB3\x00"} {
			bad := append([]byte(magic), o.Data[4:]...)
			_, _, err := ReadHeader(bad)
			require.Error(t, err, "magic %q", magic)
		}
	})

	t.Run("the old format", func(t *testing.T) {
		// "CPB1" nGroups(u32) { bucket(u16) offset(u64) length(u32) }*: no bits, 4096 buckets
		old := []byte("CPB1")
		old = binary.BigEndian.AppendUint32(old, 1)
		old = binary.BigEndian.AppendUint16(old, 7)
		old = binary.BigEndian.AppendUint64(old, 19)
		old = binary.BigEndian.AppendUint32(old, 100)
		_, _, err := ReadHeader(old)
		require.Error(t, err)
		// and the bytes of a current object under the old magic
		_, _, err = ReadHeader(append([]byte("CPB1"), o.Data[4:]...))
		require.Error(t, err)
	})

	t.Run("bad bits", func(t *testing.T) {
		for _, bad := range []byte{0, 1, 5, 17, 18, 32, 64, 255} {
			data := append([]byte(nil), o.Data...)
			data[4] = bad
			_, _, err := ReadHeader(data)
			require.Error(t, err, "bits %d", bad)
		}
		for b := byte(6); b <= 16; b++ {
			data := append([]byte(nil), o.Data...)
			data[4] = b
			hbits, _, err := ReadHeader(data)
			require.NoError(t, err, "bits %d", b)
			require.EqualValues(t, b, hbits, "ReadHeader returns the bits byte as it is")
		}
	})

	t.Run("truncated", func(t *testing.T) {
		for _, n := range []int{1, 4, 5, 8} {
			_, _, err := ReadHeader(o.Data[:n])
			require.Error(t, err, "%d bytes", n)
		}
		hdrLen := int(o.Groups[0].Offset)
		for _, n := range []int{9, 10, hdrLen - 14, hdrLen - 1} {
			_, _, err := ReadHeader(o.Data[:n])
			require.Error(t, err, "%d of %d header bytes", n, hdrLen)
		}
		_, _, err := ReadHeader(o.Data[:hdrLen])
		require.NoError(t, err, "the header alone is enough")
		// a header that claims more groups than it has
		data := append([]byte(nil), o.Data[:hdrLen]...)
		binary.BigEndian.PutUint32(data[5:], uint32(len(o.Groups)+1))
		_, _, err = ReadHeader(data)
		require.Error(t, err)
		binary.BigEndian.PutUint32(data[5:], math.MaxUint32)
		_, _, err = ReadHeader(data)
		require.Error(t, err)
	})
}

// A builder with bits an object may not have refuses to finish, whatever it holds; a good width is accepted at the ends.
func TestFinishValidatesBits(t *testing.T) {
	for _, bits := range []int{math.MinInt32, -1, 0, 1, 5, 17, 24, 32, 33, 64, 1 << 20} {
		b := NewBuilder(bits)
		o, err := b.Finish()
		require.Error(t, err, "empty, bits %d", bits)
		require.Nil(t, o)

		b = NewBuilder(bits)
		s := streamAt(1, 0xdeadbeef)
		require.NotPanics(t, func() { b.Add(s.tenant, s.id, cluster.ShardKey(s.key()), s.entries) })
		o, err = b.Finish()
		require.Error(t, err, "with a stream, bits %d", bits)
		require.Nil(t, o)
	}
	for _, bits := range []int{6, 16} {
		s := streamAt(1, 0xdeadbeef)
		b := NewBuilder(bits)
		b.Add(s.tenant, s.id, cluster.ShardKey(s.key()), s.entries)
		o, err := b.Finish()
		require.NoError(t, err)
		require.Equal(t, bits, o.Bits)
	}
}

// A stream goes to the bucket of its key, at every width.
func TestStreamIsPlacedInTheBucketOfItsKey(t *testing.T) {
	keys := []uint32{0, 1, 0xabcdef01, 0x7fffffff, 0x80000000, 0xfffffffe, math.MaxUint32, 0x00010000, 0x0000ffff, 0x003fffff, 0x00400000}
	r := rand.New(rand.NewSource(5))
	for i := 0; i < 20; i++ {
		keys = append(keys, r.Uint32())
	}
	for _, bits := range allBits() {
		for i, key := range keys {
			s := streamAt(i, key)
			o := buildObject(t, bits, []stream{s}, nil)
			require.Len(t, o.Groups, 1)
			g := o.Groups[0]
			require.EqualValues(t, key>>(32-uint(bits)), g.Bucket, "key %#x at %d bits", key, bits)
			require.Equal(t, sharding.KeyBucket(cluster.ShardKey(key), bits), g.Bucket)
			require.EqualValues(t, len(o.Data), g.Offset+g.Length)
			lo, hi := keysOf(g.Bucket, bits)
			require.True(t, key >= lo && key <= hi)
		}
	}
	// a few by hand: 0xabcdef01 is 1010 1011 1100 1101 1110 1111 0000 0001
	for bits, want := range map[int]uint16{6: 0x2a, 7: 0x55, 8: 0xab, 10: 0x2af, 12: 0xabc, 14: 0x2af3, 16: 0xabcd} {
		o := buildObject(t, bits, []stream{streamAt(0, 0xabcdef01)}, nil)
		require.Equal(t, want, o.Groups[0].Bucket, "bits %d", bits)
	}
	// two streams of one bucket share a frame and two of different buckets do not
	a, b, c := streamAt(0, 0x12000000), streamAt(1, 0x12ffffff), streamAt(2, 0x13000000)
	require.Len(t, buildObject(t, 8, []stream{a, b, c}, nil).Groups, 2, "0x12.. twice and 0x13..")
	require.Len(t, buildObject(t, 16, []stream{a, b, c}, nil).Groups, 3)
	require.Len(t, buildObject(t, 6, []stream{a, b, c}, nil).Groups, 1)
}

// Every frame holds the streams of its bucket and nothing else, and decodes on its own, at every width.
func TestFramesDecodeOnTheirOwn(t *testing.T) {
	ss := randomStreams(300, 11)
	for _, bits := range allBits() {
		o := buildObject(t, bits, ss, nil)
		total := 0
		for _, g := range o.Groups {
			got := decodeAlone(t, o, g)
			require.NotEmpty(t, got)
			total += len(got)
			for _, s := range got {
				k := uint32(sharding.ByStream(s.Tenant, s.ID, 32))
				require.Equal(t, g.Bucket, bucketOf(k, bits), "bits %d: a stream in the frame of another bucket", bits)
			}
		}
		require.Equal(t, len(ss), total)
	}

	// frames from objects of different widths make one decodable range, the format needing no header
	o6 := buildObject(t, 6, ss, nil)
	o16 := buildObject(t, 16, ss, nil)
	g6, g16 := o6.Groups[1], o16.Groups[2]
	mixed := append(append([]byte(nil), o6.Data[g6.Offset:g6.Offset+g6.Length]...), o16.Data[g16.Offset:g16.Offset+g16.Length]...)
	got, err := Decode(mixed)
	require.NoError(t, err)
	require.Len(t, got, len(decodeAlone(t, o6, g6))+len(decodeAlone(t, o16, g16)))
}

// A bucket refines exactly: the groups of the same entries at a wider bucket are the groups at a narrower one, split.
func TestBucketsRefine(t *testing.T) {
	ss := randomStreams(400, 12)
	for _, pair := range [][2]int{{10, 12}, {6, 10}, {6, 16}, {10, 16}, {12, 13}, {9, 10}} {
		coarse, fine := pair[0], pair[1]
		oc := buildObject(t, coarse, ss, nil)
		of := buildObject(t, fine, ss, nil)
		shift := uint(fine - coarse)

		coarseBuckets := map[uint16]bool{}
		for _, g := range oc.Groups {
			coarseBuckets[g.Bucket] = true
		}
		children := map[uint16][]Group{}
		for _, g := range of.Groups {
			require.True(t, coarseBuckets[g.Bucket>>shift], "%d bits: bucket %d of the finer object is not in a coarser bucket", fine, g.Bucket)
			children[g.Bucket>>shift] = append(children[g.Bucket>>shift], g)
			lo, hi := keysOf(g.Bucket, fine)
			clo, chi := keysOf(g.Bucket>>shift, coarse)
			require.True(t, lo >= clo && hi <= chi, "the keys of a bucket are inside the keys of its parent")
		}
		require.Len(t, children, len(coarseBuckets), "every coarse bucket with data has a child with data")

		// the frames of the children hold exactly what the frame of the parent holds
		for _, g := range oc.Groups {
			parent := flatten(decodeAlone(t, oc, g))
			union := map[string][]Entry{}
			for _, c := range children[g.Bucket] {
				for k, v := range flatten(decodeAlone(t, of, c)) {
					union[k] = v
				}
			}
			require.Equal(t, parent, union, "%d to %d bits, bucket %d", coarse, fine, g.Bucket)
		}

		// and the whole objects decode to the same streams and entries
		allc, err := Decode(oc.Data[oc.Groups[0].Offset:])
		require.NoError(t, err)
		allf, err := Decode(of.Data[of.Groups[0].Offset:])
		require.NoError(t, err)
		require.Equal(t, flatten(allc), flatten(allf))
		require.Equal(t, wantOf(ss), flatten(allf))

		// a range of whole coarse buckets cuts the same streams out of both
		for _, g := range oc.Groups {
			lo, hi := keysOf(g.Bucket, coarse)
			offC, lenC, klo, khi, ok := oc.Range(lo, hi)
			require.True(t, ok)
			require.Equal(t, [2]uint32{lo, hi}, [2]uint32{klo, khi})
			offF, lenF, klo, khi, ok := of.Range(lo, hi)
			require.True(t, ok)
			require.Equal(t, [2]uint32{lo, hi}, [2]uint32{klo, khi}, "the finer object reads exactly the keys too")
			c, err := Decode(oc.Data[offC : offC+lenC])
			require.NoError(t, err)
			f, err := Decode(of.Data[offF : offF+lenF])
			require.NoError(t, err)
			require.Equal(t, flatten(c), flatten(f))
		}
	}
}

// objectAt builds an object at bits with one stream at each key (the stream i at keys[i]).
func objectAt(t *testing.T, bits int, keys ...uint32) (*Object, []stream) {
	ss := make([]stream, len(keys))
	for i, k := range keys {
		ss[i] = streamAt(i, k)
	}
	return buildObject(t, bits, ss, nil), ss
}

func groupOf(t *testing.T, o *Object, bucket uint16) Group {
	for _, g := range o.Groups {
		if g.Bucket == bucket {
			return g
		}
	}
	t.Fatalf("no frame of bucket %d", bucket)
	return Group{}
}

func TestRangeOfWholeBuckets(t *testing.T) {
	// at 10 bits a bucket is 1<<22 keys; the buckets 0, 3, 4, 5, 9 and 1023 hold streams
	const bits = 10
	lo := func(b uint16) uint32 { l, _ := keysOf(b, bits); return l }
	hi := func(b uint16) uint32 { _, h := keysOf(b, bits); return h }
	o, ss := objectAt(t, bits, lo(0), lo(3)+7, hi(3), lo(4)+1, lo(5), hi(5), lo(9)+12345, hi(1023))
	require.Equal(t, []uint16{0, 3, 4, 5, 9, 1023}, func() []uint16 {
		var out []uint16
		for _, g := range o.Groups {
			out = append(out, g.Bucket)
		}
		return out
	}())

	// buckets 3 and 4
	off, length, klo, khi, ok := o.Range(lo(3), hi(4))
	require.True(t, ok)
	g3, g4 := groupOf(t, o, 3), groupOf(t, o, 4)
	require.Equal(t, g3.Offset, off)
	require.Equal(t, g3.Length+g4.Length, length)
	require.Equal(t, [2]uint32{lo(3), hi(4)}, [2]uint32{klo, khi})
	got, err := Decode(o.Data[off : off+length])
	require.NoError(t, err)
	require.Equal(t, wantOf(inRange(ss, lo(3), hi(4))), flatten(got))
	require.Len(t, got, 3)

	// bucket 5 alone
	off, length, klo, khi, ok = o.Range(lo(5), hi(5))
	g5 := groupOf(t, o, 5)
	require.True(t, ok)
	require.Equal(t, [4]int64{g5.Offset, g5.Length, int64(lo(5)), int64(hi(5))}, [4]int64{off, length, int64(klo), int64(khi)})

	// buckets 5 to 9, 6 to 8 of which are empty: the range takes the frames of 5 and 9 and what lies between
	off, length, klo, khi, ok = o.Range(lo(5), hi(9))
	g9 := groupOf(t, o, 9)
	require.True(t, ok)
	require.Equal(t, g5.Offset, off)
	require.Equal(t, g9.Offset+g9.Length-g5.Offset, length)
	require.Equal(t, [2]uint32{lo(5), hi(9)}, [2]uint32{klo, khi})
	got, err = Decode(o.Data[off : off+length])
	require.NoError(t, err)
	require.Equal(t, wantOf(inRange(ss, lo(5), hi(9))), flatten(got))

	// the neighbours of a bucket are not in its range: one key either side is a different frame
	off, length, _, _, ok = o.Range(lo(4), hi(4))
	require.True(t, ok)
	require.Equal(t, [2]int64{g4.Offset, g4.Length}, [2]int64{off, length})
	off, length, klo, khi, ok = o.Range(hi(3), lo(4))
	require.True(t, ok)
	require.Equal(t, [2]int64{g3.Offset, g3.Length + g4.Length}, [2]int64{off, length}, "the last key of 3 and the first of 4")
	require.Equal(t, [2]uint32{lo(3), hi(4)}, [2]uint32{klo, khi})
	off, length, _, _, ok = o.Range(hi(3), hi(3))
	require.True(t, ok)
	require.Equal(t, [2]int64{g3.Offset, g3.Length}, [2]int64{off, length}, "the last key of bucket 3 is in bucket 3")
	off, length, _, _, ok = o.Range(lo(4), lo(4))
	require.True(t, ok)
	require.Equal(t, [2]int64{g4.Offset, g4.Length}, [2]int64{off, length}, "the first key of bucket 4 is in bucket 4")
	off, length, _, _, ok = o.Range(hi(4), hi(4))
	require.True(t, ok)
	require.Equal(t, [2]int64{g4.Offset, g4.Length}, [2]int64{off, length}, "the last key of bucket 4")
	off, length, klo, khi, ok = o.Range(hi(4)+1, hi(5))
	require.True(t, ok)
	require.Equal(t, [2]int64{g5.Offset, g5.Length}, [2]int64{off, length}, "the first key of 5 and nothing of 4")
	require.Equal(t, [2]uint32{lo(5), hi(5)}, [2]uint32{klo, khi})
	off, length, klo, khi, ok = o.Range(lo(3), lo(4)-1)
	require.True(t, ok)
	require.Equal(t, [2]int64{g3.Offset, g3.Length}, [2]int64{off, length}, "up to the last key of 3 and nothing of 4")
	require.Equal(t, [2]uint32{lo(3), hi(3)}, [2]uint32{klo, khi})
}

// A range narrower than a bucket gets the frame of its bucket and the keys of the bucket: the caller keeps only
// the streams of its range.
func TestRangeOfNarrowerThanABucket(t *testing.T) {
	for _, bits := range []int{6, 10, 16} {
		w := uint32(1) << (32 - uint(bits))
		b := uint16(uint32(1) << uint(bits) / 3)
		blo, bhi := keysOf(b, bits)
		// the bucket holds a stream at its first key, in the middle and at its last key, and the buckets around it too
		o, ss := objectAt(t, bits, blo-1, blo, blo+w/2, blo+w/2+1, bhi, bhi+1)
		g := groupOf(t, o, b)
		require.Len(t, o.Groups, 3, "the bucket and one stream of each of its neighbours")

		for _, r := range [][2]uint32{{blo + w/2, blo + w/2}, {blo + 100, blo + 200}, {blo + w/2 - 3, blo + w/2 + 3}, {blo + 1, bhi - 1}, {blo, blo}, {bhi, bhi}} {
			off, length, klo, khi, ok := o.Range(r[0], r[1])
			require.True(t, ok, "bits %d range %#x..%#x", bits, r[0], r[1])
			require.Equal(t, [2]int64{g.Offset, g.Length}, [2]int64{off, length}, "the frame of the bucket")
			require.Equal(t, [2]uint32{blo, bhi}, [2]uint32{klo, khi}, "the keys of the bucket, wider than the range")
			got, err := Decode(o.Data[off : off+length])
			require.NoError(t, err)
			require.Equal(t, wantOf(inRange(ss, blo, bhi)), flatten(got), "the whole bucket, the streams outside the range too")
			// the caller filters
			var mine []stream
			for _, s := range ss {
				if s.key() >= r[0] && s.key() <= r[1] {
					mine = append(mine, s)
				}
			}
			var kept []StreamData
			for _, s := range got {
				if k := uint32(s.ID); k >= r[0] && k <= r[1] {
					kept = append(kept, s)
				}
			}
			require.Equal(t, wantOf(mine), flatten(kept))
		}
	}
}

func TestRangeOfStraddlingTwoBuckets(t *testing.T) {
	for _, bits := range []int{6, 10, 16} {
		b := uint16(uint32(1) << uint(bits) / 2) // the middle of the key space
		_, h := keysOf(b-1, bits)
		l, _ := keysOf(b, bits)
		require.Equal(t, h+1, l)
		o, ss := objectAt(t, bits, h-4, h, l, l+9, l+uint32(1<<(32-uint(bits)))-1, 0, math.MaxUint32)

		off, length, klo, khi, ok := o.Range(h-1, l+1)
		require.True(t, ok)
		gb0, gb1 := groupOf(t, o, b-1), groupOf(t, o, b)
		require.Equal(t, [2]int64{gb0.Offset, gb0.Length + gb1.Length}, [2]int64{off, length}, "bits %d", bits)
		blo, _ := keysOf(b-1, bits)
		_, bhi := keysOf(b, bits)
		require.Equal(t, [2]uint32{blo, bhi}, [2]uint32{klo, khi})
		got, err := Decode(o.Data[off : off+length])
		require.NoError(t, err)
		require.Equal(t, wantOf(inRange(ss, blo, bhi)), flatten(got))
		require.Len(t, got, 5)

		// the range goes on over two empty buckets: no more bytes, wider keys
		w := uint32(1) << (32 - uint(bits))
		off, length, klo, khi, ok = o.Range(h-1, l+2*w)
		require.True(t, ok)
		require.Equal(t, [2]int64{gb0.Offset, gb0.Length + gb1.Length}, [2]int64{off, length}, "the empty buckets after them add no bytes")
		require.Equal(t, [2]uint32{blo, bhi + 2*w}, [2]uint32{klo, khi})
	}
}

func TestRangeOfNoFrame(t *testing.T) {
	for _, bits := range []int{6, 10, 16} {
		w := uint32(1) << (32 - uint(bits))
		// frames of the buckets 0, 5, 9 and the last one
		o, ss := objectAt(t, bits, 0, 5*w, 5*w+3, 9*w+w-1, math.MaxUint32)
		require.Len(t, o.Groups, 4)
		for _, c := range []struct{ lo, hi, wantLo, wantHi uint32 }{
			{6 * w, 7*w - 1, 6 * w, 7*w - 1},   // a whole empty bucket
			{6*w + 5, 6*w + 6, 6 * w, 7*w - 1}, // inside an empty bucket
			{6 * w, 9*w - 1, 6 * w, 9*w - 1},   // three empty buckets
			{w + 1, 2*w + 5, w, 3*w - 1},       // two, straddling
			{10 * w, 20 * w, 10 * w, 21*w - 1}, // many
			{math.MaxUint32 - 3*w + 1, math.MaxUint32 - 3*w + 4, math.MaxUint32 - 3*w + 1, math.MaxUint32 - 2*w}, // near the end
		} {
			off, length, klo, khi, ok := o.Range(c.lo, c.hi)
			require.False(t, ok, "bits %d range %#x..%#x", bits, c.lo, c.hi)
			require.Zero(t, off)
			require.Zero(t, length)
			require.Equal(t, [2]uint32{c.wantLo, c.wantHi}, [2]uint32{klo, khi}, "the keys of the buckets, though there is no frame")
			require.Empty(t, inRange(ss, klo, khi))
		}

		// a range inside the bucket 5 that has a frame but no stream of its own in the range: the frame is there
		off, length, klo, khi, ok := o.Range(5*w+4, 5*w+13)
		require.True(t, ok)
		g5 := groupOf(t, o, 5)
		require.Equal(t, [2]int64{g5.Offset, g5.Length}, [2]int64{off, length})
		require.Equal(t, [2]uint32{5 * w, 6*w - 1}, [2]uint32{klo, khi})
		require.Empty(t, inRange(ss, 5*w+4, 5*w+13))
	}
}

func TestRangeOfWholeKeySpaceAndTheEnds(t *testing.T) {
	for _, bits := range []int{6, 10, 16} {
		w := uint32(1) << (32 - uint(bits))
		last := uint16(uint32(1)<<uint(bits) - 1)
		o, ss := objectAt(t, bits, 0, w-1, w, 7*w+1, math.MaxUint32-w, math.MaxUint32-w+1, math.MaxUint32)
		first := o.Groups[0]
		lastg := o.Groups[len(o.Groups)-1]
		require.EqualValues(t, 0, first.Bucket)
		require.Equal(t, last, lastg.Bucket)

		off, length, klo, khi, ok := o.Range(0, math.MaxUint32)
		require.True(t, ok)
		require.Equal(t, first.Offset, off)
		require.Equal(t, int64(len(o.Data))-first.Offset, length, "the whole object but its header")
		require.Equal(t, [2]uint32{0, math.MaxUint32}, [2]uint32{klo, khi})
		got, err := Decode(o.Data[off : off+length])
		require.NoError(t, err)
		require.Equal(t, wantOf(ss), flatten(got))

		// the first bucket alone, by its first key and by its last
		for _, r := range [][2]uint32{{0, 0}, {w - 1, w - 1}, {0, w - 1}, {0, 1}} {
			off, length, klo, khi, ok = o.Range(r[0], r[1])
			require.True(t, ok)
			require.Equal(t, [2]int64{first.Offset, first.Length}, [2]int64{off, length}, "bits %d range %v", bits, r)
			require.Equal(t, [2]uint32{0, w - 1}, [2]uint32{klo, khi})
		}
		// the last bucket alone
		for _, r := range [][2]uint32{{math.MaxUint32, math.MaxUint32}, {math.MaxUint32 - w + 1, math.MaxUint32}, {math.MaxUint32 - 1, math.MaxUint32}, {math.MaxUint32 - w + 1, math.MaxUint32 - w + 1}} {
			off, length, klo, khi, ok = o.Range(r[0], r[1])
			require.True(t, ok)
			require.Equal(t, [2]int64{lastg.Offset, lastg.Length}, [2]int64{off, length}, "bits %d range %v", bits, r)
			require.Equal(t, [2]uint32{math.MaxUint32 - w + 1, math.MaxUint32}, [2]uint32{klo, khi})
		}
		// the first and the last
		off, length, klo, khi, ok = o.Range(w-1, math.MaxUint32-w+1)
		require.True(t, ok)
		require.Equal(t, first.Offset, off)
		require.Equal(t, int64(len(o.Data)), off+length)
		require.Equal(t, [2]uint32{0, math.MaxUint32}, [2]uint32{klo, khi})

		// a single key range in the middle of nothing
		_, _, klo, khi, ok = o.Range(3*w+5, 3*w+5)
		require.False(t, ok)
		require.Equal(t, [2]uint32{3 * w, 4*w - 1}, [2]uint32{klo, khi})
	}
}

// Whatever the range, its keys contain it and are made of whole buckets, the bytes are the frames of exactly the buckets
// that meet it, and every stream with a key in the range is among them. Object.Range, RangeOf over the groups and
// RangeOf over the groups the StagingService stored all agree.
func TestRangeOfProperties(t *testing.T) {
	var ss []stream
	for _, s := range randomStreams(350, 21) {
		if bucketOf(s.key(), 6)%4 != 1 { // a quarter of the coarsest buckets are empty, at every width
			ss = append(ss, s)
		}
	}
	r := rand.New(rand.NewSource(22))
	for _, bits := range []int{6, 8, 10, 12, 16} {
		o := buildObject(t, bits, ss, nil)
		stored := GroupsOf(o.BucketRanges())
		w := uint64(1) << (32 - uint(bits))

		present := map[uint16]bool{}
		for _, s := range ss {
			present[bucketOf(s.key(), bits)] = true
		}
		anyOK, anyNot := false, false
		for i := 0; i < 700; i++ {
			var lo uint32
			switch r.Intn(4) {
			case 0:
				lo = r.Uint32()
			case 1: // at a bucket edge
				lo = uint32(uint64(r.Intn(1<<bits)) * w)
				if r.Intn(2) == 0 {
					lo--
				}
			case 2:
				lo = ss[r.Intn(len(ss))].key() // at a stream
			default:
				lo = uint32(r.Intn(1 << 12))
			}
			var span uint64
			switch r.Intn(5) {
			case 0:
				span = 0
			case 1:
				span = uint64(r.Int63n(int64(w)))
			case 2:
				span = w - 1
			case 3:
				span = uint64(r.Int63n(int64(4 * w)))
			default:
				span = uint64(r.Int63n(1 << 32))
			}
			hi := uint32(min(uint64(lo)+span, math.MaxUint32))

			off, length, klo, khi, ok := o.Range(lo, hi)
			off2, length2, klo2, khi2, ok2 := RangeOf(o.Groups, bits, lo, hi)
			off3, length3, klo3, khi3, ok3 := RangeOf(stored, bits, lo, hi)
			require.Equal(t, []any{off, length, klo, khi, ok}, []any{off2, length2, klo2, khi2, ok2})
			require.Equal(t, []any{off, length, klo, khi, ok}, []any{off3, length3, klo3, khi3, ok3})

			// the keys: whole buckets that contain the range
			require.LessOrEqual(t, klo, lo, "bits %d range %#x..%#x", bits, lo, hi)
			require.GreaterOrEqual(t, khi, hi, "bits %d range %#x..%#x", bits, lo, hi)
			require.Zero(t, uint64(klo)%w, "the keys start at a bucket")
			require.Zero(t, (uint64(khi)+1)%w, "and end at a bucket")
			wantLo, _ := keysOf(bucketOf(lo, bits), bits)
			_, wantHi := keysOf(bucketOf(hi, bits), bits)
			require.Equal(t, [2]uint32{wantLo, wantHi}, [2]uint32{klo, khi})
			require.Less(t, uint64(lo)-uint64(klo), w, "no wider than the bucket of lo")
			require.Less(t, uint64(khi)-uint64(hi), w, "no wider than the bucket of hi")

			// the frames: those of the buckets from the bucket of lo to the bucket of hi
			var want []Group
			for _, g := range o.Groups {
				if g.Bucket >= bucketOf(lo, bits) && g.Bucket <= bucketOf(hi, bits) {
					want = append(want, g)
				}
			}
			require.Equal(t, len(want) > 0, ok)
			// the streams are in the buckets that have them
			var inBuckets []stream
			for _, s := range ss {
				if b := bucketOf(s.key(), bits); b >= bucketOf(lo, bits) && b <= bucketOf(hi, bits) {
					inBuckets = append(inBuckets, s)
				}
			}
			require.Equal(t, len(inBuckets) > 0, ok)
			require.Equal(t, wantOf(inRange(ss, klo, khi)), wantOf(inBuckets), "the keys cover the buckets' streams")
			if !ok {
				anyNot = true
				require.Zero(t, off)
				require.Zero(t, length)
				require.Empty(t, inRange(ss, lo, hi))
				continue
			}
			anyOK = true
			require.Equal(t, want[0].Offset, off)
			last := want[len(want)-1]
			require.Equal(t, last.Offset+last.Length, off+length)
			got, err := Decode(o.Data[off : off+length])
			require.NoError(t, err)
			require.Equal(t, wantOf(inBuckets), flatten(got))
			// every stream with a key in the range is read
			read := flatten(got)
			for _, s := range inRange(ss, lo, hi) {
				require.Contains(t, read, s.name(), "stream at %#x of range %#x..%#x", s.key(), lo, hi)
			}
		}
		require.True(t, anyOK && anyNot, "bits %d: the ranges cover both outcomes", bits)
	}
}

// A shard finds its streams in an object of any width, whether it is wider than the buckets or lies inside one (it then
// reads the whole frame and keeps its streams).
func TestShardsInsideOrOverBucketsFindTheirStreams(t *testing.T) {
	ss := randomStreams(500, 31)
	objs := map[int]*Object{}
	for _, bits := range []int{6, 10, 12, 16} {
		objs[bits] = buildObject(t, bits, ss, nil)
	}
	r := rand.New(rand.NewSource(32))
	for i := 0; i < 500; i++ {
		size := uint64(1) << uint(32-r.Intn(25)) // a shard of 2^32 to 2^8 keys
		lo := uint32(uint64(r.Int63n(1<<32)) / size * size)
		hi := uint32(uint64(lo) + size - 1)
		want := wantOf(inRange(ss, lo, hi))
		for bits, o := range objs {
			off, length, _, _, ok := o.Range(lo, hi)
			found := map[string][]Entry{}
			if ok {
				got, err := Decode(o.Data[off : off+length])
				require.NoError(t, err)
				for _, s := range got {
					if k := uint32(s.ID); k >= lo && k <= hi {
						found[nameOf(s.Tenant, s.ID)] = s.Entries
					}
				}
			}
			require.Equal(t, want, found, "bits %d, shard %#x..%#x", bits, lo, hi)
		}
	}
}

// Where the StagingService keeps the index: the buckets and the bits are in the registration, and are all it needs.
func TestBucketIndexRoundTripsAndCutsTheSameRanges(t *testing.T) {
	for _, bits := range []int{6, 10, 16} {
		o := buildObject(t, bits, randomStreams(300, 3), nil)
		idx := o.BucketRanges()
		reg := &corepb.ObjectRegistration{Path: "p", Size: int64(len(o.Data)), Buckets: idx, Bits: uint32(o.Bits)}
		req := &corepb.RegisterObjectsRequest{Objects: []*corepb.ObjectRegistration{reg}}
		require.NoError(t, req.Validate())
		require.Equal(t, o.Groups, GroupsOf(idx))
		for i, g := range o.Groups {
			require.EqualValues(t, g.Bucket, idx[i].Bucket)
			require.Equal(t, g.Offset, idx[i].Offset)
			require.Equal(t, g.Length, idx[i].Length)
		}
		hbits, hdr, err := ReadHeader(o.Data)
		require.NoError(t, err)
		require.EqualValues(t, reg.Bits, hbits, "the registration says what the header says")
		require.Equal(t, hdr, GroupsOf(idx))
		reg.Bits = 0
		require.Error(t, req.Validate(), "a registration needs its bits")

		for _, n := range []int{1, 2, 16, 256, 4096} {
			size := uint64(1) << 32 / uint64(n)
			for i := 0; i < n; i++ {
				lo, hi := uint32(uint64(i)*size), uint32(uint64(i+1)*size-1)
				a1, a2, a3, a4, a5 := o.Range(lo, hi)
				b1, b2, b3, b4, b5 := RangeOf(GroupsOf(idx), bits, lo, hi)
				require.Equal(t, []any{a1, a2, a3, a4, a5}, []any{b1, b2, b3, b4, b5})
			}
		}
	}
}

// The bucket index is a valid registration at every width, and a registration of the wrong width is not.
func TestRegistrationCarriesTheBits(t *testing.T) {
	ss := randomStreams(100, 41)
	for _, bits := range allBits() {
		o := buildObject(t, bits, ss, nil)
		req := &corepb.RegisterObjectsRequest{Objects: []*corepb.ObjectRegistration{{Path: "p", Size: int64(len(o.Data)), Buckets: o.BucketRanges(), Bits: uint32(o.Bits)}}}
		require.NoError(t, req.Validate(), "bits %d", bits)
	}
	// an object of 16 bits has buckets that a registration of 6 bits cannot hold
	o := buildObject(t, 16, ss, nil)
	req := &corepb.RegisterObjectsRequest{Objects: []*corepb.ObjectRegistration{{Path: "p", Size: int64(len(o.Data)), Buckets: o.BucketRanges(), Bits: 6}}}
	require.Error(t, req.Validate())
}

func TestSizeAndEmpty(t *testing.T) {
	b := NewBuilder(10)
	require.True(t, b.Empty())
	require.Zero(t, b.Size())
	b.Add("t", 1, 5, nil)
	require.True(t, b.Empty(), "no lines, nothing added")
	b.Add("t", 1, 5, []Entry{{Ts: 1, Line: "hello"}})
	require.False(t, b.Empty())
	s1 := b.Size()
	require.Greater(t, s1, len("hello"))
	b.Add("t", 1, 5, []Entry{{Ts: 2, Line: "world!"}})
	require.Greater(t, b.Size(), s1)
	s2 := b.Size()
	b.Add("t", 2, 1<<31, []Entry{{Ts: 2, Line: "other"}})
	require.Greater(t, b.Size(), s2)
}

// A stream is (tenant, id): the same ID of two tenants is two streams, in one bucket or two.
func TestSameIDOfTwoTenantsIsTwoStreams(t *testing.T) {
	for _, bits := range []int{6, 16} {
		b := NewBuilder(bits)
		b.Add("a", 7, 5, []Entry{{Ts: 1, Line: "from a"}})
		b.Add("b", 7, 5, []Entry{{Ts: 2, Line: "from b"}})
		b.Add("a", 7, 5, []Entry{{Ts: 3, Line: "from a again"}})
		o, err := b.Finish()
		require.NoError(t, err)
		require.Len(t, o.Groups, 1)
		got, err := Decode(o.Data[o.Groups[0].Offset:])
		require.NoError(t, err)
		require.Equal(t, map[string][]Entry{
			"a/7": {{Ts: 1, Line: "from a"}, {Ts: 3, Line: "from a again"}},
			"b/7": {{Ts: 2, Line: "from b"}},
		}, flatten(got))
	}
}
