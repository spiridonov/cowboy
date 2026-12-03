package stagingservice

import (
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// The span arithmetic works on the whole uint32 key space. The oracle tests below put a small
// window of keys (a bitmap) at several places of the key space, among them the very top, where
// the keys have no successor, and compare every result with the bitmap.

const window = 192

// windowBases are where the oracle window sits: the bottom, the middle, a block edge and the top
// of the key space.
var windowBases = []uint32{0, 0x7fffffa0, 0x03ffffe0, math.MaxUint32 - window + 1}

// bitmap is a set of the keys base to base+window-1.
type bitmap struct {
	base uint32
	set  [window]bool
}

// upTo is a random key from lo to the end of the window at base.
func upTo(r *rand.Rand, base, lo uint32) uint32 {
	return lo + uint32(r.Intn(int(uint64(base)+window-uint64(lo))))
}

func newBitmap(base uint32) *bitmap { return &bitmap{base: base} }

// setRange adds the keys lo to hi (both in the window) and says whether the set changed.
func (b *bitmap) setRange(lo, hi uint32) bool {
	changed := false
	for k := lo; ; k++ {
		if !b.set[k-b.base] {
			b.set[k-b.base] = true
			changed = true
		}
		if k == hi {
			break
		}
	}
	return changed
}

func (b *bitmap) has(k uint32) bool { return b.set[k-b.base] }

// spans is the canonical span list of the bitmap, built key by key.
func (b *bitmap) spans() []*corepb.KeySpan {
	var out []*corepb.KeySpan
	for i := 0; i < window; i++ {
		if !b.set[i] {
			continue
		}
		k := b.base + uint32(i)
		if n := len(out); n > 0 && i > 0 && b.set[i-1] {
			out[n-1].Hi = k
		} else {
			out = append(out, &corepb.KeySpan{Lo: k, Hi: k})
		}
	}
	return out
}

// subsetOf says whether every key of b is in other.
func (b *bitmap) subsetOf(other *bitmap) bool {
	for i := range b.set {
		if b.set[i] && !other.set[i] {
			return false
		}
	}
	return true
}

func randomBitmap(r *rand.Rand, base uint32, density float64) *bitmap {
	b := newBitmap(base)
	// runs rather than single keys, as real lists are
	for i := 0; i < window; {
		run := 1 + r.Intn(12)
		on := r.Float64() < density
		for j := 0; j < run && i < window; j, i = j+1, i+1 {
			b.set[i] = on
		}
	}
	return b
}

// spansStr writes a span list as hexadecimal runs: "0-3fffff,800000", a span of one key as the
// key alone.
func spansStr(list []*corepb.KeySpan) string {
	parts := make([]string, len(list))
	for i, s := range list {
		if s.Lo == s.Hi {
			parts[i] = fmt.Sprintf("%x", s.Lo)
		} else {
			parts[i] = fmt.Sprintf("%x-%x", s.Lo, s.Hi)
		}
	}
	return strings.Join(parts, ",")
}

// spansOf is the inverse of spansStr. The list it makes is what it says, in the form or not.
func spansOf(t testing.TB, s string) []*corepb.KeySpan {
	t.Helper()
	var out []*corepb.KeySpan
	if s == "" {
		return out
	}
	for _, part := range strings.Split(s, ",") {
		lo, hi, isRange := strings.Cut(part, "-")
		l, err := strconv.ParseUint(lo, 16, 32)
		require.NoError(t, err)
		h := l
		if isRange {
			h, err = strconv.ParseUint(hi, 16, 32)
			require.NoError(t, err)
		}
		out = append(out, &corepb.KeySpan{Lo: uint32(l), Hi: uint32(h)})
	}
	return out
}

func cloneSpans(list []*corepb.KeySpan) []corepb.KeySpan {
	out := make([]corepb.KeySpan, len(list))
	for i, s := range list {
		out[i] = corepb.KeySpan{Lo: s.Lo, Hi: s.Hi}
	}
	return out
}

// buckets are the buckets of a synthetic object: each a frame of ten bytes, one after the other.
func bucketRanges(buckets ...uint32) []*corepb.BucketRange {
	out := make([]*corepb.BucketRange, len(buckets))
	for i, b := range buckets {
		out[i] = &corepb.BucketRange{Bucket: b, Offset: int64(i) * 10, Length: 10}
	}
	return out
}

func TestAddSpan_Examples(t *testing.T) {
	const top = math.MaxUint32
	topStr := "ffffffff"
	for _, tc := range []struct {
		name    string
		list    string
		lo, hi  uint32
		want    string
		changed bool
	}{
		{"into an empty list", "", 5, 9, "5-9", true},
		{"a single key", "", 7, 7, "7", true},
		{"a gap keeps two spans", "1-2", 4, 4, "1-2,4", true},
		{"adjacent on the right merges", "1-4", 5, 5, "1-5", true},
		{"adjacent on the left merges", "5-9", 3, 4, "3-9", true},
		{"adjacent on both sides bridges", "1-2,4-5", 3, 3, "1-5", true},
		{"overlap on the right", "1-5", 4, 9, "1-9", true},
		{"overlap on the left", "5-9", 1, 6, "1-9", true},
		{"swallows spans in between", "1,3,5,7,9", 2, 8, "1-9", true},
		{"swallows some and not the others", "1,3,5,7,20", 2, 8, "1-8,20", true},
		{"inside a span: nothing changes", "1-9", 3, 4, "1-9", false},
		{"the same span again", "1-9", 1, 9, "1-9", false},
		{"the end of a span", "1-9", 9, 9, "1-9", false},
		{"between spans without touching them", "1,10", 4, 6, "1,4-6,10", true},
		{"one key after a gap of one", "1,3", 2, 2, "1-3", true},
		{"before everything", "10-12", 2, 3, "2-3,10-12", true},
		{"after everything", "10-12", 0x14, 0x15, "10-12,14-15", true},
		{"an empty range adds nothing", "10-12", 5, 4, "10-12", false},
		{"key 0", "1-4", 0, 0, "0-4", true},
		{"key 0 into an empty list", "", 0, 0, "0", true},
		{"key 0 of a list that starts at 2", "2", 0, 0, "0,2", true},
		{"the whole key space", "5,100-200", 0, top, "0-" + topStr, true},
		{"the whole key space again", "0-" + topStr, 0, top, "0-" + topStr, false},
		{"the top key", "0-fffffffd", top, top, "0-fffffffd," + topStr, true},
		{"the top key, adjacent", "0-fffffffe", top, top, "0-" + topStr, true},
		{"the top key, present", topStr, top, top, topStr, false},
		{"the top key, inside the last span", "fffffff0-" + topStr, top, top, "fffffff0-" + topStr, false},
		{"a range up to the top swallows what follows lo", "5,7", 6, top, "5-" + topStr, true},
		{"a range up to the top after a gap", "5,7", 9, top, "5,7,9-" + topStr, true},
		{"the top span is extended down", "ffff0000-" + topStr, 0xfffeffff, 0xfffeffff, "fffeffff-" + topStr, true},
		{"a span just below the top, then the top", "fffffff0-fffffffe", top, top, "fffffff0-" + topStr, true},
		{"the top span swallowed from the left", "10,ffffff00-" + topStr, 0x11, 0xffffff00, "10-" + topStr, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			list := spansOf(t, tc.list)
			before := cloneSpans(list)
			got, changed := addSpan(list, tc.lo, tc.hi)
			require.Equal(t, tc.want, spansStr(got))
			require.Equal(t, tc.changed, changed)
			require.True(t, validSpans(got))
			require.Equal(t, before, cloneSpans(list), "the argument is not changed")
			if !changed {
				require.Equal(t, len(list), len(got))
			}
		})
	}
}

// The oracle test: random additions at several places of the key space, each result checked
// against the bitmap.
func TestAddSpan_AgainstTheBitmap(t *testing.T) {
	changes, noops := 0, 0
	for _, base := range windowBases {
		for seed := int64(1); seed <= 20; seed++ {
			r := rand.New(rand.NewSource(seed))
			var list []*corepb.KeySpan
			oracle := newBitmap(base)
			for step := 0; step < 200; step++ {
				var lo, hi uint32
				switch r.Intn(5) {
				case 0: // one key
					lo = base + uint32(r.Intn(window))
					hi = lo
				case 1: // one of the ends
					lo = []uint32{base, base + window - 1}[r.Intn(2)]
					hi = lo
				case 2: // a short run
					lo = base + uint32(r.Intn(window))
					hi = uint32(min(uint64(lo)+uint64(r.Intn(5)), uint64(base)+window-1))
				case 3: // from the start or up to the end of the window
					if r.Intn(2) == 0 {
						lo, hi = base, base+uint32(r.Intn(window))
					} else {
						lo, hi = base+uint32(r.Intn(window)), base+window-1
					}
				default: // any run
					lo = base + uint32(r.Intn(window))
					hi = upTo(r, base, lo)
				}

				var changed bool
				list, changed = addSpan(list, lo, hi)
				wantChanged := oracle.setRange(lo, hi)
				require.Equal(t, spansStr(oracle.spans()), spansStr(list), "base %#x seed %d step %d: adding %#x-%#x", base, seed, step, lo, hi)
				require.Equal(t, wantChanged, changed, "base %#x seed %d step %d: adding %#x-%#x", base, seed, step, lo, hi)
				require.True(t, validSpans(list))
				if changed {
					changes++
				} else {
					noops++
				}
			}
		}
	}
	require.Positive(t, changes)
	require.Positive(t, noops, "the test adds what is there already as well")
}

// The argument of addSpan is not changed, nor are the spans in it: a result may share them.
func TestAddSpan_DoesNotChangeItsArgument(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	for i := 0; i < 200; i++ {
		base := windowBases[r.Intn(len(windowBases))]
		list := randomBitmap(r, base, 0.5).spans()
		before := cloneSpans(list)
		lo := base + uint32(r.Intn(window))
		hi := upTo(r, base, lo)
		got, _ := addSpan(list, lo, hi)
		require.Equal(t, before, cloneSpans(list))
		// and a later change of the result leaves the argument alone as well
		got2, _ := addSpan(got, 0, math.MaxUint32)
		require.Equal(t, "0-ffffffff", spansStr(got2))
		require.Equal(t, before, cloneSpans(list))
	}
}

// The order of the additions does not matter: the result is the canonical list of the set.
func TestAddSpan_AnyOrderGivesTheSameList(t *testing.T) {
	r := rand.New(rand.NewSource(11))
	for i := 0; i < 100; i++ {
		base := windowBases[r.Intn(len(windowBases))]
		type run struct{ lo, hi uint32 }
		var runs []run
		for j := 0; j < 1+r.Intn(30); j++ {
			lo := base + uint32(r.Intn(window))
			runs = append(runs, run{lo, uint32(min(uint64(lo)+uint64(r.Intn(20)), uint64(base)+window-1))})
		}
		var first string
		for k := 0; k < 5; k++ {
			r.Shuffle(len(runs), func(a, b int) { runs[a], runs[b] = runs[b], runs[a] })
			var list []*corepb.KeySpan
			for _, rn := range runs {
				list, _ = addSpan(list, rn.lo, rn.hi)
			}
			if k == 0 {
				first = spansStr(list)
			}
			require.Equal(t, first, spansStr(list))
		}
	}
}

func TestNeededSpans(t *testing.T) {
	for _, tc := range []struct {
		name    string
		bits    int
		buckets []uint32
		want    string
	}{
		{"no buckets", 10, nil, ""},
		{"one bucket of 10 bits", 10, []uint32{9}, "2400000-27fffff"},
		{"bucket 0 of 10 bits", 10, []uint32{0}, "0-3fffff"},
		{"the last bucket of 10 bits ends at the top key", 10, []uint32{1023}, "ffc00000-ffffffff"},
		{"consecutive buckets are one span", 10, []uint32{3, 4, 5, 6}, "c00000-1bfffff"},
		{"a gap of one bucket splits", 10, []uint32{3, 5}, "c00000-ffffff,1400000-17fffff"},
		{"6 bits: a bucket is a block", 6, []uint32{0, 63}, "0-3ffffff,fc000000-ffffffff"},
		{"6 bits: all the buckets", 6, func() []uint32 {
			var all []uint32
			for i := uint32(0); i < 64; i++ {
				all = append(all, i)
			}
			return all
		}(), "0-ffffffff"},
		{"16 bits: one bucket is 65536 keys", 16, []uint32{1}, "10000-1ffff"},
		{"16 bits: the last bucket", 16, []uint32{65535}, "ffff0000-ffffffff"},
		{"16 bits: the last two buckets are one span", 16, []uint32{65534, 65535}, "fffe0000-ffffffff"},
		{"12 bits", 12, []uint32{0, 1, 2, 7, 9, 10, 4094, 4095}, "0-2fffff,700000-7fffff,900000-afffff,ffe00000-ffffffff"},
		// not what a valid object has, but the answer is still the right set
		{"out of order", 10, []uint32{5, 3, 4, 9}, "c00000-17fffff,2400000-27fffff"},
		{"a repeat", 10, []uint32{3, 3, 4, 4}, "c00000-13fffff"},
		{"descending", 10, []uint32{9, 8, 7}, "1c00000-27fffff"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := neededSpans(tc.bits, bucketRanges(tc.buckets...))
			require.Equal(t, tc.want, spansStr(got))
			require.True(t, validSpans(got))
		})
	}

	t.Run("a nil bucket is skipped", func(t *testing.T) {
		b := append([]*corepb.BucketRange{nil}, bucketRanges(3, 4)...)
		require.Equal(t, "c00000-13fffff", spansStr(neededSpans(10, b)))
	})

	t.Run("against the keys of the buckets", func(t *testing.T) {
		r := rand.New(rand.NewSource(3))
		for i := 0; i < 200; i++ {
			bits := sharding.MinKeyBucketBits + r.Intn(sharding.MaxKeyBucketBits-sharding.MinKeyBucketBits+1)
			// the first 4096 buckets or the last ones, at random, so that the top key is in the test
			n := min(1<<bits, 4096)
			from := 0
			if r.Intn(2) == 0 {
				from = 1<<bits - n
			}
			var buckets []uint32
			density := []float64{0.02, 0.3, 0.7, 1}[r.Intn(4)]
			for b := 0; b < n; b++ {
				if r.Float64() < density {
					buckets = append(buckets, uint32(from+b))
				}
			}
			spans := neededSpans(bits, bucketRanges(buckets...))
			require.True(t, validSpans(spans))
			// every key of every bucket is in a span, and a key of a bucket that is not there is not
			for _, b := range buckets {
				lo, hi := sharding.BucketKeys(uint16(b), bits)
				require.True(t, covers(spans, []*corepb.KeySpan{{Lo: lo, Hi: hi}}), "bucket %d of %d bits", b, bits)
			}
			var total uint64
			for _, s := range spans {
				total += uint64(s.Hi) - uint64(s.Lo) + 1
			}
			require.Equal(t, uint64(len(buckets))<<(32-bits), total, "no key beyond the buckets")

			// the same set in a random order is the same list
			r.Shuffle(len(buckets), func(a, b int) { buckets[a], buckets[b] = buckets[b], buckets[a] })
			require.Equal(t, spansStr(spans), spansStr(neededSpans(bits, bucketRanges(buckets...))))
		}
	})
}

func TestCovers_Examples(t *testing.T) {
	for _, tc := range []struct {
		name         string
		outer, inner string
		want         bool
	}{
		{"nothing is covered by nothing", "", "", true},
		{"nothing needs nothing", "5-9", "", true},
		{"something is not covered by nothing", "", "5", false},
		{"equal", "5-9", "5-9", true},
		{"inside", "1-20", "5-9", true},
		{"the first key short", "6-9", "5-9", false},
		{"the last key short", "5-8", "5-9", false},
		{"two runs in two spans", "1-3,7-9", "2-3,7-8", true},
		{"two runs, the second not covered", "1-3,7-9", "2-3,7-10", false},
		{"a run over a gap", "1-3,5-9", "2-8", false},
		{"every needed run covered by a different span", "1-3,5-9,20-30", "1,5,20-25", true},
		{"a run after all the spans", "1-3", "1,5", false},
		{"the top key", "fffffff0-ffffffff", "ffffffff", true},
		{"the top key, not covered", "fffffff0-fffffffe", "ffffffff", false},
		{"the whole key space", "0-ffffffff", "0-ffffffff", true},
		{"key 0 not covered", "1-ffffffff", "0-ffffffff", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, covers(spansOf(t, tc.outer), spansOf(t, tc.inner)))
		})
	}
}

func TestCovers_AgainstTheBitmap(t *testing.T) {
	r := rand.New(rand.NewSource(5))
	yes, no := 0, 0
	for i := 0; i < 2000; i++ {
		base := windowBases[r.Intn(len(windowBases))]
		outer := randomBitmap(r, base, 0.7)
		inner := randomBitmap(r, base, []float64{0.1, 0.4}[r.Intn(2)])
		if r.Intn(3) == 0 { // often a subset, for the cases that are covered
			for k := range inner.set {
				inner.set[k] = inner.set[k] && outer.set[k]
			}
		}
		want := inner.subsetOf(outer)
		require.Equal(t, want, covers(outer.spans(), inner.spans()), "outer %s, inner %s", spansStr(outer.spans()), spansStr(inner.spans()))
		if want {
			yes++
		} else {
			no++
		}
	}
	require.Positive(t, yes)
	require.Positive(t, no)
}

func TestSubtractAndClip_Examples(t *testing.T) {
	for _, tc := range []struct {
		name  string
		a, b  string
		minus string
	}{
		{"nothing from nothing", "", "", ""},
		{"nothing taken", "5-9", "", "5-9"},
		{"all taken", "5-9", "5-9", ""},
		{"more than all taken", "5-9", "1-20", ""},
		{"the start taken", "5-9", "1-6", "7-9"},
		{"the end taken", "5-9", "8-20", "5-7"},
		{"the middle taken", "5-9", "7", "5-6,8-9"},
		{"two holes", "0-20", "5-6,10-12", "0-4,7-f,13-20"},
		{"a span of b before and after", "10-20", "1-2,30-40", "10-20"},
		{"a span of b that reaches over two spans of a", "1-3,5-9,20", "2-7", "1,8-9,20"},
		{"b covers three spans of a", "1,3,5", "0-9", ""},
		{"b covers the first and the last key of a", "1-9", "1,9", "2-8"},
		{"the top of the key space: all taken", "fffffff0-ffffffff", "fffffff0-ffffffff", ""},
		{"the top of the key space: the top key taken", "fffffff0-ffffffff", "ffffffff", "fffffff0-fffffffe"},
		{"the top of the key space: the rest taken", "fffffff0-ffffffff", "fffffff0-fffffffe", "ffffffff"},
		{"the top of the key space: the middle taken", "fffffff0-ffffffff", "fffffff8-fffffffe", "fffffff0-fffffff7,ffffffff"},
		{"the whole key space minus the top key", "0-ffffffff", "ffffffff", "0-fffffffe"},
		{"the whole key space minus key 0", "0-ffffffff", "0", "1-ffffffff"},
		{"the whole key space minus itself", "0-ffffffff", "0-ffffffff", ""},
		{"b spans that do not touch a", "5-9,20-30", "1-2,12-14,40", "5-9,20-30"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := spansOf(t, tc.a), spansOf(t, tc.b)
			beforeA, beforeB := cloneSpans(a), cloneSpans(b)
			got := subtract(a, b)
			require.Equal(t, tc.minus, spansStr(got))
			require.True(t, validSpans(got))
			require.Equal(t, beforeA, cloneSpans(a))
			require.Equal(t, beforeB, cloneSpans(b))
		})
	}

	for _, tc := range []struct {
		name   string
		list   string
		lo, hi uint32
		want   string
	}{
		{"nothing", "", 0, 100, ""},
		{"all inside", "5-9", 0, 100, "5-9"},
		{"cut at both ends", "5-9", 6, 7, "6-7"},
		{"a single key", "5-9", 7, 7, "7"},
		{"before everything", "5-9", 0, 4, ""},
		{"after everything", "5-9", 10, 20, ""},
		{"touching the start", "5-9", 0, 5, "5"},
		{"touching the end", "5-9", 9, 20, "9"},
		{"several spans", "1-3,5-9,20-30", 2, 0x25, "2-3,5-9,20-25"},
		{"between spans", "1-3,20-30", 5, 10, ""},
		{"the top of the key space", "fffffff0-ffffffff", 0xfffffff8, 0xffffffff, "fffffff8-ffffffff"},
		{"the whole key space", "0-ffffffff", 0, 0xffffffff, "0-ffffffff"},
	} {
		t.Run("clip: "+tc.name, func(t *testing.T) {
			list := spansOf(t, tc.list)
			before := cloneSpans(list)
			got := clip(list, tc.lo, tc.hi)
			require.Equal(t, tc.want, spansStr(got))
			require.True(t, validSpans(got))
			require.Equal(t, before, cloneSpans(list))
		})
	}
}

func TestSubtractAndClip_AgainstTheBitmap(t *testing.T) {
	r := rand.New(rand.NewSource(9))
	for i := 0; i < 2000; i++ {
		base := windowBases[r.Intn(len(windowBases))]
		a := randomBitmap(r, base, 0.6)
		b := randomBitmap(r, base, []float64{0.2, 0.6}[r.Intn(2)])
		want := newBitmap(base)
		for k := range a.set {
			want.set[k] = a.set[k] && !b.set[k]
		}
		got := subtract(a.spans(), b.spans())
		require.Equal(t, spansStr(want.spans()), spansStr(got), "a %s, b %s", spansStr(a.spans()), spansStr(b.spans()))
		require.True(t, validSpans(got))

		lo := base + uint32(r.Intn(window))
		hi := upTo(r, base, lo)
		wantClip := newBitmap(base)
		for k := lo; ; k++ {
			wantClip.set[k-base] = a.has(k)
			if k == hi {
				break
			}
		}
		gotClip := clip(a.spans(), lo, hi)
		require.Equal(t, spansStr(wantClip.spans()), spansStr(gotClip), "a %s clipped to %#x-%#x", spansStr(a.spans()), lo, hi)
		require.True(t, validSpans(gotClip))
	}
}

func TestBlocksMet(t *testing.T) {
	const block = uint32(1) << (32 - sharding.PendingBlockBits)
	for _, tc := range []struct {
		name string
		list string
		want []uint8
	}{
		{"nothing", "", nil},
		{"one key of block 0", "0", []uint8{0}},
		{"all of block 0", "0-3ffffff", []uint8{0}},
		{"the first key of block 1", "4000000", []uint8{1}},
		{"across a block edge", "3ffffff-4000000", []uint8{0, 1}},
		{"three blocks in one span", "3ffffff-c000000", []uint8{0, 1, 2, 3}},
		{"two spans in one block are one block", "100,200-300,3000000", []uint8{0}},
		{"a span ends where the next block starts, and the next span is in it", "3ffffff,4000001", []uint8{0, 1}},
		{"the top key is block 63", "ffffffff", []uint8{63}},
		{"the top block", "fc000000-ffffffff", []uint8{63}},
		{"the whole key space", "0-ffffffff", func() []uint8 {
			var all []uint8
			for b := 0; b < 64; b++ {
				all = append(all, uint8(b))
			}
			return all
		}()},
		{"first and last", "0,ffffffff", []uint8{0, 63}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, blocksMet(spansOf(t, tc.list)))
		})
	}
	require.EqualValues(t, 1<<26, block, "a block is 2^26 keys")

	t.Run("against a brute force", func(t *testing.T) {
		r := rand.New(rand.NewSource(13))
		for i := 0; i < 500; i++ {
			var list []*corepb.KeySpan
			for j := 0; j < r.Intn(6); j++ {
				lo := r.Uint32() >> uint(r.Intn(3)*8)
				hi := min(uint64(lo)+uint64(r.Uint32()>>uint(8+r.Intn(24))), math.MaxUint32)
				list, _ = addSpan(list, lo, uint32(hi))
			}
			var want []uint8
			for b := 0; b < 64; b++ {
				bLo, bHi := uint32(b)*block, uint32(b)*block+block-1
				for _, s := range list {
					if s.Lo <= bHi && s.Hi >= bLo {
						want = append(want, uint8(b))
						break
					}
				}
			}
			require.Equal(t, want, blocksMet(list), spansStr(list))
		}
	})
}

func TestValidSpans(t *testing.T) {
	for _, tc := range []struct {
		name string
		list []*corepb.KeySpan
		want bool
	}{
		{"empty", nil, true},
		{"one span", spansOf(t, "5-9"), true},
		{"a single key", spansOf(t, "5"), true},
		{"a gap of one key", spansOf(t, "1-3,5-9"), true},
		{"adjacent spans", []*corepb.KeySpan{{Lo: 1, Hi: 3}, {Lo: 4, Hi: 9}}, false},
		{"overlapping spans", []*corepb.KeySpan{{Lo: 1, Hi: 5}, {Lo: 4, Hi: 9}}, false},
		{"touching at one key", []*corepb.KeySpan{{Lo: 1, Hi: 5}, {Lo: 5, Hi: 9}}, false},
		{"unsorted", []*corepb.KeySpan{{Lo: 5, Hi: 9}, {Lo: 1, Hi: 2}}, false},
		{"lo above hi", []*corepb.KeySpan{{Lo: 9, Hi: 5}}, false},
		{"a nil span", []*corepb.KeySpan{nil}, false},
		{"a nil span after a good one", []*corepb.KeySpan{{Lo: 1, Hi: 2}, nil}, false},
		{"the whole key space", spansOf(t, "0-ffffffff"), true},
		{"a span after one that ends at the top", []*corepb.KeySpan{{Lo: 0, Hi: math.MaxUint32}, {Lo: 0, Hi: 0}}, false},
		{"a span above 0 after one that ends at the top", []*corepb.KeySpan{{Lo: 5, Hi: math.MaxUint32}, {Lo: 7, Hi: 9}}, false},
		{"a span inside the top span", []*corepb.KeySpan{{Lo: 0, Hi: math.MaxUint32}, {Lo: 100, Hi: 200}}, false},
		{"the top key after a gap", spansOf(t, "0-fffffffd,ffffffff"), true},
		{"the top key adjacent", []*corepb.KeySpan{{Lo: 0, Hi: math.MaxUint32 - 1}, {Lo: math.MaxUint32, Hi: math.MaxUint32}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, validSpans(tc.list))
		})
	}

	t.Run("canonical lists of random sets are valid", func(t *testing.T) {
		r := rand.New(rand.NewSource(17))
		for i := 0; i < 200; i++ {
			base := windowBases[r.Intn(len(windowBases))]
			require.True(t, validSpans(randomBitmap(r, base, 0.5).spans()))
		}
	})
}
