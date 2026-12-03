package stagingservice

import (
	"math"
	"sort"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// Span arithmetic on lists of shard keys.
//
// A span list is a set of keys of the uint32 key space written as runs: sorted by lo, every
// span with lo <= hi, no two spans overlapping and no two adjacent (a span that ends at key 7 is
// never followed by one that starts at 8: they would be one span). That form is canonical: a set
// of keys has exactly one span list, so two lists are the same set if and only if they are equal
// element by element.
//
// The functions are pure. A list is never changed in place and the spans it holds are never
// written to after they are in a list, so a result can share spans with its argument. The key
// space is the whole of uint32, so no key is added to or subtracted from without checking for
// the end of the range first: 0xffffffff is a key like any other.

// neededSpans is the spans of the keys that an object holds data for: the keys of its non-empty
// buckets of bits bits, with consecutive buckets merged into one span. The buckets are strictly
// increasing in a valid object, which takes one pass; any other order or a repeat still gives
// the right set, only slower. The buckets must be below 1 << bits.
func neededSpans(bits int, buckets []*corepb.BucketRange) []*corepb.KeySpan {
	var out []*corepb.KeySpan
	for _, b := range buckets {
		if b == nil {
			continue
		}
		lo, hi := sharding.BucketKeys(uint16(b.Bucket), bits)
		n := len(out)
		switch {
		case n == 0:
			out = append(out, &corepb.KeySpan{Lo: lo, Hi: hi})
		case lo > out[n-1].Hi && lo-out[n-1].Hi == 1:
			// the spans of out were made here and are not shared yet
			out[n-1].Hi = hi
		case lo > out[n-1].Hi:
			out = append(out, &corepb.KeySpan{Lo: lo, Hi: hi})
		default:
			out, _ = addSpan(out, lo, hi)
		}
	}
	return out
}

// addSpan returns the list with the keys lo to hi (both included) added to it, and whether that
// changed the set: a range that the list holds already gives back the list itself and false. An
// empty range (lo above hi) adds nothing.
func addSpan(list []*corepb.KeySpan, lo, hi uint32) ([]*corepb.KeySpan, bool) {
	if lo > hi {
		return list, false
	}
	// first is the first span that overlaps [lo, hi] or is adjacent to it on the left: the one
	// that ends at lo-1 or later. The list is sorted by hi as well as by lo.
	first := sort.Search(len(list), func(i int) bool { return lo == 0 || list[i].Hi >= lo-1 })
	// end is past the last span that overlaps the range or is adjacent to it on the right: the
	// ones that start at hi+1 or earlier.
	newLo, newHi := lo, hi
	end := first
	for end < len(list) && (hi == math.MaxUint32 || list[end].Lo <= hi+1) {
		newLo = min(newLo, list[end].Lo)
		newHi = max(newHi, list[end].Hi)
		end++
	}
	if end == first+1 && list[first].Lo == newLo && list[first].Hi == newHi {
		return list, false // one span has all of it already
	}

	out := make([]*corepb.KeySpan, 0, len(list)-(end-first)+1)
	out = append(out, list[:first]...)
	out = append(out, &corepb.KeySpan{Lo: newLo, Hi: newHi})
	out = append(out, list[end:]...)
	return out, true
}

// covers reports whether every key of inner is in outer. Both are span lists. A span of inner is
// a run of consecutive keys, and the spans of outer have a gap between them, so the run is
// covered if and only if one span of outer holds all of it.
func covers(outer, inner []*corepb.KeySpan) bool {
	j := 0
	for _, n := range inner {
		for j < len(outer) && outer[j].Hi < n.Lo {
			j++
		}
		if j == len(outer) || outer[j].Lo > n.Lo || outer[j].Hi < n.Hi {
			return false
		}
	}
	return true
}

// subtract is the keys of a that are not in b.
func subtract(a, b []*corepb.KeySpan) []*corepb.KeySpan {
	var out []*corepb.KeySpan
	j := 0
	for _, s := range a {
		// the spans of b that end before this span of a begins are of no use to it or to the ones after
		for j < len(b) && b[j].Hi < s.Lo {
			j++
		}
		cur := s.Lo // the lowest key of the span that is not known to be covered
		covered := false
		for k := j; k < len(b) && b[k].Lo <= s.Hi; k++ {
			if b[k].Lo > cur {
				out = append(out, &corepb.KeySpan{Lo: cur, Hi: b[k].Lo - 1})
			}
			if b[k].Hi >= s.Hi {
				covered = true // the rest of the span is covered, and cur must not step past the end of the key space
				break
			}
			cur = b[k].Hi + 1
		}
		if !covered {
			out = append(out, &corepb.KeySpan{Lo: cur, Hi: s.Hi})
		}
	}
	return out
}

// clip is the keys of the list that are in [lo, hi].
func clip(list []*corepb.KeySpan, lo, hi uint32) []*corepb.KeySpan {
	var out []*corepb.KeySpan
	for _, s := range list {
		if s.Hi < lo {
			continue
		}
		if s.Lo > hi {
			break
		}
		out = append(out, &corepb.KeySpan{Lo: max(s.Lo, lo), Hi: min(s.Hi, hi)})
	}
	return out
}

// blocksMet is the blocks of the pending index (sharding.PendingBlock) that the keys of the list
// meet, in ascending order, each once.
func blocksMet(list []*corepb.KeySpan) []uint8 {
	var out []uint8
	next := 0 // the lowest block not in out yet
	for _, s := range list {
		for b := max(int(sharding.PendingBlock(s.Lo)), next); b <= int(sharding.PendingBlock(s.Hi)); b++ {
			out = append(out, uint8(b))
			next = b + 1
		}
	}
	return out
}

// validSpans reports whether a list is in the form described above: no nil span, no span with lo
// above hi, and each span after the one before it with at least one key in between. The empty
// list is valid.
func validSpans(list []*corepb.KeySpan) bool {
	for i, s := range list {
		if s == nil || s.Lo > s.Hi {
			return false
		}
		if i > 0 {
			prev := list[i-1]
			if prev.Hi == math.MaxUint32 || s.Lo <= prev.Hi+1 {
				return false
			}
		}
	}
	return true
}
