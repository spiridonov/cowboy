package chunk

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
)

// sortDedupReference is what SortDedup was before it skipped the sort of entries in order and used the generic sort.
func sortDedupReference(in []Entry) []Entry {
	es := append([]Entry(nil), in...)
	sort.SliceStable(es, func(i, j int) bool { return es[i].Ts < es[j].Ts })
	out := es[:0]
	for i := 0; i < len(es); i++ {
		dup := false
		for k := len(out) - 1; k >= 0 && out[k].Ts == es[i].Ts; k-- {
			if out[k].Line == es[i].Line {
				dup = true
				break
			}
		}
		if !dup {
			out = append(out, es[i])
		}
	}
	return out
}

// Random entries, in order, out of order, with repeated timestamps and repeated lines: the same result as before, and the input is
// not changed.
func TestSortDedupIsWhatItWas(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for trial := 0; trial < 500; trial++ {
		n := rng.Intn(300)
		in := make([]Entry, n)
		ts := int64(0)
		for i := range in {
			switch rng.Intn(3) {
			case 0: // forward
				ts += int64(rng.Intn(5))
			case 1: // anywhere in a narrow range, so that timestamps and lines repeat
				ts = int64(rng.Intn(20))
			}
			in[i] = Entry{Ts: ts, Line: fmt.Sprintf("l%d", rng.Intn(4))}
		}
		if trial%5 == 0 { // in order
			sort.SliceStable(in, func(i, j int) bool { return in[i].Ts < in[j].Ts })
		}
		before := append([]Entry(nil), in...)
		require.Equal(t, sortDedupReference(in), SortDedup(in), "trial %d", trial)
		require.Equal(t, before, in, "the input is not changed")
	}
	require.Empty(t, SortDedup(nil))
}

func benchEntries(n, runs int) []Entry {
	in := make([]Entry, 0, n)
	for r := 0; r < runs; r++ {
		for i := 0; i < n/runs; i++ {
			in = append(in, Entry{Ts: int64(i)*1000 + int64(r), Line: "level=info ts=2026-12-04T20:00:00Z caller=push.go:42 msg=pushed tenant=load stream=7"})
		}
	}
	return in
}

// A record block of the local store is the records of a stream one after the other, each in order: a few runs, or one.
func BenchmarkSortDedup(b *testing.B) {
	for _, runs := range []int{1, 8} {
		in := benchEntries(100_000, runs)
		b.Run(fmt.Sprintf("runs=%d/now", runs), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				SortDedup(in)
			}
		})
		b.Run(fmt.Sprintf("runs=%d/before", runs), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				sortDedupReference(in)
			}
		})
	}
}
