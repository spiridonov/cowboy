package localstore

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/chunk"
)

// sizedParams cut by the size of the chunk only: the age and the window are far away.
func sizedParams(target int64) Params {
	return Params{MaxAge: 1000 * time.Hour, Window: 1000 * time.Hour, TargetBytes: target}
}

// sized is the record of a stream in a slice: n lines of about size bytes. The lines of a noisy record are random hex, which
// snappy hardly shrinks; the others are a log line with a few numbers in it and filler, which it shrinks a lot.
func sized(seq uint64, n, size int, noisy bool, rng *rand.Rand) []chunk.Entry {
	out := make([]chunk.Entry, n)
	for i := range out {
		line := make([]byte, 0, size)
		if noisy {
			for len(line) < size {
				line = fmt.Appendf(line, "%08x", rng.Uint32())
			}
		} else {
			line = fmt.Appendf(line, "level=info msg=\"request handled\" seq=%d i=%d status=200 ", seq, i)
			for len(line) < size {
				line = append(line, "path=/api/v1/items/items/items "...)
			}
		}
		out[i] = chunk.Entry{Ts: int64(seq)*1_000_000 + int64(i), Line: string(line[:size])}
	}
	return out
}

// With the target of Loki, a run is a chunk of about the target size whatever its lines: the ones that compress 15 to 1 and the ones that
// hardly compress. The size of a run is the sum of what its records cost (the zstd of each, and half as much again, which is about what a chunk's
// snappy makes of it), so the chunk is near the target and not on it: within a third of it, and within half for lines that repeat as these do (the
// zstd of a line that is mostly one phrase is much smaller than its snappy, which is what a chunk is).
func TestTheSizeOfARunIsTheSizeOfItsChunkWhateverTheLines(t *testing.T) {
	const target = 1572864 // Loki's 1.5 MiB: the test does not follow the default, which would make it slower
	for name, noisy := range map[string]bool{"lines that compress a lot": false, "lines that do not": true} {
		t.Run(name, func(t *testing.T) {
			s := openP(t, sizedParams(target))
			k := Key{"t", 1}
			rng := rand.New(rand.NewSource(7))
			seq := uint64(0)
			for len(s.Closed(0)) < 3 {
				seq++
				require.Less(t, seq, uint64(20000))
				require.NoError(t, s.Append(k, seq, 10, sized(seq, 40, 150, noisy, rng)))
			}
			var lo, hi int
			for i, run := range s.Closed(0) {
				es, err := s.ReadRun(run)
				require.NoError(t, err)
				cs, err := chunk.Build(es, 4*target)
				require.NoError(t, err)
				require.Len(t, cs, 1, "run %d is one chunk", i)
				size := len(cs[0].Data)
				require.InDelta(t, target, size, 0.5*target, "run %d (%d records): a chunk of %d bytes", i, run.Last-run.First+1, size)
				if i == 0 || size < lo {
					lo = size
				}
				hi = max(hi, size)
			}
			t.Logf("%d runs of about %d records, chunks of %d to %d bytes (target %d)", len(s.Closed(0)), seq/uint64(len(s.Closed(0))), lo, hi, target)
		})
	}
}

// The same raw bytes make more runs when they compress less: a run is cut by its compressed size, not by its raw one.
func TestLinesThatCompressLessMakeMoreRuns(t *testing.T) {
	p := sizedParams(48 << 10)
	count := func(noisy bool) int {
		s := openP(t, p)
		k := Key{"t", 1}
		rng := rand.New(rand.NewSource(7))
		for seq := uint64(1); seq <= 3000; seq++ {
			require.NoError(t, s.Append(k, seq, 10, sized(seq, 6, 120, noisy, rng)))
		}
		return len(s.Closed(0))
	}
	few, many := count(false), count(true)
	require.Greater(t, few, 2)
	require.Greater(t, many, 3*few)
}

// A run of a stream is measured from the stream's own lines: a stream that starts in the middle of a store's life, or whose earlier
// runs were flushed and compacted away, is measured as one that was there from the start.
func TestCompactingTheBlocksUnderAnOpenRunDoesNotChangeHowItIsMeasured(t *testing.T) {
	p := sizedParams(24 << 10)
	k := Key{"t", 1}
	rng := rand.New(rand.NewSource(3))
	plain, compacted := openP(t, p), openP(t, p)
	var flushed []Run
	compactions := 0
	for seq := uint64(1); seq <= 600; seq++ {
		es := sized(seq, 4, 100, seq%3 != 0, rng)
		require.NoError(t, plain.Append(k, seq, 10, es))
		require.NoError(t, compacted.Append(k, seq, 10, es))
		if seq%7 == 0 {
			_, err := compacted.Seal() // so that there are blocks to give up
			require.NoError(t, err)
		}
		require.Equal(t, snap(plain).open, snap(compacted).open, "after record %d", seq)
		// the runs that the second store has closed are flushed, and the file loses what is behind the open run, in the middle of
		// its block
		for _, run := range compacted.Closed(0) {
			flushed = append(flushed, run)
			compacted.MarkFlushed(run, 100)
		}
		changed, _, err := compacted.Compact(farFuture, 0, 10)
		require.NoError(t, err)
		compactions += changed
	}
	require.Greater(t, compactions, 5, "the file was compacted several times under an open run")
	require.Less(t, compacted.Stats().Bytes, plain.Stats().Bytes)
	require.Equal(t, plain.Closed(0), append(flushed, compacted.Closed(0)...), "the same runs")
	require.Greater(t, len(flushed), 5)
	// the lines of the open run are all there
	open := snap(plain).open
	require.NotEmpty(t, open)
	a, err := plain.ReadRun(open[0])
	require.NoError(t, err)
	b, err := compacted.ReadRun(open[0])
	require.NoError(t, err)
	require.Equal(t, a, b)
}

// A stream that has lines of a few records only is measured from them alone: another stream, another run, other blocks.
func TestTwoStreamsAreMeasuredEachByItsOwnLines(t *testing.T) {
	p := sizedParams(16 << 10)
	a, b := Key{"t", 1}, Key{"t", 2}
	rng := rand.New(rand.NewSource(5))
	both, onlyA := openP(t, p), openP(t, p)
	for seq := uint64(1); seq <= 400; seq++ {
		ea, eb := sized(seq, 3, 90, false, rng), sized(seq, 5, 130, true, rng)
		require.NoError(t, both.Append(a, seq, 10, ea))
		require.NoError(t, both.Append(b, seq, 10, eb))
		require.NoError(t, onlyA.Append(a, seq, 10, ea))
	}
	var fromBoth []Run
	for _, run := range both.Closed(0) {
		if run.Key == a {
			fromBoth = append(fromBoth, run)
		}
	}
	require.NotEmpty(t, fromBoth)
	require.Equal(t, onlyA.Closed(0), fromBoth)
}

func TestARecordThatIsBiggerThanTheTargetClosesTheRunOnItsOwn(t *testing.T) {
	p := sizedParams(4 << 10)
	k := Key{"t", 1}
	rng := rand.New(rand.NewSource(9))
	s := openP(t, p)
	require.NoError(t, s.Append(k, 1, 10, sized(1, 200, 100, true, rng))) // 20 KB that do not compress
	require.Equal(t, runs(k, 1, 1), s.Closed(0))
	require.Empty(t, snap(s).open)
	// 20 KB that compress to a few hundred bytes are not a chunk yet
	require.NoError(t, s.Append(k, 2, 10, sized(2, 200, 100, false, rng)))
	require.Equal(t, runs(k, 2, 2), snap(s).open)
}
