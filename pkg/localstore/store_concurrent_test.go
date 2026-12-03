package localstore

import (
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/ids"
)

func allLines(t *testing.T, s *Store, k Key) []chunk.Entry {
	t.Helper()
	got, err := s.Read(k, func(uint64) bool { return true }, 0, math.MaxInt64)
	require.NoError(t, err)
	return got
}

// The records of different streams are appended at once, and the store ends up as if they had been appended one after another: the
// same lines in each file, the same runs, the same total size. A run is a function of the records of a stream alone, so the order the
// streams are done in cannot show.
func TestAppendsToDifferentStreamsAtOnceStoreWhatOneAtATimeStores(t *testing.T) {
	const streams, slices = 48, 30
	// runs that close by age (100 ns after their first record) and by size, and blocks small enough to be measured
	p := Params{MaxAge: 4000, Window: 1 << 40, TargetBytes: 1500, BlockBytes: 300}
	key := func(i int) Key { return Key{"t", ids.StreamID(uint64(i+1) * 0x9E3779B97F4A7C15)} }
	at := func(seq uint64) int64 { return int64(seq) * 1000 }

	serial := openP(t, p)
	for seq := uint64(1); seq <= slices; seq++ {
		for i := 0; i < streams; i++ {
			k := key(i)
			require.NoError(t, serial.Append(k, seq, at(seq), lines(k, seq, 1+i%5)))
		}
	}

	check := func(t *testing.T, got *Store) {
		t.Helper()
		require.Equal(t, serial.Stats(), got.Stats())
		require.Equal(t, serial.Closed(0), got.Closed(0), "the runs that are closed")
		for i := 0; i < streams; i++ {
			require.Equal(t, allLines(t, serial, key(i)), allLines(t, got, key(i)), "stream %d", i)
		}
	}

	t.Run("each slice at a time, its streams at once", func(t *testing.T) {
		s := openP(t, p)
		for seq := uint64(1); seq <= slices; seq++ {
			var wg sync.WaitGroup
			for i := 0; i < streams; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					k := key(i)
					require.NoError(t, s.Append(k, seq, at(seq), lines(k, seq, 1+i%5)))
				}()
			}
			wg.Wait()
		}
		check(t, s)
	})

	t.Run("each stream by a goroutine of its own, as fast as it goes", func(t *testing.T) {
		s := openP(t, p)
		var wg sync.WaitGroup
		for i := 0; i < streams; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				k := key(i)
				for seq := uint64(1); seq <= slices; seq++ {
					require.NoError(t, s.Append(k, seq, at(seq), lines(k, seq, 1+i%5)))
				}
			}()
		}
		wg.Wait()
		check(t, s)
	})
}

// Appends of one record, the same record, from many goroutines at once store it once: the stream's appends are one after another, so
// the one that comes second sees the record and does nothing, and the file has no torn or doubled record.
func TestTheSameRecordAppendedAtOnceIsStoredOnce(t *testing.T) {
	s := openP(t, small)
	k := Key{"t", 7}
	rec := lines(k, 1, 4)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			require.NoError(t, s.Append(k, 1, 10, rec))
		}()
	}
	wg.Wait()
	require.Equal(t, rec, allLines(t, s, k))
	require.Equal(t, int64(len(encode(1, rec))), s.Stats().Bytes)
}

// A compaction rewrites a file while appends go on to the others and to the same one: no record that has to stay is lost or doubled.
func TestAppendsGoOnWhileTheStoreIsCompacted(t *testing.T) {
	const streams, before, after = 24, 20, 60
	s := openP(t, Params{MaxAge: 1 << 40, Window: 1 << 40, TargetBytes: 1 << 40})
	key := func(i int) Key { return Key{"t", ids.StreamID(uint64(i+1) * 0x9E3779B97F4A7C15)} }
	for seq := uint64(1); seq <= before; seq++ {
		for i := 0; i < streams; i++ {
			put(t, s, key(i), seq, int64(seq), 3)
		}
	}
	// slices up to `before` are finalized: their records are free, and a compaction drops them (the retain period is 0)
	s.Forget(before, 1)

	var appenders, compactor sync.WaitGroup
	stop := make(chan struct{})
	compactor.Add(1)
	go func() {
		defer compactor.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_, _, err := s.Compact(1<<40, 0, 4)
			require.NoError(t, err)
		}
	}()
	for i := 0; i < streams; i++ {
		appenders.Add(1)
		go func() {
			defer appenders.Done()
			k := key(i)
			for seq := uint64(before + 1); seq <= after; seq++ {
				require.NoError(t, s.Append(k, seq, int64(seq), lines(k, seq, 3)))
			}
		}()
	}
	appenders.Wait()
	close(stop)
	compactor.Wait()
	for {
		_, more, err := s.Compact(1<<40, 0, 1000)
		require.NoError(t, err)
		if !more {
			break
		}
	}

	for i := 0; i < streams; i++ {
		k := key(i)
		var want []chunk.Entry
		for seq := uint64(before + 1); seq <= after; seq++ {
			want = append(want, lines(k, seq, 3)...)
		}
		require.Equal(t, want, allLines(t, s, k), fmt.Sprintf("stream %d: every record after the finalized ones, once and in order", i))
	}
}
