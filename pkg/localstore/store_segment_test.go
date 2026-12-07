package localstore

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/structmeta"
)

func segFiles(t *testing.T, s *Store) []string {
	t.Helper()
	m, err := filepath.Glob(filepath.Join(s.Dir(), "*.seg"))
	require.NoError(t, err)
	return m
}

// readAll is every line of a stream, as Read gives them.
func readAll(t *testing.T, s *Store, k Key) []chunk.Entry {
	t.Helper()
	got, err := s.Read(k, nil, 0, 1<<62)
	require.NoError(t, err)
	return got
}

// Many streams, a few slices each: the records wait in memory, and a seal writes them all in one file, whatever the number of streams.
func TestASealWritesOneFileForAnyNumberOfStreams(t *testing.T) {
	s := openP(t, Params{MaxAge: 1 << 40, Window: 1 << 40, TargetBytes: 1 << 40})
	const streams = 3000
	for seq := uint64(1); seq <= 3; seq++ {
		for i := 0; i < streams; i++ {
			put(t, s, Key{"t", ids.StreamID(i + 1)}, seq, 10, 2)
		}
	}
	require.Empty(t, segFiles(t, s), "an append writes nothing")
	require.Positive(t, s.Stats().Waiting)
	n, err := s.Seal()
	require.NoError(t, err)
	require.Positive(t, n)
	require.Len(t, segFiles(t, s), 1, "one file for %d streams", streams)
	require.Zero(t, s.Stats().Waiting)
	require.Equal(t, 1, s.Stats().Segments)
	for _, i := range []int{0, 1, 1500, streams - 1} {
		k := Key{"t", ids.StreamID(i + 1)}
		var want []chunk.Entry
		for seq := uint64(1); seq <= 3; seq++ {
			want = append(want, lines(k, seq, 2)...)
		}
		require.Equal(t, want, readAll(t, s, k))
	}
	n, err = s.Seal()
	require.NoError(t, err)
	require.Zero(t, n, "nothing waits")
	require.Len(t, segFiles(t, s), 1)
}

func TestARecordIsReadFromMemoryAndFromTheDiskAlike(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	put(t, s, k, 1, 10, 3)
	put(t, s, k, 2, 20, 3)
	want := readAll(t, s, k)
	_, err := s.Seal()
	require.NoError(t, err)
	require.Equal(t, want, readAll(t, s, k))
	put(t, s, k, 3, 30, 3)
	want = append(want, lines(k, 3, 3)...)
	require.Equal(t, want, readAll(t, s, k), "a block and a waiting record, in order")
	run, err := s.ReadRun(r(k, 2, 3))
	require.NoError(t, err)
	require.Equal(t, append(lines(k, 2, 3), lines(k, 3, 3)...), run)
	require.Equal(t, lines(k, 2, 3), mustRun(t, s, r(k, 2, 2)))
}

func mustRun(t *testing.T, s *Store, run Run) []chunk.Entry {
	t.Helper()
	got, err := s.ReadRun(run)
	require.NoError(t, err)
	return got
}

// The segments of a level are joined into one of the next, and a stream's blocks become one.
func TestMergeJoinsTheOldestSegmentsOfALevelAndTheBlocksOfEachStream(t *testing.T) {
	p := Params{MaxAge: 1 << 40, Window: 1 << 40, TargetBytes: 1 << 40, MergeFanIn: 4, MaxLevel: 2}
	s := openP(t, p)
	keys := []Key{{"a", 1}, {"a", 2}, {"b", 1}, {"c", 9}}
	want := map[Key][]chunk.Entry{}
	seq := uint64(0)
	for round := 0; round < 4; round++ {
		seq++
		for i, k := range keys {
			if (round+i)%3 == 0 {
				continue // a stream is not in every segment
			}
			put(t, s, k, seq, 10, 2)
			want[k] = append(want[k], lines(k, seq, 2)...)
		}
		_, err := s.Seal()
		require.NoError(t, err)
	}
	require.Len(t, segFiles(t, s), 4)
	did, err := s.Merge()
	require.NoError(t, err)
	require.True(t, did)
	require.Len(t, segFiles(t, s), 1, "the four inputs are gone")
	require.Equal(t, 1, s.Stats().Segments)
	for _, k := range keys {
		require.Equal(t, want[k], readAll(t, s, k), "%v", k)
		s.mu.RLock()
		require.Len(t, s.index[k.Tenant][k.ID].blocks, 1, "%v has one block now", k)
		s.mu.RUnlock()
	}
	did, err = s.Merge()
	require.NoError(t, err)
	require.False(t, did, "one segment of the level is not enough")
}

func TestMergeLevelsStopAtTheLast(t *testing.T) {
	p := Params{MaxAge: 1 << 40, Window: 1 << 40, TargetBytes: 1 << 40, MergeFanIn: 2, MaxLevel: 2}
	s := openP(t, p)
	k := Key{"t", 1}
	want := []chunk.Entry{}
	for seq := uint64(1); seq <= 16; seq++ {
		put(t, s, k, seq, 10, 1)
		want = append(want, lines(k, seq, 1)...)
		sealAndMerge(t, s)
	}
	require.Equal(t, want, readAll(t, s, k))
	levels := map[int]int{}
	for _, sg := range s.segs {
		levels[sg.level]++
	}
	require.LessOrEqual(t, levels[0], 1)
	require.LessOrEqual(t, levels[1], 1)
	require.Zero(t, levels[3], "no level above the last")
	require.Greater(t, levels[2], 1, "the last level is not merged further")
}

// A stream that gave up its blocks (it was compacted) is not copied by the merge, and a segment with nothing in it goes away.
func TestMergeDoesNotCopyWhatWasCompactedAway(t *testing.T) {
	p := Params{MaxAge: 100, Window: 1 << 40, TargetBytes: 1 << 40, MergeFanIn: 2, MaxLevel: 2}
	s := openP(t, p)
	a, b := Key{"t", 1}, Key{"t", 2}
	put(t, s, a, 1, 10, 4)
	put(t, s, b, 2, 10, 4)
	_, err := s.Seal()
	require.NoError(t, err)
	put(t, s, a, 3, 1000, 4)
	put(t, s, b, 4, 1000, 4)
	_, err = s.Seal()
	require.NoError(t, err)
	closeAll(s)
	// the first run of a and of b is flushed, and free: compact them, and the first segment has no live block
	s.MarkFlushed(r(a, 1, 1), 5)
	s.MarkFlushed(r(b, 2, 2), 5)
	_, _, err = s.Compact(farFuture, 0, 10)
	require.NoError(t, err)
	require.Len(t, segFiles(t, s), 1, "the first segment held only free blocks")
	require.Equal(t, lines(a, 3, 4), readAll(t, s, a))
	require.Equal(t, lines(b, 4, 4), readAll(t, s, b))
	require.Equal(t, diskBytes(t, s), s.Stats().Bytes)
}

func TestCompactGivesUpAWholeBlockOrNone(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	put(t, s, k, 1, 10, 2)
	put(t, s, k, 2, 110, 2) // a run of its own: they are 100 ns long
	_, err := s.Seal()
	require.NoError(t, err)
	put(t, s, k, 3, 210, 2)
	closeAll(s)
	// the first record is free, but it is in a block with the second, which is not
	s.Advance(k, 1, 7)
	_, _, err = s.Compact(farFuture, 0, 10)
	require.NoError(t, err)
	got := readAll(t, s, k)
	require.Len(t, got, 6, "the block stays whole")
	require.Equal(t, diskBytes(t, s), s.Stats().Bytes)
	s.Advance(k, 2, 8)
	_, _, err = s.Compact(farFuture, 0, 10)
	require.NoError(t, err)
	require.Equal(t, lines(k, 3, 2), readAll(t, s, k), "the block is free now")
	require.Equal(t, diskBytes(t, s), s.Stats().Bytes)
}

// What a reader holds open survives a merge or a compaction that removes the file.
func TestAReaderKeepsItsSegmentWhileItIsMerged(t *testing.T) {
	p := Params{MaxAge: 1 << 40, Window: 1 << 40, TargetBytes: 1 << 40, MergeFanIn: 2, MaxLevel: 2}
	s := openP(t, p)
	k := Key{"t", 1}
	put(t, s, k, 1, 10, 2)
	_, err := s.Seal()
	require.NoError(t, err)
	d, done, ok := s.snapshot(k)
	require.True(t, ok)
	put(t, s, k, 2, 10, 2)
	_, err = s.Seal()
	require.NoError(t, err)
	did, err := s.Merge()
	require.NoError(t, err)
	require.True(t, did)
	require.Len(t, segFiles(t, s), 1, "the file of the old segment is removed from the disk")
	var got []chunk.Entry
	blocks, err := d.each(0, 100, func(r record) error {
		es, err := decodeBody(r)
		got = append(got, es...)
		return err
	})
	require.NoError(t, err)
	require.Equal(t, 1, blocks, "one block of the old segment")
	require.Equal(t, lines(k, 1, 2), got, "the reader still reads what it had")
	done()
	require.Equal(t, append(lines(k, 1, 2), lines(k, 2, 2)...), readAll(t, s, k))
}

// Reads, appends, seals, merges and compactions at once, against a model of what each stream holds.
func TestConcurrentSealMergeCompactAndRead(t *testing.T) {
	p := Params{MaxAge: 1 << 40, Window: 1 << 40, TargetBytes: 1 << 40, MergeFanIn: 3, MaxLevel: 3}
	s := openP(t, p)
	const streams, slices = 40, 120
	keys := make([]Key, streams)
	for i := range keys {
		keys[i] = Key{"t", ids.StreamID(i + 1)}
	}
	var stop atomic.Bool
	var wg sync.WaitGroup
	fail := make(chan error, 8)
	report := func(err error) {
		select {
		case fail <- err:
		default:
		}
	}
	wg.Add(3)
	go func() { // seals and merges
		defer wg.Done()
		for !stop.Load() {
			if _, err := s.Seal(); err != nil {
				report(err)
				return
			}
			for {
				did, err := s.Merge()
				if err != nil {
					report(err)
					return
				}
				if !did {
					break
				}
			}
			time.Sleep(time.Millisecond)
		}
	}()
	var appended atomic.Uint64
	go func() { // appends: slice seq to every stream
		defer wg.Done()
		defer stop.Store(true)
		for seq := uint64(1); seq <= slices; seq++ {
			for _, k := range keys {
				if err := s.Append(k, seq, int64(seq), lines(k, seq, 2)); err != nil {
					report(err)
					return
				}
			}
			appended.Store(seq)
			time.Sleep(200 * time.Microsecond)
		}
	}()
	go func() { // reads: what a stream holds is its records in order, none missing, whatever is being sealed or merged
		defer wg.Done()
		rng := rand.New(rand.NewSource(3))
		for !stop.Load() {
			k := keys[rng.Intn(streams)]
			upTo := appended.Load()
			got, err := s.Read(k, nil, 0, 1<<62)
			if err != nil {
				report(err)
				return
			}
			if uint64(len(got)) < 2*upTo {
				report(fmt.Errorf("stream %d: %d lines when %d slices were appended", k.ID, len(got), upTo))
				return
			}
			for i := uint64(0); i < 2*upTo; i++ {
				seq := i/2 + 1
				if want := lines(k, seq, 2)[i%2]; got[i] != want {
					report(fmt.Errorf("stream %d line %d: %v, want %v", k.ID, i, got[i], want))
					return
				}
			}
		}
	}()
	wg.Wait()
	select {
	case err := <-fail:
		require.NoError(t, err)
	default:
	}
	sealAndMerge(t, s)
	for _, k := range keys {
		var want []chunk.Entry
		for seq := uint64(1); seq <= slices; seq++ {
			want = append(want, lines(k, seq, 2)...)
		}
		require.Equal(t, want, readAll(t, s, k))
	}
	require.Equal(t, diskBytes(t, s), s.Stats().Bytes)
	require.Less(t, len(segFiles(t, s)), 12, "the segments were merged: %d files", len(segFiles(t, s)))
}

// A random life of a store, with seals, merges and compactions, against a model: a stream holds every record above what was freed, in
// order, and no record that was not appended.
func TestARandomLifeOfAStoreMatchesAModel(t *testing.T) {
	for seed := int64(1); seed <= 6; seed++ {
		rng := rand.New(rand.NewSource(seed))
		p := Params{MaxAge: 50, Window: 1 << 40, TargetBytes: 1 << 40, MergeFanIn: 2 + rng.Intn(3), MaxLevel: 1 + rng.Intn(3)}
		s := openP(t, p)
		keys := []Key{{"a", 1}, {"a", 2}, {"b", 1}, {"b", 3}, {"c", 5}}
		model := map[Key]map[uint64][]chunk.Entry{}
		last := map[Key]uint64{}
		freed := map[Key]uint64{}
		seq := uint64(0)
		for step := 0; step < 400; step++ {
			switch op := rng.Intn(10); {
			case op < 5:
				seq++
				for _, k := range keys {
					if rng.Intn(3) == 0 {
						continue
					}
					n := 1 + rng.Intn(3)
					put(t, s, k, seq, int64(seq)*10, n)
					if model[k] == nil {
						model[k] = map[uint64][]chunk.Entry{}
					}
					model[k][seq] = lines(k, seq, n)
					last[k] = seq
				}
			case op < 7:
				_, err := s.Seal()
				require.NoError(t, err)
			case op < 8:
				_, err := s.Merge()
				require.NoError(t, err)
			case op < 9:
				closeAll(s)
				k := keys[rng.Intn(len(keys))]
				if through := freed[k] + uint64(rng.Intn(4)); through <= last[k] {
					s.Advance(k, through, int64(step))
					freed[k] = max(freed[k], through)
				}
			default:
				_, _, err := s.Compact(farFuture, 0, 10)
				require.NoError(t, err)
			}
			for _, k := range keys {
				got, err := s.Read(k, nil, 0, 1<<62)
				require.NoError(t, err)
				// every record above what was freed is there, in order, after any that are not freed yet
				var tail []chunk.Entry
				for q := freed[k] + 1; q <= last[k]; q++ {
					tail = append(tail, model[k][q]...)
				}
				require.GreaterOrEqual(t, len(got), len(tail), "seed %d step %d %v", seed, step, k)
				if len(tail) > 0 {
					require.Equal(t, tail, got[len(got)-len(tail):], "seed %d step %d %v", seed, step, k)
				}
				// and nothing else: what comes before the tail is records of the model, in order
				var all []chunk.Entry
				for q := uint64(1); q <= last[k]; q++ {
					all = append(all, model[k][q]...)
				}
				if len(got) > 0 {
					require.Equal(t, all[len(all)-len(got):], got, "seed %d step %d %v: a suffix of everything appended", seed, step, k)
				}
			}
			require.Equal(t, diskBytes(t, s), s.Stats().Bytes, "seed %d step %d", seed, step)
		}
	}
}

// The structured metadata of a line is in the record, so it is read back whatever the record has been through: memory, a segment, a merge.
func TestStructuredMetadataSurvivesSealMergeAndReadRun(t *testing.T) {
	p := Params{MaxAge: 1 << 40, Window: 1 << 40, TargetBytes: 1 << 40, MergeFanIn: 2, MaxLevel: 2}
	s := openP(t, p)
	k := Key{"t", 1}
	other := Key{"t", 2}
	var want []chunk.Entry
	for seq := uint64(1); seq <= 8; seq++ {
		es := lines(k, seq, 3)
		for i := range es {
			if i != 1 { // a line in the middle has none
				es[i].Meta = structmeta.Pack([]structmeta.Pair{{Name: "trace_id", Value: fmt.Sprintf("%d-%d", seq, i)}, {Name: "pod", Value: "p-1"}})
			}
		}
		require.NoError(t, s.Append(k, seq, 10, es))
		require.NoError(t, s.Append(other, seq, 10, lines(other, seq, 1))) // a stream without metadata next to it
		want = append(want, es...)
		if seq%2 == 0 {
			sealAndMerge(t, s)
		}
	}
	require.Equal(t, want, readAll(t, s, k))
	closeAll(s)
	run, err := s.ReadRun(r(k, 1, 8))
	require.NoError(t, err)
	require.Equal(t, want, run)
	for _, e := range readAll(t, s, other) {
		require.Empty(t, e.Meta)
	}
}

// Shape says how many segments there are at each level and what the reads of runs have cost: a run that is in many blocks is read with a
// read for each, and a merge brings them to one.
func TestShapeCountsSegmentsAndTheBlocksARunWasReadFrom(t *testing.T) {
	p := Params{MaxAge: 1 << 40, Window: 1 << 40, TargetBytes: 1 << 40, MergeFanIn: 3, MaxLevel: 2}
	s := openP(t, p)
	k := Key{"t", 1}
	for seq := uint64(1); seq <= 3; seq++ {
		put(t, s, k, seq, 10, 2)
		_, err := s.Seal()
		require.NoError(t, err)
	}
	sh := s.Shape()
	require.Equal(t, []int{3, 0, 0}, sh.Segments)
	require.Positive(t, sh.SegmentBytes[0])
	require.Zero(t, sh.SegmentBytes[1])
	require.Zero(t, sh.Waiting)

	_, err := s.ReadRun(Run{Key: k, First: 1, Last: 3})
	require.NoError(t, err)
	sh = s.Shape()
	require.EqualValues(t, 1, sh.ReadRuns)
	require.EqualValues(t, 3, sh.ReadBlocks, "a block in each of the three segments")

	did, err := s.Merge()
	require.NoError(t, err)
	require.True(t, did)
	_, err = s.ReadRun(Run{Key: k, First: 1, Last: 3})
	require.NoError(t, err)
	sh = s.Shape()
	require.Equal(t, []int{0, 1, 0}, sh.Segments)
	require.EqualValues(t, 2, sh.ReadRuns)
	require.EqualValues(t, 4, sh.ReadBlocks, "one block after the merge")

	put(t, s, k, 4, 10, 2)
	require.Positive(t, s.Shape().Waiting, "a record that waits is counted")
}

// MergeBelow(1) joins the segments of level 0 and no others: a replica that does not flush hands the leader it becomes few segments, not none
// merged.
func TestMergeBelowOneJoinsOnlyTheLowestLevel(t *testing.T) {
	p := Params{MaxAge: 1 << 40, Window: 1 << 40, TargetBytes: 1 << 40, MergeFanIn: 2, MaxLevel: 2}
	s := openP(t, p)
	k := Key{"t", 1}
	for seq := uint64(1); seq <= 4; seq++ {
		put(t, s, k, seq, 10, 2)
		_, err := s.Seal()
		require.NoError(t, err)
	}
	require.Equal(t, []int{4, 0, 0}, s.Shape().Segments)
	for range 2 {
		did, err := s.MergeBelow(1)
		require.NoError(t, err)
		require.True(t, did)
	}
	require.Equal(t, []int{0, 2, 0}, s.Shape().Segments, "two of level 1, from four of level 0")
	did, err := s.MergeBelow(1)
	require.NoError(t, err)
	require.False(t, did, "the two of level 1 are for the leader to join: MergeBelow(1) leaves them")
	require.Equal(t, []int{0, 2, 0}, s.Shape().Segments)
	did, err = s.Merge()
	require.NoError(t, err)
	require.True(t, did, "and the leader's Merge joins them")
	require.Equal(t, []int{0, 0, 1}, s.Shape().Segments)
	require.Equal(t, append(append(append(lines(k, 1, 2), lines(k, 2, 2)...), lines(k, 3, 2)...), lines(k, 4, 2)...), readAll(t, s, k), "whatever the merges, a stream has all its records")
}
