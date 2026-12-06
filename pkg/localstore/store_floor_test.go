package localstore

import (
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/ids"
)

// ---------------------------------------------------------------- Has and Seed

func TestHasSaysWhetherTheStoreHasAnEntryForTheStream(t *testing.T) {
	s := open(t)
	k, other := Key{"t", 1}, Key{"t", 2}
	require.False(t, s.Has(k))
	put(t, s, k, 1, 10, 1)
	require.True(t, s.Has(k))
	require.False(t, s.Has(other))
	require.False(t, s.Has(Key{"u", 1}), "the tenant is part of the key")
	s.Seed(other, 0)
	require.True(t, s.Has(other), "an entry made by a seed with nothing to say is an entry too")
	s.Seed(Key{"u", 1}, 7)
	require.True(t, s.Has(Key{"u", 1}))
	require.False(t, s.Has(Key{"u", 2}))
}

func TestSeedBeforeTheFirstAppendMakesTheEarlierRecordsRunless(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	s.Seed(k, 5)
	require.EqualValues(t, 5, floorOf(s, k))
	require.Empty(t, s.Streams("t"), "a seed is not a file")
	require.Zero(t, s.Stats().Streams)
	require.Zero(t, s.Stats().Bytes)
	require.Zero(t, diskBytes(t, s))
	require.Empty(t, snap(s).every())
	_, ok := s.FirstUnflushedSeq()
	require.False(t, ok)

	put(t, s, k, 3, 10, 1)
	put(t, s, k, 5, 20, 1) // at the floor: still flushed
	require.Empty(t, snap(s).every(), "records at or below the floor are in no run")
	put(t, s, k, 6, 30, 1) // the first run starts here, and its age is counted from this record
	require.Equal(t, runs(k, 6, 6), snap(s).open)
	end, _ := openEnd(s, k)
	require.EqualValues(t, 130, end)
	put(t, s, k, 7, 129, 1)
	put(t, s, k, 8, 130, 1)
	require.Equal(t, runs(k, 6, 7), s.Closed(0))
	require.Equal(t, runs(k, 8, 8), snap(s).open)
	require.EqualValues(t, 5, floorOf(s, k), "the floor stays where it was seeded")
	seq, _ := s.FirstUnflushedSeq()
	require.EqualValues(t, 6, seq)
	require.EqualValues(t, 5, s.FinalizableThrough(100))
	got, err := s.ReadRun(r(k, 6, 7))
	require.NoError(t, err)
	require.Equal(t, append(lines(k, 6, 1), lines(k, 7, 1)...), got)
}

func TestSeedIsANoOpWhenThereIsAnEntry(t *testing.T) {
	s := open(t)
	k, seeded := Key{"t", 1}, Key{"t", 2}
	put(t, s, k, 1, 10, 1)
	s.Seed(k, 100)
	require.EqualValues(t, 0, floorOf(s, k), "what the store knows is more than the seed")
	put(t, s, k, 2, 20, 1)
	require.Equal(t, runs(k, 1, 2), snap(s).open)

	s.Seed(seeded, 5)
	s.Seed(seeded, 100)
	require.EqualValues(t, 5, floorOf(s, seeded), "a seed of a seed")
	s.Seed(seeded, 2)
	require.EqualValues(t, 5, floorOf(s, seeded), "a lower one too")
	s.Seed(seeded, 0)
	require.EqualValues(t, 5, floorOf(s, seeded))

	// an entry that has been dropped can be seeded again
	s.Forget(1000, 0)
	require.False(t, s.Has(seeded))
	s.Seed(seeded, 7)
	require.EqualValues(t, 7, floorOf(s, seeded))
}

func TestSeedOfZeroMakesAnEntryAndTheFirstRecordStartsARun(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	s.Seed(k, 0)
	require.True(t, s.Has(k))
	put(t, s, k, 1, 10, 1)
	require.Equal(t, runs(k, 1, 1), snap(s).open)
}

// ---------------------------------------------------------------- Advance

// buildAdvance makes a stream with two closed runs and an open one, [1..2] [3..4] and [5..6], and another stream the same.
func buildAdvance(t *testing.T) (s *Store, k, other Key) {
	t.Helper()
	s = open(t)
	k, other = Key{"t", 1}, Key{"t", 2}
	for _, key := range []Key{k, other} {
		put(t, s, key, 1, 10, 2)
		put(t, s, key, 2, 20, 2)
		put(t, s, key, 3, 110, 2)
		put(t, s, key, 4, 120, 2)
		put(t, s, key, 5, 210, 2)
		put(t, s, key, 6, 220, 2)
	}
	require.Equal(t, append(runs(k, 1, 2, 3, 4), runs(other, 1, 2, 3, 4)...), s.Closed(0))
	require.Equal(t, append(runs(k, 5, 6), runs(other, 5, 6)...), snap(s).open)
	return s, k, other
}

func TestAdvanceDropsTheRunsThatEndAtOrBeforeThrough(t *testing.T) {
	cases := []struct {
		through uint64
		closed  []Run // of k
		open    []Run // of k
	}{
		{0, runs(Key{"t", 1}, 1, 2, 3, 4), runs(Key{"t", 1}, 5, 6)},
		{1, runs(Key{"t", 1}, 1, 2, 3, 4), runs(Key{"t", 1}, 5, 6)},
		{2, runs(Key{"t", 1}, 3, 4), runs(Key{"t", 1}, 5, 6)},
		{3, runs(Key{"t", 1}, 3, 4), runs(Key{"t", 1}, 5, 6)}, // [3..4] goes beyond 3: it is left alone
		{4, nil, runs(Key{"t", 1}, 5, 6)},
		{5, nil, runs(Key{"t", 1}, 5, 6)}, // the open run goes beyond 5
		{6, nil, nil},
		{7, nil, nil},
		{1000, nil, nil},
	}
	for _, c := range cases {
		t.Run(fmt.Sprint(c.through), func(t *testing.T) {
			s, k, other := buildAdvance(t)
			s.Advance(k, c.through, 1)
			sn := snap(s)
			require.Equal(t, append(append([]Run(nil), c.closed...), runs(other, 1, 2, 3, 4)...), sn.closed)
			require.Equal(t, append(append([]Run(nil), c.open...), runs(other, 5, 6)...), sn.open)
			require.Equal(t, sn.closed, s.Closed(0))
			require.Equal(t, c.through, floorOf(s, k), "the floor goes up to through")
			require.EqualValues(t, 0, floorOf(s, other), "another stream does not move")
			// the records of what is left are all there, in the file and in the run
			for _, run := range append(append([]Run(nil), c.closed...), c.open...) {
				got, err := s.ReadRun(run)
				require.NoError(t, err)
				var want = lines(k, run.First, 2)
				for seq := run.First + 1; seq <= run.Last; seq++ {
					want = append(want, lines(k, seq, 2)...)
				}
				require.Equal(t, want, got)
			}
			// the same again, and a lower one afterwards, change nothing
			s.Advance(k, c.through, 2)
			s.Advance(k, c.through/2, 3)
			require.Equal(t, sn, snap(s))
			require.Equal(t, c.through, floorOf(s, k))
			// the whole file is there: Advance drops runs, not records
			got, err := s.Read(k, all, 0, math.MaxInt64)
			require.NoError(t, err)
			require.Len(t, got, 12)
		})
	}
}

func TestAdvanceNeverDropsRecordsBeyondThrough(t *testing.T) {
	s, k, _ := buildAdvance(t)
	// the open run [5..6] is cut by the progress at 5: it should not happen with equal parameters, and the run is left alone,
	// with the record 6 and whatever comes after it
	s.Advance(k, 5, 1)
	require.Equal(t, runs(k, 5, 6), filterKey(snap(s).open, k))
	require.EqualValues(t, 5, floorOf(s, k))
	put(t, s, k, 7, 225, 1) // it still takes records: they are above the floor
	require.Equal(t, runs(k, 5, 7), filterKey(snap(s).open, k))
	got, err := s.ReadRun(r(k, 5, 7))
	require.NoError(t, err)
	require.Equal(t, append(append(lines(k, 5, 2), lines(k, 6, 2)...), lines(k, 7, 1)...), got)

	// a closed run is the same
	s, k, _ = buildAdvance(t)
	s.Advance(k, 3, 1)
	require.Equal(t, runs(k, 3, 4), filterKey(s.Closed(0), k), "[1..2] is dropped, and [3..4] goes beyond 3")
	got, err = s.ReadRun(r(k, 3, 4))
	require.NoError(t, err)
	require.Equal(t, append(lines(k, 3, 2), lines(k, 4, 2)...), got, "with all its records")
	closeAll(s)
	require.Equal(t, runs(k, 3, 4, 5, 6), filterKey(s.Closed(0), k))
}

func filterKey(rs []Run, k Key) []Run {
	var out []Run
	for _, run := range rs {
		if run.Key == k {
			out = append(out, run)
		}
	}
	return out
}

func TestAdvanceOnAnUnknownStreamDoesNothing(t *testing.T) {
	s, k, other := buildAdvance(t)
	before, fl := snap(s), floors(s)
	stranger, otherTenant := Key{"t", 99}, Key{"zz", 1}
	s.Advance(stranger, 1000, 5)
	s.Advance(otherTenant, 1000, 5)
	require.False(t, s.Has(stranger), "no entry is made")
	require.False(t, s.Has(otherTenant))
	require.Equal(t, before, snap(s))
	require.Equal(t, fl, floors(s))
	require.Equal(t, 2, entries(s))
	require.EqualValues(t, 0, floorOf(s, k)+floorOf(s, other))
	// so the progress of a stream the store has not met is not lost either: the worker seeds it before it appends
	s.Seed(stranger, 1000)
	require.EqualValues(t, 1000, floorOf(s, stranger))
}

func TestTheFloorOnlyGoesUp(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	s.Seed(k, 10)
	s.Advance(k, 4, 0)
	require.EqualValues(t, 10, floorOf(s, k), "Advance does not lower it")
	s.Advance(k, 12, 0)
	require.EqualValues(t, 12, floorOf(s, k))
	s.Advance(k, 11, 0)
	require.EqualValues(t, 12, floorOf(s, k))
	s.Forget(3, 0)
	require.EqualValues(t, 12, floorOf(s, k), "Forget does not lower it")
	s.Forget(20, 0) // the entry knows nothing that 20 has not passed, and is dropped
	require.False(t, s.Has(k))

	// MarkFlushed
	put(t, s, k, 30, 10, 1)
	put(t, s, k, 40, 500, 1)
	put(t, s, k, 50, 900, 1)
	closeAll(s)
	require.Equal(t, runs(k, 30, 30, 40, 40, 50, 50), s.Closed(0))
	s.MarkFlushed(r(k, 40, 40), 0)
	require.EqualValues(t, 40, floorOf(s, k))
	s.MarkFlushed(r(k, 30, 30), 0)
	require.EqualValues(t, 40, floorOf(s, k), "a run that is older than the floor does not lower it")
	s.MarkFlushed(r(k, 50, 50), 0)
	require.EqualValues(t, 50, floorOf(s, k))
}

func TestForgetRaisesTheFloorOfEveryStream(t *testing.T) {
	s := open(t)
	a, b, c := Key{"t", 1}, Key{"t", 2}, Key{"u", 3}
	put(t, s, a, 1, 10, 1) // [1..1]
	put(t, s, a, 9, 500, 1)
	s.Seed(b, 50)
	s.Seed(c, 2)
	put(t, s, c, 1, 10, 1) // a file, so that the entry is kept
	s.Forget(20, 0)
	require.EqualValues(t, 20, floorOf(s, a))
	require.EqualValues(t, 50, floorOf(s, b), "a floor that is higher stays")
	require.Equal(t, 20, int(floorOf(s, c)), "even for a stream with no run")
	require.EqualValues(t, 20, floorOf(s, c))
	// a record of a slice that is below what the core has finalized is flushed, whatever stream it is in
	put(t, s, c, 15, 600, 1)
	require.Empty(t, filterKey(snap(s).every(), c), "a record at or below the floor starts no run")
	put(t, s, c, 21, 700, 1)
	require.Equal(t, runs(c, 21, 21), filterKey(snap(s).open, c))
}

func TestAdvanceFreesTheRecordsOfTheRunsItDropped(t *testing.T) {
	s, k, other := buildAdvance(t)
	s.Advance(k, 2, 100) // [1..2] was flushed by someone else
	changed, _, err := s.Compact(99, 0, 10)
	require.NoError(t, err)
	require.Zero(t, changed, "not before the clock of the call plus the retain period")
	changed, more, err := s.Compact(100, 0, 10)
	require.NoError(t, err)
	require.Equal(t, 1, changed)
	require.False(t, more)
	got, err := s.Read(k, all, 0, math.MaxInt64)
	require.NoError(t, err)
	var want = append(append(lines(k, 3, 2), lines(k, 4, 2)...), append(lines(k, 5, 2), lines(k, 6, 2)...)...)
	require.Equal(t, want, got, "the records of the runs that are left are all on disk")
	got, err = s.Read(other, all, 0, math.MaxInt64)
	require.NoError(t, err)
	require.Len(t, got, 12, "and another stream is whole")
	require.Equal(t, diskBytes(t, s), s.Stats().Bytes)
}

// ---------------------------------------------------------------- Forget

func TestForgetDropsTheRunsThatEndAtOrBeforeThrough(t *testing.T) {
	k := Key{"t", 1}
	other := Key{"t", 2}
	build := func(t *testing.T) *Store {
		s := open(t)
		inject(s,
			spec{k, 1, 2, stClosed},
			spec{k, 5, 6, stClosed},
			spec{k, 7, 8, stClosed},
			spec{k, 10, 12, stClosed},
			spec{k, 14, 15, stOpen},
			spec{other, 3, 3, stClosed},
			spec{other, 4, 9, stClosed},
		)
		return s
	}
	cases := []struct {
		through uint64
		closed  []Run
		open    []Run
	}{
		{0, []Run{r(k, 1, 2), r(k, 5, 6), r(k, 7, 8), r(k, 10, 12), r(other, 3, 3), r(other, 4, 9)}, []Run{r(k, 14, 15)}},
		{1, []Run{r(k, 1, 2), r(k, 5, 6), r(k, 7, 8), r(k, 10, 12), r(other, 3, 3), r(other, 4, 9)}, []Run{r(k, 14, 15)}},
		{2, []Run{r(k, 5, 6), r(k, 7, 8), r(k, 10, 12), r(other, 3, 3), r(other, 4, 9)}, []Run{r(k, 14, 15)}},
		{3, []Run{r(k, 5, 6), r(k, 7, 8), r(k, 10, 12), r(other, 4, 9)}, []Run{r(k, 14, 15)}},
		{5, []Run{r(k, 5, 6), r(k, 7, 8), r(k, 10, 12), r(other, 4, 9)}, []Run{r(k, 14, 15)}},
		{6, []Run{r(k, 7, 8), r(k, 10, 12), r(other, 4, 9)}, []Run{r(k, 14, 15)}},
		{7, []Run{r(k, 7, 8), r(k, 10, 12), r(other, 4, 9)}, []Run{r(k, 14, 15)}},
		{8, []Run{r(k, 10, 12), r(other, 4, 9)}, []Run{r(k, 14, 15)}},
		{9, []Run{r(k, 10, 12)}, []Run{r(k, 14, 15)}},
		{11, []Run{r(k, 10, 12)}, []Run{r(k, 14, 15)}},
		{12, nil, []Run{r(k, 14, 15)}},
		{14, nil, []Run{r(k, 14, 15)}},
		{15, nil, nil},
		{1000, nil, nil},
	}
	for _, c := range cases {
		t.Run(fmt.Sprint(c.through), func(t *testing.T) {
			s := build(t)
			s.Forget(c.through, 1)
			sn := snap(s)
			require.Equal(t, c.closed, sn.closed, "closed")
			require.Equal(t, c.open, sn.open, "open")
			require.Equal(t, c.closed, s.Closed(0))
			for _, key := range []Key{k, other} {
				if s.Has(key) { // an entry with nothing left may be dropped, with a file it is not
					require.GreaterOrEqual(t, floorOf(s, key), c.through, "the floor of every stream goes up to through")
				}
			}
			seq, ok := s.FirstUnflushedSeq()
			if len(c.closed)+len(c.open) == 0 {
				require.False(t, ok)
			} else {
				require.True(t, ok)
				first := uint64(math.MaxUint64)
				for _, run := range append(append([]Run(nil), c.closed...), c.open...) {
					first = min(first, run.First)
				}
				require.Equal(t, first, seq)
			}
			// Forget twice with the same number is the same as once, and a smaller number later changes nothing
			s.Forget(c.through, 5)
			s.Forget(c.through/2, 6)
			require.Equal(t, sn, snap(s))
		})
	}
}

func TestARunAfterForgetStartsWhereTheLastOneEnded(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	put(t, s, k, 1, 10, 1)
	put(t, s, k, 2, 20, 1) // open [1..2]
	s.Forget(2, 0)
	require.Empty(t, snap(s).every())
	put(t, s, k, 3, 30, 1) // the same age: it is a new run
	require.Equal(t, []Run{r(k, 3, 3)}, snap(s).open, "the forgotten records are not in the new run")
	end, _ := openEnd(s, k)
	require.EqualValues(t, 130, end, "its age is counted from its own first record")
	run, err := s.ReadRun(r(k, 3, 3))
	require.NoError(t, err)
	require.Equal(t, lines(k, 3, 1), run)
}

// A replica that flushed a run and a replica that did not (another one did) are the same once the core has finalized past it.
func TestForgetMakesAReplicaThatFlushedAndOneThatDidNotTheSame(t *testing.T) {
	mk := func(t *testing.T) *Store {
		s := open(t)
		for _, k := range []Key{{"t", 1}, {"t", 2}, {"u", 3}} {
			put(t, s, k, 1, 10, 2)
			put(t, s, k, 2, 20, 2)
			put(t, s, k, 5, 110, 2)
			put(t, s, k, 6, 210, 2)
		}
		put(t, s, Key{"t", 2}, 9, 310, 1) // a stream with a run still open
		s.CloseExpired(310, yes)          // [1..2], [5..5], [6..6] of every stream are closed; [9..9] is open until 410
		return s
	}
	flushed, idle := mk(t), mk(t)
	require.Equal(t, snap(flushed), snap(idle))
	for _, run := range flushed.Closed(0) {
		flushed.MarkFlushed(run, 100)
	}
	require.Empty(t, flushed.Closed(0))
	require.Len(t, idle.Closed(0), 9)
	require.NotEqual(t, snap(flushed), snap(idle))

	for _, through := range []uint64{6, 7, 8} {
		a, b := mk(t), mk(t)
		for _, run := range a.Closed(0) {
			a.MarkFlushed(run, 100)
		}
		a.Forget(through, 500)
		b.Forget(through, 500)
		require.Equal(t, snap(a), snap(b), "through %d", through)
		require.Equal(t, floors(a), floors(b), "through %d", through)
		require.Empty(t, snap(a).closed)
		require.Empty(t, a.Closed(0))
		require.Equal(t, []Run{r(Key{"t", 2}, 9, 9)}, snap(a).open)
		for _, held := range []uint64{0, 3, 6, 9, 20} {
			require.Equal(t, a.FinalizableThrough(held), b.FinalizableThrough(held), "held %d", held)
		}
		sa, oka := a.FirstUnflushedSeq()
		sb, okb := b.FirstUnflushedSeq()
		require.Equal(t, oka, okb)
		require.Equal(t, sa, sb)
		require.EqualValues(t, 9, sa)
		// and so is the disk, a retain period later
		for _, st := range []*Store{a, b} {
			_, _, err := st.Compact(500+100, 100, 100)
			require.NoError(t, err)
		}
		require.Equal(t, a.Stats(), b.Stats())
		require.Equal(t, diskBytes(t, a), diskBytes(t, b))
	}
}

// ---------------------------------------------------------------- FinalizableThrough

// spec puts a run into the index as it is, to test FinalizableThrough on the runs it is given.
type spec struct {
	k           Key
	first, last uint64
	state       int
}

const (
	stClosed = iota
	stOpen
)

func inject(s *Store, specs ...spec) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sp := range specs {
		fi := s.info(sp.k)
		fi.lastSeq = max(fi.lastSeq, sp.last)
		c := span{sp.first, sp.last}
		switch sp.state {
		case stClosed:
			fi.closed = append(fi.closed, c)
		case stOpen:
			fi.open = openRun{span: c, any: true}
		}
	}
}

func TestFinalizableThrough(t *testing.T) {
	a, b, c := Key{"t", 1}, Key{"t", 2}, Key{"u", 1}
	cases := []struct {
		name string
		runs []spec
		held uint64
		want uint64
	}{
		{"no runs: it is held", nil, 10, 10},
		{"no runs, nothing held", nil, 0, 0},
		{"no runs, a lot held", nil, math.MaxUint64, math.MaxUint64},

		{"an unflushed run starting at s gives s-1", []spec{{a, 5, 7, stClosed}}, 10, 4},
		{"held before an unflushed run", []spec{{a, 5, 7, stClosed}}, 3, 3},
		{"held just before it", []spec{{a, 5, 7, stClosed}}, 4, 4},
		{"held at its first slice", []spec{{a, 5, 7, stClosed}}, 5, 4},
		{"held inside it", []spec{{a, 5, 7, stClosed}}, 6, 4},
		{"held at its last slice", []spec{{a, 5, 7, stClosed}}, 7, 4},
		{"held after it", []spec{{a, 5, 7, stClosed}}, 100, 4},
		{"an unflushed run of one slice", []spec{{a, 5, 5, stClosed}}, 10, 4},
		{"an open run is not flushed", []spec{{a, 5, 6, stOpen}}, 10, 4},
		{"an open run of one slice", []spec{{a, 5, 5, stOpen}}, 5, 4},
		{"an open run after held", []spec{{a, 5, 6, stOpen}}, 4, 4},
		{"an open run after held, far", []spec{{a, 50, 60, stOpen}}, 4, 4},
		{"a closed run after held, far", []spec{{a, 50, 60, stClosed}}, 4, 4},
		{"the oldest of several unflushed runs", []spec{{a, 8, 9, stClosed}, {b, 6, 6, stOpen}, {c, 12, 12, stClosed}}, 20, 5},
		{"the oldest, whatever the order of the streams", []spec{{c, 6, 7, stClosed}, {b, 8, 9, stOpen}, {a, 12, 12, stClosed}}, 20, 5},
		{"the oldest run of a stream with two", []spec{{a, 8, 9, stClosed}, {a, 11, 12, stClosed}, {a, 14, 15, stOpen}}, 20, 7},
		{"the open one is the oldest of its stream's: there is no closed run", []spec{{a, 14, 15, stOpen}, {b, 20, 21, stClosed}}, 30, 13},
		{"held below the oldest of several", []spec{{a, 8, 9, stClosed}, {b, 6, 6, stOpen}}, 2, 2},
		{"held between the oldest and the next", []spec{{a, 8, 9, stClosed}, {b, 6, 6, stOpen}}, 7, 5},
		{"an unflushed run at slice 1", []spec{{a, 1, 4, stClosed}}, 10, 0},
		{"an open run at slice 1", []spec{{a, 1, 1, stOpen}}, 10, 0},
		{"slice 1 and another run later", []spec{{a, 1, 4, stClosed}, {b, 9, 9, stClosed}}, 10, 0},
		{"slice 0, an unflushed run", []spec{{a, 0, 2, stClosed}}, 10, 0},
		{"slice 0, an open run", []spec{{a, 0, 0, stOpen}}, 10, 0},
		{"slice 0, with another run after", []spec{{a, 0, 2, stClosed}, {b, 5, 6, stClosed}}, 10, 0},
		{"nothing is held, an unflushed run", []spec{{a, 5, 7, stClosed}}, 0, 0},
		{"held is 1, the run starts at 3", []spec{{a, 3, 7, stClosed}}, 1, 1},
		{"held is the number before the run", []spec{{a, 11, 14, stClosed}}, 10, 10},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := open(t)
			inject(s, tc.runs...)
			require.EqualValues(t, tc.want, s.FinalizableThrough(tc.held))
			// the order the runs came in does not matter
			s2 := open(t)
			rev := append([]spec(nil), tc.runs...) // the streams in another order, each stream's runs in theirs
			sort.SliceStable(rev, func(i, j int) bool {
				if rev[i].k.Tenant != rev[j].k.Tenant {
					return rev[i].k.Tenant > rev[j].k.Tenant
				}
				return rev[i].k.ID > rev[j].k.ID
			})
			inject(s2, rev...)
			require.EqualValues(t, tc.want, s2.FinalizableThrough(tc.held))
		})
	}
}

// bruteFinalizable is the definition: the highest F at most held with no run that is not flushed and begins at or before F. Zero
// if there is none.
func bruteFinalizable(runs []spec, held uint64) uint64 {
	for f := held; f > 0; f-- {
		ok := true
		for _, r := range runs {
			if r.first <= f {
				ok = false
			}
		}
		if ok {
			return f
		}
	}
	return 0
}

func TestFinalizableThroughIsTheDefinitionOnRandomRuns(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	keys := []Key{{"t", 1}, {"t", 2}, {"t", 3}, {"u", 1}, {"u", 2}}
	nontrivial := 0
	for trial := 0; trial < 3000; trial++ {
		var runs []spec
		for _, k := range keys[:1+rng.Intn(len(keys))] {
			if rng.Intn(4) == 0 {
				continue // a stream with nothing that is not flushed
			}
			// disjoint runs of one stream, in order; the last may be open
			pos := uint64(rng.Intn(30))
			for n := rng.Intn(3); n >= 0; n-- {
				first := pos + uint64(rng.Intn(5))
				last := first + uint64(rng.Intn(6))
				runs = append(runs, spec{k, first, last, stClosed})
				pos = last + 1
			}
			if rng.Intn(3) == 0 {
				runs[len(runs)-1].state = stOpen
			}
		}
		held := uint64(rng.Intn(45))
		s := open(t)
		inject(s, runs...)
		want := bruteFinalizable(runs, held)
		require.EqualValues(t, want, s.FinalizableThrough(held), "trial %d: %+v held %d", trial, runs, held)
		if want > 0 && want < held {
			nontrivial++
		}
	}
	require.Greater(t, nontrivial, 300, "many of the trials cut somewhere between 0 and held")
}

// The same on runs that were cut and flushed by the store itself, thick stream and thin.
func TestFinalizableThroughOnRealRuns(t *testing.T) {
	x, y := Key{"t", 1}, Key{"t", 2}
	size := recordSize(1, es(1, 1, "x"))
	s := openP(t, Params{MaxAge: 100, Window: 1000, TargetBytes: 2 * size}) // a run of x is two records
	for seq := uint64(1); seq <= 6; seq++ {
		require.NoError(t, s.Append(x, seq, 10, es(1, 1, "x")))
	}
	thin := []chunk.Entry{{Ts: 1, Line: ""}} // y has less than a run in the age of its first record
	require.NoError(t, s.Append(y, 2, 10, thin))
	require.NoError(t, s.Append(y, 5, 20, thin))
	require.Equal(t, []Run{r(x, 1, 2), r(x, 3, 4), r(x, 5, 6)}, s.Closed(0))
	require.Equal(t, []Run{r(y, 2, 5)}, snap(s).open)

	for held := uint64(0); held <= 6; held++ {
		require.EqualValues(t, 0, s.FinalizableThrough(held), "x's first run is not flushed: held %d", held)
	}
	// x's runs are flushed, and y's open run, which begins at 2, is what is left
	s.MarkFlushed(r(x, 1, 2), 10)
	require.EqualValues(t, 1, s.FinalizableThrough(6), "y's run begins at 2: only slice 1 is done")
	s.MarkFlushed(r(x, 3, 4), 10)
	s.MarkFlushed(r(x, 5, 6), 10)
	require.EqualValues(t, 1, s.FinalizableThrough(6))
	require.EqualValues(t, 1, s.FinalizableThrough(100))
	require.EqualValues(t, 0, s.FinalizableThrough(0))
	require.Equal(t, 1, s.CloseExpired(110, yes))
	require.EqualValues(t, 1, s.FinalizableThrough(6), "y's run is closed and not flushed")
	flushAll(s, 10)
	for held, f := range map[uint64]uint64{0: 0, 1: 1, 2: 2, 3: 3, 4: 4, 5: 5, 6: 6, 7: 7, 100: 100} {
		require.EqualValues(t, f, s.FinalizableThrough(held), "nothing is left that is not flushed: held %d", held)
	}
	// x moves on: the new run is open and unflushed
	require.NoError(t, s.Append(x, 7, 110, es(1, 1, "x")))
	require.EqualValues(t, 6, s.FinalizableThrough(7))
	require.EqualValues(t, 6, s.FinalizableThrough(100))
	require.EqualValues(t, 4, s.FinalizableThrough(4), "held is before it")

	// the core finalizing changes nothing about what is not flushed
	s.Forget(6, 20)
	require.EqualValues(t, 4, s.FinalizableThrough(4))
	require.EqualValues(t, 6, s.FinalizableThrough(100))
}

// A run that is flushed no longer holds back the slices below it, whichever way it got flushed.
func TestAFlushedRunNoLongerCapsFinalizableThrough(t *testing.T) {
	a, b := Key{"t", 1}, Key{"t", 2}
	build := func() *Store {
		s := open(t)
		put(t, s, a, 3, 10, 1)
		put(t, s, a, 4, 20, 1) // [3..4]
		put(t, s, b, 7, 10, 1)
		put(t, s, b, 8, 120, 1) // [7..7] and [8..8]
		closeAll(s)
		require.Equal(t, runs(a, 3, 4), filterKey(s.Closed(0), a))
		require.Equal(t, runs(b, 7, 7, 8, 8), filterKey(s.Closed(0), b))
		require.EqualValues(t, 2, s.FinalizableThrough(20))
		return s
	}
	s := build()
	s.MarkFlushed(r(a, 3, 4), 0)
	require.EqualValues(t, 6, s.FinalizableThrough(20), "b's [7..7] is the oldest now")
	require.EqualValues(t, 5, s.FinalizableThrough(5))
	s.MarkFlushed(r(b, 7, 7), 0)
	require.EqualValues(t, 7, s.FinalizableThrough(20))
	s.MarkFlushed(r(b, 8, 8), 0)
	require.EqualValues(t, 20, s.FinalizableThrough(20))

	// by Advance, as when another replica flushed
	s = build()
	s.Advance(a, 4, 0)
	s.Advance(b, 7, 0)
	require.EqualValues(t, 7, s.FinalizableThrough(20))
	s.Advance(b, 8, 0)
	require.EqualValues(t, 20, s.FinalizableThrough(20))

	// by Forget, as when the core finalized
	s = build()
	s.Forget(4, 0)
	require.EqualValues(t, 6, s.FinalizableThrough(20))
	s.Forget(8, 0)
	require.EqualValues(t, 20, s.FinalizableThrough(20))
}

// ---------------------------------------------------------------- what the index keeps

// The entry of a stream stays in the index, with its lastSeq, until the core has finalized past it, even when its file is gone:
// it is how a slice that is downloaded again is told from a new one.
func TestAnEntryOutlivesItsFileUntilForgetPassesItsLastSeq(t *testing.T) {
	const retain = 100
	s := open(t)
	x, y := Key{"t", 1}, Key{"t", 2}
	put(t, s, x, 5, 10, 1)
	put(t, s, x, 9, 20, 1) // x: [5..9]
	put(t, s, y, 8, 10, 1)
	put(t, s, y, 12, 20, 1) // y: [8..12], the same age
	closeAll(s)
	s.MarkFlushed(r(x, 5, 9), 1000)
	require.EqualValues(t, 7, s.FinalizableThrough(12), "y's run is not flushed: it begins at 8")

	changed, _, err := s.Compact(1000+retain, retain, 10)
	require.NoError(t, err)
	require.Equal(t, 1, changed)
	require.False(t, hasData(s, x), "x has nothing left on disk")
	require.True(t, s.Has(x), "but the store has not forgotten it")
	require.Equal(t, []ids.StreamID{2}, s.Streams("t"), "a stream without a file is not listed")
	require.Equal(t, 1, s.Stats().Streams)
	require.Equal(t, diskBytes(t, s), s.Stats().Bytes)
	require.Zero(t, candidates(s), "there is nothing more to drop from x")

	// the slice 9 is downloaded again after a failure elsewhere in it: x already reached it, so nothing is appended or cut
	require.NoError(t, s.Append(x, 9, 20, lines(x, 9, 1)))
	require.NoError(t, s.Append(x, 5, 10, lines(x, 5, 1)))
	require.False(t, hasData(s, x), "adds nothing")
	require.Equal(t, []Run{r(y, 8, 12)}, s.Closed(0))
	require.Equal(t, []Run{r(y, 8, 12)}, snap(s).every(), "and x has no run, not even a second run of the lines that were flushed")

	// the core has finalized part of it: x's slice 9 is not yet
	s.Forget(8, 1500)
	require.True(t, s.Has(x))
	require.NoError(t, s.Append(x, 9, 20, lines(x, 9, 1)))
	require.False(t, hasData(s, x))
	require.Equal(t, []Run{r(y, 8, 12)}, snap(s).every())

	// once it has finalized past all of it, nothing of x is left
	s.MarkFlushed(r(y, 8, 12), 2000)
	require.EqualValues(t, 12, s.FinalizableThrough(12))
	s.Forget(9, 2000)
	require.False(t, s.Has(x), "the core has finalized past its last slice")
	require.True(t, s.Has(y), "y has a file, and a last slice that is not finalized")
	s.Forget(12, 2000)
	changed, _, err = s.Compact(2000+retain, retain, 10)
	require.NoError(t, err)
	require.Equal(t, 1, changed)
	require.Zero(t, s.Stats().Streams)
	require.Zero(t, s.Stats().Bytes)
	require.Empty(t, s.Streams("t"))
	require.Zero(t, entries(s), "nothing is kept for a stream that has no file and nothing to say")
	s.mu.RLock()
	require.Empty(t, s.index)
	s.mu.RUnlock()
	require.Zero(t, candidates(s))
}

// What the core has finalized only goes up: a Forget with a lower number that comes late does not make the store forget less, so the
// entry of a stream is dropped as soon as the highest number has passed it.
func TestALateForgetWithALowerNumberDoesNotLowerWhatTheCoreHasFinalized(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	put(t, s, k, 10, 10, 1)
	closeAll(s)
	s.MarkFlushed(r(k, 10, 10), 0)
	s.Forget(20, 0)
	s.Forget(5, 0)
	require.True(t, s.Has(k), "it has a file")
	changed, _, err := s.Compact(0, 0, 10)
	require.NoError(t, err)
	require.Equal(t, 1, changed)
	require.False(t, s.Has(k), "the core has finalized past slice 10, and a Forget of 5 does not say it has not")
	require.Zero(t, entries(s))
}

// An entry that has a run is not dropped, whatever the core has finalized: the run is to be flushed, or dropped by a Forget that
// reaches its end.
func TestAnEntryWithARunIsNotDropped(t *testing.T) {
	s := open(t)
	s.Forget(20, 0)
	op, cl, none := Key{"t", 1}, Key{"t", 2}, Key{"t", 3}
	inject(s, spec{op, 3, 9, stOpen}, spec{cl, 3, 9, stClosed}, spec{none, 3, 9, stClosed})
	s.Forget(5, 0) // the runs go beyond 5
	require.True(t, s.Has(op), "an open run")
	require.True(t, s.Has(cl), "a closed run")
	require.Equal(t, runs(op, 3, 9), snap(s).open)
	require.Equal(t, append(runs(cl, 3, 9), runs(none, 3, 9)...), snap(s).closed)
	s.Forget(9, 0)
	require.False(t, s.Has(op), "a Forget that reaches the end of the run drops it, and then the entry")
	require.False(t, s.Has(cl))
	require.False(t, s.Has(none))
}

// The same, when the stream's lines were flushed by another replica: the worker seeded the stream with the progress, so none of the
// slices that are downloaded again, before or after the file is removed, make a run.
func TestASeededStreamWhoseFileIsGoneIsNotCutTwice(t *testing.T) {
	const retain = 10
	s := open(t)
	k := Key{"t", 1}
	s.Seed(k, 3)
	for seq := uint64(1); seq <= 3; seq++ {
		put(t, s, k, seq, int64(seq)*10, 1)
	}
	put(t, s, k, 4, 40, 1)
	closeAll(s)
	require.Equal(t, runs(k, 4, 4), s.Closed(0))
	s.MarkFlushed(r(k, 4, 4), 100)
	_, _, err := s.Compact(100+retain, retain, 10)
	require.NoError(t, err)
	require.False(t, hasData(s, k))
	require.True(t, s.Has(k))
	// the slices are downloaded again
	for seq := uint64(1); seq <= 4; seq++ {
		put(t, s, k, seq, int64(seq)*10, 1)
	}
	require.False(t, hasData(s, k), "none is appended twice")
	require.Empty(t, snap(s).every())
	require.Empty(t, s.Closed(0))
	require.False(t, s.Unflushed())
	// a new slice is appended, and starts a run
	put(t, s, k, 5, 50, 1)
	require.Equal(t, runs(k, 5, 5), snap(s).open)
}

// An entry that holds a floor is kept until the core has finalized past the floor, so that a record that is appended after the
// seed, and below it, starts no run.
func TestASeededEntryIsKeptUntilTheCoreHasFinalizedPastItsFloor(t *testing.T) {
	s := open(t)
	k, empty := Key{"t", 1}, Key{"t", 2}
	s.Seed(k, 50)
	s.Seed(empty, 0)
	require.True(t, s.Has(k) && s.Has(empty))
	s.Forget(10, 0)
	require.True(t, s.Has(k), "the floor 50 has not been passed")
	require.False(t, s.Has(empty), "nothing in it that the core has not passed")
	put(t, s, k, 20, 10, 1)
	require.Empty(t, snap(s).every(), "20 is below the floor")
	s.Forget(49, 0)
	require.True(t, s.Has(k))
	s.Forget(50, 0)
	require.True(t, s.Has(k), "there is a file on disk")
	changed, _, err := s.Compact(0, 0, 10)
	require.NoError(t, err)
	require.Equal(t, 1, changed)
	require.False(t, s.Has(k), "the file is gone, and the core has passed both the last slice and the floor")
	require.Zero(t, entries(s))

	// without a file it is dropped at once
	s.Seed(k, 60)
	s.Forget(59, 0)
	require.True(t, s.Has(k))
	s.Forget(60, 0)
	require.False(t, s.Has(k))
}

// Records of a stream that are all below its floor are on disk in no run. They are given back like the others, once the core has
// finalized past them: the stream does not stay in the index with a file nothing will ever free.
func TestRecordsInNoRunAreFreedWhenTheCoreFinalizesPastThem(t *testing.T) {
	const retain = 100
	s := open(t)
	k := Key{"t", 1}
	s.Seed(k, 10)
	put(t, s, k, 3, 10, 2)
	put(t, s, k, 10, 10, 2)
	require.Equal(t, 1, s.Stats().Streams)
	require.Empty(t, snap(s).every())
	changed, _, err := s.Compact(farFuture, 0, 10)
	require.NoError(t, err)
	require.Zero(t, changed, "nothing says they are free yet")

	s.Forget(10, 500)
	changed, _, err = s.Compact(500+retain-1, retain, 10)
	require.NoError(t, err)
	require.Zero(t, changed, "the retain period counts from the clock of the call")
	changed, _, err = s.Compact(500+retain, retain, 10)
	require.NoError(t, err)
	require.Equal(t, 1, changed)
	require.False(t, hasData(s, k))
	require.Zero(t, s.Stats().Bytes)
	require.False(t, s.Has(k))
	require.Zero(t, entries(s))
}

// A stream that has records in no run, and later ones in a run, frees the first ones when the run is flushed, from the clock then.
func TestMarkFlushedFreesTheRecordsBeforeTheRun(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	s.Seed(k, 4)
	put(t, s, k, 2, 10, 1)
	put(t, s, k, 5, 20, 1)
	closeAll(s)
	changed, _, err := s.Compact(farFuture, 0, 10)
	require.NoError(t, err)
	require.Zero(t, changed, "the run is not flushed, and the records before it are not asked about")
	s.MarkFlushed(r(k, 5, 5), 70)
	changed, _, err = s.Compact(70, 0, 10)
	require.NoError(t, err)
	require.Equal(t, 1, changed)
	require.False(t, hasData(s, k))
}

// A store of many streams must not scan all of its candidates for each file it compacts: Compact looks at them once, visits the due
// streams in the order of tenant and ID, at most maxFiles of them, and says that more are due when it did not get to all.
func TestCompactVisitsDueStreamsInOrderInOneLook(t *testing.T) {
	s := open(t)
	const streams = 40
	for i := 1; i <= streams; i++ {
		k := Key{"t", ids.StreamID(streams + 1 - i)} // made in the opposite order of the IDs
		put(t, s, k, uint64(i), 10, 1)
		s.Advance(k, uint64(i), 100) // its record was flushed by someone else
	}
	due, more := s.dueKeys(100, 0, 15)
	require.True(t, more)
	require.Len(t, due, 15)
	for i := 1; i < len(due); i++ {
		require.Less(t, due[i-1].ID, due[i].ID)
	}
	require.EqualValues(t, 1, due[0].ID)
	changed, more, err := s.Compact(100, 0, 15)
	require.NoError(t, err)
	require.Equal(t, 15, changed)
	require.True(t, more)
	for more {
		_, more, err = s.Compact(100, 0, 15)
		require.NoError(t, err)
	}
	due, more = s.dueKeys(100, 0, 15)
	require.Empty(t, due)
	require.False(t, more)
}

// BenchmarkCompactWithManyStreams is the cost of a sync that finds nothing due in a store of 200k streams that all have free records
// waiting for their retain period.
func BenchmarkCompactWithManyStreams(b *testing.B) {
	s, err := Open(filepath.Join(b.TempDir(), "store"), small)
	require.NoError(b, err)
	for i := 1; i <= 200_000; i++ {
		k := Key{"t", ids.StreamID(i)}
		s.Seed(k, 0)
		s.mu.Lock()
		fi := s.index["t"][k.ID]
		fi.freeThrough, fi.freeAt = 5, 1000
		s.candidates[k] = struct{}{}
		s.mu.Unlock()
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := s.Compact(1000, 1000, 1000); err != nil {
			b.Fatal(err)
		}
	}
}
