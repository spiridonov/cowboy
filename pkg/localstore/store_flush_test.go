package localstore

import (
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/ids"
)

// ---------------------------------------------------------------- a world of slices

type wrec struct {
	k  Key
	es []chunk.Entry
}

type wslice struct {
	seq  uint64
	at   int64
	recs []wrec
}

// world is a sequence of slices as the core adopts them: numbered 1, 2, 3, ..., each with the clock of the core at the moment it
// was adopted, which never goes back.
type world struct {
	p      Params
	slices []wslice
}

// genWorld makes n slices of lines of a few streams: three that are in nearly every slice and fill a run with a few of them, some
// in between, and many that are in a slice now and then and never fill one, so that only the age of the run, the end of its window
// or the clock can close their runs.
func genWorld(rng *rand.Rand, p Params, n int) *world { return genMixedWorld(rng, p, n, 3, 6, 14) }

// genMixedWorld is genWorld with the number of streams of each kind given.
func genMixedWorld(rng *rand.Rand, p Params, n, thick, medium, thin int) *world {
	tenants := []string{"acme", "globex", "initech"}
	type stream struct {
		k                Key
		prob             float64
		maxLines, maxLen int
	}
	var streams []stream
	add := func(count int, prob float64, maxLines, maxLen int) {
		for i := 0; i < count; i++ {
			k := Key{tenants[rng.Intn(len(tenants))], ids.StreamID(rng.Uint64())}
			streams = append(streams, stream{k, prob, maxLines, maxLen})
		}
	}
	add(thick, 0.9, 8, 200)
	add(medium, 0.35, 4, 80)
	add(thin, 0.05, 2, 30)

	span := p.scale()
	w := &world{p: p}
	at := 1_700_000_000_000_000_000 + rng.Int63n(7*span)
	for i := 1; i <= n; i++ {
		switch x := rng.Float64(); {
		case x < 0.15: // another slice at the same clock
		case x < 0.97:
			at += 1 + rng.Int63n(span/4)
		default: // quiet for a few ages
			at += span*(1+rng.Int63n(3)) + rng.Int63n(span)
		}
		sl := wslice{seq: uint64(i), at: at}
		for _, st := range streams {
			if rng.Float64() >= st.prob {
				continue
			}
			es := make([]chunk.Entry, 1+rng.Intn(st.maxLines))
			for j := range es {
				es[j] = chunk.Entry{
					Ts:   at - rng.Int63n(span),
					Line: fmt.Sprintf("%s/%d s%d #%d %s", st.k.Tenant, st.k.ID, i, j, strings.Repeat("x", rng.Intn(st.maxLen))),
				}
			}
			sl.recs = append(sl.recs, wrec{st.k, es})
		}
		w.slices = append(w.slices, sl)
	}
	return w
}

// step is one look of a replica: the clock it reads from the core, and the slices it holds then, which are a prefix of what the
// core lists. The clock may be ahead of them. part says which records of the next slice are in the store already: a slice that is
// being downloaded has some of its streams written, and a failed one is downloaded again from the start.
type step struct {
	clock int64
	held  uint64
	part  []int
}

// genSteps makes a random timeline of looks, with a clock that never goes back, a replica that is behind it by a random number of
// slices, and ticks in between. The last look is far in the future, with all the slices held.
func genSteps(rng *rand.Rand, w *world) []step {
	n := len(w.slices)
	span := w.p.scale()
	last := w.slices[n-1].at
	clock := w.slices[0].at
	held := 0
	var steps []step
	for {
		listed := sort.Search(n, func(i int) bool { return w.slices[i].at > clock }) // adopted at or before the clock
		if listed > held {
			if rng.Intn(2) == 0 {
				held = listed
			} else {
				held += rng.Intn(listed - held + 1)
			}
		}
		st := step{clock: clock, held: uint64(held)}
		if held < n && w.slices[held].at <= clock { // the next slice is listed, and the replica is downloading it
			for ix := range w.slices[held].recs {
				if rng.Intn(3) == 0 {
					st.part = append(st.part, ix)
				}
			}
		}
		steps = append(steps, st)
		if held == n && clock > last+3*span {
			break
		}
		clock += 1 + rng.Int63n(span/3)
	}
	return append(steps, step{clock: farFuture, held: uint64(n)})
}

// covered is the replica's answer to CloseExpired when it holds the slices up to held: whether every slice that was adopted before
// end is among them.
func (w *world) covered(held uint64) func(end int64) bool {
	return func(end int64) bool {
		before := sort.Search(len(w.slices), func(i int) bool { return w.slices[i].at >= end })
		return uint64(before) <= held
	}
}

// scale is the length of time the slices of a world are spread over, in units of: the shorter of MaxAge and Window, so that a run
// is a few slices long and a window is a few runs long.
func (p Params) scale() int64 { return int64(min(p.MaxAge, p.Window)) }

// play feeds a store the looks of a replica: it appends the slices it holds, those after from, and then closes the runs that are
// over. It returns how many runs the clock closed, and calls hook after each look. A slice that is only partly there when a look is
// made (step.part) is appended again whole later: what is there already is not appended twice. If seed is not nil, the store is
// seeded with seed(k) before the first record of a stream it has no entry for, as the worker does.
func (w *world) play(t *testing.T, s *Store, steps []step, from uint64, seed func(Key) uint64, hook func(j int)) int {
	t.Helper()
	appended, closed := uint64(0), 0
	appendRec := func(k Key, seq uint64, at int64, es []chunk.Entry) {
		if seed != nil && !s.Has(k) {
			s.Seed(k, seed(k))
		}
		require.NoError(t, s.Append(k, seq, at, es))
	}
	for j, st := range steps {
		for appended < st.held {
			sl := w.slices[appended]
			appended++
			if sl.seq <= from {
				continue
			}
			for _, wr := range sl.recs {
				appendRec(wr.k, sl.seq, sl.at, wr.es)
			}
		}
		if next := w.slices[min(st.held, uint64(len(w.slices)-1))]; len(st.part) > 0 && next.seq > from {
			for _, ix := range st.part { // some of the streams of a slice that is not held yet
				appendRec(next.recs[ix].k, next.seq, next.at, next.recs[ix].es)
			}
		}
		closed += s.CloseExpired(st.clock, w.covered(st.held))
		if hook != nil {
			hook(j)
		}
	}
	return closed
}

// ---------------------------------------------------------------- compaction on the replicated clock

// candidates is how many streams are waiting to have records dropped.
func candidates(s *Store) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.candidates)
}

func TestCompactWaitsForTheRetainPeriodOnTheReplicatedClock(t *testing.T) {
	const retain = 5000
	s := open(t)
	k := Key{"t", 1}
	put(t, s, k, 1, 10, 2)
	put(t, s, k, 2, 20, 2)
	put(t, s, k, 3, 150, 2) // after the end of [1..2]: it is closed
	require.Equal(t, []Run{r(k, 1, 2)}, s.Closed(0))
	s.MarkFlushed(r(k, 1, 2), 1000) // the clock of the core when the chunks were registered
	counted := func(seq uint64) bool { return seq > 2 }
	readCounted, err := s.Read(k, counted, 0, math.MaxInt64)
	require.NoError(t, err)
	require.Equal(t, lines(k, 3, 2), readCounted)

	// Not before the retain period has passed on the clock of the core, whatever the time of the machine is: a clock of 1000
	// is a long time before now.
	for _, clock := range []int64{math.MinInt64 / 2, -5, 0, 999, 1000, 1000 + retain - 1} {
		changed, more, err := s.Compact(clock, retain, 10)
		require.NoError(t, err)
		require.Zero(t, changed, "clock %d", clock)
		require.False(t, more, "clock %d", clock)
	}
	all2, err := s.Read(k, all, 0, math.MaxInt64)
	require.NoError(t, err)
	require.Len(t, all2, 4+2, "the flushed records are still there for the readers of the Indexer")

	changed, more, err := s.Compact(1000+retain, retain, 10)
	require.NoError(t, err)
	require.Equal(t, 1, changed)
	require.False(t, more)
	after, err := s.Read(k, all, 0, math.MaxInt64)
	require.NoError(t, err)
	require.Equal(t, lines(k, 3, 2), after, "only the record of the open run is left")
	again, err := s.Read(k, counted, 0, math.MaxInt64)
	require.NoError(t, err)
	require.Equal(t, readCounted, again, "what counted is read the same before and after")
	require.Equal(t, s.Stats().Bytes, diskBytes(t, s))
	require.Zero(t, candidates(s), "nothing more is free")

	// a second flush restarts the wait of everything that is free
	put(t, s, k, 4, 250, 2) // closes [3..3]
	require.Equal(t, []Run{r(k, 3, 3)}, s.Closed(0))
	s.MarkFlushed(r(k, 3, 3), 3000)
	for _, clock := range []int64{1000 + retain, 3000 + retain - 1} {
		changed, _, err := s.Compact(clock, retain, 10)
		require.NoError(t, err)
		require.Zero(t, changed, "clock %d", clock)
	}
	changed, _, err = s.Compact(3000+retain, retain, 10)
	require.NoError(t, err)
	require.Equal(t, 1, changed)
	after, err = s.Read(k, all, 0, math.MaxInt64)
	require.NoError(t, err)
	require.Equal(t, lines(k, 4, 2), after)

	// nothing more is due, and the open run is not touched, whatever the clock
	changed, more, err = s.Compact(farFuture, 0, 10)
	require.NoError(t, err)
	require.Zero(t, changed)
	require.False(t, more)
	require.Equal(t, []Run{r(k, 4, 4)}, snap(s).open)
}

func TestCompactNeverDropsARecordOfARunThatIsNotFlushed(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	put(t, s, k, 1, 10, 1)
	put(t, s, k, 2, 20, 1) // [1..2]
	put(t, s, k, 3, 110, 1)
	put(t, s, k, 4, 120, 1) // [3..4]
	put(t, s, k, 5, 210, 1) // [5..5], open
	require.Equal(t, []Run{r(k, 1, 2), r(k, 3, 4)}, s.Closed(0))
	readAll := func() []chunk.Entry {
		got, err := s.Read(k, all, 0, math.MaxInt64)
		require.NoError(t, err)
		return got
	}
	full := append(append(lines(k, 1, 1), lines(k, 2, 1)...), append(append(lines(k, 3, 1), lines(k, 4, 1)...), lines(k, 5, 1)...)...)
	compact := func() int {
		changed, _, err := s.Compact(farFuture, 0, 10)
		require.NoError(t, err)
		return changed
	}

	// a later run flushed first (another worker thread), while the earlier one is not: nothing is free
	s.MarkFlushed(r(k, 3, 4), 100)
	require.Zero(t, compact())
	require.Equal(t, full, readAll())

	// the earlier one flushed: it is free, and so is the later one, up to the open run
	s.MarkFlushed(r(k, 1, 2), 100)
	require.Equal(t, 1, compact())
	require.Equal(t, lines(k, 5, 1), readAll(), "only the record of the open run is left")
	require.Zero(t, compact())
	require.Equal(t, lines(k, 5, 1), readAll())

	// the open run is dropped only when the core says it is finalized, and then the file is gone
	s.Forget(5, 200)
	require.Equal(t, 1, compact())
	require.Empty(t, readAll())
	require.False(t, exists(t, s.path(k)))
	require.Zero(t, s.Stats().Bytes)
}

func TestCompactAfterTheCoreFinalizedARunThatAnotherReplicaFlushed(t *testing.T) {
	const retain = 1000
	s := open(t)
	k := Key{"t", 1}
	put(t, s, k, 1, 10, 1)
	put(t, s, k, 2, 20, 1)
	put(t, s, k, 3, 110, 1)
	put(t, s, k, 4, 120, 1)
	closeAll(s)
	require.Equal(t, []Run{r(k, 1, 2), r(k, 3, 4)}, s.Closed(0))
	s.Forget(2, 700) // the core finalized past [1..2]: someone else flushed it
	require.Equal(t, []Run{r(k, 3, 4)}, s.Closed(0))

	changed, _, err := s.Compact(700+retain-1, retain, 10)
	require.NoError(t, err)
	require.Zero(t, changed)
	changed, _, err = s.Compact(700+retain, retain, 10)
	require.NoError(t, err)
	require.Equal(t, 1, changed)
	got, err := s.Read(k, all, 0, math.MaxInt64)
	require.NoError(t, err)
	require.Equal(t, append(lines(k, 3, 1), lines(k, 4, 1)...), got, "the run that is still to be flushed is whole")
	run, err := s.ReadRun(r(k, 3, 4))
	require.NoError(t, err)
	require.Equal(t, got, run)
}

func TestCompactIsBoundedByMaxFilesAndSaysWhetherMoreAreDue(t *testing.T) {
	s := open(t)
	keys := []Key{{"b", 2}, {"a", 3}, {"a", 1}, {"b", 1}, {"a", 2}}
	for i, k := range keys {
		put(t, s, k, uint64(i+1), 10, 1)
	}
	closeAll(s)
	flushAll(s, 100)
	require.Equal(t, 5, s.Stats().Streams)
	sorted := []Key{{"a", 1}, {"a", 2}, {"a", 3}, {"b", 1}, {"b", 2}}

	changed, more, err := s.Compact(0, 1000, 100)
	require.NoError(t, err)
	require.Zero(t, changed)
	require.False(t, more, "not due yet")
	changed, more, err = s.Compact(1100, 1000, 0)
	require.NoError(t, err)
	require.Zero(t, changed, "a round of no files")
	require.True(t, more)

	for i, want := range []struct {
		changed int
		more    bool
	}{{2, true}, {2, true}, {1, false}, {0, false}} {
		changed, more, err := s.Compact(1100, 1000, 2)
		require.NoError(t, err)
		require.Equal(t, want.changed, changed, "call %d", i)
		require.Equal(t, want.more, more, "call %d", i)
		// by tenant and stream, the same in every run
		for j, k := range sorted {
			require.Equal(t, j >= min(2*(i+1), 5), exists(t, s.path(k)), "call %d, %v", i, k)
		}
	}
	require.Zero(t, s.Stats().Streams)
	require.Zero(t, s.Stats().Bytes)

	// exactly as many are due as a call may do: nothing is left to do
	for _, k := range sorted[:2] {
		put(t, s, k, 10, 10, 1)
	}
	closeAll(s)
	flushAll(s, 100)
	changed, more, err = s.Compact(1100, 1000, 2)
	require.NoError(t, err)
	require.Equal(t, 2, changed)
	require.False(t, more)
}

func TestCompactRemovesWhatIsFreeAndKeepsTheRest(t *testing.T) {
	s := open(t)
	a, b, c := Key{"t", 1}, Key{"t", 2}, Key{"u", 3}
	put(t, s, a, 1, 10, 10)
	put(t, s, a, 2, 110, 10) // a: [1..1] and [2..2]
	put(t, s, b, 1, 10, 10)  // b: [1..1]
	put(t, s, c, 2, 110, 10) // c: [2..2]
	require.Equal(t, 3, closeAll(s))
	before := s.Stats()
	require.Equal(t, 3, before.Streams)
	s.MarkFlushed(r(a, 1, 1), 100)
	s.MarkFlushed(r(b, 1, 1), 100)

	changed, more, err := s.Compact(100, 0, 100)
	require.NoError(t, err)
	require.False(t, more)
	require.Equal(t, 2, changed, "a was rewritten, b was removed, c had nothing free")
	require.Zero(t, candidates(s))
	got, err := s.Read(a, all, 0, 1<<62)
	require.NoError(t, err)
	require.Equal(t, lines(a, 2, 10), got)
	got, err = s.Read(b, all, 0, 1<<62)
	require.NoError(t, err)
	require.Empty(t, got)
	require.False(t, exists(t, s.path(b)), "a file with no record left is removed")
	got, err = s.Read(c, all, 0, 1<<62)
	require.NoError(t, err)
	require.Equal(t, lines(c, 2, 10), got)
	require.Equal(t, []ids.StreamID{1}, s.Streams("t"), "b has no file")
	require.Equal(t, 2, s.Stats().Streams)
	require.Equal(t, diskBytes(t, s), s.Stats().Bytes, "the byte count follows the files")
	require.Less(t, s.Stats().Bytes, before.Bytes)

	// appending after a compaction works, and a second pass finds nothing to do
	put(t, s, a, 3, 120, 2)
	changed, _, err = s.Compact(farFuture, 0, 100)
	require.NoError(t, err)
	require.Zero(t, changed)
	got, err = s.Read(a, all, 0, 1<<62)
	require.NoError(t, err)
	require.Equal(t, append(lines(a, 2, 10), lines(a, 3, 2)...), got)
	require.Equal(t, diskBytes(t, s), s.Stats().Bytes)
	require.Equal(t, []Run{r(a, 3, 3)}, snap(s).open, "and the new record starts a run of its own")
}

// A stream whose free records are not on disk any more (they were removed with its file, or never were) is not rewritten, and is
// not asked about again.
func TestCompactWithNothingOnDiskToDropChangesNothing(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	put(t, s, k, 10, 10, 2)
	before := append([]byte(nil), fileBytes(t, s, k)...)
	s.mu.Lock() // the core finalized slices 1..5, which this stream never had
	fi := s.index[k.Tenant][k.ID]
	fi.freeThrough, fi.freeAt = 5, 0
	s.candidates[k] = struct{}{}
	s.mu.Unlock()
	require.Equal(t, 1, candidates(s))

	changed, more, err := s.Compact(0, 0, 10)
	require.NoError(t, err)
	require.Zero(t, changed)
	require.False(t, more)
	require.Zero(t, candidates(s))
	require.Equal(t, before, fileBytes(t, s, k))
	require.Equal(t, []Run{r(k, 10, 10)}, snap(s).open)
}

func TestCompactDropsATornTail(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	put(t, s, k, 1, 10, 2)
	put(t, s, k, 2, 110, 2)
	put(t, s, k, 3, 210, 2)
	closeAll(s)
	s.MarkFlushed(r(k, 1, 1), 0)
	p := s.path(k)
	full, err := os.ReadFile(p)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(p, full[:len(full)-3], 0o600)) // record 3 is cut short
	changed, _, err := s.Compact(0, 0, 10)
	require.NoError(t, err)
	require.Equal(t, 1, changed)
	got, err := s.Read(k, all, 0, 1<<62)
	require.NoError(t, err)
	require.Equal(t, lines(k, 2, 2), got)
	put(t, s, k, 4, 310, 1) // and the file can be appended to again
	got, err = s.Read(k, all, 0, 1<<62)
	require.NoError(t, err)
	require.Equal(t, append(lines(k, 2, 2), lines(k, 4, 1)...), got)
}

// ---------------------------------------------------------------- reopening

func TestReopenClearsTheDerivedStateAndTheSameSlicesBuildTheSameRuns(t *testing.T) {
	p := Params{MaxAge: 40 * time.Millisecond, Window: 170 * time.Millisecond, TargetBytes: 1500}
	w := genWorld(rand.New(rand.NewSource(5)), p, 60)
	dir := filepath.Join(t.TempDir(), "store")
	steps := genSteps(rand.New(rand.NewSource(6)), w)

	s, err := Open(dir, p)
	require.NoError(t, err)
	w.play(t, s, steps, 0, nil, nil)
	want := snap(s)
	require.NotEmpty(t, want.closed)
	wantStats := s.Stats()
	// state of every kind: flushed, forgotten, compacted
	for i, run := range s.Closed(0) {
		if i%2 == 0 {
			s.MarkFlushed(run, 100)
		}
	}
	s.Forget(w.slices[len(w.slices)/3].seq, 200)
	_, _, err = s.Compact(farFuture, 0, 100000)
	require.NoError(t, err)
	k := w.allKeys()[0]

	s2, err := Open(dir, p)
	require.NoError(t, err)
	require.Zero(t, diskBytes(t, s2))
	require.Equal(t, Stats{}, s2.Stats())
	require.Empty(t, s2.Streams(k.Tenant))
	require.Empty(t, s2.Closed(0))
	require.Equal(t, snapshot{}, snap(s2))
	require.False(t, s2.Unflushed())
	require.EqualValues(t, 99, s2.FinalizableThrough(99))
	got, err := s2.Read(k, all, 0, math.MaxInt64)
	require.NoError(t, err)
	require.Empty(t, got)

	// the slices come again: the same runs, nothing taken for a record that was there before
	w.play(t, s2, steps, 0, nil, nil)
	require.Equal(t, want, snap(s2))
	require.Equal(t, wantStats, s2.Stats())
	runs, content := finalRuns(t, s2)
	for i, run := range runs {
		require.Equal(t, refLines(w, run), content[i])
	}
}

// ---------------------------------------------------------------- concurrency

func TestConcurrentAppendReadFlushAndCompact(t *testing.T) {
	s := openP(t, Params{MaxAge: 1000, Window: 5000, TargetBytes: 600})
	const streams, rounds = 8, 100
	var clock atomic.Int64
	advance := func(to int64) {
		for {
			c := clock.Load()
			if to <= c || clock.CompareAndSwap(c, to) {
				return
			}
		}
	}
	key := func(st int) Key { return Key{"t", ids.StreamID(st)} }

	var wg sync.WaitGroup
	for st := 0; st < streams; st++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r := 1; r <= rounds; r++ {
				at := int64(r) * 100
				es := []chunk.Entry{{Ts: at, Line: strconv.Itoa(r) + ":a"}, {Ts: at + 1, Line: strconv.Itoa(r) + ":b"}}
				if err := s.Append(key(st), uint64(r), at, es); err != nil {
					t.Error(err)
					return
				}
				advance(at)
			}
		}()
	}
	stop := make(chan struct{})
	var bg sync.WaitGroup
	bg.Add(2)
	go func() { // reader: what it sees of a stream is a run of consecutive records, as appends and compactions come and go
		defer bg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			for st := 0; st < streams; st++ {
				got, err := s.Read(key(st), nil, 0, math.MaxInt64)
				if err != nil {
					t.Error(err)
					return
				}
				prev := -1
				for _, e := range got {
					n, err := strconv.Atoi(strings.SplitN(e.Line, ":", 2)[0])
					if err != nil || (prev >= 0 && n != prev && n != prev+1) {
						t.Errorf("stream %d: record %d after %d: a record is missing in the middle", st, n, prev)
						return
					}
					prev = n
				}
			}
			s.Closed(3)
			s.Streams("t")
			s.Stats()
			s.FirstUnflushedSeq()
		}
	}()
	go func() { // the flush and the sync
		defer bg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			c := clock.Load()
			s.CloseExpired(c, yes)
			for _, run := range s.Closed(5) {
				s.MarkFlushed(run, c)
			}
			s.Forget(s.FinalizableThrough(rounds)/2, c)
			if _, _, err := s.Compact(c, 0, 3); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	wg.Wait()
	close(stop)
	bg.Wait()

	// drained: everything is flushed, the core has finalized it, and compaction removes all
	closeAll(s)
	flushAll(s, clock.Load())
	require.EqualValues(t, rounds, s.FinalizableThrough(rounds))
	s.Forget(rounds, clock.Load())
	for {
		_, more, err := s.Compact(farFuture, 0, 100)
		require.NoError(t, err)
		if !more {
			break
		}
	}
	require.Zero(t, s.Stats().Streams)
	require.Zero(t, s.Stats().Bytes)
	require.Zero(t, diskBytes(t, s))
	require.False(t, s.Unflushed())
}
