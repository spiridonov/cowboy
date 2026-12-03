package localstore

import (
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/ids"
)

// small has a run that ends 100 ns after its first record, or at the end of its window of 1000 ns ([0,1000), [1000,2000), ...),
// whichever comes first, and no size cut, so a test can read its numbers off the page.
var small = Params{MaxAge: 100, Window: 1000, TargetBytes: 1 << 40}

// farFuture is a clock that is past the end of every run.
const farFuture = math.MaxInt64

func openP(t *testing.T, p Params) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "store"), p)
	require.NoError(t, err)
	return s
}

func open(t *testing.T) *Store { return openP(t, small) }

func es(from int64, n int, tag string) []chunk.Entry {
	out := make([]chunk.Entry, n)
	for i := range out {
		out[i] = chunk.Entry{Ts: from + int64(i), Line: fmt.Sprintf("%s-%d", tag, i)}
	}
	return out
}

// lines is the content of the record of a stream in a slice: its text names both, so a run's lines tell which records it holds.
func lines(k Key, seq uint64, n int) []chunk.Entry {
	return es(int64(seq)*1000, n, fmt.Sprintf("%s/%d/s%d", k.Tenant, k.ID, seq))
}

// put appends a record of n lines to a stream.
func put(t *testing.T, s *Store, k Key, seq uint64, at int64, n int) {
	t.Helper()
	require.NoError(t, s.Append(k, seq, at, lines(k, seq, n)))
}

func all(uint64) bool                 { return true }
func yes(int64) bool                  { return true }
func no(int64) bool                   { return false }
func r(k Key, first, last uint64) Run { return Run{Key: k, First: first, Last: last} }

// runs lists runs of one stream from pairs of first and last slice: runs(k, 1, 2, 5, 5) is [1..2] and [5..5].
func runs(k Key, firstLast ...uint64) []Run {
	var out []Run
	for i := 0; i < len(firstLast); i += 2 {
		out = append(out, r(k, firstLast[i], firstLast[i+1]))
	}
	return out
}

// closeAll closes every open run, as a clock far ahead of the slices does when the replica holds all of them.
func closeAll(s *Store) int { return s.CloseExpired(farFuture, yes) }

// flushAll marks every closed run flushed.
func flushAll(s *Store, clock int64) {
	for _, run := range s.Closed(0) {
		s.MarkFlushed(run, clock)
	}
}

func sortRuns(rs []Run) {
	sort.Slice(rs, func(i, j int) bool {
		a, b := rs[i], rs[j]
		if a.Key.Tenant != b.Key.Tenant {
			return a.Key.Tenant < b.Key.Tenant
		}
		if a.Key.ID != b.Key.ID {
			return a.Key.ID < b.Key.ID
		}
		return a.First < b.First
	})
}

// snapshot is every run of a store, by state, each in the order of tenant, stream and first slice. It reads the store's index
// directly, which the public methods do not show as a whole.
type snapshot struct{ open, closed []Run }

func snap(s *Store) snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var sn snapshot
	for tenant, m := range s.index {
		for id, fi := range m {
			k := Key{tenant, id}
			if fi.open.any {
				sn.open = append(sn.open, Run{k, fi.open.first, fi.open.last})
			}
			for _, c := range fi.closed {
				sn.closed = append(sn.closed, Run{k, c.first, c.last})
			}
		}
	}
	sortRuns(sn.open)
	sortRuns(sn.closed)
	return sn
}

// every is the runs of both states together.
func (sn snapshot) every() []Run {
	var out []Run
	out = append(out, sn.open...)
	out = append(out, sn.closed...)
	sortRuns(out)
	return out
}

// floorOf is the floor of a stream, 0 if the store has no entry for it.
func floorOf(s *Store, k Key) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if fi := s.index[k.Tenant][k.ID]; fi != nil {
		return fi.floor
	}
	return 0
}

// floors is the floor of every stream the store has an entry for.
func floors(s *Store) map[Key]uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := map[Key]uint64{}
	for tenant, m := range s.index {
		for id, fi := range m {
			out[Key{tenant, id}] = fi.floor
		}
	}
	return out
}

// openEnd is the end time of the open run of a stream, if there is one.
func openEnd(s *Store, k Key) (int64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if fi := s.index[k.Tenant][k.ID]; fi != nil && fi.open.any {
		return fi.open.end, true
	}
	return 0, false
}

// entries is how many streams the store has an entry for.
func entries(s *Store) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := 0
	for _, m := range s.index {
		n += len(m)
	}
	return n
}

func fileBytes(t *testing.T, s *Store, k Key) []byte {
	t.Helper()
	b, err := os.ReadFile(s.path(k))
	require.NoError(t, err)
	return b
}

// diskBytes is the size of all the files under the store's directory.
func diskBytes(t *testing.T, s *Store) int64 {
	t.Helper()
	var n int64
	require.NoError(t, filepath.Walk(s.Dir(), func(p string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			n += info.Size()
		}
		return err
	}))
	return n
}

func exists(t *testing.T, p string) bool {
	t.Helper()
	_, err := os.Stat(p)
	if err == nil {
		return true
	}
	require.True(t, os.IsNotExist(err), err)
	return false
}

func recSize(k Key, seq uint64, n int) int64 { return int64(len(encode(seq, lines(k, seq, n)))) }

// ---------------------------------------------------------------- reading and writing records

func TestAppendAndReadBack(t *testing.T) {
	s := open(t)
	k := Key{"tenant", 42}
	require.NoError(t, s.Append(k, 1, 0, es(100, 3, "a")))
	require.NoError(t, s.Append(k, 2, 0, es(200, 2, "b")))
	got, err := s.Read(k, all, 0, 1<<62)
	require.NoError(t, err)
	require.Equal(t, append(es(100, 3, "a"), es(200, 2, "b")...), got, "in the order they were appended")

	// negative and wide timestamps survive the delta encoding
	odd := []chunk.Entry{{Ts: -5, Line: "neg"}, {Ts: 1 << 60, Line: "big"}, {Ts: 7, Line: ""}}
	require.NoError(t, s.Append(k, 3, 0, odd))
	got, err = s.Read(k, func(seq uint64) bool { return seq == 3 }, -1<<62, 1<<62)
	require.NoError(t, err)
	require.Equal(t, odd, got)

	got, err = s.Read(Key{"tenant", 43}, all, 0, 1<<62)
	require.NoError(t, err)
	require.Empty(t, got, "a stream without a file has no lines")

	before := snap(s)
	require.NoError(t, s.Append(k, 4, 1_000_000, nil), "appending nothing is a no-op")
	require.Equal(t, before, snap(s), "and it starts no run, and closes none, though it is long after the open one")
	require.NoError(t, s.Append(Key{"tenant", 44}, 4, 0, []chunk.Entry{}))
	require.False(t, s.Has(Key{"tenant", 44}), "and makes no entry")
	got, err = s.Read(k, nil, -1<<62, 1<<62)
	require.NoError(t, err)
	require.Len(t, got, 3+2+3, "a nil keep keeps every record")
}

func TestReadFiltersBySliceAndTime(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	require.NoError(t, s.Append(k, 1, 0, es(100, 10, "a")))
	require.NoError(t, s.Append(k, 2, 0, es(200, 10, "b")))
	require.NoError(t, s.Append(k, 3, 0, es(300, 10, "c")))

	got, err := s.Read(k, func(seq uint64) bool { return seq != 2 }, 0, 1<<62)
	require.NoError(t, err)
	require.Len(t, got, 20, "the lines of a slice that does not count are not returned")
	for _, e := range got {
		require.NotContains(t, e.Line, "b-")
	}

	got, err = s.Read(k, all, 205, 302)
	require.NoError(t, err)
	require.Len(t, got, 5+2, "start included, end excluded")
	require.Equal(t, chunk.Entry{Ts: 205, Line: "b-5"}, got[0])
	require.Equal(t, chunk.Entry{Ts: 301, Line: "c-1"}, got[len(got)-1])

	got, err = s.Read(k, all, 50, 50)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestStreamsAreListedPerTenantInOrder(t *testing.T) {
	s := open(t)
	for _, id := range []ids.StreamID{9, 3, 1 << 63, 5} {
		require.NoError(t, s.Append(Key{"a", id}, 1, 0, es(1, 1, "x")))
	}
	require.NoError(t, s.Append(Key{"b", 77}, 1, 0, es(1, 1, "x")))
	require.Equal(t, []ids.StreamID{3, 5, 9, 1 << 63}, s.Streams("a"))
	require.Equal(t, []ids.StreamID{77}, s.Streams("b"))
	require.Empty(t, s.Streams("nobody"))
	require.Equal(t, 5, s.Stats().Streams)
}

func TestTenantNamesCannotEscapeTheDirectory(t *testing.T) {
	s := open(t)
	for _, tenant := range []string{"../../etc", "a/b", "..", ".", "", "ünï", "with space", "%41"} {
		k := Key{tenant, 7}
		require.NoError(t, s.Append(k, 1, 0, es(1, 1, "x")), tenant)
		got, err := s.Read(k, all, 0, 1<<62)
		require.NoError(t, err, tenant)
		require.Len(t, got, 1, tenant)
		rel, err := filepath.Rel(s.Dir(), s.path(k))
		require.NoError(t, err)
		require.NotContains(t, rel, "..", tenant)
	}
	require.Equal(t, 8, s.Stats().Streams, "all different tenants, including the ones whose escapes could collide")
}

func TestStatsFollowTheFiles(t *testing.T) {
	s := open(t)
	require.Equal(t, Stats{}, s.Stats())
	for i := uint64(1); i <= 5; i++ {
		put(t, s, Key{"t", ids.StreamID(i % 3)}, i, 0, int(i))
	}
	require.Equal(t, 3, s.Stats().Streams)
	require.Equal(t, diskBytes(t, s), s.Stats().Bytes)
}

func TestParamsAreChecked(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "d")
	good := Params{MaxAge: time.Hour, Window: time.Hour, TargetBytes: 1}
	for _, p := range []Params{
		{}, {MaxAge: time.Second}, {Window: time.Second}, {TargetBytes: 1},
		{MaxAge: time.Second, Window: time.Second}, {MaxAge: time.Second, TargetBytes: 1}, {Window: time.Second, TargetBytes: 1},
		{MaxAge: -1, Window: time.Second, TargetBytes: 1},
		{MaxAge: time.Second, Window: -1, TargetBytes: 1},
		{MaxAge: time.Second, Window: time.Second, TargetBytes: -1},
	} {
		_, err := Open(dir, p)
		require.Error(t, err, "%+v", p)
	}
	s, err := Open(dir, good)
	require.NoError(t, err)
	require.NoError(t, s.Close())
	_, err = Open("", small)
	require.Error(t, err)
}

func TestOpenClearsTheDirectoryAndCloseRemovesIt(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "d")
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "stale"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "stale", "x"), []byte("old"), 0o600))
	s, err := Open(dir, small)
	require.NoError(t, err)
	require.False(t, exists(t, filepath.Join(dir, "stale")), "the store is rebuilt, not recovered")
	require.NoError(t, s.Append(Key{"t", 1}, 1, 0, es(1, 1, "x")))
	require.NoError(t, s.Close())
	require.False(t, exists(t, dir))
}

// A record cut short at the end of a file is what a reader sees while an append is in progress, or after a crash. It is
// ignored; a complete record that does not match its checksum is an error.
func TestATornTailIsIgnoredAndCorruptionIsAnError(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	require.NoError(t, s.Append(k, 1, 0, es(1, 5, "a")))
	require.NoError(t, s.Append(k, 2, 0, es(10, 5, "b")))
	p := s.path(k)
	full, err := os.ReadFile(p)
	require.NoError(t, err)

	for cut := 1; cut < 20; cut++ {
		require.NoError(t, os.WriteFile(p, full[:len(full)-cut], 0o600))
		got, err := s.Read(k, all, 0, 1<<62)
		require.NoError(t, err, "cut %d", cut)
		require.Equal(t, es(1, 5, "a"), got, "only the complete record, cut %d", cut)
		got, err = s.ReadRun(r(k, 1, 2))
		require.NoError(t, err, "cut %d", cut)
		require.Equal(t, es(1, 5, "a"), got, "a run is read the same way, cut %d", cut)
	}

	bad := append([]byte(nil), full...)
	bad[len(bad)-1] ^= 0xff
	require.NoError(t, os.WriteFile(p, bad, 0o600))
	_, err = s.Read(k, all, 0, 1<<62)
	require.ErrorIs(t, err, ErrCorrupt)
	_, err = s.ReadRun(r(k, 1, 2))
	require.ErrorIs(t, err, ErrCorrupt)
}

func TestReadRunOfAStreamWithoutAFileIsAnError(t *testing.T) {
	s := open(t)
	_, err := s.ReadRun(r(Key{"t", 1}, 1, 2))
	require.Error(t, err)
}

// A failed append leaves the store as it was, and the same slice can be appended once the disk is back: it was not taken for one
// that was appended already.
func TestAFailedAppendChangesNothing(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	put(t, s, k, 1, 10, 2)
	other := Key{"u", 1}
	// a plain file where the tenant's directory has to be
	require.NoError(t, os.WriteFile(filepath.Join(s.Dir(), pathEscape("u")), []byte("x"), 0o600))
	before, bytesBefore := snap(s), s.Stats()
	require.Error(t, s.Append(other, 5, 10, es(1, 1, "x")))
	require.Equal(t, before, snap(s))
	require.Equal(t, bytesBefore, s.Stats())
	require.Empty(t, s.Streams("u"))
	require.False(t, s.Has(other), "not even an entry")

	require.NoError(t, os.Remove(filepath.Join(s.Dir(), pathEscape("u"))))
	require.NoError(t, s.Append(other, 5, 10, es(1, 1, "x")))
	require.Equal(t, []Run{r(k, 1, 1), r(other, 5, 5)}, snap(s).open)
	got, err := s.Read(other, all, 0, 1<<62)
	require.NoError(t, err)
	require.Len(t, got, 1)
}

// ---------------------------------------------------------------- closed runs

func TestMarkFlushedMovesAClosedRunOutOfTheList(t *testing.T) {
	s := open(t)
	a, b := Key{"t", 1}, Key{"t", 2}
	put(t, s, a, 1, 10, 1)
	put(t, s, a, 2, 110, 1)
	put(t, s, a, 3, 210, 1)
	put(t, s, b, 4, 10, 1)
	require.Equal(t, 2, closeAll(s), "the last run of each stream; the others were closed by the next record")
	require.Equal(t, []Run{r(a, 1, 1), r(a, 2, 2), r(a, 3, 3), r(b, 4, 4)}, s.Closed(0))

	s.MarkFlushed(r(a, 2, 2), 1000)
	require.Equal(t, []Run{r(a, 1, 1), r(a, 3, 3), r(b, 4, 4)}, s.Closed(0))
	require.EqualValues(t, 2, floorOf(s, a), "the floor of its stream is its last record")
	s.MarkFlushed(r(a, 2, 2), 1000)
	require.Equal(t, []Run{r(a, 1, 1), r(a, 3, 3), r(b, 4, 4)}, s.Closed(0), "a second time changes nothing")

	// things that are not closed runs are not moved: not the same first slice with another last, nor the other way round, and the
	// floor of their stream does not move
	closedBefore := []Run{r(a, 1, 1), r(a, 3, 3), r(b, 4, 4)}
	floorsBefore := floors(s)
	for _, not := range []Run{
		r(a, 1, 2), r(a, 1, 3), r(a, 0, 3), r(a, 2, 3), r(a, 3, 4), r(a, 4, 4), r(a, 0, 1), r(a, 2, 2), r(a, 3, 2),
		r(b, 3, 4), r(b, 4, 5), r(b, 1, 4), r(b, 1, 1), r(b, 4, 9), r(b, 9, 9),
		r(Key{"t", 99}, 1, 1), r(Key{"t", 99}, 4, 4), r(Key{"zz", 1}, 1, 1), r(Key{"u", 1}, 4, 4),
	} {
		s.MarkFlushed(not, 1000)
		require.Equal(t, closedBefore, s.Closed(0), "%v", not)
		require.Equal(t, floorsBefore, floors(s), "%v", not)
	}
	require.False(t, s.Has(Key{"t", 99}), "no entry is made for a stream that is not there")
	s.MarkFlushed(r(a, 3, 3), 1000) // a run
	require.Equal(t, []Run{r(a, 1, 1), r(b, 4, 4)}, s.Closed(0))
	require.EqualValues(t, 3, floorOf(s, a))

	// an open run is not closed, so it cannot be flushed
	put(t, s, a, 7, 910, 1)
	s.MarkFlushed(r(a, 7, 7), 1000)
	require.Equal(t, []Run{r(a, 7, 7)}, snap(s).open)
	require.EqualValues(t, 3, floorOf(s, a), "and it does not raise the floor")
	s.MarkFlushed(r(b, 4, 4), 1000)
	require.EqualValues(t, 4, floorOf(s, b))
}

func TestWhatIsNotFlushedYet(t *testing.T) {
	s := open(t)
	_, ok := s.FirstUnflushedSeq()
	require.False(t, ok)
	require.False(t, s.Unflushed())

	a, b, c := Key{"t", 1}, Key{"t", 2}, Key{"u", 3}
	put(t, s, a, 7, 10, 1)
	put(t, s, b, 3, 10, 1)
	put(t, s, c, 5, 110, 1)
	// all three are open
	seq, ok := s.FirstUnflushedSeq()
	require.True(t, ok)
	require.EqualValues(t, 3, seq, "the oldest of all the streams, open runs included")
	require.True(t, s.Unflushed())

	require.Equal(t, 2, s.CloseExpired(110, yes)) // a and b, and not c, whose run ends at 210
	seq, _ = s.FirstUnflushedSeq()
	require.EqualValues(t, 3, seq, "closed and not flushed counts as well")
	s.MarkFlushed(r(b, 3, 3), 0)
	seq, ok = s.FirstUnflushedSeq()
	require.True(t, ok)
	require.EqualValues(t, 5, seq, "a flushed run holds nothing back; c is open")
	s.MarkFlushed(r(a, 7, 7), 0)
	seq, ok = s.FirstUnflushedSeq()
	require.True(t, ok)
	require.EqualValues(t, 5, seq)
	require.Equal(t, 1, closeAll(s))
	seq, ok = s.FirstUnflushedSeq()
	require.True(t, ok)
	require.EqualValues(t, 5, seq, "closed now, still not flushed")
	s.MarkFlushed(r(c, 5, 5), 0)
	_, ok = s.FirstUnflushedSeq()
	require.False(t, ok)
	require.False(t, s.Unflushed())

	// later records are unflushed again
	put(t, s, a, 9, 1010, 1)
	seq, ok = s.FirstUnflushedSeq()
	require.True(t, ok)
	require.EqualValues(t, 9, seq)
	require.True(t, s.Unflushed())
}

func TestTheFirstUnflushedOfAStreamIsItsOldestRun(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	put(t, s, k, 2, 10, 1)
	put(t, s, k, 4, 110, 1)
	put(t, s, k, 6, 210, 1)
	require.Equal(t, 1, closeAll(s), "the last run; the others were closed by the next record")
	require.Equal(t, []Run{r(k, 2, 2), r(k, 4, 4), r(k, 6, 6)}, s.Closed(0))
	s.MarkFlushed(r(k, 4, 4), 0)
	seq, _ := s.FirstUnflushedSeq()
	require.EqualValues(t, 2, seq, "a flushed run in the middle does not hide the first one")
	s.MarkFlushed(r(k, 2, 2), 0)
	seq, _ = s.FirstUnflushedSeq()
	require.EqualValues(t, 6, seq)
}

// The order of Closed is by tenant, stream and slice, whatever order the streams were met in and whatever the maps do.
func TestClosedIsInAFixedOrderAndHonoursTheLimit(t *testing.T) {
	tenants := []string{"b", "a", "c"}
	streams := []ids.StreamID{9, 1 << 63, 3, 200, 1<<63 + 1}
	var want []Run
	for _, tn := range tenants {
		for _, id := range streams {
			for _, first := range []uint64{1, 11, 21} { // the runs are 100 ns apart
				want = append(want, r(Key{tn, id}, first, first+1))
			}
		}
	}
	sortRuns(want)

	// two records per run, a slice at a time, the streams of a slice in an order of their own
	build := func(t *testing.T, seed int64) *Store {
		s := open(t)
		rng := rand.New(rand.NewSource(seed))
		bySeq := map[uint64][]Key{}
		for _, run := range want {
			bySeq[run.First] = append(bySeq[run.First], run.Key)
			bySeq[run.Last] = append(bySeq[run.Last], run.Key)
		}
		for _, seq := range []uint64{1, 2, 11, 12, 21, 22} {
			ks := bySeq[seq]
			rng.Shuffle(len(ks), func(i, j int) { ks[i], ks[j] = ks[j], ks[i] })
			at := int64(seq-1)/10*100 + int64(seq-1)%10*10 + 10
			for _, k := range ks {
				put(t, s, k, seq, at, 1)
			}
		}
		require.Equal(t, len(streams)*len(tenants), closeAll(s), "the last run of each stream")
		return s
	}

	for seed := int64(1); seed <= 4; seed++ {
		s := build(t, seed)
		require.Equal(t, want, s.Closed(0), "seed %d", seed)
		for i := 0; i < 30; i++ {
			require.Equal(t, want, s.Closed(0))
		}
		for _, limit := range []int{1, 2, 3, 7, len(want) - 1, len(want), len(want) + 1, 1000} {
			require.Equal(t, want[:min(limit, len(want))], s.Closed(limit), "limit %d", limit)
		}
		// a flushed run is no longer listed, and the rest keep their order
		mid := len(want) / 2
		s.MarkFlushed(want[0], 0)
		s.MarkFlushed(want[mid], 0)
		s.MarkFlushed(want[len(want)-1], 0)
		rest := append(append([]Run(nil), want[1:mid]...), want[mid+1:len(want)-1]...)
		require.Equal(t, rest, s.Closed(0))
		require.Equal(t, rest[:5], s.Closed(5))
	}
}

// ---------------------------------------------------------------- idempotent appends

func TestAnAppendOfASliceThatIsThereAlreadyChangesNothing(t *testing.T) {
	k := Key{"t", 1}
	other := Key{"u", 2}
	size := recSize(k, 3, 2)
	s := openP(t, Params{MaxAge: 100, Window: 1000, TargetBytes: 2*size + 1})
	put(t, s, k, 3, 10, 2)
	put(t, s, k, 5, 20, 2)
	put(t, s, other, 4, 20, 2)
	beforeFile := append([]byte(nil), fileBytes(t, s, k)...)
	beforeSnap, beforeStats := snap(s), s.Stats()
	require.Equal(t, []Run{r(k, 3, 5), r(other, 4, 4)}, beforeSnap.open)

	for _, seq := range []uint64{1, 3, 4, 5} { // up to the last slice appended, whether it was there or not
		for _, at := range []int64{10, 20, 150, 99999} { // even with an adoption time that would close the run
			require.NoError(t, s.Append(k, seq, at, lines(k, seq+100, 3)), "different lines too")
			require.Equal(t, beforeFile, fileBytes(t, s, k), "seq %d at %d", seq, at)
			require.Equal(t, beforeSnap, snap(s), "seq %d at %d", seq, at)
			require.Equal(t, beforeStats, s.Stats())
		}
	}
	got, err := s.Read(k, all, 0, 1<<62)
	require.NoError(t, err)
	require.Equal(t, append(lines(k, 3, 2), lines(k, 5, 2)...), got)

	// the bytes of a repeated record are not counted towards TargetBytes
	put(t, s, k, 5, 20, 2)
	require.Empty(t, s.Closed(0))

	// a later slice is appended
	put(t, s, k, 6, 30, 2)
	require.Equal(t, []Run{r(k, 3, 6)}, s.Closed(0), "and three records are over TargetBytes")
	require.NotEqual(t, beforeFile, fileBytes(t, s, k))

	// still so after the run is flushed and the stream is idle
	closeAll(s)
	flushAll(s, 0)
	again := snap(s)
	sz := append([]byte(nil), fileBytes(t, s, k)...)
	for seq := uint64(1); seq <= 6; seq++ {
		require.NoError(t, s.Append(k, seq, 5000, lines(k, seq, 1)))
	}
	require.Equal(t, again, snap(s))
	require.Equal(t, sz, fileBytes(t, s, k))
}

// A record that is above lastSeq and at or below the floor is appended (it is on disk for the readers) and is in no run. A record
// at or below lastSeq is not appended, whatever the floor is.
func TestARecordBelowTheFloorIsWrittenAndStartsNoRun(t *testing.T) {
	k := Key{"t", 1}
	s := open(t)
	s.Seed(k, 10)
	put(t, s, k, 4, 10, 2)
	put(t, s, k, 10, 10, 1) // at the floor
	require.Empty(t, snap(s).every())
	require.Empty(t, s.Closed(0))
	_, ok := s.FirstUnflushedSeq()
	require.False(t, ok)
	require.Equal(t, int64(len(encode(4, lines(k, 4, 2)))+len(encode(10, lines(k, 10, 1)))), s.Stats().Bytes)
	require.Equal(t, []ids.StreamID{1}, s.Streams("t"))
	got, err := s.Read(k, all, 0, 1<<62)
	require.NoError(t, err)
	require.Equal(t, append(lines(k, 4, 2), lines(k, 10, 1)...), got, "readable like any other record")

	before := fileBytes(t, s, k)
	put(t, s, k, 10, 10, 1) // and again: not appended twice
	put(t, s, k, 7, 10, 1)  // below lastSeq
	require.Equal(t, before, fileBytes(t, s, k))

	put(t, s, k, 11, 500, 1) // above the floor: the run starts here, with its own first-seen time
	require.Equal(t, []Run{r(k, 11, 11)}, snap(s).open)
	end, ok := openEnd(s, k)
	require.True(t, ok)
	require.EqualValues(t, 600, end)
}
