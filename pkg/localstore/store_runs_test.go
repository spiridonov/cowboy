package localstore

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/ids"
)

// ---------------------------------------------------------------- how a stream is cut into runs

// rec is a record of a stream in a test: the slice it is in, and the time the core adopted the slice. It has one line.
type rec struct {
	seq uint64
	at  int64
}

// day is a midnight UTC, which is a window edge of the Indexer.
var day = time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)

// clockAt is the time of day, in the Unix nanoseconds that adopted_at has.
func clockAt(h, m, sec int) int64 {
	return day.Add(time.Duration(h)*time.Hour + time.Duration(m)*time.Minute + time.Duration(sec)*time.Second).UnixNano()
}

func TestTheWindowEndsAreTheEdgesOfTheUnixEpochGrid(t *testing.T) {
	p := Params{MaxAge: 1, Window: 1000, TargetBytes: 1}
	for _, c := range []struct{ t, want int64 }{
		{0, 1000}, {1, 1000}, {999, 1000}, {1000, 2000}, {1999, 2000}, {2000, 3000}, {123456, 124000},
		{-1, 0}, {-999, 0}, {-1000, 0}, {-1001, -1000}, {-1999, -1000}, {-2000, -1000}, {-2001, -2000},
	} {
		require.EqualValues(t, c.want, p.windowEnd(c.t), "t=%d", c.t)
	}
	// the Indexer's grid: the window of a time, and the first instant of the next one
	q := Params{MaxAge: 1, Window: ids.WindowSize, TargetBytes: 1}
	for _, ns := range []int64{0, 1, clockAt(0, 0, 0), clockAt(11, 59, 59), clockAt(12, 0, 0), clockAt(23, 59, 59), -5, 1_700_000_000_123_456_789} {
		require.Equal(t, ids.WindowEnd(ids.WindowOfNanos(ns)).UnixNano(), q.windowEnd(ns), "ns=%d", ns)
	}
	// the end of a run is the earlier of the two ends
	require.EqualValues(t, 107, small.runEnd(7))
	require.EqualValues(t, 1000, small.runEnd(950))
	require.EqualValues(t, 1000, small.runEnd(900))
	require.EqualValues(t, 999, small.runEnd(899))
	require.EqualValues(t, 1100, small.runEnd(1000))
	big := Params{MaxAge: 5000, Window: 1000, TargetBytes: 1}
	require.EqualValues(t, 2000, big.runEnd(1500))
	require.EqualValues(t, 1000, big.runEnd(0))
}

// A run is as old as its first record: it ends MaxAge after the first moment the stream was seen, not at an edge of a grid that is
// the same for every stream, and not at the end of the window if that comes later.
func TestARunEndsMaxAgeAfterItsFirstRecordNotAtAGridLine(t *testing.T) {
	k := Key{"t", 1}
	h2 := 2 * time.Hour
	cases := []struct {
		name      string
		p         Params
		first     int64
		wantEnd   int64
		notBefore int64 // a clock that would close it if the runs were cut by a global grid of MaxAge
	}{
		{"03:07 closes at 05:07, not at 04:00", Params{MaxAge: h2, Window: ids.WindowSize, TargetBytes: 1 << 40}, clockAt(3, 7, 0), clockAt(5, 7, 0), clockAt(4, 0, 0)},
		{"03:07 does not close at 05:00 either", Params{MaxAge: h2, Window: ids.WindowSize, TargetBytes: 1 << 40}, clockAt(3, 7, 0), clockAt(5, 7, 0), clockAt(5, 0, 0)},
		{"00:01 closes at 02:01", Params{MaxAge: h2, Window: ids.WindowSize, TargetBytes: 1 << 40}, clockAt(0, 1, 0), clockAt(2, 1, 0), clockAt(2, 0, 0)},
		// the window of 12 h ends at 12:00 whatever MaxAge says: 10:07 + 2 h would be 12:07
		{"10:07 closes at 12:00 with a window of 12 h", Params{MaxAge: h2, Window: ids.WindowSize, TargetBytes: 1 << 40}, clockAt(10, 7, 0), clockAt(12, 0, 0), clockAt(11, 59, 59)},
		{"10:07 closes at 12:07 with a window of a day", Params{MaxAge: h2, Window: 24 * time.Hour, TargetBytes: 1 << 40}, clockAt(10, 7, 0), clockAt(12, 7, 0), clockAt(12, 0, 0)},
		{"12:00 is in the next window and closes at 14:00", Params{MaxAge: h2, Window: ids.WindowSize, TargetBytes: 1 << 40}, clockAt(12, 0, 0), clockAt(14, 0, 0), clockAt(13, 59, 59)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := openP(t, c.p)
			put(t, s, k, 1, c.first, 1)
			put(t, s, k, 2, c.first+int64(30*time.Minute), 1)
			end, ok := openEnd(s, k)
			require.True(t, ok)
			require.Equal(t, c.wantEnd, end)
			require.Zero(t, s.CloseExpired(c.notBefore, yes))
			require.Zero(t, s.CloseExpired(c.wantEnd-1, yes), "the ns before the end")
			require.Empty(t, s.Closed(0))
			require.Equal(t, 1, s.CloseExpired(c.wantEnd, yes))
			require.Equal(t, runs(k, 1, 2), s.Closed(0))
		})
	}
}

// Two streams that are first seen at different times have runs that end at different times.
func TestTwoStreamsWithDifferentFirstRecordsHaveRunsThatEndAtDifferentTimes(t *testing.T) {
	s := open(t)
	a, b, c := Key{"t", 1}, Key{"t", 2}, Key{"u", 3}
	put(t, s, a, 1, 10, 1) // ends at 110
	put(t, s, b, 2, 60, 1) // ends at 160
	put(t, s, c, 3, 60, 1) // the same as b, in another tenant
	put(t, s, b, 4, 109, 1)
	put(t, s, a, 5, 109, 1)
	ea, _ := openEnd(s, a)
	eb, _ := openEnd(s, b)
	require.EqualValues(t, 110, ea)
	require.EqualValues(t, 160, eb)

	// a record at 110 closes the run of a, and not that of b, which is in the middle of its own
	put(t, s, a, 6, 110, 1)
	put(t, s, b, 7, 110, 1)
	put(t, s, c, 8, 110, 1)
	require.Equal(t, runs(a, 1, 5), s.Closed(0))
	require.Equal(t, append(runs(a, 6, 6), append(runs(b, 2, 7), runs(c, 3, 8)...)...), snap(s).open)
	ea, _ = openEnd(s, a)
	require.EqualValues(t, 210, ea, "the new run of a is as old as its own first record")

	// the clock closes them at their own times
	var asked []int64
	record := func(end int64) bool { asked = append(asked, end); return true }
	require.Zero(t, s.CloseExpired(159, record))
	require.Equal(t, 2, s.CloseExpired(160, record))
	require.Equal(t, []int64{160, 160}, asked)
	require.Equal(t, append(runs(a, 1, 5), append(runs(b, 2, 7), runs(c, 3, 8)...)...), s.Closed(0))
}

// A record exactly at the end of a run starts a new run; one nanosecond before it joins the run.
func TestARecordExactlyAtTheEndStartsANewRunAndOneNsBeforeJoins(t *testing.T) {
	const base = 1_700_000_000_000_000_000 // a multiple of the Window, like the clock of a real core
	cases := []struct {
		first, end int64 // the first record of a run, and the end of the run
	}{
		{0, 100},
		{7, 107},
		{50, 150},
		{450, 550},
		{1000, 1100},
		{1050, 1150},
		{950, 1000},    // the window ends before MaxAge is over
		{901, 1000},    // 1001 would be the end by age
		{900, 1000},    // both are 1000
		{899, 999},     // MaxAge ends before the window does
		{999, 1000},    // the last ns of a window
		{1999, 2000},   // and of the next one
		{-1, 0},        // before the epoch: the window of -1 ends at 0
		{-50, 0},       // the window ends at 0, the age at 50
		{-1001, -1000}, // the window [-2000, -1000) ends first
		{-1500, -1400}, // the age ends first
		{base + 5, base + 105},
		{base + 950, base + 1000},
		{base + 899, base + 999},
	}
	k := Key{"t", 1}
	for _, c := range cases {
		t.Run(fmt.Sprint(c.first), func(t *testing.T) {
			s := open(t)
			put(t, s, k, 1, c.first, 1)
			end, ok := openEnd(s, k)
			require.True(t, ok)
			require.Equal(t, c.end, end, "the end of a run that starts at %d", c.first)

			put(t, s, k, 2, c.end-1, 1)
			require.Empty(t, s.Closed(0), "one ns before the end joins the run")
			require.Equal(t, runs(k, 1, 2), snap(s).open)
			put(t, s, k, 3, c.end, 1)
			require.Equal(t, runs(k, 1, 2), s.Closed(0), "exactly at the end: the run is closed before the record")
			require.Equal(t, runs(k, 3, 3), snap(s).open, "and the record starts the next one")
			end2, _ := openEnd(s, k)
			require.Equal(t, small.runEnd(c.end), end2, "its end is counted from its own first record")

			// the same without the record before it
			s2 := open(t)
			put(t, s2, k, 1, c.first, 1)
			put(t, s2, k, 2, c.end, 1)
			require.Equal(t, runs(k, 1, 1), s2.Closed(0))
			require.Equal(t, runs(k, 2, 2), snap(s2).open)
			// and a record far after it
			s3 := open(t)
			put(t, s3, k, 1, c.first, 1)
			put(t, s3, k, 2, c.end+1_000_000, 1)
			require.Equal(t, runs(k, 1, 1), s3.Closed(0))
			require.Equal(t, runs(k, 2, 2), snap(s3).open)
			// a record that is not later than the first one (the core's clock stands still) is in the run
			s4 := open(t)
			put(t, s4, k, 1, c.first, 1)
			put(t, s4, k, 2, c.first, 1)
			require.Empty(t, s4.Closed(0))
			require.Equal(t, runs(k, 1, 2), snap(s4).open)
		})
	}
}

// A run never holds the records of two windows: not when MaxAge is longer than the window, not when MaxAge does not divide it, and
// not when the run starts in the last moment of a window.
func TestARunNeverHoldsRecordsOfTwoWindows(t *testing.T) {
	k := Key{"t", 1}
	cut := func(t *testing.T, p Params, ats ...int64) []Run {
		t.Helper()
		s := openP(t, p)
		for i, at := range ats {
			put(t, s, k, uint64(i+1), at, 1)
		}
		closeAll(s)
		return s.Closed(0)
	}

	t.Run("MaxAge longer than the window", func(t *testing.T) {
		p := Params{MaxAge: 5000, Window: 1000, TargetBytes: 1 << 40}
		got := cut(t, p, 1500, 1999, 2000, 2999, 3000, 3001)
		require.Equal(t, runs(k, 1, 2, 3, 4, 5, 6), got)
		// even with all the records of a long stretch at one time
		require.Equal(t, runs(k, 1, 3, 4, 4), cut(t, p, 10, 10, 999, 1000))
	})

	t.Run("MaxAge does not divide the window", func(t *testing.T) {
		p := Params{MaxAge: 300, Window: 1000, TargetBytes: 1 << 40}
		// runs of 300 ns from 0: [0,300) [300,600) [600,900), then a run of 100 ns that the window ends, then a new window
		got := cut(t, p, 0, 299, 300, 599, 600, 899, 900, 999, 1000, 1299, 1300)
		require.Equal(t, runs(k, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 11), got)
		// a run that starts at 900 would have been over at 1200, but the window ends at 1000
		s := openP(t, p)
		put(t, s, k, 1, 900, 1)
		end, _ := openEnd(s, k)
		require.EqualValues(t, 1000, end)
		// a window that is not a multiple of MaxAge, and a MaxAge that is not a multiple of the window: 7 and 20
		q := Params{MaxAge: 7, Window: 20, TargetBytes: 1 << 40}
		var ats []int64
		for at := int64(0); at < 60; at++ {
			ats = append(ats, at)
		}
		got = cut(t, q, ats...)
		// [0,7) [7,14) [14,20) | [20,27) [27,34) [34,40) | [40,47) [47,54) [54,60)
		require.Equal(t, runs(k, 1, 7, 8, 14, 15, 20, 21, 27, 28, 34, 35, 40, 41, 47, 48, 54, 55, 60), got)
	})

	t.Run("a run that starts in the last moment of a window", func(t *testing.T) {
		p := Params{MaxAge: 2 * time.Hour, Window: ids.WindowSize, TargetBytes: 1 << 40}
		s := openP(t, p)
		put(t, s, k, 1, clockAt(11, 59, 59), 1)
		end, _ := openEnd(s, k)
		require.Equal(t, clockAt(12, 0, 0), end, "closes at the window end, one second later, not at 13:59:59")
		put(t, s, k, 2, clockAt(11, 59, 59)+int64(time.Second)-1, 1)
		require.Empty(t, s.Closed(0))
		// the first record of the next window starts a fresh run, with its own age
		put(t, s, k, 3, clockAt(12, 0, 0), 1)
		require.Equal(t, runs(k, 1, 2), s.Closed(0))
		require.Equal(t, runs(k, 3, 3), snap(s).open)
		end, _ = openEnd(s, k)
		require.Equal(t, clockAt(14, 0, 0), end)
		put(t, s, k, 4, clockAt(13, 59, 59), 1)
		require.Equal(t, runs(k, 3, 4), snap(s).open, "the next window's run is not cut at the window edge of the one before")
		put(t, s, k, 5, clockAt(14, 0, 0), 1)
		require.Equal(t, runs(k, 1, 2, 3, 4), s.Closed(0))
	})

	t.Run("the first record at the very end of the window", func(t *testing.T) {
		p := Params{MaxAge: 1000, Window: 1000, TargetBytes: 1 << 40}
		got := cut(t, p, 999, 1000, 1999, 2000)
		require.Equal(t, runs(k, 1, 1, 2, 3, 4, 4), got)
	})

	t.Run("a stream alone in two windows makes a run in each", func(t *testing.T) {
		p := Params{MaxAge: 3 * time.Hour, Window: ids.WindowSize, TargetBytes: 1 << 40}
		var ats []int64
		for m := 0; m < 24*60; m += 10 { // a record every ten minutes for a day
			ats = append(ats, clockAt(0, m, 0))
		}
		got := cut(t, p, ats...)
		// 3 h runs from midnight: 00:00 03:00 06:00 09:00, then the window ends at 12:00 and it all starts again
		var want []Run
		for first := uint64(1); first <= 24*6; first += 18 {
			want = append(want, r(k, first, first+17))
		}
		require.Equal(t, want, got)
		for _, run := range got {
			a := clockAt(0, int(run.First-1)*10, 0)
			z := clockAt(0, int(run.Last-1)*10, 0)
			require.Equal(t, ids.WindowOfNanos(a), ids.WindowOfNanos(z), "run %d..%d is in one window", run.First, run.Last)
		}
	})
}

// A stream that is alone and short-lived makes exactly one run, whatever the number of slices it is in: its age counts from its
// first record.
func TestAShortLivedLoneStreamMakesOneRun(t *testing.T) {
	p := Params{MaxAge: 2 * time.Hour, Window: ids.WindowSize, TargetBytes: 1 << 40}
	k := Key{"t", 1}
	s := openP(t, p)
	// a record every minute from 04:10 to 04:50, with other slices in between that this stream is not in
	seq := uint64(0)
	for m := 10; m <= 50; m++ {
		seq += 1 + uint64(m%3)
		put(t, s, k, seq, clockAt(4, m, 0), 2)
	}
	require.Empty(t, s.Closed(0))
	require.Equal(t, []Run{r(k, 2, seq)}, snap(s).open)
	// no clock before 06:10 closes it, and nothing but the clock does
	require.Zero(t, s.CloseExpired(clockAt(6, 0, 0), yes), "06:00 is the end of a grid of 2 h, not of the run")
	require.Zero(t, s.CloseExpired(clockAt(6, 10, 0)-1, yes))
	require.Equal(t, 1, s.CloseExpired(clockAt(6, 10, 0), yes))
	require.Equal(t, []Run{r(k, 2, seq)}, s.Closed(0))
	require.Zero(t, closeAll(s))
}

// ---------------------------------------------------------------- the rules, stated again

// trec is a record with the number of its lines and its size on disk.
type trec struct {
	seq  uint64
	at   int64
	n    int
	size int64
}

// checkCut says whether got are the runs of a stream whose records are recs, by the rules as they are written in the package
// comment: it states them in another way than the store does, by looking at the whole run after the fact.
func checkCut(t *testing.T, p Params, recs []trec, got []Run) {
	t.Helper()
	maxAge, window := int64(p.MaxAge), int64(p.Window)
	i := 0
	for _, run := range got {
		require.Less(t, i, len(recs), "a run %v beyond the records", run)
		require.Equal(t, recs[i].seq, run.First, "the run starts at the first record that is in no earlier run")
		a0 := recs[i].at
		end := min(a0+maxAge, a0-a0%window+window) // for a0 >= 0
		bytes := int64(0)
		j := i
		for {
			require.GreaterOrEqual(t, recs[j].at, a0)
			require.Less(t, recs[j].at, end, "record %d of the run %v is adopted at or after its end", recs[j].seq, run)
			require.Equal(t, a0/window, recs[j].at/window, "the run %v holds records of two windows", run)
			bytes += recs[j].size
			if recs[j].seq == run.Last {
				break
			}
			require.Less(t, bytes, p.TargetBytes, "the run %v goes on after it holds TargetBytes", run)
			j++
			require.Less(t, j, len(recs), "the run %v ends at a record that is not there", run)
		}
		// why it stops here: it holds TargetBytes, or the next record is at or after the end, or there is none
		if j+1 < len(recs) && bytes < p.TargetBytes {
			require.GreaterOrEqual(t, recs[j+1].at, end, "the run %v stops before a record that could join it", run)
		}
		i = j + 1
	}
	require.Equal(t, len(recs), i, "every record is in a run")
}

func TestRandomRecordsAreCutByTheRules(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	maxAges := []int64{20, 50, 100, 250, 400, 3000}
	windows := []int64{100, 300, 1000, 1500}
	targetBytes := []int64{1, 60, 150, 600, 1 << 40}
	k := Key{"t", 1}
	var sizeCuts, ageCuts, windowCuts, runsTotal int
	for trial := 0; trial < 600; trial++ {
		p := Params{
			MaxAge:      time.Duration(maxAges[rng.Intn(len(maxAges))]),
			Window:      time.Duration(windows[rng.Intn(len(windows))]),
			TargetBytes: targetBytes[rng.Intn(len(targetBytes))],
		}
		step := int64(min(p.MaxAge, p.Window))
		at := rng.Int63n(5 * step)
		seq := uint64(rng.Intn(4))
		var recs []trec
		s := openP(t, p)
		for n := 1 + rng.Intn(60); n > 0; n-- {
			switch x := rng.Intn(10); {
			case x < 2: // the clock stands still
			case x < 9:
				at += rng.Int63n(step/3 + 1)
			default:
				at += rng.Int63n(3*step + 1)
			}
			seq += 1 + uint64(rng.Intn(3))
			lines := 1 + rng.Intn(4)
			put(t, s, k, seq, at, lines)
			recs = append(recs, trec{seq, at, lines, recSize(k, seq, lines)})
		}
		closeAll(s)
		got := s.Closed(0)
		require.Empty(t, snap(s).open)
		checkCut(t, p, recs, got)
		runsTotal += len(got)
		// which rules were at work
		for _, run := range got {
			var bytes int64
			for _, x := range recs {
				if x.seq >= run.First && x.seq <= run.Last {
					bytes += x.size
				}
			}
			switch {
			case bytes >= p.TargetBytes:
				sizeCuts++
			case ageOrWindowEnd(p, recs, run) == "window":
				windowCuts++
			default:
				ageCuts++
			}
		}
	}
	t.Logf("%d runs: %d by size, %d by age, %d by the window", runsTotal, sizeCuts, ageCuts, windowCuts)
	require.Greater(t, sizeCuts, 100)
	require.Greater(t, ageCuts, 100)
	require.Greater(t, windowCuts, 100)
}

// ageOrWindowEnd says which end the run has: the window's if that is before the age of its first record.
func ageOrWindowEnd(p Params, recs []trec, run Run) string {
	for _, x := range recs {
		if x.seq == run.First {
			if x.at-x.at%int64(p.Window)+int64(p.Window) < x.at+int64(p.MaxAge) {
				return "window"
			}
			return "age"
		}
	}
	return ""
}

// ---------------------------------------------------------------- the size rule

func TestASizeCutClosesTheRunAfterTheRecordThatReachesTargetBytes(t *testing.T) {
	k := Key{"t", 1}
	lines := es(100, 3, "x") // every record is the same, whatever its sequence number
	size := int64(len(encode(1, lines)))
	require.EqualValues(t, size, len(encode(1_000_000, lines)))
	for per := int64(1); per <= 4; per++ {
		for _, delta := range []int64{-1, 0, 1} {
			// TargetBytes is the size of per records, or a byte less, or a byte more
			targetBytes := per*size + delta
			want := per // records in a run
			if delta > 0 {
				want = per + 1
			}
			t.Run(fmt.Sprintf("%d records %+d byte", per, delta), func(t *testing.T) {
				s := openP(t, Params{MaxAge: 100, Window: 1000, TargetBytes: targetBytes})
				var wantClosed []Run
				for seq := uint64(1); seq <= 9; seq++ {
					require.NoError(t, s.Append(k, seq, 10, lines)) // all in the age of one run
					if int64(seq)%want == 0 {
						wantClosed = append(wantClosed, r(k, seq-uint64(want)+1, seq))
					}
					require.Equal(t, wantClosed, s.Closed(0), "after record %d", seq)
				}
				// whatever is left is the open run, and it is under TargetBytes
				if rest := 9 % want; rest > 0 {
					require.Equal(t, []Run{r(k, uint64(9-rest+1), 9)}, snap(s).open)
				} else {
					require.Empty(t, snap(s).open)
				}
			})
		}
	}
}

// After a size cut the next record starts a run with a first-seen time of its own: it is not in the run that was cut, and its age
// does not count from the first record of that.
func TestARunAfterASizeCutStartsFresh(t *testing.T) {
	k := Key{"t", 1}
	size := recSize(k, 1, 1)
	s := openP(t, Params{MaxAge: 100, Window: 1000, TargetBytes: 2 * size})
	put(t, s, k, 1, 10, 1)
	put(t, s, k, 2, 20, 1)
	require.Equal(t, runs(k, 1, 2), s.Closed(0), "the run holds two records of the size")
	require.Empty(t, snap(s).open)
	put(t, s, k, 3, 30, 1)
	end, ok := openEnd(s, k)
	require.True(t, ok)
	require.EqualValues(t, 130, end, "counted from record 3, not from record 1 (which would be 110)")
	put(t, s, k, 4, 110, 1)
	require.Equal(t, runs(k, 1, 2, 3, 4), s.Closed(0), "110 is in the run of 30 and the size cut it")
	// and the next one again, now past what the first run's age was
	put(t, s, k, 5, 300, 1)
	end, _ = openEnd(s, k)
	require.EqualValues(t, 400, end)
	put(t, s, k, 6, 399, 1)
	require.Equal(t, runs(k, 1, 2, 3, 4, 5, 6), s.Closed(0))
	require.Empty(t, snap(s).open)
}

// The size cut and the age of a run, together: whichever comes first closes the run.
func TestSizeAndAgeTogether(t *testing.T) {
	k := Key{"t", 1}
	thin, thick := 1, 6
	targetBytes := recSize(k, 2, thick) // the second record alone reaches it, the first does not
	require.Less(t, recSize(k, 1, thin), targetBytes)
	s := openP(t, Params{MaxAge: 100, Window: 1000, TargetBytes: targetBytes})
	require.NoError(t, s.Append(k, 1, 10, lines(k, 1, thin)))
	require.Empty(t, s.Closed(0))
	// a record after the end of the first run closes it, and is a run of its own as soon as it is that big
	require.NoError(t, s.Append(k, 2, 110, lines(k, 2, thick)))
	require.Equal(t, runs(k, 1, 1, 2, 2), s.Closed(0))
	require.Empty(t, snap(s).open)
	// the size cut does not carry over: the next record starts a run
	require.NoError(t, s.Append(k, 3, 120, lines(k, 3, thin)))
	require.Equal(t, runs(k, 3, 3), snap(s).open)
	require.Len(t, s.Closed(0), 2)
	end, _ := openEnd(s, k)
	require.EqualValues(t, 220, end, "not 210, the end of the run that the size cut")
	// ... and its bytes are counted from zero
	require.NoError(t, s.Append(k, 4, 130, lines(k, 4, thin)))
	require.Equal(t, runs(k, 3, 4), snap(s).open, "two thin records are under TargetBytes together")

	// a record that is far after the end of a run that the size has closed starts a run, and closes nothing
	s2 := openP(t, Params{MaxAge: 100, Window: 1000, TargetBytes: targetBytes})
	require.NoError(t, s2.Append(k, 1, 10, lines(k, 1, thick)))
	require.Equal(t, runs(k, 1, 1), s2.Closed(0))
	require.NoError(t, s2.Append(k, 2, 5000, lines(k, 2, thin)))
	require.Equal(t, runs(k, 1, 1), s2.Closed(0))
	require.Equal(t, runs(k, 2, 2), snap(s2).open)
	end, _ = openEnd(s2, k)
	require.EqualValues(t, 5100, end)

	// the age closes a run that is under TargetBytes, however close it was
	s3 := openP(t, Params{MaxAge: 100, Window: 1000, TargetBytes: 3 * recSize(k, 1, thin)})
	feed3 := []rec{{1, 10}, {2, 20}, {3, 110}, {4, 120}, {5, 130}}
	for _, x := range feed3 {
		put(t, s3, k, x.seq, x.at, thin)
	}
	require.Equal(t, runs(k, 1, 2, 3, 5), s3.Closed(0), "[1..2] by the age, [3..5] by the size")
}

func TestARunSkipsTheSlicesOfOtherStreams(t *testing.T) {
	// a stream's run is the first and the last of its own records, whatever the other streams do in between
	s := open(t)
	k := Key{"t", 1}
	put(t, s, k, 3, 10, 1)
	put(t, s, k, 40, 20, 1)
	put(t, s, k, 41, 99, 1)
	require.Equal(t, []Run{r(k, 3, 41)}, snap(s).open)
	run, err := s.ReadRun(r(k, 3, 41))
	require.NoError(t, err)
	require.Equal(t, append(append(lines(k, 3, 1), lines(k, 40, 1)...), lines(k, 41, 1)...), run)
}

// ---------------------------------------------------------------- the clock

func TestCloseExpiredNeedsTheClockAndTheCoveragePerRun(t *testing.T) {
	s := open(t)
	a, b, c, d := Key{"t", 1}, Key{"t", 2}, Key{"u", 3}, Key{"t", 4}
	put(t, s, a, 1, 10, 1)  // over at 110
	put(t, s, b, 2, 60, 1)  // over at 160
	put(t, s, c, 3, 60, 1)  // over at 160
	put(t, s, d, 4, 250, 1) // over at 350
	require.Empty(t, s.Closed(0))

	var asked []int64
	record := func(end int64) bool { asked = append(asked, end); return true }
	upTo := func(limit int64) func(int64) bool { return func(end int64) bool { return end <= limit } }

	// the clock is not at any end yet
	require.Zero(t, s.CloseExpired(0, record))
	require.Zero(t, s.CloseExpired(109, record))
	require.Empty(t, s.Closed(0))
	// at the end of a, but the replica does not hold the slices before it
	require.Zero(t, s.CloseExpired(110, no))
	require.Zero(t, s.CloseExpired(150, no))
	require.Zero(t, s.CloseExpired(110, upTo(109)))
	require.Empty(t, s.Closed(0))
	// the clock is at the end of a and the slices are held
	asked = nil
	require.Equal(t, 1, s.CloseExpired(110, record))
	require.Equal(t, runs(a, 1, 1), s.Closed(0))
	require.Equal(t, []int64{110}, asked, "covered is asked about the end of the run that the clock has reached")
	// a second call finds nothing
	require.Zero(t, s.CloseExpired(110, yes))
	require.Zero(t, s.CloseExpired(159, yes))
	require.Equal(t, runs(a, 1, 1), s.Closed(0))
	require.Equal(t, append(runs(b, 2, 2), append(runs(d, 4, 4), runs(c, 3, 3)...)...), snap(s).open)
	// the clock goes back, or stands still: nothing changes
	require.Zero(t, s.CloseExpired(5, yes))

	// the clock is past the ends of b and c, but the replica holds the slices only up to the end of a: each is asked about its own
	asked = nil
	require.Zero(t, s.CloseExpired(300, func(end int64) bool { asked = append(asked, end); return end <= 110 }))
	require.Equal(t, []int64{160, 160}, asked)
	require.Equal(t, runs(a, 1, 1), s.Closed(0))
	// it holds those before 160, which is enough for b and c, and not for d, whose end the clock has not reached
	asked = nil
	require.Equal(t, 2, s.CloseExpired(300, func(end int64) bool { asked = append(asked, end); return end <= 160 }))
	require.Equal(t, []int64{160, 160}, asked)
	require.Equal(t, append(runs(a, 1, 1), append(runs(b, 2, 2), runs(c, 3, 3)...)...), s.Closed(0))
	require.Equal(t, runs(d, 4, 4), snap(s).open)
	// d: the clock is one before its end
	require.Zero(t, s.CloseExpired(349, yes))
	asked = nil
	require.Equal(t, 1, s.CloseExpired(350, record))
	require.Equal(t, []int64{350}, asked)
	require.Empty(t, snap(s).open)
	require.Zero(t, s.CloseExpired(farFuture, yes), "nothing is open")
}

func TestCloseExpiredAsksAboutTheEndOfEachRun(t *testing.T) {
	s := open(t)
	early, late := Key{"t", 1}, Key{"t", 2}
	put(t, s, early, 1, 40, 1) // over at 140
	put(t, s, late, 2, 250, 1) // over at 350
	// the replica holds what was adopted before 140, but not what was before 350
	n := s.CloseExpired(1000, func(end int64) bool { return end <= 140 })
	require.Equal(t, 1, n)
	require.Equal(t, runs(early, 1, 1), s.Closed(0))
	require.Equal(t, runs(late, 2, 2), snap(s).open)
	n = s.CloseExpired(1000, func(end int64) bool { return end <= 350 })
	require.Equal(t, 1, n)
	require.Equal(t, append(runs(early, 1, 1), runs(late, 2, 2)...), s.Closed(0))
}

func TestCloseExpiredDoesNotCountRunsThatAreClosedAlready(t *testing.T) {
	k := Key{"t", 1}
	s := openP(t, Params{MaxAge: 100, Window: 1000, TargetBytes: recSize(k, 1, 1)})
	put(t, s, k, 1, 10, 1) // a size cut: closed at once
	require.Equal(t, []Run{r(k, 1, 1)}, s.Closed(0))
	require.Empty(t, snap(s).open)
	require.Zero(t, s.CloseExpired(farFuture, yes))
	require.Equal(t, []Run{r(k, 1, 1)}, s.Closed(0), "and nothing is closed twice")
	put(t, s, k, 5, 450, 1)
	require.Equal(t, []Run{r(k, 1, 1), r(k, 5, 5)}, s.Closed(0))
	require.Zero(t, s.CloseExpired(farFuture, yes))
}

func TestARecordAfterTheRunWasClosedByTheClockStartsANewRun(t *testing.T) {
	s := open(t)
	k := Key{"t", 1}
	put(t, s, k, 1, 10, 1)
	require.Equal(t, 1, s.CloseExpired(110, yes))
	put(t, s, k, 2, 350, 1)
	require.Equal(t, []Run{r(k, 1, 1)}, s.Closed(0))
	require.Equal(t, []Run{r(k, 2, 2)}, snap(s).open)
	end, _ := openEnd(s, k)
	require.EqualValues(t, 450, end)
	require.Equal(t, 1, s.CloseExpired(450, yes))
	require.Equal(t, []Run{r(k, 1, 1), r(k, 2, 2)}, s.Closed(0))
}
