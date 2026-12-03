package localstore

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/chunk"
)

// ---------------------------------------------------------------- the runs do not depend on how the slices came

// refRuns is an independent statement of the rules, for the records of a stream in order: take the first record that is in no run,
// work out where its run ends, and go on to the record that closes it. The last run is closed, as a clock far ahead closes it.
func refRuns(p Params, k Key, w *world) []Run {
	type rec struct {
		seq      uint64
		at, size int64
	}
	var recs []rec
	for _, sl := range w.slices {
		for _, wr := range sl.recs {
			if wr.k == k {
				recs = append(recs, rec{sl.seq, sl.at, int64(len(encode(sl.seq, wr.es)))})
			}
		}
	}
	var out []Run
	for i := 0; i < len(recs); {
		a0, window := recs[i].at, int64(p.Window)
		end := min(a0+int64(p.MaxAge), a0-a0%window+window) // a0 is not negative in a world
		j, bytes := i, int64(0)
		for {
			bytes += recs[j].size
			if bytes >= p.TargetBytes || j+1 == len(recs) || recs[j+1].at >= end {
				break
			}
			j++
		}
		out = append(out, Run{k, recs[i].seq, recs[j].seq})
		i = j + 1
	}
	return out
}

// refLines are the lines of a run, from the slices that made it.
func refLines(w *world, run Run) []chunk.Entry {
	var out []chunk.Entry
	for _, sl := range w.slices {
		if sl.seq < run.First || sl.seq > run.Last {
			continue
		}
		for _, wr := range sl.recs {
			if wr.k == run.Key {
				out = append(out, wr.es...)
			}
		}
	}
	return out
}

func (w *world) allKeys() []Key {
	seen := map[Key]bool{}
	var keys []Key
	for _, sl := range w.slices {
		for _, wr := range sl.recs {
			if !seen[wr.k] {
				seen[wr.k] = true
				keys = append(keys, wr.k)
			}
		}
	}
	return keys
}

// finalRuns closes everything that is open and says what the runs are, with their lines.
func finalRuns(t *testing.T, s *Store) ([]Run, [][]chunk.Entry) {
	t.Helper()
	closeAll(s)
	sn := snap(s)
	require.Empty(t, sn.open)
	runs := s.Closed(0)
	require.Equal(t, sn.closed, runs)
	var content [][]chunk.Entry
	for _, run := range runs {
		es, err := s.ReadRun(run)
		require.NoError(t, err)
		content = append(content, es)
	}
	return runs, content
}

// byKey groups runs by stream.
func byKey(rs []Run) map[Key][]Run {
	out := map[Key][]Run{}
	for _, run := range rs {
		out[run.Key] = append(out[run.Key], run)
	}
	return out
}

// The same slices cut the same runs and give the same lines however they arrive: with the clock moving or not, with the replica
// behind the clock, with the streams of a slice in another order, or one stream after the other.
func TestTheSameSlicesGiveTheSameRunsWhateverTheTiming(t *testing.T) {
	ms := time.Millisecond
	params := []Params{
		{MaxAge: 40 * ms, Window: 200 * ms, TargetBytes: 1500},
		{MaxAge: 25 * ms, Window: 110 * ms, TargetBytes: 6000},
		{MaxAge: 100 * ms, Window: 70 * ms, TargetBytes: 1 << 40}, // time only, and a run is cut by the window
		{MaxAge: 7 * ms, Window: 30 * ms, TargetBytes: 400},       // most records are a run
		{MaxAge: 3 * ms, Window: 1000 * ms, TargetBytes: 1},       // every record is a run
		{MaxAge: 60 * ms, Window: 60 * ms, TargetBytes: 1 << 40},  // the same, and the window ends it as well
	}
	for pi, p := range params {
		for seed := int64(1); seed <= 3; seed++ {
			t.Run(fmt.Sprintf("params %d seed %d", pi, seed), func(t *testing.T) {
				w := genWorld(rand.New(rand.NewSource(seed*100+int64(pi))), p, 80)
				keys := w.allKeys()

				// the rules, stated again
				var want []Run
				for _, k := range keys {
					want = append(want, refRuns(p, k, w)...)
				}
				sortRuns(want)
				var wantLines [][]chunk.Entry
				for _, run := range want {
					wantLines = append(wantLines, refLines(w, run))
				}
				check := func(t *testing.T, name string, s *Store) {
					t.Helper()
					runs, content := finalRuns(t, s)
					require.Equal(t, want, runs, name)
					require.Equal(t, wantLines, content, name)
				}
				// with a time cut, the clock closes runs that nothing else would have
				timeCuts := p.TargetBytes >= 1500

				// 1. the clock follows the slices, the replica holds all it lists, the runs close as soon as they can
				s1 := openP(t, p)
				steps := make([]step, len(w.slices))
				for i, sl := range w.slices {
					steps[i] = step{clock: sl.at, held: sl.seq}
				}
				if closed := w.play(t, s1, steps, 0, nil, nil); timeCuts {
					require.Positive(t, closed, "the clock closes runs before the end")
				}
				check(t, "in step with the clock", s1)

				// 2. random timelines: the clock runs ahead of what the replica holds, and stands still, and ticks
				for v := int64(0); v < 3; v++ {
					s2 := openP(t, p)
					steps := genSteps(rand.New(rand.NewSource(seed*7+v)), w)
					closed := w.play(t, s2, steps[:len(steps)-1], 0, nil, nil)
					if timeCuts {
						require.Positive(t, closed, "timeline %d", v)
					}
					check(t, fmt.Sprintf("random timeline %d", v), s2)
				}

				// 3. the clock says nothing until the end
				s3 := openP(t, p)
				for _, sl := range w.slices {
					for _, wr := range sl.recs {
						require.NoError(t, s3.Append(wr.k, sl.seq, sl.at, wr.es))
					}
				}
				check(t, "no clock", s3)

				// 4. the streams of a slice in another order, and a call after each record, with a truthful coverage
				s4 := openP(t, p)
				rng := rand.New(rand.NewSource(seed))
				for _, sl := range w.slices {
					recs := append([]wrec(nil), sl.recs...)
					rng.Shuffle(len(recs), func(i, j int) { recs[i], recs[j] = recs[j], recs[i] })
					for _, wr := range recs {
						require.NoError(t, s4.Append(wr.k, sl.seq, sl.at, wr.es))
						s4.CloseExpired(sl.at, w.covered(sl.seq-1)) // the slice itself is not held yet
					}
				}
				check(t, "shuffled", s4)

				// 5. one stream after the other, in a random order of streams: nothing is held, so nothing closes early
				s5 := openP(t, p)
				order := append([]Key(nil), keys...)
				rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
				for _, k := range order {
					for _, sl := range w.slices {
						for _, wr := range sl.recs {
							if wr.k == k {
								require.NoError(t, s5.Append(k, sl.seq, sl.at, wr.es))
								require.Zero(t, s5.CloseExpired(sl.at+p.scale(), no))
							}
						}
					}
				}
				check(t, "by stream", s5)
			})
		}
	}
}

// Two stores fed the same records in the same order, with the same calls, hold the same runs, the same files and the same bytes.
func TestTwoStoresFedTheSameRecordsCutTheSameRuns(t *testing.T) {
	ms := time.Millisecond
	p := Params{MaxAge: 25 * ms, Window: 110 * ms, TargetBytes: 3000}
	w := genWorld(rand.New(rand.NewSource(99)), p, 70)
	steps := genSteps(rand.New(rand.NewSource(98)), w)
	a, b := openP(t, p), openP(t, p)
	var snaps []snapshot
	w.play(t, a, steps, 0, nil, func(int) { snaps = append(snaps, snap(a)) })
	j := 0
	w.play(t, b, steps, 0, nil, func(int) {
		require.Equal(t, snaps[j], snap(b), "look %d", j)
		j++
	})
	require.Equal(t, len(steps), j)
	require.Equal(t, a.Stats(), b.Stats())
	for _, k := range w.allKeys() {
		require.Equal(t, fileBytes(t, a, k), fileBytes(t, b, k))
	}
	require.Equal(t, floors(a), floors(b))
}

// ---------------------------------------------------------------- starting from the middle

// pickParams makes parameters from a few values that cut often: runs of a few slices, and a window that is a few runs long.
func pickParams(rng *rand.Rand) Params {
	ms := time.Millisecond
	maxAges := []time.Duration{3 * ms, 7 * ms, 25 * ms, 40 * ms, 100 * ms}
	windows := []time.Duration{30 * ms, 70 * ms, 110 * ms, 200 * ms}
	targetBytes := []int64{1, 400, 1500, 6000, 1 << 40}
	// a block of a chunk, in which nothing is measured, or small ones, in which every run is measured several times
	blockBytes := []int64{0, 120, 700}
	return Params{
		MaxAge:      maxAges[rng.Intn(len(maxAges))],
		Window:      windows[rng.Intn(len(windows))],
		TargetBytes: targetBytes[rng.Intn(len(targetBytes))],
		BlockBytes:  blockBytes[rng.Intn(len(blockBytes))],
	}
}

// Seeded at a chain point of a stream, the end of one of its runs, a store that is fed only the later records cuts the runs that a
// store that saw everything from the start cuts after it. Without the seed a store that starts in the middle of a stream's runs
// cuts others: the seed matters.
func TestASeededStoreCutsTheSameLaterRunsAsOneThatSawEverything(t *testing.T) {
	rng := rand.New(rand.NewSource(20240607))
	var streams, mustDiffer, differed, laterRuns, seededNonEmpty int
	for trial := 0; trial < 150; trial++ {
		p := pickParams(rng)
		w := genMixedWorld(rng, p, 40+rng.Intn(60), 2, 3, 6)
		n := uint64(len(w.slices))

		full := openP(t, p)
		w.play(t, full, []step{{clock: farFuture, held: n}}, 0, nil, nil)
		fullRuns, fullLines := finalRuns(t, full)
		want := byKey(fullRuns)
		wantLines := map[Run][]chunk.Entry{}
		for i, run := range fullRuns {
			wantLines[run] = fullLines[i]
		}

		// a replica that starts after slice `from`, with the progress that the core holds: some runs of each stream are flushed, at
		// least all that begin at or before `from` (the slices before it are not listed, so they must not be left to flush)
		from := uint64(rng.Intn(int(n) + 1))
		progress := map[Key]uint64{}
		flushed := map[Key]int{}
		for k, rs := range want {
			need := 0
			for need < len(rs) && rs[need].First <= from {
				need++
			}
			i := need + rng.Intn(len(rs)-need+1)
			flushed[k] = i
			if i > 0 {
				progress[k] = rs[i-1].Last
			}
		}

		seeded, unseeded, onlyLater := openP(t, p), openP(t, p), openP(t, p)
		for _, sl := range w.slices {
			if sl.seq <= from {
				continue
			}
			for _, wr := range sl.recs {
				if !seeded.Has(wr.k) {
					seeded.Seed(wr.k, progress[wr.k])
				}
				require.NoError(t, seeded.Append(wr.k, sl.seq, sl.at, wr.es))
				require.NoError(t, unseeded.Append(wr.k, sl.seq, sl.at, wr.es))
				if sl.seq > progress[wr.k] {
					if !onlyLater.Has(wr.k) {
						onlyLater.Seed(wr.k, progress[wr.k])
					}
					require.NoError(t, onlyLater.Append(wr.k, sl.seq, sl.at, wr.es))
				}
			}
		}
		for name, s := range map[string]*Store{"seeded": seeded, "only the later records": onlyLater} {
			runs, content := finalRuns(t, s)
			got := byKey(runs)
			for k, rs := range want {
				tail := rs[flushed[k]:]
				if len(tail) == 0 {
					require.Empty(t, got[k], "trial %d %s: %v has nothing left to cut", trial, name, k)
				} else {
					require.Equal(t, tail, got[k], "trial %d %s: the runs of %v after the seed", trial, name, k)
				}
				for _, run := range tail {
					for i, x := range runs {
						if x == run {
							require.Equal(t, wantLines[run], content[i], "trial %d %s: the lines of %v", trial, name, run)
						}
					}
				}
			}
			require.Len(t, runs, countRuns(want, flushed), "trial %d %s: and no run besides", trial, name)
		}

		// without the seed
		runs, _ := finalRuns(t, unseeded)
		got := byKey(runs)
		for k, rs := range want {
			tail := rs[flushed[k]:]
			streams++
			laterRuns += len(tail)
			if flushed[k] > 0 {
				seededNonEmpty++
			}
			// a flushed record that the replica downloads (it is above `from`) is cut into a run when there is no seed
			beyond := false
			for _, run := range rs[:flushed[k]] {
				if run.Last > from {
					beyond = true
				}
			}
			same := len(tail) == len(got[k])
			for i := 0; same && i < len(tail); i++ {
				same = tail[i] == got[k][i]
			}
			if beyond {
				mustDiffer++
				require.False(t, same, "trial %d: %v has flushed records above %d, and a store with no seed cuts them into a run", trial, k, from)
			} else {
				require.True(t, same, "trial %d: a store that starts at a chain point needs no seed", trial)
			}
			if !same {
				differed++
			}
		}
	}
	t.Logf("%d streams, %d runs after the seeds, %d streams with a flushed prefix, %d streams that a store without a seed gets wrong", streams, laterRuns, seededNonEmpty, differed)
	require.Greater(t, laterRuns, 300)
	require.Greater(t, seededNonEmpty, 100)
	require.Greater(t, mustDiffer, 50, "the seed is needed in many cases")
	require.Equal(t, mustDiffer, differed)
}

func countRuns(want map[Key][]Run, flushed map[Key]int) int {
	n := 0
	for k, rs := range want {
		n += len(rs) - flushed[k]
	}
	return n
}

// A seed that is not the end of a run is no chain point: a store that is seeded in the middle of a run cuts the stream differently
// from then on. The test is what the package comment says: seed at the end of a run, not at any record.
func TestASeedInTheMiddleOfARunCutsOtherRuns(t *testing.T) {
	k := Key{"t", 1}
	p := Params{MaxAge: 100, Window: 1000, TargetBytes: 1 << 40}
	recs := []rec{{1, 10}, {2, 50}, {3, 90}, {4, 120}, {5, 150}, {6, 250}}
	build := func(seed uint64, from uint64) []Run {
		s := openP(t, p)
		if seed > 0 {
			s.Seed(k, seed)
		}
		for _, x := range recs {
			if x.seq > from {
				put(t, s, k, x.seq, x.at, 1)
			}
		}
		closeAll(s)
		return s.Closed(0)
	}
	full := build(0, 0)
	require.Equal(t, runs(k, 1, 3, 4, 5, 6, 6), full, "[10,110), [120,220) and a run that begins at 250")
	// seeded at the end of a run: the same
	require.Equal(t, runs(k, 4, 5, 6, 6), build(3, 3))
	require.Equal(t, runs(k, 6, 6), build(5, 5))
	// seeded in the middle of the first run: it starts at record 3, whose age is 90, and ends at 190, with 4 and 5 in it
	require.Equal(t, runs(k, 3, 5, 6, 6), build(2, 2))
	require.NotEqual(t, full[1:], build(2, 2))
}

// ---------------------------------------------------------------- the protocol: a replica that starts later

// A replica that starts later, from the slices the core lists and the progress it holds, cuts the same runs as one that was there
// from the start, for every run that is not flushed yet, and builds the same chunks. The leader flushes some of its runs, the core
// keeps the progress of each stream, and finalizes the prefix that FinalizableThrough says, and deletes the progress that the
// prefix implies.
func TestAReplicaThatStartsLaterFromTheCoresStateCutsTheSameRuns(t *testing.T) {
	ms := time.Millisecond
	scenarios := []struct {
		p                   Params
		thick, medium, thin int
	}{
		{Params{MaxAge: 40 * ms, Window: 200 * ms, TargetBytes: 1500}, 3, 6, 14},
		{Params{MaxAge: 25 * ms, Window: 110 * ms, TargetBytes: 6000}, 3, 6, 14},
		{Params{MaxAge: 100 * ms, Window: 70 * ms, TargetBytes: 1 << 40}, 3, 6, 14},
		{Params{MaxAge: 7 * ms, Window: 30 * ms, TargetBytes: 400}, 3, 6, 14},
		{Params{MaxAge: 40 * ms, Window: 200 * ms, TargetBytes: 700}, 1, 0, 0},
		{Params{MaxAge: 40 * ms, Window: 100 * ms, TargetBytes: 1000}, 2, 1, 0},
	}
	const samples = 6
	var checked, finalizedAhead, straddling, withoutSeedDiffers int
	for pi, sc := range scenarios {
		p := sc.p
		for seed := int64(1); seed <= 3; seed++ {
			t.Run(fmt.Sprintf("params %d seed %d", pi, seed), func(t *testing.T) {
				w := genMixedWorld(rand.New(rand.NewSource(seed*1000+int64(pi))), p, 100, sc.thick, sc.medium, sc.thin)
				steps := genSteps(rand.New(rand.NewSource(seed*31+int64(pi))), w)
				rng := rand.New(rand.NewSource(seed*17 + int64(pi)))
				isSample := map[int]bool{}
				for _, j := range rng.Perm(len(steps))[:samples] {
					isSample[j] = true
				}

				progress := map[Key]uint64{} // the rows of the core
				var finalized uint64
				var flushedRuns []Run
				a := openP(t, p)
				w.play(t, a, steps, 0, nil, func(j int) {
					clock := steps[j].clock
					// the leader flushes some of what is closed, the oldest runs of each stream first, and tells the core
					closed := a.Closed(0)
					for i := 0; i < len(closed); {
						e := i
						for e < len(closed) && closed[e].Key == closed[i].Key {
							e++
						}
						for _, run := range closed[i : i+rng.Intn(e-i+1)] {
							a.MarkFlushed(run, clock)
							progress[run.Key] = max(progress[run.Key], run.Last)
							flushedRuns = append(flushedRuns, run)
						}
						i = e
					}
					// the core finalizes what the leader says, and deletes the progress that the finalized prefix implies
					if rng.Intn(3) == 0 {
						f := a.FinalizableThrough(steps[j].held)
						if f > finalized {
							finalized = f
							for k, through := range progress {
								if through <= finalized {
									delete(progress, k)
								}
							}
						}
						a.Forget(f, clock)
					}
					// no slice is finalized while a stream has an unflushed record in it, and what is flushed is known to the core
					// before the slice that holds its last record is finalized
					sn := snap(a)
					for _, run := range append(append([]Run(nil), sn.open...), sn.closed...) {
						require.Greater(t, run.First, finalized, "an unflushed run at or below the finalized prefix")
					}
					for _, run := range flushedRuns {
						require.True(t, run.Last <= finalized || progress[run.Key] >= run.Last, "the core does not know that %v is flushed", run)
					}
					if !isSample[j] {
						return
					}

					// a replica that starts now
					b, c := openP(t, p), openP(t, p)
					rows := map[Key]uint64{}
					for k, through := range progress {
						rows[k] = through
					}
					w.play(t, b, steps[:j+1], finalized, func(k Key) uint64 { return rows[k] }, nil)
					w.play(t, c, steps[:j+1], finalized, nil, nil)
					sb := snap(b)
					require.Equal(t, sn.open, sb.open, "look %d: the runs that are open, finalized %d", j, finalized)
					require.Equal(t, sn.closed, sb.closed, "look %d: the runs that are closed and not flushed", j)
					for _, run := range append(append([]Run(nil), sn.open...), sn.closed...) {
						la, err := a.ReadRun(run)
						require.NoError(t, err)
						lb, err := b.ReadRun(run)
						require.NoError(t, err)
						require.Equal(t, la, lb, "look %d: the lines of %v", j, run)
					}
					sc := snap(c)
					if fmt.Sprint(sn) != fmt.Sprint(sc) {
						withoutSeedDiffers++
					}
					checked++
					if finalized > 0 {
						finalizedAhead++
					}
					for _, through := range rows {
						if through > finalized {
							straddling++
						}
					}
				})
			})
		}
	}
	t.Logf("%d replicas started at a look, %d after a finalized prefix, %d progress rows above it, %d that would be wrong without the seeds",
		checked, finalizedAhead, straddling, withoutSeedDiffers)
	require.Equal(t, len(scenarios)*3*samples, checked)
	require.Greater(t, finalizedAhead, checked/3, "most of them start after a prefix that the core finalized")
	require.Greater(t, straddling, 10, "and with progress above it")
	require.Greater(t, withoutSeedDiffers, 5, "the seeds matter")
}
