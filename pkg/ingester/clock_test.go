package ingester

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

// The clock of the core is replicated and monotone: every update moves it to the time of its
// request if that is later, in the same transaction, and every time the core records is a value of
// it. These tests send requests whose times go back, which must not move the clock back.

// The clock is the largest time any update has carried, under any sequence of updates and any
// times, decreasing ones included, and every slice is adopted at the clock of its request.
func TestCore_ClockIsMonotoneUnderAnyUpdates(t *testing.T) {
	times := []int64{-7, 0, 1, 5, 40, 40, 100, 100, 250, 1000, 3, 2, 999}
	for seed := int64(1); seed <= 20; seed++ {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			rnd := rand.New(rand.NewSource(seed))
			c := newCore(t)
			var want int64
			adoptedAt := map[uint64]int64{}
			for step := 0; step < 80; step++ {
				at := times[rnd.Intn(len(times))]
				if rnd.Intn(3) == 0 {
					at = int64(rnd.Intn(2000)) - 200
				}
				last := progress(t, c).LastSeq
				want = max(want, at)

				switch kind := rnd.Intn(6); kind {
				case 0:
					adoptOK(t, c, at, staged(uint64(1000+step)))
					adoptedAt[last+1] = want
				case 1:
					// slices the core has, or nothing: the clock moves all the same
					if rows := sliceRows(t, c); len(rows) > 0 {
						there := rows[rnd.Intn(len(rows))]
						require.EqualValues(t, 0, adoptCount(t, c, at, &corepb.StagedSlice{Path: there.ObjectPath, Length: 1, KeyHi: 1}), "an adoption of a slice that is there")
					} else {
						require.EqualValues(t, 0, adoptCount(t, c, at))
					}
				case 2:
					finalizeThrough(t, c, at, uint64(rnd.Intn(int(last)+2)))
				case 3:
					ackReportsAt(t, c, at, uint64(rnd.Intn(2*int(last)+4)))
				case 4:
					runGC(t, c, at, time.Duration(rnd.Intn(300)))
				case 5:
					require.EqualValues(t, want, tick(t, c, at), "Tick answers with the clock after the call")
				}
				require.EqualValues(t, want, clockOf(t, c), "step %d: the clock is the largest time so far, not the last one (%d)", step, at)
			}
			audit(t, c)

			// every slice that is left was adopted at the clock of its request, and so adoption times do
			// not go back with the sequence numbers
			states := sliceStates(t, c)
			for seq, s := range states {
				require.Equal(t, adoptedAt[seq], s.adoptedAt, "slice %d", seq)
			}
			requireAdoptionTimesGrow(t, states, want)
		})
	}
}

// The adoption time of a slice is the clock after the request has moved it.
func TestCore_AdoptedAtIsTheClock(t *testing.T) {
	t.Run("a request behind the clock adopts at the clock", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 500, staged(1))
		adoptOK(t, c, 300, staged(2))
		adoptOK(t, c, 700, staged(3))
		adoptOK(t, c, 100, staged(4), staged(5))

		for seq, at := range map[uint64]int64{1: 500, 2: 500, 3: 700, 4: 700, 5: 700} {
			require.EqualValues(t, at, sliceRow(t, c, seq).AdoptedAt, "slice %d", seq)
		}
		require.EqualValues(t, 700, clockOf(t, c))
		requireAdoptionTimesGrow(t, sliceStates(t, c), 700)
		audit(t, c)
	})

	t.Run("it is the clock and not the time of the request, nor the time the object was registered", func(t *testing.T) {
		c := newCore(t)
		tick(t, c, 9000)
		late := stagedKeys(1, 0, 5)
		late.RegisteredAt = 50_000
		adoptOK(t, c, 100, late)
		require.EqualValues(t, 9000, sliceRow(t, c, 1).AdoptedAt, "the request is behind the clock, and the object is ahead of it")
		adoptOK(t, c, 12_000, staged(2))
		require.EqualValues(t, 12_000, sliceRow(t, c, 2).AdoptedAt)
	})

	t.Run("the slices of one request are adopted together", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3))
		for seq := uint64(1); seq <= 3; seq++ {
			require.EqualValues(t, 100, sliceRow(t, c, seq).AdoptedAt)
		}
	})

	t.Run("a tick moves the time of the adoptions after it", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1))
		require.EqualValues(t, 900, tick(t, c, 900))
		adoptOK(t, c, 800, staged(2))
		require.EqualValues(t, 100, sliceRow(t, c, 1).AdoptedAt, "a slice keeps its time")
		require.EqualValues(t, 900, sliceRow(t, c, 2).AdoptedAt, "and the next one is not adopted before the tick")
	})

	t.Run("a request that adopts nothing adopts nothing, and still moves the clock", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1))
		require.EqualValues(t, 0, adoptCount(t, c, 400, staged(1)))
		require.Nil(t, sliceRow(t, c, 2))
		require.EqualValues(t, 400, clockOf(t, c))
		adoptOK(t, c, 200, staged(2))
		require.EqualValues(t, 400, sliceRow(t, c, 2).AdoptedAt)
	})

	t.Run("a slice that the core has keeps the time it has", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1))
		require.EqualValues(t, 1, adoptCount(t, c, 900, staged(1), staged(2)))
		require.EqualValues(t, 100, sliceRow(t, c, 1).AdoptedAt, "listed again, and not adopted again")
		require.EqualValues(t, 900, sliceRow(t, c, 2).AdoptedAt)
		require.EqualValues(t, 900, clockOf(t, c))
	})

	t.Run("an object that is adopted again after its slice was purged is adopted at the clock of that time", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1))
		finalizeThrough(t, c, 200, 1)
		ackReports(t, c, 2, 3) // both marks are delivered: nothing owed keeps the object known
		runGC(t, c, 300, 0)
		adoptOK(t, c, 250, staged(1))
		require.EqualValues(t, 300, sliceRow(t, c, 2).AdoptedAt, "the request is behind the clock")
		requireAdoptionTimesGrow(t, sliceStates(t, c), 300)
	})
}

// finalized_at is the clock too, so a request behind the clock finalizes at the clock.
func TestCore_FinalizedAtIsTheClock(t *testing.T) {
	c := newCore(t)
	adoptOK(t, c, 100, staged(1), staged(2), staged(3), staged(4))

	require.EqualValues(t, 1, finalizeThrough(t, c, 50, 1))
	require.EqualValues(t, 100, sliceRow(t, c, 1).FinalizedAt, "the request is behind the clock")

	require.EqualValues(t, 1, finalizeThrough(t, c, 600, 2))
	require.EqualValues(t, 600, sliceRow(t, c, 2).FinalizedAt)

	require.EqualValues(t, 1, finalizeThrough(t, c, 300, 3))
	require.EqualValues(t, 600, sliceRow(t, c, 3).FinalizedAt, "it does not go back to the time of the request")

	require.EqualValues(t, 1000, tick(t, c, 1000))
	require.EqualValues(t, 1, finalizeThrough(t, c, 10, 4))
	require.EqualValues(t, 1000, sliceRow(t, c, 4).FinalizedAt, "a tick moved it")

	requireFinalizedIndexByClock(t, c, 100, 600, 600, 1000)
	audit(t, c)
}

// requireFinalizedIndexByClock checks the finalized index lists the slices in the order of the
// clock they were finalized at, which are the given times, one for each slice, seq 1 first.
func requireFinalizedIndexByClock(t *testing.T, c *Core, at ...int64) {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	var got []int64
	require.NoError(t, c.slices.EachFinalized(txn, func(finalizedAt int64, seq uint64) (bool, error) {
		got = append(got, finalizedAt)
		return true, nil
	}))
	require.Equal(t, at, got)
}

// Tick moves the clock and nothing else, and is idempotent.
func TestCore_Tick(t *testing.T) {
	t.Run("advances, and answers with the clock after the call", func(t *testing.T) {
		c := newCore(t)
		require.EqualValues(t, 0, clockOf(t, c), "a core that has seen no time")
		require.EqualValues(t, 0, tick(t, c, 0))
		require.EqualValues(t, 100, tick(t, c, 100))
		require.EqualValues(t, 101, tick(t, c, 101))
		require.EqualValues(t, 101, clockOf(t, c))
		audit(t, c)
	})

	t.Run("a repeated or a smaller time moves nothing", func(t *testing.T) {
		c := newCore(t)
		tick(t, c, 500)
		bytesBefore := snapshotBytes(t, c)
		rows := countRows(t, c)
		for _, at := range []int64{500, 499, 0, -1, 1, 250, 500} {
			require.EqualValues(t, 500, tick(t, c, at), "time %d", at)
		}
		require.EqualValues(t, 500, clockOf(t, c))
		require.Equal(t, bytesBefore, snapshotBytes(t, c), "nothing was written")
		require.Equal(t, rows, countRows(t, c))
	})

	t.Run("a time before the first moves nothing either", func(t *testing.T) {
		c := newCore(t)
		require.EqualValues(t, 0, tick(t, c, -5), "the clock starts at 0 and does not go below it")
		require.Zero(t, countRows(t, c))
	})

	t.Run("changes nothing but the clock", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(4), staged(5))
		finalizeThrough(t, c, 150, 2)
		slices := sliceStates(t, c)
		listed := listSeqs(t, c, 0)
		reports := reportRows(t, c, 0)
		rows := countRows(t, c)
		requireLastSeq(t, c, 4)

		require.EqualValues(t, 9000, tick(t, c, 9000))
		require.Equal(t, slices, sliceStates(t, c))
		require.Equal(t, listed, listSeqs(t, c, 0))
		require.Equal(t, reports, reportRows(t, c, 0))
		require.Equal(t, rows, countRows(t, c))
		requireLastSeq(t, c, 4)
		require.EqualValues(t, 9000, clockOf(t, c))
		audit(t, c)
	})

	t.Run("it is an update of the shard: any core with the same updates has the same clock", func(t *testing.T) {
		a, b := newCore(t), newCore(t)
		for _, c := range []*Core{a, b} {
			adoptOK(t, c, 100, staged(1))
			tick(t, c, 300)
			tick(t, c, 200)
			finalizeThrough(t, c, 250, 1)
		}
		require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, b))
		require.EqualValues(t, 300, sliceRow(t, a, 1).FinalizedAt)
	})
}

// Every update moves the clock to the time of its request if that is later, the ones that otherwise
// change nothing included, and moves nothing if it is not.
func TestCore_EveryUpdateMovesTheClock(t *testing.T) {
	for _, tc := range []struct {
		name   string
		update func(t *testing.T, c *Core, at int64)
	}{
		{"an adoption of slices the core has", func(t *testing.T, c *Core, at int64) {
			require.EqualValues(t, 0, adoptCount(t, c, at, staged(3), staged(1), staged(3)))
		}},
		{"an adoption of nothing", func(t *testing.T, c *Core, at int64) {
			require.EqualValues(t, 0, adoptCount(t, c, at))
		}},
		{"a finalize of slices that are finalized", func(t *testing.T, c *Core, at int64) {
			require.EqualValues(t, 0, finalizeThrough(t, c, at, 1))
		}},
		{"a finalize below every slice", func(t *testing.T, c *Core, at int64) {
			require.EqualValues(t, 0, finalizeThrough(t, c, at, 0))
		}},
		{"an acknowledgement of nothing that is owed", func(t *testing.T, c *Core, at int64) {
			ackReportsAt(t, c, at, 99, 5, 7)
		}},
		{"a GC that purges nothing", func(t *testing.T, c *Core, at int64) {
			require.EqualValues(t, 0, runGC(t, c, at, time.Hour).PurgedSlices)
		}},
		{"a tick", func(t *testing.T, c *Core, at int64) {
			tick(t, c, at)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCore(t)
			adoptOK(t, c, 100, staged(1), staged(2), staged(3))
			finalizeThrough(t, c, 150, 1)
			require.EqualValues(t, 150, clockOf(t, c))
			slices := sliceStates(t, c)
			reports := reportRows(t, c, 0)

			// later than the clock: it moves
			tc.update(t, c, 400)
			require.EqualValues(t, 400, clockOf(t, c))
			require.Equal(t, slices, sliceStates(t, c), "and the rest is as it was")
			require.Equal(t, reports, reportRows(t, c, 0))
			requireLastSeq(t, c, 3)
			audit(t, c)

			// earlier, or the same: it does not, and nothing is written
			bytesBefore := snapshotBytes(t, c)
			for _, at := range []int64{400, 399, 150, 0, -1} {
				tc.update(t, c, at)
				require.EqualValues(t, 400, clockOf(t, c), "time %d", at)
			}
			require.Equal(t, bytesBefore, snapshotBytes(t, c))
		})
	}

	t.Run("a request the core rejects changes nothing, the clock included", func(t *testing.T) {
		c := newCoreWithBounds(t, 0, 0x7fffffff)
		adoptOK(t, c, 100, stagedKeys(1, 0, 0x10))
		bytesBefore := snapshotBytes(t, c)
		r := adopt(t, c, 5000, stagedKeys(2, 0x80000000, 0x80000001))
		require.Equal(t, "range_mismatch", errReason(r.ApplicationError))
		r = adopt(t, c, 6000, staged(7), nil)
		require.NotNil(t, r.ApplicationError, "a slice that is not there")
		require.EqualValues(t, 100, clockOf(t, c))
		require.Equal(t, bytesBefore, snapshotBytes(t, c))
	})

	t.Run("a read does not move it", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1))
		finalizeThrough(t, c, 100, 1)
		bytesBefore := snapshotBytes(t, c)
		r, err := c.ListReports(&coreapis.ListReportsRequest{Now: 99999, Payload: &corepb.ListReportsRequest{}}, nil)
		require.NoError(t, err)
		require.Len(t, r.Payload.Reports, 2)
		progress(t, c)
		require.EqualValues(t, 100, clockOf(t, c))
		require.Equal(t, bytesBefore, snapshotBytes(t, c))
	})
}

// ListSlices answers with the clock, read with the slices.
func TestCore_ListSlicesReportsTheClock(t *testing.T) {
	list := func(t *testing.T, c *Core, after uint64, limit int32) *corepb.ListSlicesResponse {
		t.Helper()
		r, err := c.ListSlices(&coreapis.ListSlicesRequest{Payload: &corepb.ListSlicesRequest{AfterSeq: after, Limit: limit}}, nil)
		require.NoError(t, err)
		require.Nil(t, r.ApplicationError)
		return r.Payload
	}

	t.Run("it is at least the adoption time of every slice listed", func(t *testing.T) {
		c := newCore(t)
		require.EqualValues(t, 0, list(t, c, 0, 0).Clock)

		adoptOK(t, c, 100, staged(1))
		adoptOK(t, c, 300, staged(2))
		adoptOK(t, c, 200, staged(3))
		l := list(t, c, 0, 0)
		require.Len(t, l.Slices, 3)
		require.EqualValues(t, 300, l.Clock)
		var last int64
		for _, s := range l.Slices {
			require.LessOrEqual(t, s.AdoptedAt, l.Clock)
			require.GreaterOrEqual(t, s.AdoptedAt, last, "in order of seq")
			last = s.AdoptedAt
		}
		require.EqualValues(t, 300, l.Slices[2].AdoptedAt, "the slice that was adopted after the clock moved")
	})

	t.Run("it is there when no slice is", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2))
		finalizeThrough(t, c, 900, 2)
		l := list(t, c, 0, 0)
		require.Empty(t, l.Slices)
		require.EqualValues(t, 900, l.Clock, "a worker that finds nothing to do still learns the time")
		tick(t, c, 1000)
		require.EqualValues(t, 1000, list(t, c, 0, 0).Clock)
		require.EqualValues(t, 1000, list(t, c, ^uint64(0), 5).Clock, "whatever the page")
		require.EqualValues(t, 1000, list(t, c, 0, 1).Clock)
	})

	t.Run("every page has the clock of its own read", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3), staged(4))
		first := list(t, c, 0, 2)
		require.Len(t, first.Slices, 2)
		require.EqualValues(t, 100, first.Clock)

		tick(t, c, 700)
		second := list(t, c, first.Slices[1].Seq, 2)
		require.Len(t, second.Slices, 2)
		require.EqualValues(t, 700, second.Clock, "the update between the two reads is in the second one")
		require.GreaterOrEqual(t, second.Clock, first.Clock)
	})
}

// A read of the slices and the clock is one snapshot of the core: the clock is never behind the
// adoption time of a slice that the same response lists, and not ahead of the last one, however the
// updates go on meanwhile.
func TestCore_ListSlicesReadsTheClockWithTheSlices(t *testing.T) {
	c := newCore(t)
	const n = 1000
	done := make(chan error, 1)
	// the writer is let finish before the store is closed, whether the test passes or fails
	var writer sync.WaitGroup
	writer.Add(1)
	t.Cleanup(writer.Wait)
	go func() {
		defer writer.Done()
		for i := uint64(1); i <= n; i++ {
			// the times of the requests go back now and then, the clock does not
			now := int64(i) * 10
			if i%7 == 0 {
				now -= 25
			}
			r, err := c.AdoptSlices(&coreapis.AdoptSlicesRequest{Now: now, Payload: &corepb.AdoptSlicesRequest{
				Slices: []*corepb.StagedSlice{staged(i)},
			}}, nil)
			if err != nil || r.ApplicationError != nil || r.Payload.Adopted != 1 {
				done <- fmt.Errorf("adoption %d: %v, %v", i, err, r)
				return
			}
		}
		done <- nil
	}()

	// the reader looks at the end of the list, where the slices that were adopted a moment ago are
	reads := 0
	var after uint64
	for finished := false; !finished; {
		select {
		case err := <-done:
			require.NoError(t, err)
			finished = true
		default:
		}
		r, err := c.ListSlices(&coreapis.ListSlicesRequest{Payload: &corepb.ListSlicesRequest{AfterSeq: after}}, nil)
		require.NoError(t, err)
		for _, s := range r.Payload.Slices {
			require.LessOrEqual(t, s.AdoptedAt, r.Payload.Clock, "slice %d is listed with a clock that is behind it", s.Seq)
			after = max(after, s.Seq-1)
		}
		// adoptions are all that moves this core, and an adoption takes its time from the clock it
		// has just moved: the clock that goes with a list is the time of its last slice, not of one that
		// was adopted after the slices were read
		if l := len(r.Payload.Slices); l > 0 {
			require.Equal(t, r.Payload.Slices[l-1].AdoptedAt, r.Payload.Clock, "the clock is not the one of the slices that are listed with it")
		} else {
			require.EqualValues(t, 0, r.Payload.Clock)
		}
		reads++
	}
	require.Positive(t, reads)
	require.EqualValues(t, n*10, clockOf(t, c))
	audit(t, c)
}

// GC goes by the clock: a slice is due when the clock is retain past its finalization, whatever
// time the request of the GC carries.
func TestCore_RunGCPurgesByTheClock(t *testing.T) {
	t.Run("a request behind the clock purges what the clock made due", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2))
		finalizeThrough(t, c, 1000, 2)
		require.EqualValues(t, 5000, tick(t, c, 5000))

		// at time 1 the slices are not even finalized yet, but the clock is 5000
		require.EqualValues(t, 2, runGC(t, c, 1, 10).PurgedSlices)
		require.Zero(t, countSlices(t, c))
		require.EqualValues(t, 5000, clockOf(t, c), "and the request did not take the clock back")
		audit(t, c)
	})

	t.Run("a request behind the clock purges nothing that the clock does not", func(t *testing.T) {
		c := newCore(t)
		addSlice(t, c, 100)
		finalizeThrough(t, c, 1000, 1)
		require.EqualValues(t, 0, runGC(t, c, 0, 10).PurgedSlices, "the clock is 1000, and the slice was finalized at 1000")
		require.EqualValues(t, 0, runGC(t, c, 1009, 10).PurgedSlices, "the request moves the clock to 1009, which is 9 past")
		require.NotNil(t, sliceRow(t, c, 1))
		require.EqualValues(t, 1, runGC(t, c, 1010, 10).PurgedSlices, "10 past, at the boundary")
		require.EqualValues(t, 1010, clockOf(t, c))
	})

	t.Run("a request ahead of the clock moves it, and is the cutoff", func(t *testing.T) {
		c := newCore(t)
		addSlice(t, c, 100)
		finalizeThrough(t, c, 1000, 1)
		addSlice(t, c, 100)
		finalizeThrough(t, c, 1500, 2)
		require.EqualValues(t, 1, runGC(t, c, 2000, 1000).PurgedSlices, "slice 1 is 1000 old at 2000, slice 2 is 500")
		require.EqualValues(t, 2000, clockOf(t, c))
		require.NotNil(t, sliceRow(t, c, 2))
		require.EqualValues(t, 1, runGC(t, c, 500, 500).PurgedSlices, "and then the clock is the cutoff: 2000 - 1500 = 500")
		require.EqualValues(t, 2000, clockOf(t, c))
		audit(t, c)
	})
}

// The clock is in the Counters row, so a snapshot has it.
func TestCore_SnapshotKeepsTheClock(t *testing.T) {
	t.Run("a restored core has the clock of the snapshot", func(t *testing.T) {
		a := newCore(t)
		adoptOK(t, a, 100, staged(1))
		adoptOK(t, a, 200, staged(2))
		tick(t, a, 300)
		finalizeThrough(t, a, 150, 1)

		b := newCore(t)
		snapshotInto(t, a, b)
		audit(t, b)
		require.EqualValues(t, 300, clockOf(t, b))
		require.Equal(t, dumpReads(t, a), dumpReads(t, b))
		require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, b))

		// it goes on from there: what is adopted after the restore is not adopted before what was
		// adopted before it, whatever the time of the request
		adoptOK(t, b, 10, staged(3))
		require.EqualValues(t, 300, sliceRow(t, b, 3).AdoptedAt)
		requireAdoptionTimesGrow(t, sliceStates(t, b), 300)
		require.EqualValues(t, 1, finalizeThrough(t, b, 20, 2))
		require.EqualValues(t, 300, sliceRow(t, b, 2).FinalizedAt)
		audit(t, b)
	})

	t.Run("a core that has only seen time", func(t *testing.T) {
		a := newCore(t)
		tick(t, a, 4242)
		b := newCore(t)
		snapshotInto(t, a, b)
		require.EqualValues(t, 4242, clockOf(t, b))
		require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, b))
	})

	t.Run("a core with no clock restores none", func(t *testing.T) {
		a := newCore(t)
		b := newCore(t)
		tick(t, b, 99)
		snapshotInto(t, a, b)
		require.EqualValues(t, 0, clockOf(t, b), "restore replaces the clock that was there, as it does the rest")
	})

	t.Run("the halves of a split have the clock of the parent", func(t *testing.T) {
		parent, low, high := splitHalves(t)
		require.EqualValues(t, 5001, clockOf(t, parent))
		require.EqualValues(t, 5001, clockOf(t, low), "the counters belong to every shard")
		require.EqualValues(t, 5001, clockOf(t, high))
	})

	t.Run("a clock restored from the replace is the snapshot's, not the larger", func(t *testing.T) {
		from := newCore(t)
		tick(t, from, 100)
		to := newCore(t)
		tick(t, to, 9000)
		snapshotInto(t, from, to)
		require.EqualValues(t, 100, clockOf(t, to))
	})
}

// A merge seed takes the larger clock, like the larger next number, each on its own, whichever
// snapshot comes first.
func TestCore_RestoreMergeTakesTheLargestClock(t *testing.T) {
	// x is ahead in time and behind in numbers, y the other way round: both are halves of a parent
	// that had adopted one slice, and only y went on adopting, so that the numbers do not meet
	build := func(t *testing.T) (x, y *Core) {
		t.Helper()
		badgerStore := newStore(t)
		parent := newCoreOn(t, badgerStore, []byte{0xcc, 0x00, 0x00, 0x00}, 0, full)
		adoptOK(t, parent, 50, stagedKeys(1, 0, 1))
		x = newCoreOn(t, badgerStore, []byte{0xcc, 0x00, 0x00, 0x01}, 0, 0x7fffffff)
		y = newCoreOn(t, badgerStore, []byte{0xcc, 0x00, 0x00, 0x02}, 0x80000000, full)
		snapshotInto(t, parent, x)
		snapshotInto(t, parent, y)
		tick(t, x, 9000)
		adoptOK(t, y, 400, stagedKeys(7, 0x80000000, 0x80000001), stagedKeys(8, 0x80000002, 0x80000003), stagedKeys(9, 0x80000004, 0x80000005))
		tick(t, y, 800)
		require.EqualValues(t, 9000, clockOf(t, x))
		require.EqualValues(t, 800, clockOf(t, y))
		requireLastSeq(t, x, 1)
		requireLastSeq(t, y, 4)
		return x, y
	}

	for _, order := range []string{"x then y", "y then x"} {
		t.Run(order, func(t *testing.T) {
			x, y := build(t)
			merged := newCoreOn(t, x.badgerStore.Store(), []byte{0xcc, 0x00, 0x00, 0x03}, 0, full)
			if order == "x then y" {
				require.NoError(t, merged.Restore(snapshotReader(t, x), snapshotReader(t, y)))
			} else {
				require.NoError(t, merged.Restore(snapshotReader(t, y), snapshotReader(t, x)))
			}
			audit(t, merged)
			require.EqualValues(t, 9000, clockOf(t, merged), "the larger clock, which is not the one of the larger numbering")
			requireLastSeq(t, merged, 4, "and the larger numbering, which is not the one of the larger clock")
			require.Equal(t, []uint64{1, 2, 3, 4}, allSeqs(t, merged))

			// the slices keep the times they were adopted at, and none is after the clock
			require.EqualValues(t, 50, sliceRow(t, merged, 1).AdoptedAt)
			require.EqualValues(t, 400, sliceRow(t, merged, 4).AdoptedAt)
			adoptOK(t, merged, 1, staged(10))
			require.EqualValues(t, 5, seqOfPath(t, merged, object(10)), "the number goes on from y's")
			require.EqualValues(t, 9000, sliceRow(t, merged, 5).AdoptedAt)
		})
	}
}

// A request of Tick passes the validating wrapper with nothing in it.
func TestCore_ValidatingWrapperAcceptsATick(t *testing.T) {
	core := newCore(t)
	c := coreapis.NewCowboyIngesterValidatingCore(core)
	r, err := c.Tick(&coreapis.TickRequest{Now: 77, Payload: &corepb.TickRequest{}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	require.EqualValues(t, 77, r.Payload.Clock)
	require.EqualValues(t, 77, clockOf(t, core))
}

// ackReportsAt acknowledges the marks with these ids at the time at and requires that the core
// took the request.
func ackReportsAt(t *testing.T, c *Core, at int64, ids ...uint64) {
	t.Helper()
	r, err := c.AckReports(&coreapis.AckReportsRequest{Now: at, Payload: &corepb.AckReportsRequest{Ids: ids}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError, "%v", r.ApplicationError)
	require.NotNil(t, r.Payload)
}
