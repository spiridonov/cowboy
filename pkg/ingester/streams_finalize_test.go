package ingester

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

// FinalizeThrough deletes the progress rows that the finalized prefix has reached: a row through a
// slice that is finalized says nothing the prefix does not.

func TestCore_FinalizeThroughDeletesTheProgressRows(t *testing.T) {
	t.Run("a row through the new prefix is deleted, the one through the slice after it is kept, in both tables", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 6)
		require.EqualValues(t, 3, advance(t, c, 150, thru("a", 1, 2), thru("a", 2, 3), thru("a", 3, 4)))
		require.EqualValues(t, 3, finalizeThrough(t, c, 200, 3), "the answer is the slices finalized, not the rows deleted")

		require.Equal(t, []streamRow{{"a", 3, 4}}, streamRows(t, c), "through 2 and through 3, the prefix, are gone; through 4 is not")
		require.Equal(t, []streamRow{{"a", 3, 4}}, throughIndex(t, c))
		require.Equal(t, 1, countRowsOf(t, c, tablePrefixStreamProgress))
		require.Equal(t, 1, countRowsOf(t, c, tablePrefixStreamProgressByThrough))
		require.Equal(t, []uint64{0, 0, 4}, throughOf(t, c, tenantStream("a", 1), tenantStream("a", 2), tenantStream("a", 3)))
		require.Equal(t, []uint64{4, 5, 6}, listSeqs(t, c, 0))
		audit(t, c)
	})

	t.Run("at every boundary: the rows through a slice up to the prefix go, and no other", func(t *testing.T) {
		const slices = 6
		for seq := uint64(0); seq <= slices+2; seq++ {
			t.Run(fmt.Sprint("finalize through ", seq), func(t *testing.T) {
				c := newCore(t)
				slicesAdopted(t, c, slices)
				// one stream for each number, in the order of the numbers and not in the order of the IDs
				var entries []*corepb.StreamThrough
				for n := uint64(1); n <= slices; n++ {
					entries = append(entries, thru("t", 100-n, n))
				}
				require.EqualValues(t, slices, advance(t, c, 150, entries...))
				finalizeThrough(t, c, 200, seq)

				var want []streamRow
				for n := uint64(1); n <= slices; n++ {
					if n > min(seq, slices) {
						want = append(want, streamRow{"t", 100 - n, n})
					}
				}
				require.Equal(t, byKey(want), streamRows(t, c))
				require.Equal(t, byThroughKey(want), throughIndex(t, c))
				require.Len(t, want, int(max(slices, seq)-seq), "the rows above seq remain, up to the last slice")
				audit(t, c)
			})
		}
	})

	t.Run("rows that tie on the number are deleted together, and the ones above stay, in tenants of any length", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 4)
		advance(t, c, 150,
			thru("a", 1, 2), thru("ab", 1, 2), thru("b", 1, 2), thru("aa", 1, 2), thru("a\x00", 1, 2), thru("abc", 1, 2),
			thru("a", 2, 3), thru("ab", 2, 3), thru("b", 2, 3),
			thru("a", 3, 4), thru("ab", 3, 4), thru("a\x00", 3, 4),
		)
		finalizeThrough(t, c, 200, 2)
		require.Equal(t, byKey([]streamRow{{"a", 2, 3}, {"ab", 2, 3}, {"b", 2, 3}, {"a", 3, 4}, {"ab", 3, 4}, {"a\x00", 3, 4}}), streamRows(t, c))
		finalizeThrough(t, c, 200, 3)
		require.Equal(t, []streamRow{{"a", 3, 4}, {"a\x00", 3, 4}, {"ab", 3, 4}}, streamRows(t, c))
		audit(t, c)
		finalizeThrough(t, c, 200, 4)
		require.Empty(t, streamRows(t, c))
		require.Zero(t, countRowsOf(t, c, tablePrefixStreamProgress, tablePrefixStreamProgressByThrough))
		audit(t, c)
	})

	t.Run("repeated and partial finalizes delete in steps, and a repeat deletes nothing more", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 8)
		advance(t, c, 150, thru("t", 1, 2), thru("t", 2, 3), thru("t", 3, 5), thru("t", 4, 7), thru("t", 5, 8))

		finalizeThrough(t, c, 200, 2)
		require.Equal(t, []uint64{0, 3, 5, 7, 8}, throughOf(t, c, tenantStream("t", 1), tenantStream("t", 2), tenantStream("t", 3), tenantStream("t", 4), tenantStream("t", 5)))
		after2 := snapshotBytes(t, c)
		for _, seq := range []uint64{2, 1, 0, 2} {
			require.EqualValues(t, 0, finalizeThrough(t, c, 100, seq), "seq %d", seq)
		}
		require.Equal(t, after2, snapshotBytes(t, c), "a seq that finalizes nothing leaves the rows as they are")

		finalizeThrough(t, c, 210, 4)
		require.Equal(t, []streamRow{{"t", 3, 5}, {"t", 4, 7}, {"t", 5, 8}}, streamRows(t, c), "through 3 goes with the prefix 4")
		finalizeThrough(t, c, 220, 5)
		require.Equal(t, []streamRow{{"t", 4, 7}, {"t", 5, 8}}, streamRows(t, c))
		finalizeThrough(t, c, 230, 6)
		require.Equal(t, []streamRow{{"t", 4, 7}, {"t", 5, 8}}, streamRows(t, c), "6 has no row")
		audit(t, c)

		// new work goes on from there
		slicesAdopted(t, c, 2) // 9 and 10
		require.EqualValues(t, 1, advance(t, c, 300, thru("t", 6, 10), thru("t", 4, 7), thru("t", 1, 4)), "the old number of a stream with no row is below the prefix")
		finalizeThrough(t, c, 310, 8)
		require.Equal(t, []streamRow{{"t", 6, 10}}, streamRows(t, c))
		finalizeThrough(t, c, 320, 10)
		require.Empty(t, streamRows(t, c))
		audit(t, c)
	})

	t.Run("a seq at or above the last slice deletes every row, whatever its number", func(t *testing.T) {
		for _, seq := range []uint64{5, 6, 1000, math.MaxUint64} {
			c := newCore(t)
			slicesAdopted(t, c, 5)
			advance(t, c, 150, thru("t", 1, 1), thru("t", 2, 3), thru("t", 3, 5))
			require.EqualValues(t, 5, finalizeThrough(t, c, 200, seq))
			require.Empty(t, streamRows(t, c), "seq %d", seq)
			require.Empty(t, throughIndex(t, c))
			require.Equal(t, []uint64{0, 0, 0}, throughOf(t, c, tenantStream("t", 1), tenantStream("t", 2), tenantStream("t", 3)))
			audit(t, c)
		}
	})

	t.Run("a row survives everything but a finalize that reaches it", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 5)
		finalizeThrough(t, c, 150, 2)
		advance(t, c, 160, thru("t", 1, 3), thru("t", 2, 5))
		rows := []streamRow{{"t", 1, 3}, {"t", 2, 5}}

		require.EqualValues(t, 2, runGC(t, c, 1000, 0).PurgedSlices, "the slices are purged")
		require.Equal(t, rows, streamRows(t, c), "a purge of slices does not touch the rows")
		ackReports(t, c, 2, 3, 4, 5)
		require.Equal(t, rows, streamRows(t, c), "nor does an acknowledgement")
		tick(t, c, 2000)
		adoptOK(t, c, 2100, staged(900), staged(901))
		require.Equal(t, rows, streamRows(t, c), "nor a tick, nor an adoption")
		require.EqualValues(t, 0, finalizeThrough(t, c, 2200, 2), "nor a finalize of what is finalized")
		require.EqualValues(t, 0, finalizeThrough(t, c, 2200, 0))
		require.Equal(t, rows, streamRows(t, c))
		_, err := c.ListSlices(&coreapis.ListSlicesRequest{Payload: &corepb.ListSlicesRequest{}}, nil)
		require.NoError(t, err)
		require.Equal(t, rows, streamRows(t, c), "nor a read")

		require.EqualValues(t, 1, finalizeThrough(t, c, 2300, 3), "through 3 is the prefix")
		require.Equal(t, []streamRow{{"t", 2, 5}}, streamRows(t, c))
		require.EqualValues(t, 2, finalizeThrough(t, c, 2301, 5))
		require.Empty(t, streamRows(t, c), "5 is the prefix now, the slices that are left are the ones adopted since, and the row through 5 goes")
		audit(t, c)
	})

	t.Run("many streams: exactly the rows through the prefix go", func(t *testing.T) {
		c := newCore(t)
		const slices = 12
		slicesAdopted(t, c, slices)
		tenants := []string{"a", "ab", "b", "aa", "a\x00", "abc", "é"}
		var entries []*corepb.StreamThrough
		var all []streamRow
		for i := 0; i < 300; i++ {
			row := streamRow{tenants[i%len(tenants)], uint64(i/len(tenants)) * 0x0102030405060708, uint64(1 + (i*7)%slices)}
			entries = append(entries, thru(row.Tenant, row.ID, row.Through))
			all = append(all, row)
		}
		require.EqualValues(t, 300, advance(t, c, 150, entries...))
		require.Equal(t, byKey(all), streamRows(t, c))
		for _, seq := range []uint64{4, 5, 9, 12} {
			finalizeThrough(t, c, 200+int64(seq), seq)
			var want []streamRow
			for _, r := range all {
				if r.Through > seq {
					want = append(want, r)
				}
			}
			require.Equal(t, byKey(want), streamRows(t, c), "finalized through %d", seq)
			require.Equal(t, byThroughKey(want), throughIndex(t, c))
			audit(t, c)
		}
		require.Empty(t, streamRows(t, c))
	})

	t.Run("a batch of the largest request is one transaction, and so is each call that deletes its rows, at most MaxRowsDeleted", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 3)
		var entries []*corepb.StreamThrough
		for i := 0; i < corepb.MaxAdvanceStreams; i++ {
			entries = append(entries, thru("a-tenant-with-a-name-of-some-length", uint64(i)*0x9e3779b97f4a7c15, uint64(1+i%3)))
		}
		require.EqualValues(t, corepb.MaxAdvanceStreams, advance(t, c, 150, entries...))
		require.Equal(t, corepb.MaxAdvanceStreams, len(streamRows(t, c)))
		require.EqualValues(t, 2, finalizeThrough(t, c, 200, 2))
		// the rows through 2 are two thirds of the rows; a call deletes the most it may, and the same seq deletes the next ones
		due := corepb.MaxAdvanceStreams - corepb.MaxAdvanceStreams/3
		require.Equal(t, corepb.MaxAdvanceStreams-min(due, corepb.MaxRowsDeleted), len(streamRows(t, c)), "of the rows through 2 the call deleted the most it may")
		for calls := 0; len(streamRows(t, c)) > corepb.MaxAdvanceStreams/3; calls++ {
			require.Less(t, calls, 10)
			require.EqualValues(t, 0, finalizeThrough(t, c, 200, 2), "no slice is left to finalize, and the same seq deletes the next rows")
		}
		require.Equal(t, corepb.MaxAdvanceStreams/3, len(streamRows(t, c)), "the rows through 3 only, one in three")
		require.EqualValues(t, 1, finalizeThrough(t, c, 201, 3))
		for calls := 0; len(streamRows(t, c)) > 0; calls++ {
			require.Less(t, calls, 10)
			finalizeThrough(t, c, 201, 3)
		}
		audit(t, c)
	})

	t.Run("a row at or below the prefix, which no request makes, is deleted by the next finalize, whether or not it finalizes a slice", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 5)
		finalizeThrough(t, c, 150, 2)
		advance(t, c, 160, thru("t", 1, 4))
		txn := c.badgerStore.Store().Update()
		defer txn.Discard()
		_, err := c.streams.Raise(txn, "stale", 1, 2)
		require.NoError(t, err)
		_, err = c.streams.Raise(txn, "stale", 2, 1)
		require.NoError(t, err)
		require.NoError(t, txn.Commit())
		require.Len(t, streamRows(t, c), 3)

		require.EqualValues(t, 0, finalizeThrough(t, c, 170, 2), "there is no slice to finalize")
		require.Equal(t, []streamRow{{"t", 1, 4}}, streamRows(t, c), "the rows the prefix has reached are gone")
		require.Equal(t, []streamRow{{"t", 1, 4}}, throughIndex(t, c))
		audit(t, c)
	})

	t.Run("it changes nothing but the rows and what a finalize changes", func(t *testing.T) {
		c := newCore(t)
		adoptOK(t, c, 100, staged(1), staged(2), staged(3))
		advance(t, c, 110, thru("t", 1, 1), thru("t", 2, 3))
		finalizeThrough(t, c, 200, 2)
		require.Equal(t, []streamRow{{"t", 2, 3}}, streamRows(t, c))
		require.Equal(t, outbox([]uint64{1, 2, 3}, []uint64{1, 2}), reportRows(t, c, 0))
		require.EqualValues(t, 200, sliceRow(t, c, 1).FinalizedAt)
		require.EqualValues(t, 200, clockOf(t, c))
		requireLastSeq(t, c, 3)
		audit(t, c)
	})
}

// Two cores that are fed the same requests are in the same state, whatever the order of the entries in a request, and a snapshot
// that is restored and written again does not change.
func TestCore_StreamProgressIsDeterministic(t *testing.T) {
	script := func(c *Core, reverse bool) {
		slicesAdopted(t, c, 8)
		entries := []*corepb.StreamThrough{
			thru("a", 1, 3), thru("ab", 1, 4), thru("a", 2, 8), thru("b", 1, 2), thru("a", 1, 6), thru("aa", 9, 5), thru("a", 3, 1),
		}
		if reverse {
			for i, j := 0, len(entries)-1; i < j; i, j = i+1, j-1 {
				entries[i], entries[j] = entries[j], entries[i]
			}
		}
		advance(t, c, 200, entries...)
		finalizeThrough(t, c, 210, 2)
		advance(t, c, 220, thru("b", 1, 8), thru("a", 3, 2))
		finalizeThrough(t, c, 230, 4)
		runGC(t, c, 240, 0)
		advance(t, c, 250, thru("a", 4, 7))
	}
	a, b, reversed := newCore(t), newCore(t), newCore(t)
	script(a, false)
	script(b, false)
	script(reversed, true)
	audit(t, a)
	require.Equal(t, []streamRow{{"a", 1, 6}, {"a", 2, 8}, {"a", 4, 7}, {"b", 1, 8}, {"aa", 9, 5}}, streamRows(t, a))
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, b), "the same requests")
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, reversed), "the same entries in the other order")
	require.Equal(t, dumpState(t, a), dumpState(t, b))

	restored := newCore(t)
	snapshotInto(t, a, restored)
	audit(t, restored)
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, restored), "a snapshot that is restored and written again does not change")
	require.Equal(t, dumpState(t, a), dumpState(t, restored), "and the index is rebuilt to the same rows")
	again := newCore(t)
	snapshotInto(t, restored, again)
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, again))
}

// The validators of the two requests stand in front of the core, as they do in a cluster.
func TestCore_StreamProgressRequestsRunThroughTheValidatingWrapper(t *testing.T) {
	core := newCore(t)
	slicesAdopted(t, core, 3)
	c := coreapis.NewCowboyIngesterValidatingCore(core)

	// the validators decide, and the core is not reached: its clock does not move
	over := make([]*corepb.StreamThrough, corepb.MaxBatch+1)
	for i := range over {
		over[i] = thru("t", uint64(i), 1)
	}
	for name, entries := range map[string][]*corepb.StreamThrough{
		"none":                  nil,
		"a missing stream":      {thru("t", 1, 1), nil},
		"no tenant":             {thru("", 1, 1)},
		"through 0":             {thru("t", 1, 0)},
		"through 0 after a row": {thru("t", 1, 1), thru("t", 2, 0)},
		"more than a batch":     over,
	} {
		r, err := c.AdvanceStreams(&coreapis.AdvanceStreamsRequest{Now: 9000, Payload: &corepb.AdvanceStreamsRequest{Streams: entries}}, nil)
		require.NoError(t, err, name)
		require.NotNil(t, r.ApplicationError, name)
		require.Nil(t, r.Payload, name)
		require.Empty(t, errReason(r.ApplicationError), name+": it is the validator's, not the core's bad_through")
	}
	require.Empty(t, streamRows(t, core))
	require.EqualValues(t, 100, clockOf(t, core), "the core was not reached")

	// a number above the last slice passes the validator and is the core's to reject
	r, err := c.AdvanceStreams(&coreapis.AdvanceStreamsRequest{Now: 9000, Payload: &corepb.AdvanceStreamsRequest{Streams: []*corepb.StreamThrough{thru("t", 1, 4)}}}, nil)
	require.NoError(t, err)
	require.Equal(t, "bad_through", errReason(r.ApplicationError))
	require.EqualValues(t, 100, clockOf(t, core))

	ok, err := c.AdvanceStreams(&coreapis.AdvanceStreamsRequest{Now: 9000, Payload: &corepb.AdvanceStreamsRequest{Streams: []*corepb.StreamThrough{thru("t", 1, 3), thru("u", 2, 1)}}}, nil)
	require.NoError(t, err)
	require.Nil(t, ok.ApplicationError)
	require.EqualValues(t, 2, ok.Payload.Advanced)
	require.EqualValues(t, 9000, clockOf(t, core))

	// the read: the same validators
	refs := make([]*corepb.TenantStream, corepb.MaxBatch+1)
	for i := range refs {
		refs[i] = tenantStream("t", uint64(i))
	}
	for name, streams := range map[string][]*corepb.TenantStream{
		"none":              nil,
		"a missing stream":  {tenantStream("t", 1), nil},
		"no tenant":         {tenantStream("", 1)},
		"more than a batch": refs,
	} {
		g, err := c.GetStreamProgress(&coreapis.GetStreamProgressRequest{Payload: &corepb.GetStreamProgressRequest{Streams: streams}}, nil)
		require.NoError(t, err, name)
		require.NotNil(t, g.ApplicationError, name)
		require.Nil(t, g.Payload, name)
	}
	g, err := c.GetStreamProgress(&coreapis.GetStreamProgressRequest{Payload: &corepb.GetStreamProgressRequest{Streams: []*corepb.TenantStream{tenantStream("u", 2), tenantStream("t", 1), tenantStream("t", 9)}}}, nil)
	require.NoError(t, err)
	require.Nil(t, g.ApplicationError)
	require.Equal(t, []uint64{1, 3, 0}, g.Payload.Through)
	require.EqualValues(t, 0, g.Payload.Finalized, "no slice is finalized")
	g, err = c.GetStreamProgress(&coreapis.GetStreamProgressRequest{Payload: &corepb.GetStreamProgressRequest{Streams: refs[:corepb.MaxBatch]}}, nil)
	require.NoError(t, err)
	require.Nil(t, g.ApplicationError, "a batch of the largest size is fine")
	require.Len(t, g.Payload.Through, corepb.MaxBatch)
}

// The time a core takes for a request does not change what it holds in the rows.
func TestCore_StreamProgressIgnoresTheTimeOfTheRequest(t *testing.T) {
	a, b := newCore(t), newCore(t)
	slicesAdopted(t, a, 5)
	slicesAdopted(t, b, 5)
	advance(t, a, int64(time.Second), thru("t", 1, 4), thru("t", 2, 2))
	advance(t, b, 77, thru("t", 2, 2), thru("t", 1, 4))
	finalizeThrough(t, a, 5000, 2)
	finalizeThrough(t, b, 1, 2)
	require.Equal(t, streamRows(t, a), streamRows(t, b))
	require.Equal(t, throughIndex(t, a), throughIndex(t, b))
}
