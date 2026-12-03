package ingester

import (
	"math"
	"math/rand"
	"testing"

	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

func TestCore_AdvanceStreams(t *testing.T) {
	t.Run("a stream with no row gets one, with the number it is through, in both tables", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 5)
		require.EqualValues(t, 1, advance(t, c, 200, thru("t", 7, 3)))
		require.Equal(t, []streamRow{{"t", 7, 3}}, streamRows(t, c))
		require.Equal(t, []streamRow{{"t", 7, 3}}, throughIndex(t, c))
		require.Equal(t, []uint64{3}, throughOf(t, c, tenantStream("t", 7)))
		require.EqualValues(t, 200, clockOf(t, c), "like every update, it moves the clock")
		audit(t, c)
	})

	t.Run("a number above the stored one raises it, and the index follows", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 6)
		require.EqualValues(t, 1, advance(t, c, 200, thru("t", 1, 3)))
		require.EqualValues(t, 1, advance(t, c, 201, thru("t", 1, 4)), "one more")
		require.EqualValues(t, 1, advance(t, c, 202, thru("t", 1, 6)), "and a leap")
		require.Equal(t, []streamRow{{"t", 1, 6}}, streamRows(t, c))
		require.Equal(t, []streamRow{{"t", 1, 6}}, throughIndex(t, c), "the entries of 3 and 4 are gone, not left behind")
		require.Equal(t, 1, countRowsOf(t, c, tablePrefixStreamProgress))
		require.Equal(t, 1, countRowsOf(t, c, tablePrefixStreamProgressByThrough))
		audit(t, c)
	})

	t.Run("a number at or below the stored one is ignored, and nothing is written", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 6)
		advance(t, c, 200, thru("t", 1, 5), thru("t", 2, 2))
		before := snapshotBytes(t, c)
		for _, n := range []uint64{5, 4, 3, 2, 1} {
			require.EqualValues(t, 0, advance(t, c, 150, thru("t", 1, n)), "number %d, stream 1 is through 5", n)
		}
		require.EqualValues(t, 0, advance(t, c, 150, thru("t", 2, 2), thru("t", 2, 1)), "the same number is not a move")
		require.EqualValues(t, 0, advance(t, c, 150, thru("t", 1, 5), thru("t", 2, 2)), "nor are both at once")
		require.Equal(t, before, snapshotBytes(t, c), "the clock is ahead of the requests, so nothing was written")
		require.Equal(t, []streamRow{{"t", 1, 5}, {"t", 2, 2}}, streamRows(t, c))
		require.Equal(t, []streamRow{{"t", 2, 2}, {"t", 1, 5}}, throughIndex(t, c))
		audit(t, c)
	})

	t.Run("idempotent: the same request again moves nothing", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 6)
		entries := []*corepb.StreamThrough{thru("a", 1, 2), thru("ab", 1, 4), thru("a", 2, 6), thru("b", 1, 3)}
		require.EqualValues(t, 4, advance(t, c, 200, entries...))
		after := snapshotBytes(t, c)
		require.EqualValues(t, 0, advance(t, c, 200, entries...))
		require.EqualValues(t, 0, advance(t, c, 100, entries...))
		require.Equal(t, after, snapshotBytes(t, c))
		audit(t, c)
	})

	t.Run("commutative: the rows do not depend on the order of the entries or of the requests", func(t *testing.T) {
		entries := []*corepb.StreamThrough{
			thru("a", 1, 3), thru("a", 1, 5), thru("b", 2, 4), thru("a", 1, 4), thru("ab", 1, 2), thru("b", 2, 6), thru("b", 2, 1), thru("a", 2, 1),
		}
		build := func() *Core {
			c := newCore(t)
			slicesAdopted(t, c, 6)
			return c
		}
		one, reversed, apart, shuffled := build(), build(), build(), build()
		advance(t, one, 200, entries...)
		reverse := make([]*corepb.StreamThrough, len(entries))
		for i, e := range entries {
			reverse[len(entries)-1-i] = e
		}
		advance(t, reversed, 200, reverse...)
		for _, e := range entries {
			advance(t, apart, 200, e)
		}
		rnd := rand.New(rand.NewSource(7))
		for _, i := range rnd.Perm(len(entries)) {
			advance(t, shuffled, 200, entries[i])
		}
		want := snapshotBytes(t, one)
		require.Equal(t, []streamRow{{"a", 1, 5}, {"a", 2, 1}, {"b", 2, 6}, {"ab", 1, 2}}, streamRows(t, one))
		for name, c := range map[string]*Core{"reversed": reversed, "one by one": apart, "shuffled": shuffled} {
			require.Equal(t, want, snapshotBytes(t, c), name)
			audit(t, c)
		}
	})

	t.Run("a number at or below the finalized prefix is ignored, the one above it is not", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 6)
		finalizeThrough(t, c, 150, 3)
		require.EqualValues(t, 0, advance(t, c, 200, thru("t", 1, 3)), "the prefix itself: everything up to it is flushed")
		require.EqualValues(t, 0, advance(t, c, 200, thru("t", 2, 2), thru("t", 3, 1)))
		require.Empty(t, streamRows(t, c))
		require.Empty(t, throughIndex(t, c))
		require.EqualValues(t, 1, advance(t, c, 200, thru("t", 1, 4)), "the number after it")
		require.EqualValues(t, 1, advance(t, c, 200, thru("t", 4, 6), thru("t", 5, 3)), "one of two is above it")
		require.Equal(t, []streamRow{{"t", 1, 4}, {"t", 4, 6}}, streamRows(t, c))
		audit(t, c)
	})

	t.Run("the finalized prefix is the slice before the first one that is not finalized", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 4)
		// a seq above every slice finalizes them all, and the prefix is the last number, not the seq
		finalizeThrough(t, c, 150, 1000)
		require.Empty(t, listSeqs(t, c, 0))
		require.EqualValues(t, 0, advance(t, c, 200, thru("t", 1, 4)), "the last number is the prefix when every slice is finalized")
		require.EqualValues(t, 0, advance(t, c, 200, thru("t", 1, 1)))
		slicesAdopted(t, c, 2) // 5 and 6
		require.EqualValues(t, 0, advance(t, c, 200, thru("t", 1, 4)), "and a slice adopted after that is not finalized by it: the prefix is 4")
		require.EqualValues(t, 1, advance(t, c, 200, thru("t", 1, 5)))
		require.EqualValues(t, 1, advance(t, c, 200, thru("t", 2, 6)))
		require.Equal(t, []streamRow{{"t", 1, 5}, {"t", 2, 6}}, streamRows(t, c))
		audit(t, c)
	})

	t.Run("purged slices do not move the prefix", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 5)
		finalizeThrough(t, c, 150, 2)
		require.EqualValues(t, 2, runGC(t, c, 200, 0).PurgedSlices)
		require.Equal(t, []uint64{3, 4, 5}, allSeqs(t, c))
		require.EqualValues(t, 0, advance(t, c, 300, thru("t", 1, 1), thru("t", 2, 2)), "a purged slice is finalized")
		require.EqualValues(t, 2, advance(t, c, 300, thru("t", 3, 3), thru("t", 4, 5)))

		// and when they are all finalized and purged the last number is the prefix still
		finalizeThrough(t, c, 400, 5)
		runGC(t, c, 500, 0)
		require.Empty(t, allSeqs(t, c))
		require.EqualValues(t, 0, advance(t, c, 600, thru("t", 5, 5)))
		r := advanceAt(t, c, 600, thru("t", 5, 6))
		require.Equal(t, ReasonBadThrough, errReason(r.ApplicationError), "and 5 is the last number: 6 is not a slice")
		audit(t, c)
	})

	t.Run("a number is a slice from 1 to the last one adopted: any other rejects the whole request, and nothing is applied", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 4)
		finalizeThrough(t, c, 150, 1)
		advance(t, c, 200, thru("t", 1, 3))
		before := snapshotBytes(t, c)
		rowsBefore := countRows(t, c)

		for name, entries := range map[string][]*corepb.StreamThrough{
			"above the last slice":                      {thru("t", 2, 5)},
			"far above it":                              {thru("t", 2, math.MaxUint64)},
			"0":                                         {thru("t", 2, 0)},
			"0 for a stream that has a row":             {thru("t", 1, 0)},
			"good ones, then one above":                 {thru("t", 2, 4), thru("t", 3, 2), thru("t", 4, 5)},
			"one above, then good ones":                 {thru("t", 4, 5), thru("t", 2, 4), thru("t", 3, 2)},
			"one above, in between":                     {thru("t", 2, 4), thru("t", 4, 5), thru("t", 3, 2)},
			"good ones, then a 0":                       {thru("t", 2, 4), thru("t", 3, 2), thru("t", 4, 0)},
			"a 0, then good ones":                       {thru("t", 4, 0), thru("t", 2, 4), thru("t", 3, 2)},
			"one above for a stream with a row":         {thru("t", 1, 9), thru("t", 5, 4)},
			"one that would be ignored, then one above": {thru("t", 1, 1), thru("t", 3, 5)},
		} {
			r := advanceAt(t, c, 9999, entries...)
			require.NotNil(t, r.ApplicationError, name)
			require.Nil(t, r.Payload, name)
			require.Equal(t, mrpc.InvalidRequest, r.ApplicationError.Code, name)
			require.Equal(t, "bad_through", errReason(r.ApplicationError), name)
			require.Equal(t, before, snapshotBytes(t, c), "%s: nothing was applied", name)
			require.Equal(t, rowsBefore, countRows(t, c), name)
			require.EqualValues(t, 200, clockOf(t, c), "%s: and the clock did not move to the time of the request", name)
		}
		require.Equal(t, []streamRow{{"t", 1, 3}}, streamRows(t, c))

		// the last slice is a slice, and so is the first one above the prefix
		require.EqualValues(t, 2, advance(t, c, 300, thru("t", 2, 4), thru("t", 3, 2)))
		require.Equal(t, []streamRow{{"t", 1, 3}, {"t", 2, 4}, {"t", 3, 2}}, streamRows(t, c))
		audit(t, c)
	})

	t.Run("a core that has adopted nothing has no slice to be through", func(t *testing.T) {
		c := newCore(t)
		for _, n := range []uint64{0, 1, 2} {
			r := advanceAt(t, c, 100, thru("t", 1, n))
			require.Equal(t, "bad_through", errReason(r.ApplicationError), "number %d", n)
		}
		require.EqualValues(t, 0, clockOf(t, c))
		require.Zero(t, countRows(t, c))
	})

	t.Run("a stream that is missing, or has no tenant, is invalid and nothing is applied", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 3)
		before := snapshotBytes(t, c)
		for name, entries := range map[string][]*corepb.StreamThrough{
			"a nil stream":                       {thru("t", 1, 2), nil},
			"a nil stream first":                 {nil, thru("t", 1, 2)},
			"no tenant":                          {thru("", 1, 2)},
			"no tenant after a good one":         {thru("t", 1, 2), thru("", 2, 2)},
			"no tenant and a number above":       {thru("", 1, 9)},
			"a good one and a number above, too": {thru("t", 1, 2), thru("t", 2, 9), thru("", 3, 2)},
		} {
			r := advanceAt(t, c, 9999, entries...)
			require.NotNil(t, r.ApplicationError, name)
			require.Nil(t, r.Payload, name)
			require.Equal(t, mrpc.InvalidRequest, r.ApplicationError.Code, name)
			require.Equal(t, before, snapshotBytes(t, c), name)
			require.EqualValues(t, 100, clockOf(t, c), name)
		}
	})

	t.Run("a stream named twice is the larger of its numbers, and is one row that moved", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 8)
		require.EqualValues(t, 1, advance(t, c, 200, thru("t", 1, 5), thru("t", 1, 7)), "ascending")
		require.EqualValues(t, 1, advance(t, c, 200, thru("t", 2, 7), thru("t", 2, 5)), "descending")
		require.EqualValues(t, 1, advance(t, c, 200, thru("t", 3, 4), thru("t", 3, 6), thru("t", 3, 5)), "up and down")
		require.EqualValues(t, 1, advance(t, c, 200, thru("t", 4, 3), thru("t", 4, 3)), "the same twice")
		require.Equal(t, []streamRow{{"t", 1, 7}, {"t", 2, 7}, {"t", 3, 6}, {"t", 4, 3}}, streamRows(t, c))

		// where the stream has a row already
		require.EqualValues(t, 0, advance(t, c, 200, thru("t", 1, 4), thru("t", 1, 7), thru("t", 1, 6)), "none above the row")
		require.EqualValues(t, 1, advance(t, c, 200, thru("t", 2, 3), thru("t", 2, 8), thru("t", 2, 7)), "one above")
		require.EqualValues(t, 2, advance(t, c, 200, thru("t", 1, 8), thru("t", 4, 5), thru("t", 1, 7), thru("t", 4, 4)), "two rows, with an entry or two for each")
		require.Equal(t, []streamRow{{"t", 1, 8}, {"t", 2, 8}, {"t", 3, 6}, {"t", 4, 5}}, streamRows(t, c))

		// a stream that is above the prefix by one of its entries only
		finalizeThrough(t, c, 300, 5)
		require.EqualValues(t, 0, advance(t, c, 300, thru("t", 5, 1), thru("t", 5, 5), thru("t", 5, 3)), "all of them are at or below the prefix")
		require.EqualValues(t, 1, advance(t, c, 300, thru("t", 5, 1), thru("t", 5, 6), thru("t", 5, 3)), "one of them is above")
		require.EqualValues(t, 1, advance(t, c, 300, thru("t", 6, 6), thru("t", 6, 1)), "above, then below")
		require.Equal(t, []streamRow{{"t", 1, 8}, {"t", 2, 8}, {"t", 3, 6}, {"t", 5, 6}, {"t", 6, 6}}, streamRows(t, c), "4 is through 5, which the prefix has reached: it is gone")
		audit(t, c)
	})

	t.Run("streams are told apart by tenant and ID, and the rows of a tenant are together, whatever the tenants look like", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 9)
		// "a" and "ab" are prefixes of each other, and an ID after "a" can spell what comes after it in "ab"
		spelled := uint64('b') << 56
		type entry struct {
			tenant  string
			id      uint64
			through uint64
		}
		all := []entry{
			{"a", 0, 2}, {"a", 1, 7}, {"a", spelled, 3}, {"a", math.MaxUint64, 9},
			{"ab", 0, 4}, {"ab", 1, 9}, {"ab", spelled, 5},
			{"aa", 0, 8}, {"b", 0, 6}, {"a\x00", 0, 1 + 1 + 1}, {"é", 5, 6}, {"\x00", 0, 4},
		}
		var entries []*corepb.StreamThrough
		var refs []*corepb.TenantStream
		var want []uint64
		for _, e := range all {
			entries = append(entries, thru(e.tenant, e.id, e.through))
			refs = append(refs, tenantStream(e.tenant, e.id))
			want = append(want, e.through)
		}
		require.EqualValues(t, len(all), advance(t, c, 200, entries...), "every one is a stream of its own")
		require.Equal(t, want, throughOf(t, c, refs...))
		require.Equal(t, []uint64{0, 0, 0, 0}, throughOf(t, c, tenantStream("a", 2), tenantStream("ab", 2), tenantStream("", 0), tenantStream("a\x00", spelled)),
			"and a stream that has not been named is not another's")

		// ordered by the length of the tenant, then the tenant, then the ID: all of "a" before "ab", whatever the IDs
		require.Equal(t, []streamRow{
			{"\x00", 0, 4},
			{"a", 0, 2}, {"a", 1, 7}, {"a", spelled, 3}, {"a", math.MaxUint64, 9},
			{"b", 0, 6},
			{"a\x00", 0, 3}, {"aa", 0, 8}, {"ab", 0, 4}, {"ab", 1, 9}, {"ab", spelled, 5},
			{"é", 5, 6}, // two bytes long, so it is with the tenants of two bytes, after the ones that start with 'a'
		}, streamRows(t, c))
		// and the index by the number first, the rest as the table has it
		require.Equal(t, []streamRow{
			{"a", 0, 2},
			{"a", spelled, 3}, {"a\x00", 0, 3},
			{"\x00", 0, 4}, {"ab", 0, 4},
			{"ab", spelled, 5},
			{"b", 0, 6}, {"é", 5, 6},
			{"a", 1, 7},
			{"aa", 0, 8},
			{"a", math.MaxUint64, 9}, {"ab", 1, 9},
		}, throughIndex(t, c))
		audit(t, c)
	})

	t.Run("it moves the clock to the time of the request, like every update that is applied, and a request behind the clock does not", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 3)
		require.EqualValues(t, 100, clockOf(t, c))
		advance(t, c, 400, thru("t", 1, 2))
		require.EqualValues(t, 400, clockOf(t, c))
		advance(t, c, 300, thru("t", 1, 3))
		require.EqualValues(t, 400, clockOf(t, c), "a time behind the clock moves nothing")
		require.EqualValues(t, 0, advance(t, c, 900, thru("t", 1, 3)), "an entry that is ignored, in a request that is applied")
		require.EqualValues(t, 900, clockOf(t, c))
		audit(t, c)
	})
}

func TestCore_GetStreamProgress(t *testing.T) {
	t.Run("the stored numbers in the order of the request, and 0 for a stream that has no row", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 6)
		require.Equal(t, []uint64{0, 0}, throughOf(t, c, tenantStream("a", 1), tenantStream("b", 2)), "nothing yet")
		advance(t, c, 200, thru("b", 2, 5), thru("a", 1, 3), thru("ab", 1, 4), thru("a", 2, 6))
		require.Equal(t,
			[]uint64{6, 0, 3, 4, 5, 3, 0, 0, 0},
			throughOf(t, c, tenantStream("a", 2), tenantStream("zz", 9), tenantStream("a", 1), tenantStream("ab", 1), tenantStream("b", 2), tenantStream("a", 1),
				tenantStream("b", 1), tenantStream("a", 3), tenantStream("", 1)),
			"in the order of the request, with a repeated stream answered twice, and not in the order of the keys")
		require.Equal(t, []uint64{3}, throughOf(t, c, tenantStream("a", 1)))
		require.Empty(t, throughOf(t, c), "no streams, no numbers")
		require.Equal(t, []uint64{0, 4}, throughOf(t, c, nil, tenantStream("ab", 1)), "a missing stream has no row")
		audit(t, c)
	})

	t.Run("it is the rows, and the rows only: the same number for the same tenant and ID", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 4)
		advance(t, c, 200, thru("t", 5, 2), thru("u", 5, 3), thru("t", 6, 4))
		require.Equal(t, []uint64{2, 3, 4, 0, 0}, throughOf(t, c, tenantStream("t", 5), tenantStream("u", 5), tenantStream("t", 6), tenantStream("u", 6), tenantStream("tt", 5)))
	})

	t.Run("it changes nothing, and does not move the clock", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 4)
		advance(t, c, 200, thru("t", 5, 2))
		before := snapshotBytes(t, c)
		r, err := c.GetStreamProgress(&coreapis.GetStreamProgressRequest{Now: 99999, Payload: &corepb.GetStreamProgressRequest{Streams: []*corepb.TenantStream{tenantStream("t", 5)}}}, nil)
		require.NoError(t, err)
		require.Equal(t, []uint64{2}, r.Payload.Through)
		require.Equal(t, before, snapshotBytes(t, c))
		require.EqualValues(t, 200, clockOf(t, c))
	})

	t.Run("a row is read back as raised, and not as it was", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 6)
		for i, n := range []uint64{2, 3, 5, 4, 6} {
			advance(t, c, 200, thru("t", 1, n))
			want := []uint64{2, 3, 5, 5, 6}[i]
			require.Equal(t, []uint64{want}, throughOf(t, c, tenantStream("t", 1)), "after %d", n)
		}
	})

	t.Run("a stream whose row the finalized prefix has reached reads as 0", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 6)
		advance(t, c, 200, thru("t", 1, 2), thru("t", 2, 3), thru("t", 3, 4))
		finalizeThrough(t, c, 300, 3)
		require.Equal(t, []uint64{0, 0, 4}, throughOf(t, c, tenantStream("t", 1), tenantStream("t", 2), tenantStream("t", 3)))
	})
}

// GetStreamProgress says where the finalized prefix is, as of the read that gives the numbers: a row that a finalize has deleted reads as 0,
// and the prefix says it is covered.
func TestCore_GetStreamProgressReportsTheFinalizedPrefix(t *testing.T) {
	t.Run("it follows the prefix: the number before the first slice that is not finalized, or the last if every one is", func(t *testing.T) {
		c := newCore(t)
		require.EqualValues(t, 0, finalizedOf(t, c), "no slices at all")
		slicesAdopted(t, c, 4)
		require.EqualValues(t, 0, finalizedOf(t, c), "none finalized")
		finalizeThrough(t, c, 150, 2)
		require.EqualValues(t, 2, finalizedOf(t, c))
		finalizeThrough(t, c, 151, 2)
		finalizeThrough(t, c, 152, 1)
		finalizeThrough(t, c, 153, 0)
		require.EqualValues(t, 2, finalizedOf(t, c), "a repeated or smaller seq moves nothing")
		finalizeThrough(t, c, 154, 3)
		require.EqualValues(t, 3, finalizedOf(t, c))
		slicesAdopted(t, c, 2)
		require.EqualValues(t, 3, finalizedOf(t, c), "an adoption leaves it where it is")
		finalizeThrough(t, c, 155, 4)
		require.EqualValues(t, 4, finalizedOf(t, c), "5 and 6 are not finalized")
		finalizeThrough(t, c, 156, 1000)
		require.EqualValues(t, 6, finalizedOf(t, c), "every slice is finalized: the last number, and not the seq")
		slicesAdopted(t, c, 1)
		require.EqualValues(t, 6, finalizedOf(t, c), "a slice adopted after that is not finalized")
		require.EqualValues(t, 6, runGC(t, c, 1000, 0).PurgedSlices, "the six that are finalized are purged, and the seventh is not")
		require.EqualValues(t, 6, finalizedOf(t, c), "does not move it")
		finalizeThrough(t, c, 1001, 7)
		runGC(t, c, 2000, 0)
		require.Empty(t, allSeqs(t, c), "every slice is purged")
		require.EqualValues(t, 7, finalizedOf(t, c), "and the last number is the prefix still")
		tick(t, c, 3000)
		ackReports(t, c, 2, 3)
		require.EqualValues(t, 7, finalizedOf(t, c))
	})

	t.Run("it is on every answer, whatever streams are asked about, and does not move the clock", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 5)
		finalizeThrough(t, c, 150, 3)
		advance(t, c, 160, thru("t", 1, 5))
		before := snapshotBytes(t, c)
		for _, refs := range [][]*corepb.TenantStream{
			{tenantStream("t", 1)},
			{tenantStream("t", 1), tenantStream("u", 2), tenantStream("t", 1)},
			{tenantStream("nobody", 0)},
			{nil},
		} {
			r, err := c.GetStreamProgress(&coreapis.GetStreamProgressRequest{Now: 99999, Payload: &corepb.GetStreamProgressRequest{Streams: refs}}, nil)
			require.NoError(t, err)
			require.Len(t, r.Payload.Through, len(refs))
			require.EqualValues(t, 3, r.Payload.Finalized)
		}
		require.Equal(t, before, snapshotBytes(t, c))
	})

	t.Run("a replica that lists the slices, and reads the progress after the leader has finalized further, is told what it needs", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 8)
		finalizeThrough(t, c, 150, 1) // the replica lists slices 2 to 8: the first listed is 2
		advance(t, c, 160, thru("t", 1, 3), thru("t", 2, 5), thru("t", 3, 7), thru("t", 4, 8))
		refs := []*corepb.TenantStream{tenantStream("t", 1), tenantStream("t", 2), tenantStream("t", 3), tenantStream("t", 4), tenantStream("t", 5)}
		covered := func(r *corepb.GetStreamProgressResponse) []uint64 {
			var out []uint64
			for _, n := range r.Through {
				out = append(out, max(n, r.Finalized))
			}
			return out
		}
		read := func() *corepb.GetStreamProgressResponse {
			r, err := c.GetStreamProgress(&coreapis.GetStreamProgressRequest{Payload: &corepb.GetStreamProgressRequest{Streams: refs}}, nil)
			require.NoError(t, err)
			require.Nil(t, r.ApplicationError)
			return r.Payload
		}
		first := read()
		require.Equal(t, []uint64{3, 5, 7, 8, 0}, first.Through)
		require.EqualValues(t, 1, first.Finalized)
		require.Equal(t, []uint64{3, 5, 7, 8, 1}, covered(first))

		// the leader finalizes further between the listing and the read: the rows it reaches are deleted
		finalizeThrough(t, c, 170, 5)
		second := read()
		require.Equal(t, []uint64{0, 0, 7, 8, 0}, second.Through, "the streams through 3 and 5 read as 0: their rows are gone")
		require.EqualValues(t, 5, second.Finalized)
		require.Equal(t, []uint64{5, 5, 7, 8, 5}, covered(second))
		for i := range first.Through[:2] {
			require.GreaterOrEqual(t, max(second.Through[i], second.Finalized), first.Through[i], "stream %d is covered as far as it was", i+1)
		}

		// and it only goes on
		finalizeThrough(t, c, 171, 7)
		third := read()
		require.Equal(t, []uint64{0, 0, 0, 8, 0}, third.Through)
		require.EqualValues(t, 7, third.Finalized)
		finalizeThrough(t, c, 172, 8)
		fourth := read()
		require.Equal(t, []uint64{0, 0, 0, 0, 0}, fourth.Through)
		require.EqualValues(t, 8, fourth.Finalized)
		for i := range first.Through {
			require.GreaterOrEqual(t, max(fourth.Through[i], fourth.Finalized), first.Through[i])
		}
	})

	t.Run("a snapshot restored into a core of the same range has the same prefix", func(t *testing.T) {
		for _, setup := range []struct {
			name     string
			finalize []uint64
			purge    bool
			want     uint64
		}{
			{"none finalized", nil, false, 0},
			{"some finalized", []uint64{3}, false, 3},
			{"some finalized and purged", []uint64{3}, true, 3},
			{"all finalized", []uint64{100}, false, 6},
			{"all finalized and purged", []uint64{100}, true, 6},
		} {
			t.Run(setup.name, func(t *testing.T) {
				c := newCore(t)
				slicesAdopted(t, c, 6)
				for i, seq := range setup.finalize {
					finalizeThrough(t, c, 150+int64(i), seq)
				}
				if setup.purge {
					runGC(t, c, 1000, 0)
				}
				require.EqualValues(t, setup.want, finalizedOf(t, c))
				restored := newCore(t)
				snapshotInto(t, c, restored)
				require.EqualValues(t, setup.want, finalizedOf(t, restored))
				audit(t, restored)
			})
		}
	})
}
