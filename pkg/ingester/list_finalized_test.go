package ingester

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

func listSlices(t *testing.T, c *Core, after uint64, limit int32) *corepb.ListSlicesResponse {
	t.Helper()
	r, err := c.ListSlices(&coreapis.ListSlicesRequest{Payload: &corepb.ListSlicesRequest{AfterSeq: after, Limit: limit}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return r.Payload
}

// A listing says how far the slices are finalized, read with the slices: a worker that has listed the slices up to a number, and has the
// prefix, has everything that is not finalized as soon as it asks for the slices after that number.
func TestCore_ListSlicesReportsTheFinalizedPrefix(t *testing.T) {
	t.Run("it is the number before the first slice that is not finalized, whatever the page asks for", func(t *testing.T) {
		c := newCore(t)
		require.EqualValues(t, 0, listSlices(t, c, 0, 0).Finalized, "no slices at all")
		slicesAdopted(t, c, 5)
		require.EqualValues(t, 0, listSlices(t, c, 0, 0).Finalized, "none finalized")
		finalizeThrough(t, c, 150, 2)
		for _, after := range []uint64{0, 1, 2, 3, 5, 99} {
			for _, limit := range []int32{0, 1, 2} {
				require.EqualValues(t, 2, listSlices(t, c, after, limit).Finalized, "after %d, limit %d", after, limit)
			}
		}
		first := listSlices(t, c, 0, 0)
		require.EqualValues(t, 3, first.Slices[0].Seq)
		require.Equal(t, first.Slices[0].Seq-1, first.Finalized, "the first slice listed, less one")

		finalizeThrough(t, c, 151, 1)
		require.EqualValues(t, 2, listSlices(t, c, 0, 0).Finalized, "a smaller seq moves nothing")
		finalizeThrough(t, c, 152, 5)
		l := listSlices(t, c, 0, 0)
		require.Empty(t, l.Slices)
		require.EqualValues(t, 5, l.Finalized, "every slice is finalized: the number of the last one")
		slicesAdopted(t, c, 1)
		require.EqualValues(t, 5, listSlices(t, c, 0, 0).Finalized, "an adoption leaves it where it is")
		runGC(t, c, 1000, 0)
		require.EqualValues(t, 5, listSlices(t, c, 0, 0).Finalized, "and so does a purge")
	})

	t.Run("it is the prefix that the progress of the streams reports, and a read changes nothing", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 6)
		finalizeThrough(t, c, 150, 4)
		before := snapshotBytes(t, c)
		require.EqualValues(t, finalizedOf(t, c), listSlices(t, c, 0, 0).Finalized)
		require.EqualValues(t, 4, listSlices(t, c, 0, 0).Finalized)
		require.Equal(t, before, snapshotBytes(t, c))
	})

	t.Run("the slices after a number and the prefix are all that is not finalized", func(t *testing.T) {
		c := newCore(t)
		var have []uint64 // what a worker that lists incrementally holds: the slices it has seen and not seen finalized
		var after, prefix uint64
		sync := func() {
			t.Helper()
			for {
				l := listSlices(t, c, after, 2)
				for _, s := range l.Slices {
					have = append(have, s.Seq)
					after = s.Seq
				}
				prefix = max(prefix, l.Finalized)
				if len(l.Slices) < 2 {
					break
				}
			}
			for len(have) > 0 && have[0] <= prefix {
				have = have[1:]
			}
			var all []uint64
			for _, s := range listSlices(t, c, 0, 1000).Slices {
				all = append(all, s.Seq)
			}
			require.Equal(t, all, have, "the same set as a full listing")
		}
		slicesAdopted(t, c, 3)
		sync()
		slicesAdopted(t, c, 4)
		finalizeThrough(t, c, 150, 2)
		sync()
		finalizeThrough(t, c, 151, 7)
		slicesAdopted(t, c, 1)
		sync()
		runGC(t, c, 1000, 0)
		slicesAdopted(t, c, 2)
		finalizeThrough(t, c, 152, 8)
		sync()
		sync()
	})
}
