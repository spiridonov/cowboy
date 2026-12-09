package ingester

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

// An update is one transaction of Badger, which takes about 100,000 writes and fails with "Txn is too big to fit into one request"
// past that. Monstera takes an error of a core for a bug: the node stops, the entry is in the log of every replica of the shard, and
// each of them stops on it again when it replays the log. A shard that had fallen behind (a leader change, a stalled flush) and caught
// up did that in a test on 24 nodes: it finalized the slices of a flush in steps of 2,000, and the last step deleted the progress rows
// of every stream of the shard at once. These tests make the sizes that did not fit, with the store the core runs on.

// adoptMany adopts n slices, in requests as large as the worker's.
func adoptMany(t *testing.T, c *Core, n int) {
	t.Helper()
	for done := 0; done < n; {
		k := min(1000, n-done)
		sl := make([]*corepb.StagedSlice, k)
		for i := range sl {
			sl[i] = staged(uint64(done + i + 1))
		}
		adoptOK(t, c, int64(done+1), sl...)
		done += k
	}
}

func TestFinalizeThroughDeletesAtMostMaxRowsDeletedAndTheNextCallDeletesTheRest(t *testing.T) {
	const slices, rows = corepb.MaxFinalized, 5 * corepb.MaxRowsDeleted // a call finalizes the most slices and deletes the most rows, and 50,000 rows did not fit in one transaction
	c := newCore(t)
	adoptMany(t, c, slices)
	for done := 0; done < rows; {
		k := min(corepb.MaxAdvanceStreams, rows-done)
		es := make([]*corepb.StreamThrough, k)
		for i := range es {
			es[i] = &corepb.StreamThrough{Tenant: "t", Id: uint64(done + i + 1), Through: slices}
		}
		advance(t, c, 5000, es...)
		done += k
	}

	deleted := func() int32 {
		r, err := c.FinalizeThrough(&coreapis.FinalizeThroughRequest{Now: 6000, Payload: &corepb.FinalizeThroughRequest{Seq: slices}}, nil)
		require.NoError(t, err, "one call must fit in a transaction, whatever the shard holds")
		require.Nil(t, r.ApplicationError)
		return r.Payload.RowsDeleted
	}
	require.EqualValues(t, corepb.MaxRowsDeleted, deleted(), "the first call finalizes the slices and deletes as many rows as it may")
	require.EqualValues(t, slices, finalizedOf(t, c), "and the slices are finalized by it, all of them")
	left := rows - corepb.MaxRowsDeleted
	for left > 0 {
		got := deleted()
		require.EqualValues(t, min(left, corepb.MaxRowsDeleted), got, "each call deletes the next ones, the most it may")
		left -= int(got)
	}
	require.Zero(t, deleted(), "and when a call deletes none, none is left")
	require.Equal(t, make([]uint64, 3), throughOf(t, c, tenantStream("t", 1), tenantStream("t", rows/2), tenantStream("t", rows)),
		"a stream whose row is gone has no progress of its own: the finalized prefix says it all")
	audit(t, c)
}

func TestRunGCPurgesAtMostMaxPurgedAndTheNextCallPurgesTheRest(t *testing.T) {
	const slices = 12 * corepb.MaxPurged // 60,000 finalized slices did not fit in one transaction
	c := newCore(t)
	adoptMany(t, c, slices)
	for reach := uint64(corepb.MaxFinalized); ; reach += corepb.MaxFinalized {
		reach = min(reach, slices)
		finalizeThrough(t, c, slices+1, reach)
		if reach == slices {
			break
		}
	}

	gc := func() int32 {
		r, err := c.RunGC(&coreapis.RunGCRequest{Now: slices + 2 + int64(time.Hour), Payload: &corepb.RunGCRequest{RetainNanos: 1}}, nil)
		require.NoError(t, err, "one call must fit in a transaction, whatever the shard holds")
		require.Nil(t, r.ApplicationError)
		return r.Payload.PurgedSlices
	}
	purged := 0
	for {
		got := gc()
		require.LessOrEqual(t, got, int32(corepb.MaxPurged))
		purged += int(got)
		if got < corepb.MaxPurged {
			break
		}
	}
	require.Equal(t, slices, purged, "every finalized slice is purged in the end")
	require.Empty(t, allSeqs(t, c))
	audit(t, c)
}

// The rows that a restore finds at or below the prefix are deleted too, up to what a transaction takes: the rest say nothing that the
// prefix does not, and the next FinalizeThrough deletes them.
func TestDeleteThroughStopsAtTheLimit(t *testing.T) {
	c := newCore(t)
	adoptMany(t, c, 3)
	for i := uint64(1); i <= 10; i++ {
		advance(t, c, 10, &corepb.StreamThrough{Tenant: "t", Id: i, Through: 1 + i%3})
	}
	txn := c.badgerStore.Update(100)
	defer txn.Discard()
	n, err := c.streams.DeleteThrough(txn, 2, 4)
	require.NoError(t, err)
	require.Equal(t, 4, n, "the limit")
	n, err = c.streams.DeleteThrough(txn, 2, math.MaxInt)
	require.NoError(t, err)
	require.Equal(t, 3, n, "the rest of the 7 rows that are at or below 2 (the ids that are 0 or 1 modulo 3), and not the rows at 3")
}
