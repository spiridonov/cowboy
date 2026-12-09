package ingester

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/evrblk/monstera/store"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/internal/txnlimit"
)

// An update is one transaction of the store, and a core must not fail: see corepb's bounds and pkg/internal/txnlimit. These tests run the worst update
// that the validators and the core's own bounds let in, with the longest tenant and the longest paths, on a store whose limits are 1/2.5 of Badger's.
// TXNLIMIT_REPORT=1 go test says how much of a transaction each of them does use. (txnsize_test.go has the sizes that did not fit, with the default
// limits, and what the next call does.)

var longTenant = strings.Repeat("t", corepb.MaxTenantLen)

// longPath is the path of the object n, as long as a path may be.
func longPath(n int) string {
	tail := fmt.Sprintf("/%d.cpb", n)
	return "staging/" + strings.Repeat("r", corepb.MaxPathLen-len("staging/")-len(tail)) + tail
}

// adoptLong adopts n slices of objects with the longest paths, in requests of the most slices.
func adoptLong(c coreapis.CowboyIngesterCoreApi, n int, at int64) error {
	for done := 0; done < n; {
		k := min(corepb.MaxAdoptSlices, n-done)
		sl := make([]*corepb.StagedSlice, k)
		for i := range sl {
			sl[i] = &corepb.StagedSlice{Path: longPath(done + i + 1), Length: 100, KeyHi: uint32(full), RegisteredAt: int64(done + i + 1)}
		}
		r, err := c.AdoptSlices(&coreapis.AdoptSlicesRequest{Now: at, Payload: &corepb.AdoptSlicesRequest{Slices: sl}}, nil)
		if err != nil {
			return err
		}
		if r.ApplicationError != nil {
			return fmt.Errorf("adopt: %v", r.ApplicationError)
		}
		done += k
	}
	return nil
}

// finalizeLong finalizes every slice, a call at a time as the core takes them.
func finalizeLong(c coreapis.CowboyIngesterCoreApi, n int, at int64) error {
	for done := 0; done < n; {
		r, err := c.FinalizeThrough(&coreapis.FinalizeThroughRequest{Now: at, Payload: &corepb.FinalizeThroughRequest{Seq: uint64(n)}}, nil)
		if err != nil {
			return err
		}
		if r.ApplicationError != nil {
			return fmt.Errorf("finalize: %v", r.ApplicationError)
		}
		if r.Payload.Finalized == 0 {
			return fmt.Errorf("finalize: nothing finalized with %d of %d done", done, n)
		}
		done += int(r.Payload.Finalized)
	}
	return nil
}

// ackIDs acknowledges reports in requests of the most ids.
func ackIDs(c coreapis.CowboyIngesterCoreApi, ids []uint64, at int64) error {
	for len(ids) > 0 {
		k := min(len(ids), corepb.MaxAckReports)
		r, err := c.AckReports(&coreapis.AckReportsRequest{Now: at, Payload: &corepb.AckReportsRequest{Ids: ids[:k]}}, nil)
		if err != nil {
			return err
		}
		if r.ApplicationError != nil {
			return fmt.Errorf("ack: %v", r.ApplicationError)
		}
		ids = ids[k:]
	}
	return nil
}

// forgettable makes n slices that are finalized and purged, and whose adopted marks are acknowledged: what is left is the flushed mark of each,
// and the last mark of a slice that is gone lets go of the path of its object. It returns the ids of the flushed marks.
func forgettable(c *Core, n int) ([]uint64, error) {
	if err := adoptLong(c, n, 1); err != nil {
		return nil, err
	}
	if err := finalizeLong(c, n, 2); err != nil {
		return nil, err
	}
	for {
		r, err := c.RunGC(&coreapis.RunGCRequest{Now: 2 + int64(time.Hour), Payload: &corepb.RunGCRequest{RetainNanos: 1}}, nil)
		if err != nil {
			return nil, err
		}
		if r.Payload.PurgedSlices < corepb.MaxPurged {
			break
		}
	}
	var adopted, flushed []uint64
	for seq := 1; seq <= n; seq++ {
		adopted = append(adopted, uint64(2*seq))
		flushed = append(flushed, uint64(2*seq+1))
	}
	return flushed, ackIDs(c, adopted, 3)
}

func TestAdoptSlicesAtItsBoundFitsATransaction(t *testing.T) {
	txnlimit.Check(t, "adopt", func(s *store.BadgerStore) error {
		v := coreapis.NewCowboyIngesterValidatingCore(NewCore(s, replicaPrefix, 0, full))
		sl := make([]*corepb.StagedSlice, corepb.MaxAdoptSlices)
		for i := range sl {
			sl[i] = &corepb.StagedSlice{Path: longPath(i + 1), Length: 100, KeyHi: uint32(full), RegisteredAt: int64(i)}
		}
		r, err := v.AdoptSlices(&coreapis.AdoptSlicesRequest{Now: 1, Index: 9, Payload: &corepb.AdoptSlicesRequest{Slices: sl}}, nil)
		if err != nil {
			return err
		}
		if r.ApplicationError != nil || r.Payload.Adopted != corepb.MaxAdoptSlices {
			return fmt.Errorf("adopted %v: %v", r.Payload, r.ApplicationError)
		}
		return nil
	})
}

func TestAckReportsAtItsBoundFitsATransaction(t *testing.T) {
	txnlimit.Check(t, "ack", func(s *store.BadgerStore) error {
		c := NewCore(s, replicaPrefix, 0, full)
		flushed, err := forgettable(c, corepb.MaxAckReports)
		if err != nil {
			return err
		}
		v := coreapis.NewCowboyIngesterValidatingCore(c)
		// the most acknowledgements, each of the last mark of a slice that is gone: each lets go of the path of its object
		r, err := v.AckReports(&coreapis.AckReportsRequest{Now: 4, Index: 9, Payload: &corepb.AckReportsRequest{Ids: flushed}}, nil)
		if err != nil {
			return err
		}
		if r.ApplicationError != nil {
			return fmt.Errorf("the request was refused: %v", r.ApplicationError)
		}
		txn := c.badgerStore.View()
		defer txn.Discard()
		if left, err := c.reports.ListAfter(txn, 0, 1); err != nil || len(left) != 0 {
			return fmt.Errorf("reports are left: %v, %v", left, err)
		}
		return nil
	})
}

func TestAdvanceStreamsAtItsBoundFitsATransaction(t *testing.T) {
	txnlimit.Check(t, "advance", func(s *store.BadgerStore) error {
		c := NewCore(s, replicaPrefix, 0, full)
		if err := adoptLong(c, 10, 1); err != nil {
			return err
		}
		v := coreapis.NewCowboyIngesterValidatingCore(c)
		es := make([]*corepb.StreamThrough, corepb.MaxAdvanceStreams)
		for i := range es {
			es[i] = &corepb.StreamThrough{Tenant: longTenant, Id: uint64(i+1) * 0x9e3779b97f4a7c15, Through: 5}
		}
		send := func(now int64) (int32, error) {
			r, err := v.AdvanceStreams(&coreapis.AdvanceStreamsRequest{Now: now, Index: uint64(now), Payload: &corepb.AdvanceStreamsRequest{Streams: es}}, nil)
			if err != nil {
				return 0, err
			}
			if r.ApplicationError != nil {
				return 0, fmt.Errorf("the request was refused: %v", r.ApplicationError)
			}
			return r.Payload.Advanced, nil
		}
		// every row is new, then every row moves forward (the row, the entry of the old number in the index, the entry of the new)
		for _, now := range []int64{2, 3} {
			n, err := send(now)
			if err != nil {
				return err
			}
			if n != corepb.MaxAdvanceStreams {
				return fmt.Errorf("advanced %d of %d", n, corepb.MaxAdvanceStreams)
			}
			for _, e := range es {
				e.Through = 9
			}
		}
		return nil
	})
}

func TestFinalizeThroughAtItsBoundsFitsATransaction(t *testing.T) {
	txnlimit.Check(t, "finalize", func(s *store.BadgerStore) error {
		c := NewCore(s, replicaPrefix, 0, full)
		const slices, rows = 3 * corepb.MaxFinalized, 3 * corepb.MaxRowsDeleted
		if err := adoptLong(c, slices, 1); err != nil {
			return err
		}
		for lo := 0; lo < rows; lo += corepb.MaxAdvanceStreams {
			es := make([]*corepb.StreamThrough, min(corepb.MaxAdvanceStreams, rows-lo))
			for i := range es {
				es[i] = &corepb.StreamThrough{Tenant: longTenant, Id: uint64(lo+i+1) * 0x9e3779b97f4a7c15, Through: 1}
			}
			if _, err := c.AdvanceStreams(&coreapis.AdvanceStreamsRequest{Now: 2, Payload: &corepb.AdvanceStreamsRequest{Streams: es}}, nil); err != nil {
				return err
			}
		}
		// more slices than a call finalizes, and more rows than it deletes
		v := coreapis.NewCowboyIngesterValidatingCore(c)
		r, err := v.FinalizeThrough(&coreapis.FinalizeThroughRequest{Now: 3, Index: 9, Payload: &corepb.FinalizeThroughRequest{Seq: slices}}, nil)
		if err != nil {
			return err
		}
		if r.ApplicationError != nil {
			return fmt.Errorf("the request was refused: %v", r.ApplicationError)
		}
		if r.Payload.Finalized != corepb.MaxFinalized || r.Payload.RowsDeleted != corepb.MaxRowsDeleted {
			return fmt.Errorf("finalized %d slices and deleted %d rows, want %d and %d", r.Payload.Finalized, r.Payload.RowsDeleted, corepb.MaxFinalized, corepb.MaxRowsDeleted)
		}
		return nil
	})
}

func TestRunGCAtItsBoundFitsATransaction(t *testing.T) {
	txnlimit.Check(t, "gc", func(s *store.BadgerStore) error {
		c := NewCore(s, replicaPrefix, 0, full)
		const slices = 3 * corepb.MaxPurged
		if err := adoptLong(c, slices, 1); err != nil {
			return err
		}
		if err := finalizeLong(c, slices, 2); err != nil {
			return err
		}
		// every mark acknowledged, so a purge lets go of the path of each slice too
		var ids []uint64
		for id := 2; id < 2*slices+2; id++ {
			ids = append(ids, uint64(id))
		}
		if err := ackIDs(c, ids, 3); err != nil {
			return err
		}
		v := coreapis.NewCowboyIngesterValidatingCore(c)
		r, err := v.RunGC(&coreapis.RunGCRequest{Now: 4 + int64(time.Hour), Index: 9, Payload: &corepb.RunGCRequest{RetainNanos: 1}}, nil)
		if err != nil {
			return err
		}
		if r.ApplicationError != nil || r.Payload.PurgedSlices != corepb.MaxPurged {
			return fmt.Errorf("purged %v: %v", r.Payload, r.ApplicationError)
		}
		return nil
	})
}

// A call finalizes the first MaxFinalized slices that its seq names, and the next call the next ones.
func TestFinalizeThroughFinalizesAtMostMaxFinalizedAndTheNextCallTheRest(t *testing.T) {
	c := newCore(t)
	const slices = 2*corepb.MaxFinalized + 5
	adoptMany(t, c, slices)
	var got []int32
	for {
		r, err := c.FinalizeThrough(&coreapis.FinalizeThroughRequest{Now: 10, Payload: &corepb.FinalizeThroughRequest{Seq: slices}}, nil)
		require.NoError(t, err)
		got = append(got, r.Payload.Finalized)
		if r.Payload.Finalized < corepb.MaxFinalized {
			break
		}
	}
	require.Equal(t, []int32{corepb.MaxFinalized, corepb.MaxFinalized, 5}, got)
	require.EqualValues(t, slices, finalizedOf(t, c), "every slice is finalized in the end, the first ones first")
	audit(t, c)
}

// A restore reconciles the reports with the slices, and writes the path of the object of each report whose slice is gone: a shard that owes thousands of
// marks of slices that were purged has a row to write for each, which is more than a transaction of a store whose limits are 1/2.5 of Badger's takes.
func TestRestoreOfAShardThatOwesManyMarksOfPurgedSlicesFitsTransactions(t *testing.T) {
	source := NewCore(txnlimit.Store(t, 1), replicaPrefix, 0, full)
	const n = 12000
	require.NoError(t, adoptLong(source, n, 1))
	require.NoError(t, finalizeLong(source, n, 2))
	for {
		r, err := source.RunGC(&coreapis.RunGCRequest{Now: 2 + int64(time.Hour), Payload: &corepb.RunGCRequest{RetainNanos: 1}}, nil)
		require.NoError(t, err)
		if r.Payload.PurgedSlices < corepb.MaxPurged {
			break
		}
	}
	snapshot := snapshotBytes(t, source)

	restored := NewCore(txnlimit.Store(t, txnlimit.Margin), replicaPrefix, 0, full)
	require.NoError(t, restored.Restore(io.NopCloser(bytes.NewReader(snapshot))))
	txn := restored.badgerStore.View()
	defer txn.Discard()
	owed, err := restored.reports.ListAfter(txn, 0, 3*n)
	require.NoError(t, err)
	require.Len(t, owed, 2*n, "an adopted and a flushed mark of each slice")
	seq, found, err := restored.slices.SeqByPath(txn, longPath(n))
	require.NoError(t, err)
	require.True(t, found, "the path of the object of a mark that is owed is known: the object is not adopted again")
	require.EqualValues(t, n, seq)
}
