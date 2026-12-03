package ingester

import (
	"bytes"
	"sort"
	"testing"

	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

// The stream progress: one row for each stream that has a run flushed beyond the finalized slices,
// AdvanceStreams to raise it, GetStreamProgress to read it, FinalizeThrough to delete it.

// streamRow is a progress row as a plain value, to compare.
type streamRow struct {
	Tenant  string
	ID      uint64
	Through uint64
}

// thru is an entry of an AdvanceStreams request.
func thru(tenant string, id, through uint64) *corepb.StreamThrough {
	return &corepb.StreamThrough{Tenant: tenant, Id: id, Through: through}
}

// tenantStream is a stream of a GetStreamProgress request.
func tenantStream(tenant string, id uint64) *corepb.TenantStream {
	return &corepb.TenantStream{Tenant: tenant, Id: id}
}

// advanceAt sends AdvanceStreams and returns the whole response; it fails only on an error that is not the core's own.
func advanceAt(t *testing.T, c *Core, at int64, entries ...*corepb.StreamThrough) *coreapis.AdvanceStreamsResponse {
	t.Helper()
	r, err := c.AdvanceStreams(&coreapis.AdvanceStreamsRequest{Now: at, Payload: &corepb.AdvanceStreamsRequest{Streams: entries}}, nil)
	require.NoError(t, err)
	return r
}

// advance sends AdvanceStreams, requires that the core took the request, and returns how many rows moved.
func advance(t *testing.T, c *Core, at int64, entries ...*corepb.StreamThrough) int32 {
	t.Helper()
	r := advanceAt(t, c, at, entries...)
	require.Nil(t, r.ApplicationError, "%v", r.ApplicationError)
	require.NotNil(t, r.Payload)
	return r.Payload.Advanced
}

// throughOf is what GetStreamProgress says of the streams.
func throughOf(t *testing.T, c *Core, refs ...*corepb.TenantStream) []uint64 {
	t.Helper()
	r, err := c.GetStreamProgress(&coreapis.GetStreamProgressRequest{Payload: &corepb.GetStreamProgressRequest{Streams: refs}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return r.Payload.Through
}

// streamRows is every row of the progress table, in order of key.
func streamRows(t *testing.T, c *Core) []streamRow {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	var out []streamRow
	require.NoError(t, c.streams.table.EachEntry(txn, func(key []byte, value []byte) (bool, error) {
		tenant, id, err := splitStreamKey(key)
		require.NoError(t, err)
		row := &corepb.StreamProgress{}
		require.NoError(t, row.UnmarshalBinary(value))
		out = append(out, streamRow{tenant, id, row.Through})
		return true, nil
	}))
	return out
}

// throughIndex is every entry of the by-through index, in order of key.
func throughIndex(t *testing.T, c *Core) []streamRow {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	var out []streamRow
	require.NoError(t, c.streams.byThrough.ListInRange(txn, nil, nil, func(item []byte) (bool, error) {
		through, tenant, id, err := splitThroughKey(item)
		require.NoError(t, err)
		out = append(out, streamRow{tenant, id, through})
		return true, nil
	}))
	return out
}

// byKey sorts rows as the progress table does: by the length of the tenant, then the tenant, then the ID.
func byKey(rows []streamRow) []streamRow {
	out := append([]streamRow(nil), rows...)
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if len(a.Tenant) != len(b.Tenant) {
			return len(a.Tenant) < len(b.Tenant)
		}
		if a.Tenant != b.Tenant {
			return a.Tenant < b.Tenant
		}
		return a.ID < b.ID
	})
	return out
}

// byThroughKey sorts rows as the by-through index does: by the number, then as the table does.
func byThroughKey(rows []streamRow) []streamRow {
	out := byKey(rows)
	sort.SliceStable(out, func(i, j int) bool { return out[i].Through < out[j].Through })
	return out
}

// modelPrefix is the finalized prefix worked out from the slice rows: the number before the first slice that is not
// finalized, or the last number if every slice is.
func modelPrefix(slices []*corepb.Slice, last uint64) uint64 {
	for _, s := range slices { // in order of number
		if s.FinalizedAt == 0 {
			return s.Seq - 1
		}
	}
	return last
}

// auditStreams checks the stream progress against the slices and its own index: every row has a tenant and a
// number from 1 to the last slice adopted, above the finalized prefix, in the table in order of key and
// in the index, which holds one entry for each row and nothing else, in order of number.
func auditStreams(t *testing.T, c *Core, txn *store.Txn, slices []*corepb.Slice, last uint64) {
	t.Helper()
	prefix, err := c.slices.FinalizedPrefix(txn, last)
	require.NoError(t, err)
	require.Equal(t, modelPrefix(slices, last), prefix, "the finalized prefix is the number before the first unfinalized slice")

	var rows []streamRow
	var previous []byte
	require.NoError(t, c.streams.table.EachEntry(txn, func(key []byte, value []byte) (bool, error) {
		if previous != nil {
			require.Equal(t, -1, bytes.Compare(previous, key), "the rows are in order of key")
		}
		previous = append(previous[:0], key...)
		tenant, id, err := splitStreamKey(key)
		require.NoError(t, err)
		require.Equal(t, streamKey(tenant, id), key, "the key is the canonical key of the stream")
		row := &corepb.StreamProgress{}
		require.NoError(t, row.UnmarshalBinary(value))
		require.NotEmpty(t, tenant, "stream %d", id)
		require.NotZero(t, row.Through, "stream %d of %q: a row of 0 says nothing", id, tenant)
		require.LessOrEqual(t, row.Through, last, "stream %d of %q is through a slice that is not adopted", id, tenant)
		require.Greater(t, row.Through, prefix, "stream %d of %q: the finalized prefix has reached the row, which is deleted when it does", id, tenant)
		rows = append(rows, streamRow{tenant, id, row.Through})
		return true, nil
	}))

	var index []streamRow
	previous = nil
	require.NoError(t, c.streams.byThrough.ListInRange(txn, nil, nil, func(item []byte) (bool, error) {
		if previous != nil {
			require.Equal(t, -1, bytes.Compare(previous, item), "the index is in order of key")
		}
		previous = append(previous[:0], item...)
		through, tenant, id, err := splitThroughKey(item)
		require.NoError(t, err)
		require.Equal(t, throughKey(through, tenant, id), item)
		index = append(index, streamRow{tenant, id, through})
		return true, nil
	}))
	require.Equal(t, byThroughKey(rows), index, "the index has an entry for each row, with its number, and nothing else")
	require.Len(t, index, len(rows))
}

// slicesAdopted adopts n slices that cover the whole keyspace, at the time 100.
func slicesAdopted(t *testing.T, c *Core, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		addSlice(t, c, 100)
	}
}

// countRowsOf counts the physical rows of the core under the given table prefixes.
func countRowsOf(t *testing.T, c *Core, prefixes ...[]byte) int {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	count := 0
	for _, p := range prefixes {
		require.NoError(t, txn.EachPrefixKeys(utils.ConcatBytes(c.replicaPrefix, p), func(key []byte) (bool, error) {
			count++
			return true, nil
		}))
	}
	return count
}

// finalizedOf is the finalized prefix that GetStreamProgress reports, with the numbers of the streams it is asked about.
func finalizedOf(t *testing.T, c *Core) uint64 {
	t.Helper()
	r, err := c.GetStreamProgress(&coreapis.GetStreamProgressRequest{Payload: &corepb.GetStreamProgressRequest{Streams: []*corepb.TenantStream{tenantStream("none", 0)}}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return r.Payload.Finalized
}
