package ingester

import (
	"fmt"
	"testing"

	"github.com/evrblk/monstera/store"
	"github.com/evrblk/yellowstone-common/honey"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/internal/txnlimit"
)

func shardCount(tenant string, id uint64, n uint32) *corepb.StreamShardCount {
	return &corepb.StreamShardCount{Tenant: tenant, Id: id, Count: n}
}

// setShards sends SetStreamShards, requires that the core took it, and returns how many rows changed.
func setShards(t *testing.T, c *Core, at int64, entries ...*corepb.StreamShardCount) int32 {
	t.Helper()
	r, err := c.SetStreamShards(&coreapis.SetStreamShardsRequest{Now: at, Payload: &corepb.SetStreamShardsRequest{Streams: entries}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return r.Payload.Changed
}

// shardsOf is what GetStreamProgress says of the shards of the streams: the counts and the slices they apply from.
func shardsOf(t *testing.T, c *Core, refs ...*corepb.TenantStream) ([]uint32, []uint64) {
	t.Helper()
	r, err := c.GetStreamProgress(&coreapis.GetStreamProgressRequest{Payload: &corepb.GetStreamProgressRequest{Streams: refs}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return r.Payload.Shards, r.Payload.ShardsSince
}

func TestCore_SetStreamShards(t *testing.T) {
	t.Run("a stream is split from the next slice that is adopted, and the read says so in the order of the request", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 4)
		require.EqualValues(t, 2, setShards(t, c, 300, shardCount("t", 7, 4), shardCount("u", 7, 2)))
		counts, since := shardsOf(t, c, tenantStream("u", 7), tenantStream("t", 8), tenantStream("t", 7))
		require.Equal(t, []uint32{2, 0, 4}, counts, "0 for a stream that is not split")
		require.Equal(t, []uint64{5, 0, 5}, since, "the slices 1 to 4 are adopted: from the fifth")
		require.EqualValues(t, 300, clockOf(t, c), "like every update, it moves the clock")
		audit(t, c)
	})

	t.Run("the same count changes nothing, and keeps the slice it began at; another count moves it", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 2)
		setShards(t, c, 300, shardCount("t", 1, 3))
		slicesAdopted(t, c, 3)
		before := snapshotBytes(t, c)
		require.EqualValues(t, 0, setShards(t, c, 200, shardCount("t", 1, 3)), "it is 3 already")
		require.Equal(t, before, snapshotBytes(t, c), "nothing was written, the clock is ahead of the request")
		require.EqualValues(t, 1, setShards(t, c, 301, shardCount("t", 1, 5)))
		counts, since := shardsOf(t, c, tenantStream("t", 1))
		require.Equal(t, []uint32{5}, counts)
		require.Equal(t, []uint64{6}, since, "a new count is for the runs that start from now on")
	})

	t.Run("a count below 2 deletes the row, and deleting what is not there changes nothing", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 1)
		setShards(t, c, 300, shardCount("t", 1, 4), shardCount("t", 2, 4))
		require.EqualValues(t, 1, setShards(t, c, 301, shardCount("t", 1, 1)))
		require.EqualValues(t, 0, setShards(t, c, 302, shardCount("t", 1, 0), shardCount("t", 9, 1)))
		counts, _ := shardsOf(t, c, tenantStream("t", 1), tenantStream("t", 2))
		require.Equal(t, []uint32{0, 4}, counts)
		require.Equal(t, 1, countRowsOf(t, c, tablePrefixStreamShards))
	})

	t.Run("a stream that is named twice has its last count", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 1)
		require.EqualValues(t, 1, setShards(t, c, 300, shardCount("t", 1, 2), shardCount("t", 1, 6)))
		counts, _ := shardsOf(t, c, tenantStream("t", 1))
		require.Equal(t, []uint32{6}, counts)
	})

	t.Run("a snapshot keeps the rows, and a row that no core wrote is refused", func(t *testing.T) {
		c := newCore(t)
		slicesAdopted(t, c, 3)
		setShards(t, c, 300, shardCount("t", 1, 4), shardCount("ab", 2, 2))
		copy := newCore(t)
		snapshotInto(t, c, copy)
		counts, since := shardsOf(t, copy, tenantStream("t", 1), tenantStream("ab", 2))
		require.Equal(t, []uint32{4, 2}, counts)
		require.Equal(t, []uint64{4, 4}, since)
		require.Equal(t, snapshotBytes(t, c), snapshotBytes(t, copy))

		txn := copy.badgerStore.Update(0)
		defer txn.Discard()
		for name, row := range map[string]*corepb.StreamShards{"one shard": {Count: 1, Since: 3}, "from no slice": {Count: 2}, "too many": {Count: corepb.MaxStreamShards + 1, Since: 3}} {
			b, err := row.MarshalBinary()
			require.NoError(t, err)
			_, err = copy.shards.RestoreEntity(txn, streamKey("t", 5), b, honey.ShardRange{})
			require.Error(t, err, name)
		}
	})
}

func TestSetStreamShardsAtItsBoundFitsATransaction(t *testing.T) {
	txnlimit.Check(t, "shards", func(s *store.BadgerStore) error {
		c := NewCore(s, replicaPrefix, 0, full)
		if err := adoptLong(c, 10, 1); err != nil {
			return err
		}
		v := coreapis.NewCowboyIngesterValidatingCore(c)
		es := make([]*corepb.StreamShardCount, corepb.MaxSetStreamShards)
		for i := range es {
			es[i] = &corepb.StreamShardCount{Tenant: longTenant, Id: uint64(i+1) * 0x9e3779b97f4a7c15, Count: 2}
		}
		for now, count := range []uint32{2, 3, 1} { // every row new, every row changed, every row deleted
			for _, e := range es {
				e.Count = count
			}
			r, err := v.SetStreamShards(&coreapis.SetStreamShardsRequest{Now: int64(now + 2), Index: uint64(now + 2), Payload: &corepb.SetStreamShardsRequest{Streams: es}}, nil)
			if err != nil {
				return err
			}
			if r.ApplicationError != nil {
				return fmt.Errorf("the request was refused: %v", r.ApplicationError)
			}
			if r.Payload.Changed != corepb.MaxSetStreamShards {
				return fmt.Errorf("changed %d of %d", r.Payload.Changed, corepb.MaxSetStreamShards)
			}
		}
		return nil
	})
}
