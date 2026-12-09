package ingester

import (
	"errors"
	"fmt"

	"github.com/evrblk/monstera/store"
	"github.com/evrblk/yellowstone-common/honey"

	"github.com/evrblk/monstera/utils"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

// shardsTable holds the streams that are split into shards (DESIGN.md 5.9): for each, how many, and the number of the first slice from which
// the count applies. A run of the stream that starts at that slice or after it is cut into that many shards, each flushed as a stream of
// its own, and a run that started before it is flushed whole, as it would be had the stream never been split. The row is a state of the core,
// so every replica cuts a run the same way; it holds no labels, no line and no rate, only the tenant and the ID, in the key.
//
// Table Primary Key:
// 1. tenant (length-prefixed)
// 2. stream id
type shardsTable struct {
	table *honey.BinaryTable[*corepb.StreamShards, corepb.StreamShards]
}

func newShardsTable(replicaPrefix []byte) *shardsTable {
	return &shardsTable{table: honey.NewBinaryTable[*corepb.StreamShards, corepb.StreamShards](utils.ConcatBytes(replicaPrefix, tablePrefixStreamShards))}
}

// Clear deletes every row of the table.
func (t *shardsTable) Clear(badgerStore *store.BadgerStore) error {
	return badgerStore.DeletePrefix(t.table.TableId())
}

// EachEntity streams every row as (key, stored value), in order of key.
func (t *shardsTable) EachEntity(txn *store.Txn, fn func(key []byte, value []byte) (bool, error)) error {
	return t.table.EachEntry(txn, fn)
}

// RestoreEntity stores a row of a snapshot, whatever the bounds are: the core holds no labels and cannot tell which shard a stream is of, so a
// split child keeps every row of its parent, as it does with the progress rows. A row that no core wrote is refused, since the worker would act on it.
func (t *shardsTable) RestoreEntity(txn *store.Txn, key []byte, value []byte, _ honey.ShardRange) (bool, error) {
	tenant, id, err := splitStreamKey(key)
	if err != nil {
		return false, fmt.Errorf("ingester stream shards key: %w", err)
	}
	row := &corepb.StreamShards{}
	if err := row.UnmarshalBinary(value); err != nil {
		return false, err
	}
	switch {
	case tenant == "":
		return false, fmt.Errorf("ingester stream shards of stream %d have no tenant", id)
	case row.Count < 2 || row.Count > corepb.MaxStreamShards || row.Since == 0:
		return false, fmt.Errorf("ingester stream shards of stream %d of tenant %q are %d from slice %d", id, tenant, row.Count, row.Since)
	}
	return true, t.table.Set(txn, streamKey(tenant, id), row)
}

// Get returns the row of a stream, or nil if it is not split.
func (t *shardsTable) Get(txn *store.Txn, tenant string, id uint64) (*corepb.StreamShards, error) {
	row, err := t.table.Get(txn, streamKey(tenant, id))
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return row, nil
}

// Set makes count the shards of a stream from the slice since, and reports whether the row changed: a count that is below 2 deletes the row, and
// the count the stream has already is left as it is, with the slice it began at.
func (t *shardsTable) Set(txn *store.Txn, tenant string, id uint64, count uint32, since uint64) (bool, error) {
	held, err := t.Get(txn, tenant, id)
	if err != nil {
		return false, err
	}
	switch {
	case count < 2:
		if held == nil {
			return false, nil
		}
		return true, t.table.Delete(txn, streamKey(tenant, id))
	case held != nil && held.Count == count:
		return false, nil
	}
	return true, t.table.Set(txn, streamKey(tenant, id), &corepb.StreamShards{Count: count, Since: since})
}
