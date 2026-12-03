package indexer

import (
	"errors"
	"fmt"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/evrblk/yellowstone-common/honey"

	"github.com/spiridonov/cowboy/pkg/corepb"
)

// unitIDFixedSize is the size of a unit id without the tenant: the tenant length, the
// window and the bucket.
const unitIDFixedSize = 4 + 8 + 4

// errBadRowKey is returned when a streamed snapshot row has a key that does not follow
// this core's key layout.
var errBadRowKey = errors.New("indexer: malformed row key")

// unitID is the id of a unit and the first part of the key of every row that belongs to
// it: tenant length, tenant, window, bucket. The tenant is length-prefixed so that the
// id of one unit is never a prefix of the id of another, which makes scanning all rows of
// a unit by prefix safe. It does not contain the unit's shard key: the shard key is only
// kept in UnitMeta.
func unitID(u *corepb.UnitRef) []byte {
	return utils.ConcatBytes(uint32(len(u.GetTenant())), u.GetTenant(), u.GetWindow(), u.GetBucket())
}

// splitRowKey splits the canonical key of a streamed row into the unit id and the
// fixed-size suffix that follows it, and checks that the key has exactly that shape.
func splitRowKey(key []byte, suffixSize int) (unit []byte, suffix []byte, err error) {
	if len(key) < 4 {
		return nil, nil, errBadRowKey
	}
	n := uint64(utils.BytesToUint32(key)) + unitIDFixedSize
	if n+uint64(suffixSize) != uint64(len(key)) {
		return nil, nil, errBadRowKey
	}
	return key[:n], key[n:], nil
}

// unitsTable is a table of unit metadata. It is the aggregate root of a unit: a unit
// exists iff it has a row here, and its UnitMeta.key is what decides which shard owns it.
//
// Table Primary Key:
// 1. unit id (tenant length, tenant, window, bucket)
type unitsTable struct {
	table *honey.BinaryTable[*corepb.UnitMeta, corepb.UnitMeta]
}

// newUnitsTable scopes the table under the replica-unique prefix (nested under the table
// id), so no row is shared with any other core. Keys carry no shard key material; routing
// violations are rejected by the core itself.
func newUnitsTable(replicaPrefix []byte) *unitsTable {
	return &unitsTable{
		table: honey.NewBinaryTable[*corepb.UnitMeta, corepb.UnitMeta](
			utils.ConcatBytes(replicaPrefix, tablePrefixUnits),
		),
	}
}

// Clear deletes every unit row.
func (t *unitsTable) Clear(badgerStore *store.BadgerStore) error {
	return badgerStore.DeletePrefix(t.table.TableId())
}

// EachEntity streams every unit as (canonical key, stored value).
func (t *unitsTable) EachEntity(txn *store.Txn, fn func(key []byte, value []byte) (bool, error)) error {
	return t.table.EachEntry(txn, fn)
}

// RestoreEntity decodes one streamed unit and keeps it iff the unit's shard key, which
// is kept in its metadata, is within bounds. The unit's identity lives in the canonical
// key, whose layout this table defines (see unitID).
func (t *unitsTable) RestoreEntity(txn *store.Txn, key []byte, value []byte, bounds honey.ShardRange) (bool, error) {
	if _, _, err := splitRowKey(key, 0); err != nil {
		return false, fmt.Errorf("units row: %w", err)
	}
	meta := &corepb.UnitMeta{}
	if err := meta.UnmarshalBinary(value); err != nil {
		return false, err
	}
	if !bounds.Owns(cluster.ShardKey(meta.Key)) {
		return false, nil
	}
	return true, t.Set(txn, key, meta)
}

// Get returns the metadata of a unit, or store.ErrNotFound if the unit does not exist.
func (t *unitsTable) Get(txn *store.Txn, unit []byte) (*corepb.UnitMeta, error) {
	return t.table.Get(txn, unit)
}

// Set creates or replaces the metadata of a unit.
func (t *unitsTable) Set(txn *store.Txn, unit []byte, meta *corepb.UnitMeta) error {
	return t.table.Set(txn, unit, meta)
}
