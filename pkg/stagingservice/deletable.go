package stagingservice

import (
	"errors"
	"fmt"

	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/evrblk/yellowstone-common/honey"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// deletableTable holds the objects whose keys are all flushed: what the collector has to delete
// from the object store and then drop. A row is made when an object completes and removed when
// the collector drops it.
//
// Table Primary Key:
// 1. object path (the bare string)
type deletableTable struct {
	table *honey.BinaryTable[*corepb.DeletableObject, corepb.DeletableObject]
}

// newDeletableTable scopes the table under the replica-unique prefix.
func newDeletableTable(replicaPrefix []byte) *deletableTable {
	return &deletableTable{
		table: honey.NewBinaryTable[*corepb.DeletableObject, corepb.DeletableObject](
			utils.ConcatBytes(replicaPrefix, tablePrefixDeletable),
		),
	}
}

// Clear deletes every deletable row.
func (t *deletableTable) Clear(badgerStore *store.BadgerStore) error {
	return badgerStore.DeletePrefix(t.table.TableId())
}

// EachEntity streams every deletable row as (canonical key, stored value).
func (t *deletableTable) EachEntity(txn *store.Txn, fn func(key []byte, value []byte) (bool, error)) error {
	return t.table.EachEntry(txn, fn)
}

// RestoreEntity decodes one streamed deletable row and, if the bounds contain the shard key of its
// path, stores it as it is. A row under another path, without one, or a second row of the same
// path is refused. That no live object has the path is checked when the whole snapshot is in (see
// verifyRestored).
func (t *deletableTable) RestoreEntity(txn *store.Txn, key []byte, value []byte, bounds honey.ShardRange) (bool, error) {
	row := &corepb.DeletableObject{}
	if err := row.UnmarshalBinary(value); err != nil {
		return false, err
	}
	if row.Path == "" || len(row.Path) > corepb.MaxPathLen || string(key) != row.Path {
		return false, fmt.Errorf("staging deletable key %q does not match the path %q", key, row.Path)
	}
	if !bounds.Owns(sharding.ByObject(row.Path)) {
		return false, nil
	}
	found, err := t.Find(txn, row.Path)
	if err != nil {
		return false, err
	}
	if found != nil {
		return false, fmt.Errorf("staging snapshot has the deletable object %q twice", row.Path)
	}
	return true, t.Set(txn, row)
}

// Find returns the deletable row of an object, or nil if the object is not deletable.
func (t *deletableTable) Find(txn *store.Txn, path string) (*corepb.DeletableObject, error) {
	row, err := t.table.Get(txn, pathKey(path))
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return row, nil
}

// Set stores a deletable row.
func (t *deletableTable) Set(txn *store.Txn, row *corepb.DeletableObject) error {
	return t.table.Set(txn, pathKey(row.Path), row)
}

// Delete removes the deletable row of an object.
func (t *deletableTable) Delete(txn *store.Txn, path string) error {
	return t.table.Delete(txn, pathKey(path))
}

// EachAfter calls fn with every deletable row with a path above the given one, in order of path,
// until fn returns false.
func (t *deletableTable) EachAfter(txn *store.Txn, after string, fn func(row *corepb.DeletableObject) (bool, error)) error {
	return t.table.ListInRange(txn, afterPathKey(after), nil, false, fn)
}

// Each calls fn with every deletable row in order of path, until fn returns false.
func (t *deletableTable) Each(txn *store.Txn, fn func(row *corepb.DeletableObject) (bool, error)) error {
	return t.table.ListInRange(txn, nil, nil, false, fn)
}

// ListAll returns every deletable row in order of path.
func (t *deletableTable) ListAll(txn *store.Txn) ([]*corepb.DeletableObject, error) {
	return t.table.ListAll(txn, []byte{})
}
