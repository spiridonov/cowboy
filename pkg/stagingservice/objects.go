package stagingservice

import (
	"errors"
	"fmt"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/evrblk/yellowstone-common/honey"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// objectsTable holds the staged objects: the pointers to the staging objects that the
// Distributors have written and whose key ranges are not all flushed yet, with the key-bucket
// index of each until every needed key is adopted. A row is written once, when the object is
// registered, changed once, when the bucket index is dropped, and deleted when the object
// completes: what the shards report goes to the marks table, so that it does not rewrite the
// index.
//
// Table Primary Key:
// 1. object path (the bare string)
type objectsTable struct {
	table *honey.BinaryTable[*corepb.StagedObject, corepb.StagedObject]
}

// newObjectsTable scopes the table under the replica-unique prefix.
func newObjectsTable(replicaPrefix []byte) *objectsTable {
	return &objectsTable{
		table: honey.NewBinaryTable[*corepb.StagedObject, corepb.StagedObject](
			utils.ConcatBytes(replicaPrefix, tablePrefixObjects),
		),
	}
}

// Clear deletes every object.
func (t *objectsTable) Clear(badgerStore *store.BadgerStore) error {
	return badgerStore.DeletePrefix(t.table.TableId())
}

// EachEntity streams every object as (canonical key, stored value).
func (t *objectsTable) EachEntity(txn *store.Txn, fn func(key []byte, value []byte) (bool, error)) error {
	return t.table.EachEntry(txn, fn)
}

// checkObject is why an object row cannot be one of a core, or nil if it can: it has no path,
// its bits are not bits of a key bucket, or its bucket index is not one (buckets below 1 << bits,
// strictly increasing). An object without a bucket index is fine: the index is dropped once every
// needed key is adopted.
func checkObject(o *corepb.StagedObject) error {
	if o.Path == "" || len(o.Path) > corepb.MaxPathLen {
		return errors.New("a staging object needs a path of a sensible length")
	}
	if !sharding.ValidKeyBucketBits(int(o.Bits)) {
		return fmt.Errorf("%d bucket bits", o.Bits)
	}
	return checkBuckets(int(o.Bits), o.Buckets)
}

// checkBuckets is why a bucket index cannot be one of an object whose buckets are bits wide, or
// nil if it can.
func checkBuckets(bits int, buckets []*corepb.BucketRange) error {
	last := int64(-1)
	for _, b := range buckets {
		switch {
		case b == nil:
			return errors.New("a bucket is missing")
		case int64(b.Bucket) >= 1<<bits:
			return fmt.Errorf("bucket %d is beyond %d bits", b.Bucket, bits)
		case int64(b.Bucket) <= last:
			return fmt.Errorf("bucket %d is not above bucket %d", b.Bucket, last)
		}
		last = int64(b.Bucket)
	}
	return nil
}

// RestoreEntity decodes one streamed object and, if the bounds contain the shard key of its
// path, stores it. A row that cannot be one of this core's (a key that is not its path, see
// checkObject) is refused, and so is a second row of the same path. That it has marks, and that
// they agree with its bucket index, is checked when the whole snapshot is in (see verifyRestored).
func (t *objectsTable) RestoreEntity(txn *store.Txn, key []byte, value []byte, bounds honey.ShardRange) (bool, error) {
	object := &corepb.StagedObject{}
	if err := object.UnmarshalBinary(value); err != nil {
		return false, err
	}
	if string(key) != object.Path {
		return false, fmt.Errorf("staging object key %q does not match the path %q", key, object.Path)
	}
	if err := checkObject(object); err != nil {
		return false, fmt.Errorf("staging object %q: %w", object.Path, err)
	}
	if !bounds.Owns(sharding.ByObject(object.Path)) {
		return false, nil
	}
	found, err := t.Find(txn, object.Path)
	if err != nil {
		return false, err
	}
	if found != nil {
		return false, fmt.Errorf("staging snapshot has the object %q twice", object.Path)
	}
	return true, t.Put(txn, object)
}

// Find returns the object with this path, or nil if it is not a live object: it is not
// registered, or it has completed.
func (t *objectsTable) Find(txn *store.Txn, path string) (*corepb.StagedObject, error) {
	object, err := t.table.Get(txn, pathKey(path))
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return object, nil
}

// Put stores an object, replacing the one with the same path if there is one.
func (t *objectsTable) Put(txn *store.Txn, object *corepb.StagedObject) error {
	return t.table.Set(txn, pathKey(object.Path), object)
}

// Delete removes the object with this path.
func (t *objectsTable) Delete(txn *store.Txn, path string) error {
	return t.table.Delete(txn, pathKey(path))
}

// Each calls fn with every object in order of path, until fn returns false.
func (t *objectsTable) Each(txn *store.Txn, fn func(object *corepb.StagedObject) (bool, error)) error {
	return t.table.ListInRange(txn, nil, nil, false, fn)
}

// ListAll returns every object in order of path.
func (t *objectsTable) ListAll(txn *store.Txn) ([]*corepb.StagedObject, error) {
	return t.table.ListAll(txn, []byte{})
}

// ownsPath is whether a core with these bounds serves the object with this path: the shard key of
// a path is the hash of its route (sharding.ByObject).
func ownsPath(lower, upper cluster.ShardKey, path string) bool {
	return honey.ShardRange{Lower: lower, Upper: upper}.Owns(sharding.ByObject(path))
}
