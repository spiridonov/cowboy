package stagingservice

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/evrblk/yellowstone-common/honey"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// marksTable holds the small, mutable part of every live object: which keys hold data, which of
// them the shards reported adopted and which flushed. A row exists exactly as long as its object
// is live: it is created with the object and deleted when the object completes.
//
// The table owns the pending index, which is derived from the rows. For every block of the key
// space (the top PendingBlockBits bits) in which an object has needed keys that are not adopted
// yet, there is a row (block, path): see pendingBlocks. Every write of a marks row goes through
// Put or Delete, which bring the index in line, and so does a restore.
//
// Table Primary Key:
// 1. object path (the bare string)
//
// Pending Index Primary Key:
// 1. block (1 byte)
// 2. object path (the bare string)
type marksTable struct {
	table   *honey.BinaryTable[*corepb.ObjectMarks, corepb.ObjectMarks]
	pending *honey.SortedIndex
}

// newMarksTable scopes the table and its index under the replica-unique prefix.
func newMarksTable(replicaPrefix []byte) *marksTable {
	return &marksTable{
		table: honey.NewBinaryTable[*corepb.ObjectMarks, corepb.ObjectMarks](
			utils.ConcatBytes(replicaPrefix, tablePrefixMarks),
		),
		pending: honey.NewSortedIndex(
			utils.ConcatBytes(replicaPrefix, tablePrefixPending),
		),
	}
}

// pendingBlocks is the blocks in which the object has needed keys that are not adopted: where its
// pending rows are.
func pendingBlocks(m *corepb.ObjectMarks) []uint8 {
	return blocksMet(subtract(m.Needed, m.Adopted))
}

// Clear deletes every row this table owns: the marks and the pending index.
func (t *marksTable) Clear(badgerStore *store.BadgerStore) error {
	for _, prefix := range [][]byte{t.table.TableId(), t.pending.TableId()} {
		if err := badgerStore.DeletePrefix(prefix); err != nil {
			return err
		}
	}
	return nil
}

// EachEntity streams every marks row as (canonical key, stored value): the primary table only,
// the pending index is rebuilt from the marks on restore.
func (t *marksTable) EachEntity(txn *store.Txn, fn func(key []byte, value []byte) (bool, error)) error {
	return t.table.EachEntry(txn, fn)
}

// checkMarks is why a marks row cannot be one of a live object, or nil if it can: it has no path,
// a span list that is not in the form of validSpans, nothing needed (an object has data), flushed
// keys that are not adopted, or flushed keys that cover the needed ones (the object has completed
// and its marks are gone).
func checkMarks(m *corepb.ObjectMarks) error {
	if m.Path == "" || len(m.Path) > corepb.MaxPathLen {
		return errors.New("marks need a path of a sensible length")
	}
	for _, l := range []struct {
		name  string
		spans []*corepb.KeySpan
	}{{"needed", m.Needed}, {"adopted", m.Adopted}, {"flushed", m.Flushed}} {
		if !validSpans(l.spans) {
			return fmt.Errorf("the %s spans are not sorted, apart and non-adjacent", l.name)
		}
	}
	switch {
	case len(m.Needed) == 0:
		return errors.New("nothing is needed")
	case !covers(m.Adopted, m.Flushed):
		return errors.New("flushed keys are not adopted")
	case covers(m.Flushed, m.Needed):
		return errors.New("everything needed is flushed, and the object is still live")
	}
	return nil
}

// RestoreEntity decodes one streamed marks row and, if the bounds contain the shard key of its
// path, stores it through Put, which rebuilds the pending rows of the object. A row that cannot be
// one of this core's (a key that is not its path, see checkMarks) is refused, and so is a second
// row of the same path. That the row has an object, and the other way round, is checked when
// the whole snapshot is in (see verifyRestored).
func (t *marksTable) RestoreEntity(txn *store.Txn, key []byte, value []byte, bounds honey.ShardRange) (bool, error) {
	marks := &corepb.ObjectMarks{}
	if err := marks.UnmarshalBinary(value); err != nil {
		return false, err
	}
	if string(key) != marks.Path {
		return false, fmt.Errorf("staging marks key %q does not match the path %q", key, marks.Path)
	}
	if err := checkMarks(marks); err != nil {
		return false, fmt.Errorf("staging marks of %q: %w", marks.Path, err)
	}
	if !bounds.Owns(sharding.ByObject(marks.Path)) {
		return false, nil
	}
	found, err := t.Find(txn, marks.Path)
	if err != nil {
		return false, err
	}
	if found != nil {
		return false, fmt.Errorf("staging snapshot has the marks of %q twice", marks.Path)
	}
	return true, t.Put(txn, nil, marks)
}

// Find returns the marks of an object, or nil if it has none: the object is not registered or it
// has completed.
func (t *marksTable) Find(txn *store.Txn, path string) (*corepb.ObjectMarks, error) {
	marks, err := t.table.Get(txn, pathKey(path))
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return marks, nil
}

// Put stores the marks of an object, which had the marks prev (nil if it had none), and moves its
// pending rows: those of the blocks it has no unadopted keys in any more are deleted and those of
// the blocks it has now are added. The rows of a block that it had and has are not touched.
func (t *marksTable) Put(txn *store.Txn, prev, next *corepb.ObjectMarks) error {
	if err := t.table.Set(txn, pathKey(next.Path), next); err != nil {
		return err
	}
	var was []uint8
	if prev != nil {
		was = pendingBlocks(prev)
	}
	now := pendingBlocks(next)
	i, j := 0, 0
	for i < len(was) || j < len(now) {
		switch {
		case j == len(now) || (i < len(was) && was[i] < now[j]):
			if err := t.pending.Delete(txn, pendingKey(was[i], next.Path)); err != nil {
				return err
			}
			i++
		case i == len(was) || now[j] < was[i]:
			if err := t.pending.Add(txn, pendingKey(now[j], next.Path)); err != nil {
				return err
			}
			j++
		default:
			i++
			j++
		}
	}
	return nil
}

// Delete removes the marks of an object and its pending rows: the row of every block that its
// needed keys meet, whether or not it has one.
func (t *marksTable) Delete(txn *store.Txn, marks *corepb.ObjectMarks) error {
	for _, block := range blocksMet(marks.Needed) {
		if err := t.pending.Delete(txn, pendingKey(block, marks.Path)); err != nil {
			return err
		}
	}
	return t.table.Delete(txn, pathKey(marks.Path))
}

// Each calls fn with the marks of every object in order of path, until fn returns false.
func (t *marksTable) Each(txn *store.Txn, fn func(marks *corepb.ObjectMarks) (bool, error)) error {
	return t.table.ListInRange(txn, nil, nil, false, fn)
}

// ListAll returns the marks of every object in order of path.
func (t *marksTable) ListAll(txn *store.Txn) ([]*corepb.ObjectMarks, error) {
	return t.table.ListAll(txn, []byte{})
}

// EachPending calls fn with the pending rows from the key from (a pendingKey, included) to the
// end of the block lastBlock, in order of block and path, until fn returns false. It hands over
// the key of the row too, which is the page token of ListPending.
func (t *marksTable) EachPending(txn *store.Txn, from []byte, lastBlock uint8, fn func(block uint8, path string, key []byte) (bool, error)) error {
	return t.pending.ListInRange(txn, from, []byte{lastBlock}, func(item []byte) (bool, error) {
		// the key is only valid until the iterator moves on
		key := bytes.Clone(item)
		return fn(key[0], string(key[1:]), key)
	})
}

// EachPendingKey calls fn with every pending row, as a pendingKey, in order of block and path.
func (t *marksTable) EachPendingKey(txn *store.Txn, fn func(key []byte) (bool, error)) error {
	return t.pending.ListInRange(txn, nil, nil, func(item []byte) (bool, error) {
		return fn(bytes.Clone(item))
	})
}

// HasPending says whether the object has a pending row in the block.
func (t *marksTable) HasPending(txn *store.Txn, block uint8, path string) (bool, error) {
	key := pendingKey(block, path)
	found := false
	err := t.pending.ListInRange(txn, key, key, func(item []byte) (bool, error) {
		found = bytes.Equal(item, key)
		return false, nil
	})
	return found, err
}
