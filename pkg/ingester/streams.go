package ingester

import (
	"errors"
	"fmt"

	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/evrblk/yellowstone-common/honey"

	"github.com/spiridonov/cowboy/pkg/corepb"
)

// streamsTable holds the flush progress of the streams: for a stream, the number of the slice that holds the
// last record of the last run of it that a worker has flushed ("through"). A worker cuts the runs of a stream
// from the records after that one, so a replica that starts late, or a new leader, meets each stream at a place
// where a run ended and cuts the same runs as the replica that was there from the start.
//
// The table holds a row only for a stream that has been flushed beyond the slices the core has finalized, and
// only for as long as it has: a row whose `through` the finalized prefix has reached says nothing that the
// prefix does not (every record up to it is flushed), so FinalizeThrough deletes it. It holds no labels and no
// lines, only the tenant and the ID of the stream, in the key, and the number. A row is never 0, and never
// moves back.
//
//   - byThrough orders the rows by (through, tenant, id). FinalizeThrough walks it from the start, so the
//     rows the prefix has reached are found without reading the others, and in an order that is a function of
//     the rows alone. A restore rebuilds it from the rows.
//
// Table Primary Key:
// 1. tenant (length-prefixed)
// 2. stream id
//
// By-through Index Key:
// 1. through
// 2. tenant (length-prefixed)
// 3. stream id
type streamsTable struct {
	table     *honey.BinaryTable[*corepb.StreamProgress, corepb.StreamProgress]
	byThrough *honey.SortedIndex
}

// newStreamsTable scopes the table and its index under the replica-unique prefix; see newCountersTable.
func newStreamsTable(replicaPrefix []byte) *streamsTable {
	return &streamsTable{
		table: honey.NewBinaryTable[*corepb.StreamProgress, corepb.StreamProgress](
			utils.ConcatBytes(replicaPrefix, tablePrefixStreamProgress),
		),
		byThrough: honey.NewSortedIndex(
			utils.ConcatBytes(replicaPrefix, tablePrefixStreamProgressByThrough),
		),
	}
}

// Clear deletes every row this table owns: the progress rows and the index.
func (t *streamsTable) Clear(badgerStore *store.BadgerStore) error {
	for _, prefix := range [][]byte{t.table.TableId(), t.byThrough.TableId()} {
		if err := badgerStore.DeletePrefix(prefix); err != nil {
			return err
		}
	}
	return nil
}

// EachEntity streams every progress row as (canonical key, stored value), in order of key: the primary table
// only, the index is rebuilt from the rows on restore.
func (t *streamsTable) EachEntity(txn *store.Txn, fn func(key []byte, value []byte) (bool, error)) error {
	return t.table.EachEntry(txn, fn)
}

// RestoreEntity decodes one streamed progress row and stores it, whatever the bounds are: the core cannot tell
// which shard a stream is of (it holds no labels), so a split child keeps every row of its parent, and a row of
// a stream that is not its own ages out when the finalized prefix passes it. The row goes through Raise, which
// writes the by-through index entry with it. A stream that has come in already (a merge seed streams a row of
// the same stream from both halves) keeps the larger number.
//
// A row that could not have been written by this core is refused, since the worker would act on it: no
// tenant, a key that is not a stream's, or a `through` of 0. How the rows stand to the slices (the finalized
// prefix and the last number given) is checked after all the sections are in (see reconcile).
func (t *streamsTable) RestoreEntity(txn *store.Txn, key []byte, value []byte, bounds honey.ShardRange) (bool, error) {
	tenant, id, err := splitStreamKey(key)
	if err != nil {
		return false, fmt.Errorf("ingester stream progress key: %w", err)
	}
	row := &corepb.StreamProgress{}
	if err := row.UnmarshalBinary(value); err != nil {
		return false, err
	}
	switch {
	case tenant == "":
		return false, fmt.Errorf("ingester stream progress of stream %d has no tenant", id)
	case row.Through == 0:
		return false, fmt.Errorf("ingester stream progress of stream %d of tenant %q is 0", id, tenant)
	}
	_, err = t.Raise(txn, tenant, id, row.Through)
	return true, err
}

// Get returns the number a stream is flushed through, or found false if it has no row.
func (t *streamsTable) Get(txn *store.Txn, tenant string, id uint64) (through uint64, found bool, err error) {
	row, err := t.table.Get(txn, streamKey(tenant, id))
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return 0, false, nil
		}
		return 0, false, err
	}
	return row.Through, true, nil
}

// Raise makes through the number of a stream, if it is above the one it has or it has none, and reports whether
// it did. The index entry of the number it had goes, and the one of the new number comes, in the same
// transaction as the row.
func (t *streamsTable) Raise(txn *store.Txn, tenant string, id uint64, through uint64) (moved bool, err error) {
	previous, found, err := t.Get(txn, tenant, id)
	if err != nil {
		return false, err
	}
	if found {
		if through <= previous {
			return false, nil
		}
		if err := t.byThrough.Delete(txn, throughKey(previous, tenant, id)); err != nil {
			return false, err
		}
	}
	if err := t.table.Set(txn, streamKey(tenant, id), &corepb.StreamProgress{Through: through}); err != nil {
		return false, err
	}
	return true, t.byThrough.Add(txn, throughKey(through, tenant, id))
}

// DeleteThrough deletes the rows whose number is at most prefix, the row and its index entry, the lowest numbers first and at most limit of
// them, and returns how many. It reads the index from the start, in order, up to the first number above prefix or the limit, so it costs what
// it deletes, and what it deletes does not depend on anything but the rows.
func (t *streamsTable) DeleteThrough(txn *store.Txn, prefix uint64, limit int) (int, error) {
	type row struct {
		through uint64
		tenant  string
		id      uint64
	}
	var due []row
	err := t.byThrough.ListInRange(txn, nil, nil, func(item []byte) (bool, error) {
		through, tenant, id, err := splitThroughKey(item)
		if err != nil {
			return false, fmt.Errorf("ingester stream progress index: %w", err)
		}
		if through > prefix || len(due) >= limit {
			return false, nil
		}
		due = append(due, row{through, tenant, id})
		return true, nil
	})
	if err != nil {
		return 0, err
	}
	for _, r := range due {
		if err := t.byThrough.Delete(txn, throughKey(r.through, r.tenant, r.id)); err != nil {
			return 0, err
		}
		if err := t.table.Delete(txn, streamKey(r.tenant, r.id)); err != nil {
			return 0, err
		}
	}
	return len(due), nil
}

// reconcile brings the rows restored in line with the slices restored, given the finalized prefix and the
// number of the last slice adopted. A row above the last number could not have been written by a core that
// had not adopted that slice yet: the snapshot is of another design or contradicts itself, and is refused.
// A row at or below the finalized prefix says nothing that the prefix does not, and a core deletes it as the
// prefix reaches it; it is deleted here too, and not refused, because a split child can meet such a row in
// a snapshot that is right: the parent's prefix stops at the first slice it has not finalized, which may be a
// slice the child does not hold, and the child's prefix is then further on, past a number the parent still
// kept a row for.
func (t *streamsTable) reconcile(txn *store.Txn, prefix uint64, last uint64) error {
	// the last number is below the largest uint64 (the next number is at most that), so the key above it exists
	var above error
	err := t.byThrough.ListInRange(txn, utils.Uint64ToBytes(last+1), nil, func(item []byte) (bool, error) {
		through, tenant, id, err := splitThroughKey(item)
		if err != nil {
			return false, fmt.Errorf("ingester stream progress index: %w", err)
		}
		above = fmt.Errorf("ingester stream %d of tenant %q is flushed through slice %d, which is above the last number, %d", id, tenant, through, last)
		return false, nil
	})
	if err != nil {
		return err
	}
	if above != nil {
		return above
	}
	_, err = t.DeleteThrough(txn, prefix, corepb.MaxRowsDeleted) // as an update does: the rows that are left say nothing the prefix does not, and the next FinalizeThrough deletes them
	return err
}
