package ingester

import (
	"errors"
	"fmt"
	"math"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/evrblk/yellowstone-common/honey"

	"github.com/spiridonov/cowboy/pkg/corepb"
)

// slicesTable holds the slices: the pointers to byte ranges of staging objects.
//
// A slice is keyed by its number, which the core gave it when it adopted it: the next one,
// from 1, so the numbers are the order of adoption, and a purged slice's number is not given
// again. It starts adopted: a pointer. When a worker says that everything up to some number
// is flushed, the adopted slices up to it are done (finalized_at != 0), and wait for GC.
//
// The state of a slice lives in the slice row itself, so the primary table says everything
// about a slice and a restore needs no reasoning across tables. Everything else is an index
// derived from the rows:
//
//   - finalized orders the slices that are done by (finalized_at, seq);
//   - unfinalized lists the sequence numbers of the slices that are not done, in order;
//     ListSlices and FinalizeThrough walk it, so slices that are done and wait for GC cost
//     nothing;
//   - paths maps an object path to the number of its slice (unique). It makes adoption
//     idempotent by path. An entry is made when the slice is adopted, and it outlives the
//     slice for as long as a mark for it is still owed (see reportsTable): the
//     StagingService has not heard of that adoption or flush yet, so it still lists the
//     object, and an object that the core forgot would be adopted again as a new slice,
//     which can never be downloaded once the old marks have let the object be deleted. It
//     goes when the slice is gone and neither of its marks is owed (the purge or the last
//     acknowledgement, whichever comes last), and from then on an object that is listed
//     again is adopted again, as a new slice. A restore rebuilds it from the slices and from
//     the reports of slices that are gone.
//
// Table Primary Key:
// 1. slice sequence number
//
// Finalized Index Key:
// 1. finalized_at (sign-flipped)
// 2. slice sequence number
//
// Unfinalized Index Key:
// 1. slice sequence number
//
// Paths Index Key:
// 1. object path (the bare string)
type slicesTable struct {
	table       *honey.BinaryTable[*corepb.Slice, corepb.Slice]
	finalized   *honey.SortedIndex
	unfinalized *honey.SortedIndex
	paths       *honey.Uint64Table
}

// newSlicesTable scopes the table and its indexes under the replica-unique prefix; see
// newCountersTable.
func newSlicesTable(replicaPrefix []byte) *slicesTable {
	return &slicesTable{
		table: honey.NewBinaryTable[*corepb.Slice, corepb.Slice](
			utils.ConcatBytes(replicaPrefix, tablePrefixSlices),
		),
		finalized: honey.NewSortedIndex(
			utils.ConcatBytes(replicaPrefix, tablePrefixFinalized),
		),
		unfinalized: honey.NewSortedIndex(
			utils.ConcatBytes(replicaPrefix, tablePrefixUnfinalized),
		),
		paths: honey.NewUint64Table(
			utils.ConcatBytes(replicaPrefix, tablePrefixPaths),
		),
	}
}

// Clear deletes every row this table owns: the slices and the indexes.
func (t *slicesTable) Clear(badgerStore *store.BadgerStore) error {
	for _, prefix := range [][]byte{t.table.TableId(), t.finalized.TableId(), t.unfinalized.TableId(), t.paths.TableId()} {
		if err := badgerStore.DeletePrefix(prefix); err != nil {
			return err
		}
	}
	return nil
}

// EachEntity streams every slice as (canonical key, stored value): the primary table
// only, the indexes are rebuilt from the slices on restore.
func (t *slicesTable) EachEntity(txn *store.Txn, fn func(key []byte, value []byte) (bool, error)) error {
	return t.table.EachEntry(txn, fn)
}

// RestoreEntity decodes one streamed slice and, if the key range it covers intersects
// bounds, inserts it through Put, which rebuilds every index entry of the slice (the path
// index, and the finalized_at order or the unfinalized set that ListSlices walks). A slice
// that straddles the edge of the shard is kept by every shard it touches.
//
// A slice that has come in already under its number (a merge seed streams a slice that
// straddled the split from both halves) must be the same slice, and the later one replaces
// the earlier. A snapshot in which one number is two different slices, or one object path is
// two slices, contradicts itself and is refused: each half of a split numbers what it adopts
// on its own, so the halves can disagree like this, and nothing here says which of them
// is right (DESIGN.md, Q16).
func (t *slicesTable) RestoreEntity(txn *store.Txn, key []byte, value []byte, bounds honey.ShardRange) (bool, error) {
	slice := &corepb.Slice{}
	if err := slice.UnmarshalBinary(value); err != nil {
		return false, err
	}
	if len(key) != 8 || utils.BytesToUint64(key) != slice.Seq {
		return false, fmt.Errorf("ingester slice key does not match slice %d", slice.Seq)
	}
	if err := checkSliceRow(slice); err != nil {
		return false, err
	}
	if !intersects(slice, bounds) {
		return false, nil
	}
	same, err := t.Get(txn, slice.Seq)
	switch {
	case err == nil:
		if !sameSlice(same, slice) {
			return false, fmt.Errorf("ingester slice %d is two different slices: %q and %q", slice.Seq, same.ObjectPath, slice.ObjectPath)
		}
	case !errors.Is(err, store.ErrNotFound):
		return false, err
	}
	seq, found, err := t.SeqByPath(txn, slice.ObjectPath)
	if err != nil {
		return false, err
	}
	if found && seq != slice.Seq {
		return false, fmt.Errorf("ingester slices %d and %d have the path %q", seq, slice.Seq, slice.ObjectPath)
	}
	return true, t.Put(txn, slice)
}

// sameSlice reports whether two rows are the same slice: the same part of the same object.
// Their state (when they were adopted, whether they are finalized) may differ, as in the two
// halves of a split that went on separately.
func sameSlice(a, b *corepb.Slice) bool {
	return a.Seq == b.Seq && a.ObjectPath == b.ObjectPath && a.Offset == b.Offset && a.Length == b.Length &&
		a.KeyLo == b.KeyLo && a.KeyHi == b.KeyHi
}

// checkSliceRow refuses a streamed slice that could not have been made by this core, because
// the indexes and the reports built from it would carry the contradiction on: a number of 0
// (slices start at 1), no object path (adoption refuses it, and it is the key of the path
// index) and a key range upside down (the reports that the slice owes would be refused in
// turn).
func checkSliceRow(slice *corepb.Slice) error {
	switch {
	case slice.Seq == 0:
		return errors.New("ingester slice has sequence number 0")
	case slice.ObjectPath == "":
		return fmt.Errorf("ingester slice %d has no object path", slice.Seq)
	case slice.KeyLo > slice.KeyHi:
		return fmt.Errorf("ingester slice %d has key_lo above key_hi", slice.Seq)
	}
	return nil
}

// intersects reports whether any key of the slice's range [key_lo, key_hi] falls within
// bounds.
func intersects(slice *corepb.Slice, bounds honey.ShardRange) bool {
	return rangeIntersects(slice.KeyLo, slice.KeyHi, bounds)
}

// rangeIntersects reports whether any key of [keyLo, keyHi] falls within bounds.
func rangeIntersects(keyLo uint32, keyHi uint32, bounds honey.ShardRange) bool {
	return cluster.ShardKey(keyHi) >= bounds.Lower && cluster.ShardKey(keyLo) <= bounds.Upper
}

// Get returns a slice by sequence number, or store.ErrNotFound.
func (t *slicesTable) Get(txn *store.Txn, seq uint64) (*corepb.Slice, error) {
	return t.table.Get(txn, seqKey(seq))
}

// SeqByPath returns the number of the slice of the object with this path, or of the slice that
// was of it and is purged while a mark for it is owed: found is false if the core has neither
// (it never had one, or purged it and has no mark owed).
func (t *slicesTable) SeqByPath(txn *store.Txn, path string) (seq uint64, found bool, err error) {
	seq, err = t.paths.Get(txn, pathKey(path))
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return 0, false, nil
		}
		return 0, false, err
	}
	return seq, true, nil
}

// RememberPath makes the object with this path known as the object of the slice with this
// number.
func (t *slicesTable) RememberPath(txn *store.Txn, path string, seq uint64) error {
	return t.paths.Set(txn, pathKey(path), seq)
}

// ForgetPath makes the object with this path new again, if the path is the one of the slice with
// this number: an entry that belongs to another slice is left alone.
func (t *slicesTable) ForgetPath(txn *store.Txn, path string, seq uint64) error {
	held, found, err := t.SeqByPath(txn, path)
	if err != nil {
		return err
	}
	if !found || held != seq {
		return nil
	}
	return t.paths.Delete(txn, pathKey(path))
}

// Create stores a slice that is new, with its index entries. The caller has checked that its
// number and its path are unused.
func (t *slicesTable) Create(txn *store.Txn, slice *corepb.Slice) error {
	if err := t.RememberPath(txn, slice.ObjectPath, slice.Seq); err != nil {
		return err
	}
	if slice.FinalizedAt != 0 {
		if err := t.finalized.Add(txn, finalizedKey(slice.FinalizedAt, slice.Seq)); err != nil {
			return err
		}
	} else if err := t.unfinalized.Add(txn, seqKey(slice.Seq)); err != nil {
		return err
	}
	return t.save(txn, slice)
}

// Put stores a slice, replacing the one with the same sequence number if there is one,
// and brings the index entries in line with the new row.
func (t *slicesTable) Put(txn *store.Txn, slice *corepb.Slice) error {
	previous, err := t.Get(txn, slice.Seq)
	if err == nil {
		if err := t.unindex(txn, previous); err != nil {
			return err
		}
		if err := t.ForgetPath(txn, previous.ObjectPath, previous.Seq); err != nil {
			return err
		}
	} else if !errors.Is(err, store.ErrNotFound) {
		return err
	}
	return t.Create(txn, slice)
}

// Delete removes a slice and its place in the finalized and unfinalized indexes. The path stays
// in the path index: whether the object is new again is for the caller, who knows whether a
// mark for the slice is still owed (see ForgetPath).
func (t *slicesTable) Delete(txn *store.Txn, slice *corepb.Slice) error {
	if err := t.unindex(txn, slice); err != nil {
		return err
	}
	return t.table.Delete(txn, seqKey(slice.Seq))
}

// unindex removes the entries of the finalized and unfinalized indexes a stored slice row
// accounts for.
func (t *slicesTable) unindex(txn *store.Txn, slice *corepb.Slice) error {
	if slice.FinalizedAt != 0 {
		return t.finalized.Delete(txn, finalizedKey(slice.FinalizedAt, slice.Seq))
	}
	return t.unfinalized.Delete(txn, seqKey(slice.Seq))
}

// Finalize marks an adopted slice done at now: it moves from the unfinalized index to the
// finalized one, to be purged by GC after the retain period. A finalized_at of 0 reads as
// "not finalized", so a finalize at time 0 is recorded as 1. The row is stored. The caller
// owes the StagingService the flushed mark (see reportsTable).
func (t *slicesTable) Finalize(txn *store.Txn, slice *corepb.Slice, now int64) error {
	if now == 0 {
		now = 1
	}
	slice.FinalizedAt = now
	if err := t.finalized.Add(txn, finalizedKey(now, slice.Seq)); err != nil {
		return err
	}
	if err := t.unfinalized.Delete(txn, seqKey(slice.Seq)); err != nil {
		return err
	}
	return t.save(txn, slice)
}

// save writes the slice row only.
func (t *slicesTable) save(txn *store.Txn, slice *corepb.Slice) error {
	return t.table.Set(txn, seqKey(slice.Seq), slice)
}

// ListAfter returns up to limit slices with a sequence number above afterSeq that are
// not finalized, in ascending order of sequence number. It walks the
// unfinalized index, so finalized slices that wait for GC cost nothing.
func (t *slicesTable) ListAfter(txn *store.Txn, afterSeq uint64, limit int) ([]*corepb.Slice, error) {
	var out []*corepb.Slice
	if afterSeq == math.MaxUint64 || limit <= 0 {
		return out, nil
	}
	err := t.unfinalized.ListInRange(txn, seqKey(afterSeq+1), nil, func(item []byte) (bool, error) {
		seq, err := seqOfItem(item)
		if err != nil {
			return false, err
		}
		slice, err := t.Get(txn, seq)
		if err != nil {
			return false, fmt.Errorf("unfinalized slice %d is missing: %w", seq, err)
		}
		out = append(out, slice)
		return len(out) < limit, nil
	})
	return out, err
}

// UnfinalizedThrough returns the slices that are due to be finalized by a worker that has
// flushed everything up to and including seq: the unfinalized slices with a sequence number
// up to seq, in ascending order. It walks the unfinalized index from the start, so it reads
// the slices it returns and stops at the first one above seq, or after limit slices. The rows are not changed.
func (t *slicesTable) UnfinalizedThrough(txn *store.Txn, seq uint64, limit int) ([]*corepb.Slice, error) {
	var out []*corepb.Slice
	err := t.unfinalized.ListInRange(txn, nil, nil, func(item []byte) (bool, error) {
		itemSeq, err := seqOfItem(item)
		if err != nil {
			return false, err
		}
		if itemSeq > seq || len(out) >= limit {
			return false, nil
		}
		slice, err := t.Get(txn, itemSeq)
		if err != nil {
			return false, fmt.Errorf("unfinalized slice %d is missing: %w", itemSeq, err)
		}
		out = append(out, slice)
		return true, nil
	})
	return out, err
}

// FinalizedPrefix returns the highest number F such that no slice with a number up to F is unfinalized, given
// the number of the last slice adopted: the number before the first unfinalized slice, or the last number if
// every slice is finalized. Everything in the slices up to F is flushed, as far as a worker is concerned: it
// reads the same number off the slices the core lists (the first one it lists, less one). It never goes back:
// FinalizeThrough takes slices off the front of the unfinalized set and an adoption adds one at the back.
func (t *slicesTable) FinalizedPrefix(txn *store.Txn, last uint64) (uint64, error) {
	prefix := last
	err := t.unfinalized.ListInRange(txn, nil, nil, func(item []byte) (bool, error) {
		first, err := seqOfItem(item)
		if err != nil {
			return false, err
		}
		prefix = first - 1 // slices start at 1 (see checkSliceRow)
		return false, nil
	})
	return prefix, err
}

// seqOfItem reads the sequence number an unfinalized index key is made of.
func seqOfItem(item []byte) (uint64, error) {
	if len(item) != 8 {
		return 0, fmt.Errorf("unfinalized index key has %d bytes, want 8", len(item))
	}
	return utils.BytesToUint64(item), nil
}

// EachFinalized calls fn with the finalized_at and the sequence number of every finalized
// slice, oldest first, until fn returns false.
func (t *slicesTable) EachFinalized(txn *store.Txn, fn func(finalizedAt int64, seq uint64) (bool, error)) error {
	return t.finalized.ListInRange(txn, nil, nil, func(item []byte) (bool, error) {
		if len(item) != 16 {
			return false, fmt.Errorf("finalized index key has %d bytes, want 16", len(item))
		}
		return fn(unflip(utils.BytesToUint64(item[:8])), utils.BytesToUint64(item[8:]))
	})
}

// finalizedKey is the key of a slice in the finalized index: <finalized_at><seq>.
func finalizedKey(finalizedAt int64, seq uint64) []byte {
	return utils.ConcatBytes(signFlip(finalizedAt), seq)
}

// CheckNumbered refuses a table with a slice that the numbering has not got to: a slice
// whose number is the next one or above. A core numbers a slice only by taking the next
// number, so such a row comes from a snapshot that is not of this design or contradicts
// itself, and the next slice would get a number that is in use.
func (t *slicesTable) CheckNumbered(txn *store.Txn, next uint64) error {
	slices, err := t.table.ListAll(txn, []byte{})
	if err != nil {
		return err
	}
	for _, s := range slices {
		if s.Seq >= next {
			return fmt.Errorf("ingester slice %d is not below the next number, %d", s.Seq, next)
		}
	}
	return nil
}
