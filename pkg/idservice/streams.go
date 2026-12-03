package idservice

import (
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/evrblk/yellowstone-common/honey"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// maxSlots is the number of IDs one label set may live under: its home slot (the hash of
// the labels) and the slots next to it. When the hashes of two label sets collide, the
// second one takes the next free slot of its chain.
const maxSlots = 8

// slotID is slot i of a chain, 0 <= i < maxSlots. Slot 0 is the home slot. The slots
// differ from the home only in bits 32 to 34 (xor, so the eight slots of a chain are the
// same eight IDs whichever of them is the home). The Ingester shard key of a stream is
// computed from the low 32 bits of its ID and the Indexer bucket from the top bits, so every
// slot of a chain has the shard key and the bucket of the home slot, and anyone can
// recompute the shard key of a displaced stream from its ID.
func slotID(home uint64, i int) uint64 { return home ^ uint64(i)<<32 }

// slotIndex is the inverse of slotID: the i with slotID(home, i) == id, or -1 if id is
// not a slot of the chain of home.
func slotIndex(home, id uint64) int {
	d := home ^ id
	if d&^(uint64(maxSlots-1)<<32) != 0 {
		return -1
	}
	return int(d >> 32)
}

// streamsTable is the registry of stored streams, with the indexes over it.
//
// A stored stream is either active or inactive (the inactive field of its row). A new stream
// is active. It stays active while it is seen, and is demoted to inactive when it is not
// seen for the active window (Demote); an inactive stream that is seen again is reactivated
// (Reactivate), if the tenant has room. An inactive stream keeps its ID and its labels, but
// it does not count against the tenant's limit. A stream is deleted, active or not, when it
// is not seen for the eviction window (Delete). The two windows are the caller's: the table
// only keeps the rows and the indexes in step.
//
//   - counts: the number of ACTIVE streams of each partition of each tenant (O(1) limit check;
//     a tenant's limit is enforced per partition, DESIGN.md 5.3);
//   - displaced: the number of STORED streams of each tenant, on this shard, that live away
//     from their home slot, that is, under an ID other than the hash of their labels. It is per tenant and
//     not per partition: it only has to say whether a chain of the tenant on this shard may have a hole
//     in it, and a tenant whose partition count changed has rows of both counts here. It is what makes a
//     lookup cheap. While it is 0 every stream is at its home slot, so a stream is found
//     (or known to be missing) by reading that one slot. Once it is not, a stream may live
//     in any slot of its chain, and an eviction may have left a hole in the chain, so a
//     lookup that did not find the stream at home must read all the slots before it
//     concludes the stream is missing. Without that, the stream behind a hole would be
//     created a second time. Active and inactive streams alike hold their slots;
//   - lastSeen: every STORED stream ordered by last_seen, which lets eviction find the idle
//     streams without scanning the table;
//   - activeSeen: the ACTIVE streams only, ordered by last_seen like lastSeen, which lets
//     demotion find the streams that went idle without scanning the inactive ones.
//
// Table Primary Key:
// 1. tenant (length-prefixed)
//
// Table Sort Key:
// 1. stream id
//
// Counts Index Primary Key:
// 1. tenant (length-prefixed)
// 2. partition
//
// Displaced Index Primary Key:
// 1. tenant (length-prefixed)
//
// LastSeen and ActiveSeen Index Key:
// 1. last_seen (sign-flipped)
// 2. tenant (length-prefixed)
// 3. stream id
type streamsTable struct {
	table      *honey.BinaryTable[*corepb.Stream, corepb.Stream]
	counts     *honey.Uint64Table
	displaced  *honey.Uint64Table
	lastSeen   *honey.SortedIndex
	activeSeen *honey.SortedIndex

	// home is the home slot of a label set. The table needs it to tell whether a stream
	// is displaced, on every insert, delete and restore.
	home func(labels string) uint64

	// reads counts the lookups of stream rows by Get, for tests and diagnostics.
	reads atomic.Int64
}

// newStreamsTable scopes the table and its indexes under the replica-unique prefix
// (nested under the table ids), so no row is shared with any other core. Keys carry no
// shard key material: the prefix is the isolation.
func newStreamsTable(replicaPrefix []byte, home func(labels string) uint64) *streamsTable {
	return &streamsTable{
		table: honey.NewBinaryTable[*corepb.Stream, corepb.Stream](
			utils.ConcatBytes(replicaPrefix, tablePrefixStreams),
		),
		counts: honey.NewUint64Table(
			utils.ConcatBytes(replicaPrefix, tablePrefixStreamCounts),
		),
		displaced: honey.NewUint64Table(
			utils.ConcatBytes(replicaPrefix, tablePrefixDisplaced),
		),
		lastSeen: honey.NewSortedIndex(
			utils.ConcatBytes(replicaPrefix, tablePrefixLastSeen),
		),
		activeSeen: honey.NewSortedIndex(
			utils.ConcatBytes(replicaPrefix, tablePrefixActiveSeen),
		),
		home: home,
	}
}

// Clear deletes every row this table owns: the streams and all four indexes.
func (t *streamsTable) Clear(badgerStore *store.BadgerStore) error {
	for _, prefix := range [][]byte{t.table.TableId(), t.counts.TableId(), t.displaced.TableId(), t.lastSeen.TableId(), t.activeSeen.TableId()} {
		if err := badgerStore.DeletePrefix(prefix); err != nil {
			return err
		}
	}
	return nil
}

// EachEntity streams every stream as (canonical key, stored value): the primary table
// only, the indexes are rebuilt from the streams on restore.
func (t *streamsTable) EachEntity(txn *store.Txn, fn func(key []byte, value []byte) (bool, error)) error {
	return t.table.EachEntry(txn, fn)
}

// RestoreEntity decodes one streamed stream and, if the bounds contain the key of its partition
// (sharding.ByPartition), inserts it through Put, which rebuilds the active count and the displaced count of the
// stream's partition and the last_seen and active-seen indexes from the row (which says
// whether the stream is inactive and which partition it is counted in). The tenant and the stream ID live only in the canonical key:
// <length-prefixed tenant><8-byte stream id>. A stream whose ID is not a slot of its
// labels' chain could never be found again, so it is refused as corrupt.
func (t *streamsTable) RestoreEntity(txn *store.Txn, key []byte, value []byte, bounds honey.ShardRange) (bool, error) {
	tenant, id, err := splitStreamKey(key)
	if err != nil {
		return false, fmt.Errorf("idservice stream key: %w", err)
	}
	stream := &corepb.Stream{}
	if err := stream.UnmarshalBinary(value); err != nil {
		return false, err
	}
	if !bounds.Owns(sharding.ByPartition(tenant, stream.Partition)) {
		return false, nil
	}
	if slotIndex(t.home(stream.Labels), id) < 0 {
		return false, fmt.Errorf("idservice stream %d of tenant %q is not a slot of its labels", id, tenant)
	}
	return true, t.Put(txn, tenant, id, stream)
}

// Get returns a tenant's stream by ID, or store.ErrNotFound.
func (t *streamsTable) Get(txn *store.Txn, tenant string, id uint64) (*corepb.Stream, error) {
	t.reads.Add(1)
	return t.table.Get(txn, streamKey(tenant, id))
}

// Insert stores a stream that is not registered yet and brings the indexes in step: the
// last_seen index always, the active-seen index and the tenant's active count if the stream
// is active (not stream.Inactive). The caller has checked that the slot is free.
func (t *streamsTable) Insert(txn *store.Txn, tenant string, id uint64, stream *corepb.Stream) error {
	if err := t.table.Set(txn, streamKey(tenant, id), stream); err != nil {
		return err
	}
	if err := t.lastSeen.Add(txn, lastSeenKey(stream.LastSeen, tenant, id)); err != nil {
		return err
	}
	if !stream.Inactive {
		if err := t.activeSeen.Add(txn, lastSeenKey(stream.LastSeen, tenant, id)); err != nil {
			return err
		}
		if err := adjust(txn, t.counts, partitionKey(tenant, stream.Partition), 1); err != nil {
			return err
		}
	}
	if t.isDisplaced(id, stream) {
		return adjust(txn, t.displaced, tenantKey(tenant), 1)
	}
	return nil
}

// Delete removes a stream, given as it is stored, and brings the indexes in step. Deleting an
// active stream frees a slot of the tenant's limit, deleting an inactive one does not: it
// was not counted.
func (t *streamsTable) Delete(txn *store.Txn, tenant string, id uint64, stream *corepb.Stream) error {
	if err := t.table.Delete(txn, streamKey(tenant, id)); err != nil {
		return err
	}
	if err := t.lastSeen.Delete(txn, lastSeenKey(stream.LastSeen, tenant, id)); err != nil {
		return err
	}
	if !stream.Inactive {
		if err := t.activeSeen.Delete(txn, lastSeenKey(stream.LastSeen, tenant, id)); err != nil {
			return err
		}
		if err := adjust(txn, t.counts, partitionKey(tenant, stream.Partition), -1); err != nil {
			return err
		}
	}
	if t.isDisplaced(id, stream) {
		return adjust(txn, t.displaced, tenantKey(tenant), -1)
	}
	return nil
}

// Put stores a stream, replacing one with the same tenant and ID if there is one. A
// stream is counted once however often it is put, and the indexes follow the new row,
// including whether it is active.
func (t *streamsTable) Put(txn *store.Txn, tenant string, id uint64, stream *corepb.Stream) error {
	previous, err := t.table.Get(txn, streamKey(tenant, id))
	if err == nil {
		if err := t.Delete(txn, tenant, id, previous); err != nil {
			return err
		}
	} else if !errors.Is(err, store.ErrNotFound) {
		return err
	}
	return t.Insert(txn, tenant, id, stream)
}

// SetLastSeen moves the last_seen of a stored stream, keeping the indexes in step (the
// active-seen index only if the stream is active), and stores the row. It changes the stream
// it is given, which must be as it is stored. It does not change whether the stream is
// active: see Demote and Reactivate.
func (t *streamsTable) SetLastSeen(txn *store.Txn, tenant string, id uint64, stream *corepb.Stream, lastSeen int64) error {
	if stream.LastSeen == lastSeen {
		return nil
	}
	if err := t.moveLastSeen(txn, tenant, id, stream, lastSeen); err != nil {
		return err
	}
	return t.table.Set(txn, streamKey(tenant, id), stream)
}

// moveLastSeen moves the entries of a stream in the indexes to a new last_seen and sets it
// in the stream, but does not store the row.
func (t *streamsTable) moveLastSeen(txn *store.Txn, tenant string, id uint64, stream *corepb.Stream, lastSeen int64) error {
	if err := t.lastSeen.Delete(txn, lastSeenKey(stream.LastSeen, tenant, id)); err != nil {
		return err
	}
	if !stream.Inactive {
		if err := t.activeSeen.Delete(txn, lastSeenKey(stream.LastSeen, tenant, id)); err != nil {
			return err
		}
	}
	stream.LastSeen = lastSeen
	if err := t.lastSeen.Add(txn, lastSeenKey(lastSeen, tenant, id)); err != nil {
		return err
	}
	if !stream.Inactive {
		return t.activeSeen.Add(txn, lastSeenKey(lastSeen, tenant, id))
	}
	return nil
}

// Demote makes an active stream, given as it is stored, inactive: it stays stored, with its
// ID, its labels and its last_seen, but leaves the active-seen index and no longer counts
// against the tenant's limit. It changes the stream it is given.
func (t *streamsTable) Demote(txn *store.Txn, tenant string, id uint64, stream *corepb.Stream) error {
	if stream.Inactive {
		return fmt.Errorf("stream %d of tenant %q is already inactive", id, tenant)
	}
	if err := t.activeSeen.Delete(txn, lastSeenKey(stream.LastSeen, tenant, id)); err != nil {
		return err
	}
	if err := adjust(txn, t.counts, partitionKey(tenant, stream.Partition), -1); err != nil {
		return err
	}
	stream.Inactive = true
	return t.table.Set(txn, streamKey(tenant, id), stream)
}

// Reactivate makes an inactive stream, given as it is stored, active again and moves its
// last_seen to lastSeen (the caller never moves it back): it enters the active-seen index
// and counts against the limit of its partition again. It does not check the limit, the caller
// does. The partition is the one the stream is in now: if the tenant's partition count changed since
// the row was made, the row moves to it, and the counters of both follow. It changes the stream it is given.
func (t *streamsTable) Reactivate(txn *store.Txn, tenant string, id uint64, stream *corepb.Stream, lastSeen int64, partition uint32) error {
	if !stream.Inactive {
		return fmt.Errorf("stream %d of tenant %q is already active", id, tenant)
	}
	if partition != stream.Partition {
		// delete the inactive row (its last_seen entry and its displaced count in the old partition), and insert it as an active one in the new
		if err := t.Delete(txn, tenant, id, stream); err != nil {
			return err
		}
		stream.Partition, stream.Inactive, stream.LastSeen = partition, false, lastSeen
		return t.Insert(txn, tenant, id, stream)
	}
	if err := t.moveLastSeen(txn, tenant, id, stream, lastSeen); err != nil {
		return err
	}
	stream.Inactive = false
	if err := t.activeSeen.Add(txn, lastSeenKey(stream.LastSeen, tenant, id)); err != nil {
		return err
	}
	if err := adjust(txn, t.counts, partitionKey(tenant, stream.Partition), 1); err != nil {
		return err
	}
	return t.table.Set(txn, streamKey(tenant, id), stream)
}

// isDisplaced reports whether a stream lives away from its home slot.
func (t *streamsTable) isDisplaced(id uint64, stream *corepb.Stream) bool {
	return id != t.home(stream.Labels)
}

// Count returns the number of active streams of a partition of a tenant, which is what the
// partition's share of the tenant's limit counts. The inactive streams that are still stored
// are not in it.
func (t *streamsTable) Count(txn *store.Txn, tenant string, partition uint32) (int, error) {
	return readCount(txn, t.counts, partitionKey(tenant, partition))
}

// Displaced returns the number of stored streams of a tenant on this shard, active or
// inactive, that live away from their home slot.
func (t *streamsTable) Displaced(txn *store.Txn, tenant string) (int, error) {
	return readCount(txn, t.displaced, tenantKey(tenant))
}

// EachOldest calls fn with every stored stream, active or not, in the last_seen index,
// oldest first (ties by tenant, then by ID), until fn returns false.
func (t *streamsTable) EachOldest(txn *store.Txn, fn func(lastSeen int64, tenant string, id uint64) (bool, error)) error {
	return eachSeen(txn, t.lastSeen, nil, fn)
}

// EachActiveFrom calls fn with every active stream whose last_seen is at least from, in the
// active-seen index, oldest first (ties by tenant, then by ID), until fn returns false. It
// starts at from, so it does not read the streams before it, and it never sees an inactive
// stream. Pass math.MinInt64 to start at the oldest.
func (t *streamsTable) EachActiveFrom(txn *store.Txn, from int64, fn func(lastSeen int64, tenant string, id uint64) (bool, error)) error {
	return eachSeen(txn, t.activeSeen, utils.ConcatBytes(signFlip(from)), fn)
}

// eachSeen walks a last_seen-keyed index from the key lower (nil is the start), oldest
// first.
func eachSeen(txn *store.Txn, index *honey.SortedIndex, lower []byte, fn func(lastSeen int64, tenant string, id uint64) (bool, error)) error {
	return index.ListInRange(txn, lower, nil, func(item []byte) (bool, error) {
		lastSeen, tenant, id, err := splitLastSeenKey(item)
		if err != nil {
			return false, fmt.Errorf("last_seen index key: %w", err)
		}
		return fn(lastSeen, tenant, id)
	})
}

// readCount reads a counter; one without a row has 0.
func readCount(txn *store.Txn, counters *honey.Uint64Table, key []byte) (int, error) {
	n, err := counters.Get(txn, key)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return 0, nil
		}
		return 0, err
	}
	return int(n), nil
}

// adjust adds delta to a counter. A counter that reaches 0 loses its row, so
// tenants that went away leave nothing behind, and one that would go below 0 is a bug.
func adjust(txn *store.Txn, counters *honey.Uint64Table, key []byte, delta int) error {
	n, err := readCount(txn, counters, key)
	if err != nil {
		return err
	}
	n += delta
	switch {
	case n < 0:
		return fmt.Errorf("a counter would go below zero (key %x)", key)
	case n == 0:
		return counters.Delete(txn, key)
	}
	return counters.Set(txn, key, uint64(n))
}
