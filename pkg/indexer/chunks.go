package indexer

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/evrblk/yellowstone-common/honey"

	"github.com/spiridonov/cowboy/pkg/corepb"
)

// chunkKeySuffixSize is the size of the part of a chunk row key that follows the unit id: the
// stream's ordinal, the chunk's from (sign-flipped) and its checksum.
const chunkKeySuffixSize = 4 + 8 + 4

// signFlip maps an int64 to a uint64 that sorts like the int64 does, byte by byte, so that
// negative timestamps sort before positive ones in a key.
func signFlip(v int64) uint64 { return uint64(v) ^ (1 << 63) }

// unflip is the inverse of signFlip.
func unflip(u uint64) int64 { return int64(u ^ (1 << 63)) }

// chunksTable is a table of the chunks of the streams of units. A chunk is identified by its
// stream, its from and its checksum; those are all in the key, so that the chunks of one
// stream are one contiguous range of keys, ordered by (from, checksum).
//
// Table Primary Key:
// 1. unit id
// 2. ordinal of the stream (4 bytes)
//
// Table Sort Key:
// 1. from, sign-flipped (8 bytes)
// 2. checksum (4 bytes)
//
// The table has no derived rows: no index and no counter.
type chunksTable struct {
	units   *unitsTable
	streams *streamsTable
	table   *honey.BinaryTable[*corepb.IndexedChunk, corepb.IndexedChunk]
}

// newChunksTable scopes the table under the replica-unique prefix; see newUnitsTable. units
// is the table that decides which units this core owns, and streams the one that says which
// streams a unit has; a restore needs both to filter chunks.
func newChunksTable(replicaPrefix []byte, units *unitsTable, streams *streamsTable) *chunksTable {
	return &chunksTable{
		units:   units,
		streams: streams,
		table: honey.NewBinaryTable[*corepb.IndexedChunk, corepb.IndexedChunk](
			utils.ConcatBytes(replicaPrefix, tablePrefixChunks),
		),
	}
}

// Clear deletes every chunk row.
func (t *chunksTable) Clear(badgerStore *store.BadgerStore) error {
	return badgerStore.DeletePrefix(t.table.TableId())
}

// EachEntity streams every chunk as (canonical key, stored value).
func (t *chunksTable) EachEntity(txn *store.Txn, fn func(key []byte, value []byte) (bool, error)) error {
	return t.table.EachEntry(txn, fn)
}

// RestoreEntity decodes one streamed chunk and, if its unit is owned, inserts it through
// put. The unit, the ordinal, the from and the checksum live in the canonical key (see
// unitID and chunkKey). A chunk carries no shard key, so ownership is decided by the unit's
// row in the units table, which is restored before the chunks (see Core.snapshotSections).
// A chunk that contradicts its unit makes the restore fail: it is of a stream the unit does
// not have, or its times are inverted, or it has no entries or no bytes.
func (t *chunksTable) RestoreEntity(txn *store.Txn, key []byte, value []byte, bounds honey.ShardRange) (bool, error) {
	unit, suffix, err := splitRowKey(key, chunkKeySuffixSize)
	if err != nil {
		return false, fmt.Errorf("chunks row: %w", err)
	}
	ordinal, from, checksum := splitChunkSuffix(suffix)

	meta, err := t.units.Get(txn, unit)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	if !bounds.Owns(cluster.ShardKey(meta.Key)) {
		return false, nil
	}

	if _, err := t.streams.Get(txn, unit, ordinal); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return false, fmt.Errorf("indexer restore: chunk of the stream with ordinal %d, which the unit does not have", ordinal)
		}
		return false, err
	}
	chunk := &corepb.IndexedChunk{}
	if err := chunk.UnmarshalBinary(value); err != nil {
		return false, err
	}
	if chunk.Through < from {
		return false, fmt.Errorf("indexer restore: chunk of stream %d ends (%d) before it starts (%d)", ordinal, chunk.Through, from)
	}
	if chunk.Entries <= 0 || chunk.Size <= 0 {
		return false, fmt.Errorf("indexer restore: chunk of stream %d has %d entries and %d bytes", ordinal, chunk.Entries, chunk.Size)
	}
	return true, t.put(txn, unit, ordinal, from, checksum, chunk)
}

// Has reports whether the stream with this ordinal has a chunk with this from and checksum.
func (t *chunksTable) Has(txn *store.Txn, unit []byte, ordinal uint32, from int64, checksum uint32) (bool, error) {
	_, err := t.table.Get(txn, chunkKey(unit, ordinal, from, checksum))
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// put is the only write path of the table: both an update and a restore go through it.
func (t *chunksTable) put(txn *store.Txn, unit []byte, ordinal uint32, from int64, checksum uint32, chunk *corepb.IndexedChunk) error {
	return t.table.Set(txn, chunkKey(unit, ordinal, from, checksum), chunk)
}

// Add registers a chunk of the stream with this ordinal. The caller must have checked that
// the stream exists and that the chunk is not registered yet.
func (t *chunksTable) Add(txn *store.Txn, unit []byte, ordinal uint32, ref *corepb.ChunkRef) error {
	return t.put(txn, unit, ordinal, ref.From, ref.Checksum, &corepb.IndexedChunk{
		Through: ref.Through,
		Entries: ref.Entries,
		Size:    ref.Size,
	})
}

// Each calls fn for every chunk of the stream with this ordinal that overlaps [start, end]
// (closed on both ends), ordered by (from, checksum), until fn returns false. It scans the
// keys with from <= end and drops the chunks that end before start: a stream has few chunks
// per window, so there is no index for the other end.
func (t *chunksTable) Each(txn *store.Txn, unit []byte, ordinal uint32, start int64, end int64, fn func(chunk *corepb.ChunkRef) (bool, error)) error {
	tableID := t.table.TableId()
	suffixAt := len(tableID) + len(unit) + 4
	lower := utils.ConcatBytes(tableID, unit, ordinal)
	// The scan includes the keys that have the upper bound as a prefix, that is, the chunks
	// whose from is exactly end, with any checksum.
	upper := utils.ConcatBytes(tableID, unit, ordinal, signFlip(end))

	return txn.EachRange(lower, upper, false, func(key []byte, value []byte) (bool, error) {
		if len(key) != suffixAt+8+4 {
			return false, errBadRowKey
		}
		from, checksum := splitChunkTail(key[suffixAt:])
		row := &corepb.IndexedChunk{}
		if err := row.UnmarshalBinary(value); err != nil {
			return false, err
		}
		if row.Through < start {
			return true, nil
		}
		return fn(&corepb.ChunkRef{
			From:     from,
			Through:  row.Through,
			Entries:  row.Entries,
			Size:     row.Size,
			Checksum: checksum,
		})
	})
}

// Any reports whether the stream with this ordinal has a chunk that overlaps [start, end].
func (t *chunksTable) Any(txn *store.Txn, unit []byte, ordinal uint32, start int64, end int64) (bool, error) {
	found := false
	err := t.Each(txn, unit, ordinal, start, end, func(*corepb.ChunkRef) (bool, error) {
		found = true
		return false, nil
	})
	return found, err
}

// chunkKey is the canonical key of a chunk: <unit id><ordinal><from, sign-flipped><checksum>.
func chunkKey(unit []byte, ordinal uint32, from int64, checksum uint32) []byte {
	return utils.ConcatBytes(unit, ordinal, signFlip(from), checksum)
}

// splitChunkSuffix is the inverse of chunkKey after the unit id has been cut off.
func splitChunkSuffix(suffix []byte) (ordinal uint32, from int64, checksum uint32) {
	from, checksum = splitChunkTail(suffix[4:])
	return binary.BigEndian.Uint32(suffix), from, checksum
}

// splitChunkTail decodes the last 12 bytes of a chunk key: the from and the checksum.
func splitChunkTail(tail []byte) (from int64, checksum uint32) {
	return unflip(binary.BigEndian.Uint64(tail)), binary.BigEndian.Uint32(tail[8:])
}
