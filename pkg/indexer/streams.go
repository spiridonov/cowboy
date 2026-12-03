package indexer

import (
	"errors"
	"fmt"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/evrblk/yellowstone-common/honey"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
)

// newStream is a stream that is about to be added to a unit, with its labels already
// parsed. Its id is the stream ID from the IdService.
type newStream struct {
	ordinal uint32
	id      uint64
	labels  string
	parsed  []ids.Label
}

// streamsTable is a table of the streams of units, keyed by ordinal, with an index from
// the IdService stream ID to the ordinal and the label postings of every unit.
//
// Table Primary Key:
// 1. unit id
//
// Table Sort Key:
// 1. ordinal
//
// ID Index Primary Key (the ordinal of the stream with this ID):
// 1. unit id
// 2. stream ID
//
// Label postings are kept by postingsTable.
type streamsTable struct {
	units    *unitsTable
	table    *honey.BinaryTable[*corepb.IndexedStream, corepb.IndexedStream]
	idIndex  *honey.Uint32Table
	postings *postingsTable
}

// newStreamsTable scopes the table, the ID index and the postings under the
// replica-unique prefix; see newUnitsTable. units is the table that decides which units
// this core owns, which a restore needs to filter streams.
func newStreamsTable(replicaPrefix []byte, units *unitsTable) *streamsTable {
	return &streamsTable{
		units: units,
		table: honey.NewBinaryTable[*corepb.IndexedStream, corepb.IndexedStream](
			utils.ConcatBytes(replicaPrefix, tablePrefixStreams),
		),
		idIndex: honey.NewUint32Table(
			utils.ConcatBytes(replicaPrefix, tablePrefixStreamsIDIndex),
		),
		postings: newPostingsTable(replicaPrefix),
	}
}

// Clear deletes every row this table owns: the streams, the ID index and the postings.
func (t *streamsTable) Clear(badgerStore *store.BadgerStore) error {
	for _, prefix := range [][]byte{t.table.TableId(), t.idIndex.TableId()} {
		if err := badgerStore.DeletePrefix(prefix); err != nil {
			return err
		}
	}
	return t.postings.Clear(badgerStore)
}

// EachEntity streams every stream as (canonical key, stored value): the primary table
// only. The ID index and the postings are rebuilt from the streams on restore.
func (t *streamsTable) EachEntity(txn *store.Txn, fn func(key []byte, value []byte) (bool, error)) error {
	return t.table.EachEntry(txn, fn)
}

// RestoreEntity decodes one streamed stream and, if its unit is owned, inserts it through
// Add, which rebuilds the ID index and the postings. The unit and the ordinal live in
// the canonical key, whose layout this table defines (see unitID and tablePK). A stream
// carries no shard key, so ownership is decided by the unit's row in the units table,
// which is restored before the streams (see Core.snapshotSections).
func (t *streamsTable) RestoreEntity(txn *store.Txn, key []byte, value []byte, bounds honey.ShardRange) (bool, error) {
	unit, suffix, err := splitRowKey(key, 4)
	if err != nil {
		return false, fmt.Errorf("streams row: %w", err)
	}
	ordinal := utils.BytesToUint32(suffix)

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
	if ordinal == 0 || ordinal >= meta.NextOrdinal {
		return false, fmt.Errorf("indexer restore: ordinal %d of a stream is outside of the unit's range [1, %d)", ordinal, meta.NextOrdinal)
	}

	stream := &corepb.IndexedStream{}
	if err := stream.UnmarshalBinary(value); err != nil {
		return false, err
	}
	parsed, err := ids.ParseCanonical(stream.Labels)
	if err != nil {
		return false, fmt.Errorf("indexer restore: stream %d: %w", ordinal, err)
	}
	// A unit never has two streams with the same ID (AddStreams leaves a known ID alone), so
	// a second ordinal for an ID means the snapshot is corrupt.
	if other, err := t.LookupID(txn, unit, stream.Id); err != nil {
		return false, err
	} else if other != 0 && other != ordinal {
		return false, fmt.Errorf("indexer restore: streams %d and %d of a unit have the same ID %d", other, ordinal, stream.Id)
	}
	return true, t.Add(txn, unit, []*newStream{{ordinal: ordinal, id: stream.Id, labels: stream.Labels, parsed: parsed}})
}

// Get returns the stream with this ordinal, or store.ErrNotFound.
func (t *streamsTable) Get(txn *store.Txn, unit []byte, ordinal uint32) (*corepb.IndexedStream, error) {
	return t.table.Get(txn, t.tablePK(unit, ordinal))
}

// LookupID returns the ordinal of the stream with this ID, or 0 if the unit has no such
// stream.
func (t *streamsTable) LookupID(txn *store.Txn, unit []byte, id uint64) (uint32, error) {
	ordinal, err := t.idIndex.Get(txn, t.idIndexPK(unit, id))
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return 0, nil
		}
		return 0, err
	}
	return ordinal, nil
}

// Add inserts new streams with their ordinals into a unit and updates the ID index and
// the postings. It is the only write path of the table: both an update and a restore go
// through it. It does not assign ordinals or touch the unit's metadata.
func (t *streamsTable) Add(txn *store.Txn, unit []byte, streams []*newStream) error {
	batch := newPostingsBatch()
	for _, s := range streams {
		row := &corepb.IndexedStream{Id: s.id, Labels: s.labels}
		if err := t.table.Set(txn, t.tablePK(unit, s.ordinal), row); err != nil {
			return err
		}
		if err := t.idIndex.Set(txn, t.idIndexPK(unit, s.id), s.ordinal); err != nil {
			return err
		}
		batch.add(s.ordinal, s.parsed)
	}
	return t.postings.Merge(txn, unit, batch)
}

func (t *streamsTable) tablePK(unit []byte, ordinal uint32) []byte {
	return utils.ConcatBytes(unit, ordinal)
}

func (t *streamsTable) idIndexPK(unit []byte, id uint64) []byte {
	return utils.ConcatBytes(unit, id)
}
