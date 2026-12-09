package indexer

import (
	"errors"
	"sort"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/evrblk/yellowstone-common/honey"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
)

// encodeBitmap serializes a bitmap for storage. Run optimization first makes the bytes a
// function of the bitmap's content alone, and keeps dense sequences of ordinals tiny.
func encodeBitmap(b *roaring.Bitmap) ([]byte, error) {
	b.RunOptimize()
	return b.ToBytes()
}

// decodeBitmap parses a serialized bitmap. The result is owned by the caller.
func decodeBitmap(data []byte) (*roaring.Bitmap, error) {
	b := roaring.New()
	if err := b.UnmarshalBinary(data); err != nil {
		return nil, err
	}
	return b, nil
}

// postingKey is a (label name, label value) pair.
type postingKey struct {
	name  string
	value string
}

// postingsBatch accumulates the postings of a batch of new streams in memory, so that
// every touched posting row is read and written once per batch, not once per stream.
type postingsBatch struct {
	all    *roaring.Bitmap
	names  map[string]*roaring.Bitmap
	values map[postingKey]*roaring.Bitmap
}

func newPostingsBatch() *postingsBatch {
	return &postingsBatch{
		all:    roaring.New(),
		names:  map[string]*roaring.Bitmap{},
		values: map[postingKey]*roaring.Bitmap{},
	}
}

// add records one stream. A label with an empty value is the same as an absent label (as
// in Prometheus), so it is not indexed: matchers see such a stream without the label.
func (b *postingsBatch) add(ordinal uint32, labels []ids.Label) {
	b.all.Add(ordinal)
	for _, l := range labels {
		if l.Value == "" {
			continue
		}
		nb := b.names[l.Name]
		if nb == nil {
			nb = roaring.New()
			b.names[l.Name] = nb
		}
		nb.Add(ordinal)

		k := postingKey{name: l.Name, value: l.Value}
		vb := b.values[k]
		if vb == nil {
			vb = roaring.New()
			b.values[k] = vb
		}
		vb.Add(ordinal)
	}
}

// postingsTable holds the label postings of units as serialized roaring bitmaps of
// stream ordinals. It is derived data of the streams table: it is never streamed in a
// snapshot and is rebuilt by inserting the streams again.
//
// All Streams Table Primary Key (one row per unit):
// 1. unit id
//
// Names Table Primary Key (the streams that have a label, one row per unit and name):
// 1. unit id
// 2. label name
//
// Values Table Primary Key (the streams that have a label with a value, one row per unit,
// name and value):
// 1. unit id
// 2. label name length
// 3. label name
// 4. label value
//
// The name is length-prefixed in the values table, so all values of one label name are
// exactly the keys under the prefix (unit id, name length, name).
type postingsTable struct {
	all    *honey.BinaryTable[*corepb.Bitmap, corepb.Bitmap]
	names  *honey.BinaryTable[*corepb.Bitmap, corepb.Bitmap]
	values *honey.BinaryTable[*corepb.Bitmap, corepb.Bitmap]
}

func newPostingsTable(replicaPrefix []byte) *postingsTable {
	return &postingsTable{
		all: honey.NewBinaryTable[*corepb.Bitmap, corepb.Bitmap](
			utils.ConcatBytes(replicaPrefix, tablePrefixPostingsAll),
		),
		names: honey.NewBinaryTable[*corepb.Bitmap, corepb.Bitmap](
			utils.ConcatBytes(replicaPrefix, tablePrefixPostingsNames),
		),
		values: honey.NewBinaryTable[*corepb.Bitmap, corepb.Bitmap](
			utils.ConcatBytes(replicaPrefix, tablePrefixPostingsValues),
		),
	}
}

// Clear deletes every posting row.
func (t *postingsTable) Clear(badgerStore *store.BadgerStore) error {
	for _, prefix := range [][]byte{t.all.TableId(), t.names.TableId(), t.values.TableId()} {
		if err := badgerStore.DeletePrefix(prefix); err != nil {
			return err
		}
	}
	return nil
}

// postingRow is a posting row that a merge is about to write: the table it is in, its key and the bitmap in its stored form.
type postingRow struct {
	table *honey.BinaryTable[*corepb.Bitmap, corepb.Bitmap]
	key   []byte
	data  []byte
}

// cost is what writing the row takes of a transaction, in bytes (see corepb.Write).
func (r postingRow) cost() int {
	return corepb.Write(len(r.table.TableId())+len(r.key), len(r.data)+4)
}

// mergePlan is the rows that a merge writes, in the order it writes them, merged with what the rows hold now.
type mergePlan struct {
	rows []postingRow
}

// cost is how many entries and bytes the plan writes.
func (p *mergePlan) cost() (entries, bytes int) {
	for _, r := range p.rows {
		bytes += r.cost()
	}
	return len(p.rows), bytes
}

// plan reads the rows that a batch touches and makes the rows that a merge would write, without writing any. Rows are in key
// order, so the sequence of writes does not depend on map iteration order. A bitmap that a batch adds streams to is as large as the unit
// makes it, and a request that touches many of them writes many megabytes: what the plan costs is what decides whether the update may go on.
func (t *postingsTable) plan(txn *store.Txn, unit []byte, batch *postingsBatch) (*mergePlan, error) {
	p := &mergePlan{}
	add := func(table *honey.BinaryTable[*corepb.Bitmap, corepb.Bitmap], key []byte, bitmap *roaring.Bitmap) error {
		data, err := mergedBitmap(txn, table, key, bitmap)
		if err != nil {
			return err
		}
		p.rows = append(p.rows, postingRow{table: table, key: key, data: data})
		return nil
	}
	if err := add(t.all, unit, batch.all); err != nil {
		return nil, err
	}

	names := make([]string, 0, len(batch.names))
	for name := range batch.names {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if err := add(t.names, t.namesKey(unit, name), batch.names[name]); err != nil {
			return nil, err
		}
	}

	keys := make([]postingKey, 0, len(batch.values))
	for k := range batch.values {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].name != keys[j].name {
			return keys[i].name < keys[j].name
		}
		return keys[i].value < keys[j].value
	})
	for _, k := range keys {
		if err := add(t.values, t.valuesKey(unit, k.name, k.value), batch.values[k]); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// write stores the rows of a plan.
func (t *postingsTable) write(txn *store.Txn, p *mergePlan) error {
	for _, r := range p.rows {
		if err := r.table.Set(txn, r.key, &corepb.Bitmap{Data: r.data}); err != nil {
			return err
		}
	}
	return nil
}

// Merge adds the postings of a batch to the rows of a unit.
func (t *postingsTable) Merge(txn *store.Txn, unit []byte, batch *postingsBatch) error {
	p, err := t.plan(txn, unit, batch)
	if err != nil {
		return err
	}
	return t.write(txn, p)
}

// mergedBitmap is the bitmap stored under key, with add or-ed into it, in its stored form. A missing row is an empty bitmap.
func mergedBitmap(txn *store.Txn, table *honey.BinaryTable[*corepb.Bitmap, corepb.Bitmap], key []byte, add *roaring.Bitmap) ([]byte, error) {
	merged, err := getBitmap(txn, table, key)
	if err != nil {
		return nil, err
	}
	merged.Or(add)
	return encodeBitmap(merged)
}

// getBitmap reads the bitmap stored under key. A missing row is an empty bitmap.
func getBitmap(txn *store.Txn, table *honey.BinaryTable[*corepb.Bitmap, corepb.Bitmap], key []byte) (*roaring.Bitmap, error) {
	row, err := table.Get(txn, key)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return roaring.New(), nil
		}
		return nil, err
	}
	return decodeBitmap(row.Data)
}

// All returns the ordinals of all streams of a unit.
func (t *postingsTable) All(txn *store.Txn, unit []byte) (*roaring.Bitmap, error) {
	return getBitmap(txn, t.all, unit)
}

// Name returns the ordinals of the streams of a unit that have the label (with a
// non-empty value).
func (t *postingsTable) Name(txn *store.Txn, unit []byte, name string) (*roaring.Bitmap, error) {
	return getBitmap(txn, t.names, t.namesKey(unit, name))
}

// Value returns the ordinals of the streams of a unit that have the label with exactly
// this value.
func (t *postingsTable) Value(txn *store.Txn, unit []byte, name string, value string) (*roaring.Bitmap, error) {
	return getBitmap(txn, t.values, t.valuesKey(unit, name, value))
}

// OrValues scans the values of a label name in order and returns the union of the
// postings of those values for which accept returns true. Postings of rejected values
// are not decoded.
func (t *postingsTable) OrValues(txn *store.Txn, unit []byte, name string, accept func(value string) bool) (*roaring.Bitmap, error) {
	prefix := t.valuesPrefix(unit, name)
	fullPrefix := utils.ConcatBytes(t.values.TableId(), prefix)
	tableKeyLen := len(t.values.TableId()) + len(prefix)

	out := roaring.New()
	err := txn.EachPrefix(fullPrefix, func(key []byte, value []byte) (bool, error) {
		if !accept(string(key[tableKeyLen:])) {
			return true, nil
		}
		row := &corepb.Bitmap{}
		if err := row.UnmarshalBinary(value); err != nil {
			return false, err
		}
		b, err := decodeBitmap(row.Data)
		if err != nil {
			return false, err
		}
		out.Or(b)
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (t *postingsTable) namesKey(unit []byte, name string) []byte {
	return utils.ConcatBytes(unit, name)
}

func (t *postingsTable) valuesPrefix(unit []byte, name string) []byte {
	return utils.ConcatBytes(unit, uint32(len(name)), name)
}

func (t *postingsTable) valuesKey(unit []byte, name string, value string) []byte {
	return utils.ConcatBytes(unit, uint32(len(name)), name, value)
}
