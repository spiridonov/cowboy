// Package boundedrestore makes the restore of a core from a snapshot write in transactions that fit the store.
//
// A core's Restore hands its sections (honey's portable tables) to honey.RestoreSnapshot, which inserts the entities of a snapshot through the tables'
// own write paths, 512 of them to a transaction, whatever they take: and what an entity takes is not bounded by honey. A staging object with 4,096
// buckets is 57 KB of row and the marks of it have a pending row for each of the 64 blocks of the key space, so 512 of them are 29 MB of rows and
// 66,000 entries, where a Badger transaction takes 10 MB and 104,000; the Indexer adds a stream by rewriting the bitmaps of the postings of each of its
// labels, as large as the unit it is added to, and 512 of them are some hundred megabytes. A restore that fails leaves the replica without its state.
//
// The restore does not need the transactions to be of any size: the state it makes is the same whatever the places where it commits. So the tables
// are wrapped, and an entity is not inserted in the transaction that honey has but kept, with the ones that come after it of its table; when there are
// 512, or the snapshot goes on to the next table, they are inserted in a transaction of the wrapper's own, and if the store says that it is too big
// the entities are cut in halves and each of them is inserted in a transaction of its own, down to one entity. A section is complete (committed)
// before the next section reads it, which the tables that read what an earlier section restored (the streams read the units) rely on.
package boundedrestore

import (
	"errors"

	"github.com/dgraph-io/badger/v4"
	"github.com/evrblk/monstera/store"
	"github.com/evrblk/yellowstone-common/honey"
)

// chunk is how many entities are kept before they are inserted: honey's own.
const chunk = 512

type entity struct {
	table  honey.PortableTable
	key    []byte
	value  []byte
	bounds honey.ShardRange
}

// Restorer inserts the entities of the sections it wraps. Use Wrap, restore through the sections it returns, and then Flush.
type Restorer struct {
	store *store.BadgerStore
	buf   []entity
}

// Wrap returns the sections with every table wrapped, and the Restorer that holds what they have been given but not inserted. Flush it when
// honey.RestoreSnapshot has returned, before anything is read from the restored state.
func Wrap(s *store.BadgerStore, sections []honey.Section) ([]honey.Section, *Restorer) {
	r := &Restorer{store: s}
	out := make([]honey.Section, len(sections))
	for i, sec := range sections {
		out[i] = honey.Section{Name: sec.Name, Table: table{sec.Table, r}}
	}
	return out, r
}

// table is a portable table whose entities are inserted by the Restorer, in transactions that fit.
type table struct {
	honey.PortableTable
	r *Restorer
}

// RestoreEntity keeps the entity for the Restorer. It says that the entity was kept, which honey only counts: it does not know yet whether the table
// keeps it (the shard range), nor whether it is a good entity, and an error that the table finds comes with the Flush that inserts it.
func (t table) RestoreEntity(_ *store.Txn, key []byte, value []byte, bounds honey.ShardRange) (bool, error) {
	r := t.r
	if len(r.buf) > 0 && r.buf[0].table != t.PortableTable {
		if err := r.insert(); err != nil { // the next section: what an earlier one restored is there to read
			return false, err
		}
	}
	r.buf = append(r.buf, entity{table: t.PortableTable, key: append([]byte(nil), key...), value: append([]byte(nil), value...), bounds: bounds})
	if len(r.buf) >= chunk {
		if err := r.insert(); err != nil {
			return false, err
		}
	}
	return true, nil
}

// insert inserts the entities that were kept.
func (r *Restorer) insert() error {
	buf := r.buf
	r.buf = nil
	return r.apply(buf)
}

// Flush inserts the entities that were kept, and makes the store durable (Raft takes the snapshot as installed when Restore returns).
func (r *Restorer) Flush() error {
	if err := r.insert(); err != nil {
		return err
	}
	return r.store.Sync()
}

// apply inserts the entities in one transaction, or if the store says that it is too big, in two halves, each of them in one transaction or in two
// halves, and so on. An entity that is too big alone is an error.
func (r *Restorer) apply(es []entity) error {
	if len(es) == 0 {
		return nil
	}
	txn := r.store.Update()
	defer txn.Discard()
	for _, e := range es {
		if _, err := e.table.RestoreEntity(txn, e.key, e.value, e.bounds); err != nil {
			if errors.Is(err, badger.ErrTxnTooBig) && len(es) > 1 {
				txn.Discard()
				h := len(es) / 2
				if err := r.apply(es[:h]); err != nil {
					return err
				}
				return r.apply(es[h:])
			}
			return err
		}
	}
	return txn.Commit()
}
