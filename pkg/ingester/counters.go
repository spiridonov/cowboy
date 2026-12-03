package ingester

import (
	"errors"
	"fmt"

	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/evrblk/yellowstone-common/honey"

	"github.com/spiridonov/cowboy/pkg/corepb"
)

// countersTable holds the one row with the number of the next slice and the clock. The number
// is the next one the core gives: slices are numbered by the core, from 1, in the order it
// adopts them (0 on a core that has numbered none reads as 1). The clock is the replicated
// time of the core in Unix nanoseconds (0 on a core that has seen no request time): the
// largest request time any update has carried, which never goes back.
//
// Table Primary Key: none, the table is a singleton.
type countersTable struct {
	table *honey.BinaryTable[*corepb.Counters, corepb.Counters]
}

// newCountersTable scopes the table under the replica-unique prefix (nested under the
// table id), so no row is shared with any other core. Keys carry no shard key material:
// the prefix is the isolation, and routing violations are rejected by the core itself
// against its bounds.
func newCountersTable(replicaPrefix []byte) *countersTable {
	return &countersTable{
		table: honey.NewBinaryTable[*corepb.Counters, corepb.Counters](
			utils.ConcatBytes(replicaPrefix, tablePrefixCounters),
		),
	}
}

// Clear deletes the counters row.
func (t *countersTable) Clear(badgerStore *store.BadgerStore) error {
	return badgerStore.DeletePrefix(t.table.TableId())
}

// EachEntity streams the counters row as (canonical key, stored value). The canonical
// key is empty: the row is a singleton.
func (t *countersTable) EachEntity(txn *store.Txn, fn func(key []byte, value []byte) (bool, error)) error {
	return t.table.EachEntry(txn, fn)
}

// RestoreEntity decodes the streamed counters row and merges it into the stored one by
// taking the larger next number and the larger clock, each on its own, so that a core seeded
// from several snapshots (a merge) never gives a number that any of them gave, and never
// reads a time earlier than any of them did. The row belongs to every shard, so it is always
// kept.
func (t *countersTable) RestoreEntity(txn *store.Txn, key []byte, value []byte, bounds honey.ShardRange) (bool, error) {
	if len(key) != 0 {
		return false, fmt.Errorf("ingester counters key has %d bytes, want 0", len(key))
	}
	incoming := &corepb.Counters{}
	if err := incoming.UnmarshalBinary(value); err != nil {
		return false, err
	}

	current, err := t.Get(txn)
	if err != nil {
		return false, err
	}
	current.NextSeq = max(current.NextSeq, incoming.NextSeq)
	current.Clock = max(current.Clock, incoming.Clock)
	return true, t.Set(txn, current)
}

// Get returns the counters: the next number and the clock are 0 on a core that has adopted
// nothing and seen no time yet.
func (t *countersTable) Get(txn *store.Txn) (*corepb.Counters, error) {
	counters, err := t.table.Get(txn, nil)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return &corepb.Counters{}, nil
		}
		return nil, err
	}
	return counters, nil
}

// Advance moves the clock to now if that is later, and returns the counters as they are then. The
// clock never goes back: request times come from whichever replica proposed the request, and
// leaders change and their wall clocks differ. The row is written only when the clock moves, in
// the transaction of the caller, which commits it.
func (t *countersTable) Advance(txn *store.Txn, now int64) (*corepb.Counters, error) {
	counters, err := t.Get(txn)
	if err != nil {
		return nil, err
	}
	if now > counters.Clock {
		counters.Clock = now
		if err := t.Set(txn, counters); err != nil {
			return nil, err
		}
	}
	return counters, nil
}

// nextSeq is the number the next new slice gets: 1 on a core that has numbered none.
func nextSeq(counters *corepb.Counters) uint64 { return max(counters.NextSeq, 1) }

// Set stores the counters.
func (t *countersTable) Set(txn *store.Txn, counters *corepb.Counters) error {
	return t.table.Set(txn, nil, counters)
}
