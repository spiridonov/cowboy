// Package txnlimit makes Badger stores for the tests of the cores, with the limits of a transaction set at a fraction of Badger's own.
//
// An update of a core is one Badger transaction. Badger refuses a transaction that has more than about 100,000 entries or more than
// about 10 MB of keys and values (15% of its memtable, 64 MiB by default, for the bytes, and that over the size of a skiplist node
// for the entries): "Txn is too big to fit into one request". Monstera takes an error of a core for a bug and stops the node, and every
// replica of the shard stops on the same entry of the Raft log when it replays it, so an update must not be able to reach the limit
// whatever its request and the state it applies to. A test that runs the worst update on a store with the limits cut by Margin shows that
// the update uses no more than 1/Margin of what a transaction takes, in entries and in bytes both.
package txnlimit

import (
	"errors"
	"math"
	"os"
	"reflect"
	"testing"
	"unsafe"

	"github.com/dgraph-io/badger/v4"
	"github.com/evrblk/monstera/store"
)

// Margin is the factor by which the worst update of a core must be under the limits of Badger: a test passes if the update fits a store whose
// limits are 1/Margin of the default ones.
const Margin = 2.5

// DefaultMemTableSize is the memtable size of Badger's default options, which the limits of a transaction follow.
const DefaultMemTableSize = 64 << 20

// Store is an in-memory store whose transaction limits are 1/margin of Badger's defaults (margin 1 is the defaults). The limits of Badger
// follow its memtable size, so this is a memtable of 1/margin of the default. It is closed when the test ends. Values are counted at their
// whole size, as a persistent store counts a value of less than ValueThreshold (1 MiB), which every value of a core is.
func Store(tb testing.TB, margin float64) *store.BadgerStore {
	tb.Helper()
	s := open(tb, margin)
	tb.Cleanup(s.Close)
	return s
}

// open makes the store; the caller closes it.
func open(tb testing.TB, margin float64) *store.BadgerStore {
	tb.Helper()
	// An in-memory store refuses a value above its threshold, which is 1 MiB by default and must not be above the largest batch, which is
	// 15% of the memtable: a store with less than 1/1.5 of the default memtable keeps the threshold under it. A value of a core is far
	// below either.
	memtable := int64(float64(DefaultMemTableSize) / margin)
	db, err := badger.Open(badger.DefaultOptions("").WithInMemory(true).WithLoggingLevel(badger.ERROR).
		WithMemTableSize(memtable).WithValueThreshold(min(1<<20, memtable*15/100)).WithDetectConflicts(false))
	if err != nil {
		tb.Fatal(err)
	}
	s := &store.BadgerStore{}
	f := reflect.ValueOf(s).Elem().FieldByName("db")
	reflect.NewAt(f.Type(), unsafe.Pointer(f.UnsafeAddr())).Elem().Set(reflect.ValueOf(db))
	return s
}

// TooBig reports whether err is Badger's refusal of a transaction that is too big, however it was wrapped.
func TooBig(err error) bool { return errors.Is(err, badger.ErrTxnTooBig) }

// MaxMargin is how much the limits of a transaction can be cut before run, which makes a core on the store it is given and applies one update to
// it, fails with "Txn is too big": run succeeds on a store with the limits cut to 1/MaxMargin, and does not on one with 1/(1.05*MaxMargin). 1 over it is
// the part of a transaction that the update uses, the larger of its entries and its bytes. It is 0 if run fails on the default limits. run must
// make everything it needs (the core, its state) from the store, and any error of it other than the refusal fails the test.
func MaxMargin(tb testing.TB, run func(s *store.BadgerStore) error) float64 {
	tb.Helper()
	try := func(margin float64) bool {
		tb.Helper()
		s := open(tb, margin)
		defer s.Close()
		if err := run(s); err != nil {
			if TooBig(err) {
				return false
			}
			tb.Fatalf("the update failed, and not for its size: %v", err)
		}
		return true
	}
	if !try(1) {
		return 0
	}
	lo, hi := 1.0, 2.0
	for try(hi) {
		lo, hi = hi, hi*2
		if hi > 4096 {
			return lo
		}
	}
	for hi/lo > 1.05 {
		mid := math.Sqrt(lo * hi)
		if try(mid) {
			lo = mid
		} else {
			hi = mid
		}
	}
	return lo
}

// Check runs an update on a store whose transaction limits are cut to 1/Margin, and fails the test if the update does not fit them: the
// update, at the worst that its validators and its bounds let in, uses at most 1/Margin of a transaction. run makes the core and its state on the
// store, applies the update, and returns its error (the tests of what it did are its own). With TXNLIMIT_REPORT=1 in the environment it also says
// how much of a transaction the update does use (the largest margin that it fits).
func Check(t *testing.T, name string, run func(s *store.BadgerStore) error) {
	t.Helper()
	if err := run(Store(t, Margin)); err != nil {
		if TooBig(err) {
			t.Fatalf("%s: the update does not fit a transaction whose limits are 1/%.1f of the store's: %v", name, Margin, err)
		}
		t.Fatalf("%s: %v", name, err)
	}
	if os.Getenv("TXNLIMIT_REPORT") != "" {
		m := MaxMargin(t, run)
		t.Logf("%s: fits limits cut to 1/%.2f, uses %.0f%% of a transaction", name, m, 100/m)
	}
}
