package stagingservice

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"testing"
	"time"

	"github.com/evrblk/monstera/store"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
)

// blockSpan is the span of the keys of one block.
func blockSpan(b int) *corepb.KeySpan {
	return &corepb.KeySpan{Lo: uint32(b) * blockKeys, Hi: uint32(b+1)*blockKeys - 1}
}

// marksOfBlocks makes the marks of a live object that needs the given blocks, the ones in adopted of them adopted (which the pending
// rows leave).
func marksOfBlocks(path string, blocks []int, adopted map[int]bool) *corepb.ObjectMarks {
	m := &corepb.ObjectMarks{Path: path}
	for _, b := range blocks {
		m.Needed = append(m.Needed, blockSpan(b))
		if adopted[b] {
			m.Adopted = append(m.Adopted, blockSpan(b))
		}
	}
	return m
}

// pendingKeys is every pending row, from the start of the index and not from the heads: the answer that the heads must not change.
func pendingKeys(t *testing.T, tbl *marksTable, txn *store.Txn) [][]byte {
	t.Helper()
	var all [][]byte
	require.NoError(t, tbl.EachPendingKey(txn, func(key []byte) (bool, error) {
		all = append(all, key)
		return true, nil
	}))
	return all
}

// A scan of the pending rows from the heads finds the rows a scan of the whole index finds, from any key to the end of any block,
// whatever order the objects came and went in. Paths are not in the order the objects were registered in ("d1/9" sorts after
// "d1/10"), rows are deleted from the front, the middle and the back, and a row is added below the head of its block.
func TestPendingHeadsDoNotChangeWhatAScanFinds(t *testing.T) {
	for seed := int64(1); seed <= 4; seed++ {
		rng := rand.New(rand.NewSource(seed))
		db := newStore(t)
		tbl := newMarksTable(replicaPrefix)
		live := map[string]*corepb.ObjectMarks{}
		var order []string
		n := 0

		check := func(step string) {
			txn := db.View()
			defer txn.Discard()
			all := pendingKeys(t, tbl, txn)
			for trial := 0; trial < 12; trial++ {
				last := uint8(rng.Intn(pendingBlks))
				from := []byte{uint8(rng.Intn(pendingBlks))}
				if len(all) > 0 && rng.Intn(2) == 0 {
					from = all[rng.Intn(len(all))]
					if rng.Intn(2) == 0 {
						from = append(bytes.Clone(from), 0) // a page token: the key after the last row of the page
					}
				}
				var want [][]byte
				for _, k := range all {
					if bytes.Compare(k, from) >= 0 && k[0] <= last {
						want = append(want, k)
					}
				}
				var got [][]byte
				stopAfter := 1 + rng.Intn(len(want)+2)
				require.NoError(t, tbl.EachPending(txn, from, last, func(block uint8, path string, key []byte) (bool, error) {
					require.Equal(t, pendingKey(block, path), key)
					got = append(got, key)
					return len(got) < stopAfter, nil
				}))
				if len(want) > stopAfter {
					want = want[:stopAfter]
				}
				require.Equal(t, want, got, "seed %d, %s: from %v to block %d, stopping after %d", seed, step, from, last, stopAfter)
			}
		}

		for step := 0; step < 300; step++ {
			txn := db.Update()
			switch op := rng.Intn(10); {
			case op < 4 || len(order) == 0: // register an object that needs some blocks, a few of which may be adopted already
				n++
				path := fmt.Sprintf("staging/d%d/%d.cpb", rng.Intn(3), rng.Intn(1000)*7+n) // not in order
				if live[path] != nil {
					txn.Discard()
					continue
				}
				var blocks []int
				for b := rng.Intn(6); b < pendingBlks && len(blocks) < 4; b += 2 + rng.Intn(9) { // apart, so the spans are not adjacent
					blocks = append(blocks, b)
				}
				m := marksOfBlocks(path, blocks, nil)
				require.NoError(t, tbl.Put(txn, nil, m))
				live[path] = m
				order = append(order, path)
			case op < 8: // a shard adopts one block of an object
				path := order[rng.Intn(len(order))]
				prev := live[path]
				var open []int
				for _, b := range pendingBlocks(prev) {
					open = append(open, int(b))
				}
				if len(open) == 0 {
					txn.Discard()
					continue
				}
				b := open[rng.Intn(len(open))]
				next := &corepb.ObjectMarks{Path: path, Needed: prev.Needed, Adopted: append(append([]*corepb.KeySpan{}, prev.Adopted...), blockSpan(b))}
				sort.Slice(next.Adopted, func(i, j int) bool { return next.Adopted[i].Lo < next.Adopted[j].Lo })
				require.NoError(t, tbl.Put(txn, prev, next))
				live[path] = next
			default: // the object completes
				i := rng.Intn(len(order))
				path := order[i]
				require.NoError(t, tbl.Delete(txn, live[path]))
				delete(live, path)
				order = append(order[:i], order[i+1:]...)
			}
			require.NoError(t, txn.Commit())
			if step%5 == 0 {
				check(fmt.Sprintf("step %d", step))
			}
		}
		check("the end")

		// every object completes: the index is empty, and so is every scan
		for _, path := range order {
			txn := db.Update()
			require.NoError(t, tbl.Delete(txn, live[path]))
			require.NoError(t, txn.Commit())
		}
		txn := db.View()
		require.Empty(t, pendingKeys(t, tbl, txn))
		require.NoError(t, tbl.EachPending(txn, []byte{0}, uint8(pendingBlks-1), func(uint8, string, []byte) (bool, error) {
			t.Fatal("a row in an empty index")
			return false, nil
		}))
		txn.Discard()
	}
}

// A row added below the head of its block is found: the head moves down to it. And one added into a block that was emptied.
func TestAddingBelowTheHeadMovesTheHead(t *testing.T) {
	db := newStore(t)
	tbl := newMarksTable(replicaPrefix)
	put := func(path string) *corepb.ObjectMarks {
		txn := db.Update()
		m := marksOfBlocks(path, []int{5}, nil)
		require.NoError(t, tbl.Put(txn, nil, m))
		require.NoError(t, txn.Commit())
		return m
	}
	del := func(m *corepb.ObjectMarks) {
		txn := db.Update()
		require.NoError(t, tbl.Delete(txn, m))
		require.NoError(t, txn.Commit())
	}
	list := func() []string {
		txn := db.View()
		defer txn.Discard()
		var out []string
		require.NoError(t, tbl.EachPending(txn, []byte{5}, 5, func(_ uint8, path string, _ []byte) (bool, error) {
			out = append(out, path)
			return true, nil
		}))
		return out
	}

	b, c := put("b"), put("c")
	del(b) // the head was "b": it is "c" now
	require.Equal(t, []string{"c"}, list())
	put("a") // below the head
	require.Equal(t, []string{"a", "c"}, list())
	del(c)
	require.Equal(t, []string{"a"}, list())
	del(marksOfBlocks("a", []int{5}, nil)) // the block is empty
	require.Empty(t, list())
	put("z") // into an emptied block
	require.Equal(t, []string{"z"}, list())
}

// The point of the heads: after many rows have been added to a block and deleted from its front, a scan from the head does not walk
// them. A poll of the Ingester leaders every 100 ms over such a block took a third of a core with no load at all (DESIGN.md 11.3).
func TestAScanDoesNotWalkTheRowsDeletedBeforeTheHead(t *testing.T) {
	if testing.Short() {
		t.Skip("it writes and deletes 8,000 rows")
	}
	db := newStore(t)
	tbl := newMarksTable(replicaPrefix)
	const rows = 8_000
	var all []*corepb.ObjectMarks
	for i := 0; i < rows; i += 1000 {
		txn := db.Update()
		for j := i; j < i+1000; j++ {
			m := marksOfBlocks(fmt.Sprintf("staging/d1/%08d.cpb", j), []int{3}, nil)
			require.NoError(t, tbl.Put(txn, nil, m))
			all = append(all, m)
		}
		require.NoError(t, txn.Commit())
	}
	for i := 0; i < rows-1; i += 1000 { // all but the last, from the front
		txn := db.Update()
		for j := i; j < min(i+1000, rows-1); j++ {
			require.NoError(t, tbl.Delete(txn, all[j]))
		}
		require.NoError(t, txn.Commit())
	}

	txn := db.View()
	defer txn.Discard()
	const rounds = 20
	scan := func(withHeads bool) (time.Duration, int) {
		found := 0
		start := time.Now()
		for i := 0; i < rounds; i++ {
			found = 0
			var err error
			if withHeads {
				err = tbl.EachPending(txn, []byte{3}, 3, func(uint8, string, []byte) (bool, error) { found++; return true, nil })
			} else {
				err = tbl.pending.ListInRange(txn, []byte{3}, []byte{3}, func([]byte) (bool, error) { found++; return true, nil })
			}
			require.NoError(t, err)
		}
		return time.Since(start) / rounds, found
	}
	fromHead, found := scan(true)
	require.Equal(t, 1, found)
	fromStart, found := scan(false)
	require.Equal(t, 1, found)
	t.Logf("one live row after %d deleted: a scan from the start takes %v, from the head %v", rows-1, fromStart, fromHead)
	require.Less(t, fromHead*10, fromStart, "the scan from the head walks the deleted rows too")
}
