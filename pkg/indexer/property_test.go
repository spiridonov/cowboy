package indexer

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"
)

// Run the same random operations on a core and on a restored copy of it: restoring a
// snapshot into a core and continuing equals continuing the original. The answers must be
// identical, and so must the full state, the derived rows included, at the end. The
// operations are the random requests of the oracle test (AddStreams, AddChunks with their
// duplicates and unknown streams, SelectChunks with its pages and cursors); the snapshot is
// taken at a random point, and the copy is restored under another replica prefix of the
// same Badger store. The original is also compared with the oracle, so a divergence from the
// specification shows too, not only a divergence of the copy.
func TestCore_ReplayEquivalenceAfterRestore(t *testing.T) {
	tally := map[string]int{}
	for seed := int64(1); seed <= 12; seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			replayEquivalence(t, seed, tally)
		})
	}
	requireCovered(t, tally)
	require.Positive(t, tally["replay: restored with chunks"])
	require.Positive(t, tally["replay: restored with several units"])
}

func replayEquivalence(t *testing.T, seed int64, tally map[string]int) {
	w := newWorld(rand.New(rand.NewSource(seed)), tally)
	a := newIndexerCore(t)

	// at a random point: some operations on the original, then the snapshot
	for i, n := 0, w.rnd.Intn(120); i < n; i++ {
		w.step(t, "", a)
	}
	if countChunkRows(t, a) > 0 {
		tally["replay: restored with chunks"]++
	}
	units := 0
	for _, u := range w.units {
		if len(u.streams) > 0 {
			units++
		}
	}
	if units > 1 {
		tally["replay: restored with several units"]++
	}

	b := NewCore(a.badgerStore.Store(), []byte{0xbb, 0x00, 0x00, 0x02}, 0, full)
	restoreInto(t, b, a)
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, b), "the restored core has the same primary rows")
	require.Equal(t, dumpRows(t, a, true), dumpRows(t, b, true), "and the same derived rows")

	// both continue; every request is checked against the oracle on a, and a and b must agree
	for i, n := 0, 40+w.rnd.Intn(160); i < n; i++ {
		w.step(t, "", a, b)
	}
	require.Equal(t, dumpRows(t, a, true), dumpRows(t, b, true), "seed %d: the same state after the same requests", seed)
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, b), "seed %d: the same snapshot after the same requests", seed)

	// and the snapshot of the continued core restores into a third one that is the same
	c := NewCore(a.badgerStore.Store(), []byte{0xbb, 0x00, 0x00, 0x03}, 0, full)
	restoreInto(t, c, b)
	require.Equal(t, dumpRows(t, a, true), dumpRows(t, c, true))
}

// countChunkRows counts the rows of the chunks table.
func countChunkRows(t *testing.T, c *Core) int {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	count := 0
	require.NoError(t, txn.EachPrefixKeys(c.chunks.table.TableId(), func([]byte) (bool, error) {
		count++
		return true, nil
	}))
	return count
}
