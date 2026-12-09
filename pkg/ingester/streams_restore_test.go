package ingester

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"testing"

	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/evrblk/yellowstone-common/honey"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
)

// The stream progress in a snapshot: a section of its own, after the others, with the rows in order of key. A restore rebuilds
// the index by number, keeps every row, drops the rows that the finalized prefix has reached, and refuses a row that no core could
// have written.

// spelledID is an ID that spells the letter b in its first byte.
const spelledID = uint64('b') << 56

// progressRow is a row of the StreamProgress section as it is streamed: the key of the stream, and the stored row.
func progressRow(t *testing.T, tenant string, id uint64, through uint64) [2][]byte {
	t.Helper()
	value, err := (&corepb.StreamProgress{Through: through}).MarshalBinary()
	require.NoError(t, err)
	return [2][]byte{streamKey(tenant, id), value}
}

// handSlices is n slices of objects of their own, covering the whole keyspace, those of the numbers named finalized.
func handSlices(n int, finalized ...int) []*corepb.Slice {
	done := map[int]bool{}
	for _, i := range finalized {
		done[i] = true
	}
	var out []*corepb.Slice
	for i := 1; i <= n; i++ {
		s := &corepb.Slice{Seq: uint64(i), ObjectPath: fmt.Sprintf("hand/%d", i), Length: 10, KeyHi: 0xffffffff, AdoptedAt: 5}
		if done[i] {
			s.FinalizedAt = 7
		}
		out = append(out, s)
	}
	return out
}

// handSnapshot writes a snapshot by hand: the slices, a counters row with the next number, no reports, and the progress rows.
func handSnapshot(t *testing.T, next uint64, slices []*corepb.Slice, progress ...[2][]byte) io.ReadCloser {
	t.Helper()
	var sliceRows rawRowsOf
	for _, s := range slices {
		value, err := s.MarshalBinary()
		require.NoError(t, err)
		sliceRows = append(sliceRows, [2][]byte{utils.Uint64ToBytes(s.Seq), value})
	}
	counters, err := (&corepb.Counters{NextSeq: next, Clock: 99}).MarshalBinary()
	require.NoError(t, err)
	var buf bytes.Buffer
	source := newStore(t)
	txn := source.View()
	defer txn.Discard()
	require.NoError(t, honey.WriteSnapshot(&buf, txn, "CowboyIngester", []honey.Section{
		{Name: "Slices", Table: sliceRows},
		{Name: "Counters", Table: rawRowsOf{{nil, counters}}},
		{Name: "Reports", Table: rawRowsOf{}},
		{Name: "StreamProgress", Table: rawRowsOf(progress)},
	}))
	return io.NopCloser(&buf)
}

// withProgress is a core with six slices, the first two finalized, and six streams that are flushed beyond them. The rows, in
// order of key, are
//
//	("a", 1) 3, ("a", spelledID) 4, ("b", 9) 6, ("aa", MaxUint64) 5, ("ab", 1) 3, ("é", 0) 6
func withProgress(t *testing.T) *Core {
	t.Helper()
	c := newCore(t)
	slicesAdopted(t, c, 6)
	finalizeThrough(t, c, 150, 2)
	require.EqualValues(t, 6, advance(t, c, 200,
		thru("a", 1, 3), thru("ab", 1, 3), thru("a", spelledID, 4), thru("b", 9, 6), thru("aa", math.MaxUint64, 5), thru("é", 0, 6)))
	require.Equal(t, []streamRow{
		{"a", 1, 3}, {"a", spelledID, 4}, {"b", 9, 6}, {"aa", math.MaxUint64, 5}, {"ab", 1, 3}, {"é", 0, 6},
	}, streamRows(t, c))
	return c
}

func TestCore_SnapshotCarriesTheStreamProgress(t *testing.T) {
	t.Run("a round trip: the rows, the index, and the bytes", func(t *testing.T) {
		c := withProgress(t)
		rows := streamRows(t, c)
		index := throughIndex(t, c)

		restored := newCore(t)
		snapshotInto(t, c, restored)
		audit(t, restored)
		require.Equal(t, rows, streamRows(t, restored))
		require.Equal(t, index, throughIndex(t, restored), "the index is rebuilt from the rows")
		require.Equal(t, []streamRow{
			{"a", 1, 3}, {"ab", 1, 3}, {"a", spelledID, 4}, {"aa", math.MaxUint64, 5}, {"b", 9, 6}, {"é", 0, 6},
		}, index, "in order of number, then as the table has them")
		require.Equal(t, dumpState(t, c), dumpState(t, restored), "every row of every table, the index included")
		require.Equal(t, snapshotBytes(t, c), snapshotBytes(t, restored))
		require.Equal(t, []uint64{3, 3, 4, 6, 5, 6}, throughOf(t, restored,
			tenantStream("a", 1), tenantStream("ab", 1), tenantStream("a", spelledID), tenantStream("b", 9), tenantStream("aa", math.MaxUint64), tenantStream("é", 0)))
		requireLastSeq(t, restored, 6)
	})

	t.Run("the section comes after the others, and holds the rows in order of key", func(t *testing.T) {
		c := withProgress(t)
		snapshot := snapshotBytes(t, c)
		at := func(name string) int { return bytes.Index(snapshot, []byte(name)) }
		require.Greater(t, at("StreamProgress"), at("Reports"))
		require.Greater(t, at("Reports"), at("Counters"))
		require.Greater(t, at("Counters"), at("Slices"))

		txn := c.badgerStore.View()
		defer txn.Discard()
		var keys [][]byte
		var rows []streamRow
		require.NoError(t, c.streams.EachEntity(txn, func(key []byte, value []byte) (bool, error) {
			keys = append(keys, append([]byte(nil), key...))
			tenant, id, err := splitStreamKey(key)
			require.NoError(t, err, "the key is the canonical key of the stream, without a table id or a replica prefix")
			row := &corepb.StreamProgress{}
			require.NoError(t, row.UnmarshalBinary(value))
			rows = append(rows, streamRow{tenant, id, row.Through})
			return true, nil
		}))
		require.Equal(t, streamRows(t, c), rows)
		for i := 1; i < len(keys); i++ {
			require.Equal(t, -1, bytes.Compare(keys[i-1], keys[i]), "in order of key")
		}
	})

	t.Run("a snapshot is the state when it was taken", func(t *testing.T) {
		c := withProgress(t)
		before := streamRows(t, c)
		snapshot := c.Snapshot()
		advance(t, c, 300, thru("a", 1, 5), thru("new", 1, 6))
		finalizeThrough(t, c, 301, 3)
		require.NotEqual(t, before, streamRows(t, c))
		var buf bytes.Buffer
		require.NoError(t, snapshot.Write(&buf))
		snapshot.Release()

		restored := newCore(t)
		require.NoError(t, restored.Restore(io.NopCloser(&buf)))
		audit(t, restored)
		require.Equal(t, before, streamRows(t, restored))
	})

	t.Run("a restore replaces the rows that were there, and the index", func(t *testing.T) {
		c := withProgress(t)
		empty := newCore(t)
		slicesAdopted(t, empty, 2)
		snapshotInto(t, empty, c)
		audit(t, c)
		require.Empty(t, streamRows(t, c))
		require.Zero(t, countRowsOf(t, c, tablePrefixStreamProgress, tablePrefixStreamProgressByThrough), "no row, no index entry")

		// and a snapshot with rows replaces the ones of another
		other := newCore(t)
		slicesAdopted(t, other, 6)
		advance(t, other, 200, thru("zzz", 5, 5))
		snapshotInto(t, other, c)
		audit(t, c)
		require.Equal(t, []streamRow{{"zzz", 5, 5}}, streamRows(t, c))
		require.Equal(t, []streamRow{{"zzz", 5, 5}}, throughIndex(t, c))
	})

	t.Run("a snapshot of the design before the stream progress has no such section, and restores to no rows", func(t *testing.T) {
		c := withProgress(t)
		require.NoError(t, c.Restore(snapshotOf(t, 4, handSlices(3), nil)))
		audit(t, c)
		require.Empty(t, streamRows(t, c))
		require.Zero(t, countRowsOf(t, c, tablePrefixStreamProgress, tablePrefixStreamProgressByThrough))
		requireLastSeq(t, c, 3)
		require.EqualValues(t, 1, advance(t, c, 500, thru("t", 1, 2)), "and goes on")
		audit(t, c)
	})
}

// What a restored core does is what the original does: the index it rebuilt moves as the original's does.
func TestCore_RestoredStreamProgressBehavesLikeTheOriginal(t *testing.T) {
	original := withProgress(t)
	restored := newCore(t)
	snapshotInto(t, original, restored)

	same := func(what string) {
		t.Helper()
		require.Equal(t, dumpState(t, original), dumpState(t, restored), what)
		audit(t, original)
		audit(t, restored)
	}
	same("as restored")

	// a raise, a new stream, an entry the prefix has reached, one that is not above the row
	for _, c := range []*Core{original, restored} {
		require.EqualValues(t, 2, advance(t, c, 210, thru("a", 1, 5), thru("c", 1, 4), thru("ab", 1, 2), thru("b", 9, 5)))
	}
	same("after an advance")
	require.Equal(t, byKey([]streamRow{{"a", 1, 5}, {"c", 1, 4}, {"a", spelledID, 4}, {"b", 9, 6}, {"aa", math.MaxUint64, 5}, {"ab", 1, 3}, {"é", 0, 6}}), streamRows(t, restored))

	// a finalize deletes what it reaches, by the index that the restore built
	for _, c := range []*Core{original, restored} {
		require.EqualValues(t, 2, finalizeThrough(t, c, 220, 4))
	}
	same("after a finalize")
	require.Equal(t, byKey([]streamRow{{"a", 1, 5}, {"b", 9, 6}, {"aa", math.MaxUint64, 5}, {"é", 0, 6}}), streamRows(t, restored))

	for _, c := range []*Core{original, restored} {
		require.EqualValues(t, 0, advance(t, c, 230, thru("a", 1, 5), thru("c", 1, 4)))
		require.EqualValues(t, 1, advance(t, c, 230, thru("c", 1, 6)))
		require.EqualValues(t, 1, finalizeThrough(t, c, 240, 5), "slice 5, and the prefix is 5")
	}
	same("after more")
	require.Equal(t, byKey([]streamRow{{"b", 9, 6}, {"é", 0, 6}, {"c", 1, 6}}), streamRows(t, restored))
	require.Equal(t, throughOf(t, original, tenantStream("b", 9), tenantStream("a", 1), tenantStream("c", 1)), throughOf(t, restored, tenantStream("b", 9), tenantStream("a", 1), tenantStream("c", 1)))

	for _, c := range []*Core{original, restored} {
		require.EqualValues(t, 1, finalizeThrough(t, c, 250, 6), "the last slice: all of them are finalized now")
	}
	same("after the last finalize")
	require.Empty(t, streamRows(t, restored))
}

func TestCore_RestoreRefusesBadStreamProgress(t *testing.T) {
	good := progressRow(t, "a", 1, 3)

	// a snapshot of three slices is good with a row through 3, the last of them, which is not finalized
	c := newCore(t)
	require.NoError(t, c.Restore(handSnapshot(t, 4, handSlices(3), good)))
	audit(t, c)
	require.Equal(t, []streamRow{{"a", 1, 3}}, streamRows(t, c), "the section is called StreamProgress, and is read")

	bad := func(key []byte, value []byte) [2][]byte { return [2][]byte{key, value} }
	zero := progressRow(t, "a", 2, 0)
	garbage := []byte{0xff, 0xff, 0xff}
	for name, tc := range map[string]struct {
		next uint64
		rows [][2][]byte
	}{
		"a number of 0":                             {4, [][2][]byte{zero}},
		"a number of 0 after good ones":             {4, [][2][]byte{good, zero}},
		"a number of 0 before good ones":            {4, [][2][]byte{progressRow(t, "", 1, 0), good}},
		"a row with no value, which is a 0":         {4, [][2][]byte{bad(streamKey("a", 2), nil)}},
		"no tenant":                                 {4, [][2][]byte{progressRow(t, "", 1, 2)}},
		"no tenant, after good ones":                {4, [][2][]byte{good, progressRow(t, "", 7, 2)}},
		"a number above the last slice":             {4, [][2][]byte{progressRow(t, "a", 2, 4)}},
		"a number far above it":                     {4, [][2][]byte{progressRow(t, "a", 2, math.MaxUint64)}},
		"a number above the last, after good ones":  {4, [][2][]byte{good, progressRow(t, "a", 2, 2), progressRow(t, "b", 2, 4)}},
		"a number above the last, before good ones": {4, [][2][]byte{progressRow(t, "b", 2, 5), good}},
		"a key of nothing":                          {4, [][2][]byte{bad(nil, good[1])}},
		"a key that is too short":                   {4, [][2][]byte{bad([]byte{0, 0, 1}, good[1])}},
		"a key with no ID":                          {4, [][2][]byte{bad(tenantKey("a"), good[1])}},
		"a key with seven bytes of ID":              {4, [][2][]byte{bad(streamKey("a", 1)[:len(streamKey("a", 1))-1], good[1])}},
		"a key with nine bytes of ID":               {4, [][2][]byte{bad(append(streamKey("a", 1), 0), good[1])}},
		"a key whose tenant is longer than it is":   {4, [][2][]byte{bad([]byte{0, 0, 0, 9, 'a', 0, 0, 0, 0, 0, 0, 0, 1}, good[1])}},
		"a value that is not a row":                 {4, [][2][]byte{bad(streamKey("a", 1), garbage)}},
	} {
		c := newCore(t)
		require.Error(t, c.Restore(handSnapshot(t, tc.next, handSlices(3), tc.rows...)), name)
	}

	// a core that has adopted nothing has no slice that a stream could be through
	require.Error(t, newCore(t).Restore(handSnapshot(t, 0, nil, progressRow(t, "a", 2, 1))), "a number above the last of a core with none")

	// and the reason for a number above the last slice is said
	err := newCore(t).Restore(handSnapshot(t, 4, handSlices(3), progressRow(t, "tenant-x", 2, 4)))
	require.Error(t, err)
	require.Contains(t, err.Error(), "above the last number")
	require.Contains(t, err.Error(), "tenant-x")

	// the same snapshots, without the row that is bad, are fine
	for name, rows := range map[string][][2][]byte{
		"none":               nil,
		"the good one":       {good},
		"the last slice":     {progressRow(t, "b", 2, 3)},
		"the first slice":    {progressRow(t, "b", 2, 1)},
		"an ID of all ones":  {progressRow(t, "b", math.MaxUint64, 2)},
		"a tenant of a byte": {progressRow(t, "\x00", 0, 2)},
	} {
		c := newCore(t)
		require.NoError(t, c.Restore(handSnapshot(t, 4, handSlices(3), rows...)), name)
		audit(t, c)
		require.Len(t, streamRows(t, c), len(rows), name)
	}
}

// A row that the finalized prefix has reached says nothing the prefix does not. A core deletes such a row as the prefix reaches it, and
// a restore deletes it too, and does not refuse the snapshot: a child of a split can get one from a snapshot that is right.
func TestCore_RestoreDeletesTheRowsTheFinalizedPrefixHasReached(t *testing.T) {
	restoreRows := func(t *testing.T, next uint64, slices []*corepb.Slice, numbers ...uint64) *Core {
		t.Helper()
		var rows [][2][]byte
		for i, n := range numbers {
			rows = append(rows, progressRow(t, "t", uint64(i), n))
		}
		c := newCore(t)
		require.NoError(t, c.Restore(handSnapshot(t, next, slices, rows...)))
		audit(t, c)
		return c
	}
	numbersOf := func(t *testing.T, c *Core) []uint64 {
		t.Helper()
		var out []uint64
		for _, r := range streamRows(t, c) {
			out = append(out, r.Through)
		}
		return out
	}

	t.Run("those at or below the prefix are deleted, and the one above it is kept", func(t *testing.T) {
		c := restoreRows(t, 6, handSlices(5, 1, 2), 1, 2, 3, 5)
		require.Equal(t, []uint64{3, 5}, numbersOf(t, c), "the prefix is 2: 2 is the prefix, 3 is the slice after it")
		require.Equal(t, []streamRow{{"t", 2, 3}, {"t", 3, 5}}, throughIndex(t, c), "and the index has no entry for a row that is gone")
		require.Equal(t, 2, countRowsOf(t, c, tablePrefixStreamProgress))
		require.Equal(t, 2, countRowsOf(t, c, tablePrefixStreamProgressByThrough))
		require.Equal(t, []uint64{0, 0, 3, 5}, throughOf(t, c, tenantStream("t", 0), tenantStream("t", 1), tenantStream("t", 2), tenantStream("t", 3)))
	})

	t.Run("a finalized slice above the first one that is not finalized does not move the prefix", func(t *testing.T) {
		c := restoreRows(t, 6, handSlices(5, 1, 2, 4), 2, 3, 4, 5)
		require.Equal(t, []uint64{3, 4, 5}, numbersOf(t, c), "the prefix is 2, the slice before 3: a row through 4 is above it, whether or not slice 4 is finalized")
	})

	t.Run("with every slice finalized the prefix is the last, and every row is deleted", func(t *testing.T) {
		c := restoreRows(t, 6, handSlices(5, 1, 2, 3, 4, 5), 1, 3, 5)
		require.Empty(t, numbersOf(t, c))
		require.Zero(t, countRowsOf(t, c, tablePrefixStreamProgress, tablePrefixStreamProgressByThrough))
		// and a row above the last is refused, finalized or not
		require.Error(t, newCore(t).Restore(handSnapshot(t, 6, handSlices(5, 1, 2, 3, 4, 5), progressRow(t, "t", 1, 6))))
	})

	t.Run("with no slice finalized every row is kept", func(t *testing.T) {
		c := restoreRows(t, 6, handSlices(5), 1, 2, 3, 4, 5)
		require.Equal(t, []uint64{1, 2, 3, 4, 5}, numbersOf(t, c))
	})

	t.Run("a core with no slice has none to be through, and every row would be refused", func(t *testing.T) {
		require.Error(t, newCore(t).Restore(handSnapshot(t, 0, nil, progressRow(t, "t", 1, 1))))
		require.NoError(t, newCore(t).Restore(handSnapshot(t, 0, nil)))
	})

	t.Run("what is left behaves as a core that was never behind the prefix", func(t *testing.T) {
		c := restoreRows(t, 6, handSlices(5, 1, 2), 1, 2, 3, 5)
		require.EqualValues(t, 0, advance(t, c, 500, thru("t", 0, 2)), "the prefix is 2")
		require.EqualValues(t, 1, advance(t, c, 500, thru("t", 0, 3)))
		require.EqualValues(t, 2, finalizeThrough(t, c, 500, 4), "slice 3 and 4: the prefix is 4 now")
		require.Equal(t, []uint64{5}, numbersOf(t, c))
		audit(t, c)
	})
}

// A child of a split keeps every row of its parent, whichever stream it is of: the core holds no labels and cannot tell which shard a
// stream is of. The rows of streams that are not its own age out as the finalized prefix passes them.
func TestCore_RestoreKeepsEveryRowOfAParentInAChild(t *testing.T) {
	badgerStore := newStore(t)
	parent := splitFixture(t, badgerStore) // slices 1 to 4 are finalized, the prefix is 4 and the last slice is 13
	require.EqualValues(t, 5, advance(t, parent, 9000,
		thru("t1", 1, 5), thru("t1", 2, 6), thru("t2", 1, 13), thru("t2", 2, 7), thru("t3", 1, 9)))
	all := []streamRow{{"t1", 1, 5}, {"t1", 2, 6}, {"t2", 1, 13}, {"t2", 2, 7}, {"t3", 1, 9}}
	require.Equal(t, byKey(all), streamRows(t, parent))
	audit(t, parent)

	low := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x02}, 0x00000000, 0x7fffffff)
	high := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x03}, 0x80000000, full)
	parentRows := countRows(t, parent)
	snapshotInto(t, parent, low)
	snapshotInto(t, parent, high)
	require.Equal(t, parentRows, countRows(t, parent), "the parent is not touched")
	audit(t, low)
	audit(t, high)

	// low holds slices 5, 7, 8, 10, 11 and 13 unfinalized: its prefix is 4, the parent's, and it keeps every row
	require.Equal(t, []uint64{5, 7, 8, 10, 11, 13}, listSeqs(t, low, 0))
	require.Equal(t, byKey(all), streamRows(t, low), "the streams of high are low's rows too")
	require.Equal(t, byThroughKey(all), throughIndex(t, low))

	// high holds 6, 7, 9, 12 and 13: its prefix is 5, because the slice 5 is low's, and the row through 5 says nothing that the prefix does not
	require.Equal(t, []uint64{6, 7, 9, 12, 13}, listSeqs(t, high, 0))
	require.Equal(t, byKey(all[1:]), streamRows(t, high), "every row but the one the prefix has reached")
	require.Equal(t, byThroughKey(all[1:]), throughIndex(t, high))
	require.Equal(t, []uint64{0, 6, 13, 7, 9}, throughOf(t, high, tenantStream("t1", 1), tenantStream("t1", 2), tenantStream("t2", 1), tenantStream("t2", 2), tenantStream("t3", 1)))

	// the rows age out as the slices are finalized, in each half on its own: the slices that are not a half's do not hold its prefix back
	require.EqualValues(t, 1, finalizeThrough(t, low, 9100, 5), "the slice 5")
	require.Equal(t, byKey([]streamRow{{"t2", 1, 13}, {"t2", 2, 7}, {"t3", 1, 9}}), streamRows(t, low),
		"the next slice low holds is 7, so its prefix is 6, and the rows through 5 and 6 are gone")
	require.EqualValues(t, 2, finalizeThrough(t, low, 9101, 8), "the slices 7 and 8")
	require.Equal(t, byKey([]streamRow{{"t2", 1, 13}}), streamRows(t, low), "and the next one is 10: the prefix is 9")
	require.EqualValues(t, 3, finalizeThrough(t, low, 9102, 13))
	require.Empty(t, streamRows(t, low), "and when the last slice is finalized every row is gone")
	audit(t, low)

	require.EqualValues(t, 1, finalizeThrough(t, high, 9200, 6), "the slice 6")
	require.Equal(t, byKey([]streamRow{{"t2", 1, 13}, {"t2", 2, 7}, {"t3", 1, 9}}), streamRows(t, high))
	require.EqualValues(t, 2, finalizeThrough(t, high, 9201, 9), "the slices 7 and 9")
	require.Equal(t, byKey([]streamRow{{"t2", 1, 13}}), streamRows(t, high), "the next slice high holds is 12: the prefix is 11")
	audit(t, high)
	require.Equal(t, byKey(all), streamRows(t, parent), "the parent has its rows still")
}

// A child that holds some of the slices of its parent has the prefix of what it holds.
func TestCore_RestoreIntoAChildWithFewSlices(t *testing.T) {
	parent := newCore(t)
	for _, keys := range [][2]uint32{{0x00, 0x0f}, {0x00, 0x0f}, {0x00, 0x0f}, {0x100, 0x1ff}} {
		addSliceKeys(t, parent, 100, keys[0], keys[1])
	}
	require.EqualValues(t, 3, advance(t, parent, 200, thru("a", 1, 2), thru("a", 2, 4), thru("a", 3, 3)))

	// holds slice 4 only: slices 1 to 3 are not its own, so its prefix is 3
	child := newCoreOn(t, newStore(t), replicaPrefix, 0x100, 0x1ff)
	snapshotInto(t, parent, child)
	require.Equal(t, []uint64{4}, listSeqs(t, child, 0))
	require.Equal(t, []streamRow{{"a", 2, 4}}, streamRows(t, child))
	audit(t, child)

	// holds none: everything is finalized as far as it is concerned, and the last slice is its prefix
	nothing := newCoreOn(t, newStore(t), replicaPrefix, 0x300, 0x3ff)
	snapshotInto(t, parent, nothing)
	require.Empty(t, listSeqs(t, nothing, 0))
	require.Empty(t, streamRows(t, nothing))
	require.Zero(t, countRowsOf(t, nothing, tablePrefixStreamProgress, tablePrefixStreamProgressByThrough))
	requireLastSeq(t, nothing, 4)
	audit(t, nothing)
}

// Two snapshots of one stream, as in a merge, keep the larger number; a stream that is in one only is kept.
func TestCore_RestoreMergeKeepsTheLargerNumberOfAStream(t *testing.T) {
	build := func(t *testing.T, extra int, entries ...*corepb.StreamThrough) *Core {
		t.Helper()
		c := newCore(t)
		slicesAdopted(t, c, 6+extra)
		finalizeThrough(t, c, 150, 2)
		advance(t, c, 200, entries...)
		return c
	}
	a := build(t, 0, thru("x", 1, 4), thru("y", 1, 5), thru("w", 1, 3))
	b := build(t, 2, thru("x", 1, 6), thru("z", 1, 3), thru("w", 1, 3), thru("v", 1, 8))
	want := []streamRow{{"w", 1, 3}, {"x", 1, 6}, {"y", 1, 5}, {"z", 1, 3}, {"v", 1, 8}}

	var first []byte
	for name, order := range map[string][2]*Core{"a then b": {a, b}, "b then a": {b, a}} {
		merged := newCore(t)
		require.NoError(t, merged.Restore(snapshotReader(t, order[0]), snapshotReader(t, order[1])), name)
		audit(t, merged)
		require.Equal(t, byKey(want), streamRows(t, merged), name)
		require.Equal(t, byThroughKey(want), throughIndex(t, merged), name+": one entry for each row, the larger")
		require.Equal(t, 5, countRowsOf(t, merged, tablePrefixStreamProgressByThrough), name)
		requireLastSeq(t, merged, 8)
		if first == nil {
			first = snapshotBytes(t, merged)
		}
		require.Equal(t, first, snapshotBytes(t, merged), name+": whichever comes first")
	}
}

func TestStreamsTable(t *testing.T) {
	newTx := func(t *testing.T) (*streamsTable, func() []streamRow, func() []streamRow, *store.Txn) {
		t.Helper()
		table := newStreamsTable(replicaPrefix)
		badgerStore := newStore(t)
		txn := badgerStore.Update()
		t.Cleanup(txn.Discard)
		rows := func() []streamRow {
			var out []streamRow
			require.NoError(t, table.table.EachEntry(txn, func(key []byte, value []byte) (bool, error) {
				tenant, id, err := splitStreamKey(key)
				require.NoError(t, err)
				row := &corepb.StreamProgress{}
				require.NoError(t, row.UnmarshalBinary(value))
				out = append(out, streamRow{tenant, id, row.Through})
				return true, nil
			}))
			return out
		}
		index := func() []streamRow {
			var out []streamRow
			require.NoError(t, table.byThrough.ListInRange(txn, nil, nil, func(item []byte) (bool, error) {
				through, tenant, id, err := splitThroughKey(item)
				require.NoError(t, err)
				out = append(out, streamRow{tenant, id, through})
				return true, nil
			}))
			return out
		}
		return table, rows, index, txn
	}

	t.Run("Raise sets, raises and ignores, and says whether the row moved", func(t *testing.T) {
		table, rows, index, txn := newTx(t)
		_, found, err := table.Get(txn, "t", 1)
		require.NoError(t, err)
		require.False(t, found)

		for _, step := range []struct {
			through uint64
			moved   bool
			stored  uint64
		}{{3, true, 3}, {3, false, 3}, {2, false, 3}, {1, false, 3}, {4, true, 4}, {9, true, 9}, {8, false, 9}, {math.MaxUint64, true, math.MaxUint64}} {
			moved, err := table.Raise(txn, "t", 1, step.through)
			require.NoError(t, err)
			require.Equal(t, step.moved, moved, "raise to %d", step.through)
			got, found, err := table.Get(txn, "t", 1)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, step.stored, got)
			require.Equal(t, []streamRow{{"t", 1, step.stored}}, rows())
			require.Equal(t, []streamRow{{"t", 1, step.stored}}, index(), "the index follows: one entry")
		}
		_, found, err = table.Get(txn, "t", 2)
		require.NoError(t, err)
		require.False(t, found, "another stream")
		_, found, err = table.Get(txn, "u", 1)
		require.NoError(t, err)
		require.False(t, found, "another tenant")
	})

	t.Run("RestoreEntity keeps any row, whatever the bounds, and the larger of two", func(t *testing.T) {
		table, rows, index, txn := newTx(t)
		nowhere := honey.ShardRange{Lower: 1, Upper: 0}
		for _, through := range []uint64{5, 3, 9, 9, 2} {
			row := progressRow(t, "t", 4, through)
			kept, err := table.RestoreEntity(txn, row[0], row[1], nowhere)
			require.NoError(t, err)
			require.True(t, kept, "the core cannot tell which shard a stream is of")
		}
		require.Equal(t, []streamRow{{"t", 4, 9}}, rows())
		require.Equal(t, []streamRow{{"t", 4, 9}}, index())
	})

	t.Run("DeleteThrough deletes the rows at or below a number, the index entries with them", func(t *testing.T) {
		table, rows, index, txn := newTx(t)
		for i, through := range []uint64{4, 1, 3, 3, 7, 2, 9} {
			_, err := table.Raise(txn, []string{"a", "ab", "b"}[i%3], uint64(i), through)
			require.NoError(t, err)
		}
		all := rows()
		require.Len(t, all, 7)

		n, err := table.DeleteThrough(txn, 0, math.MaxInt)
		require.NoError(t, err)
		require.Zero(t, n, "nothing is at or below 0")
		require.Equal(t, all, rows())

		for _, prefix := range []uint64{1, 3, 3, 6, 8} {
			n, err := table.DeleteThrough(txn, prefix, math.MaxInt)
			require.NoError(t, err)
			var want []streamRow
			for _, r := range all {
				if r.Through > prefix {
					want = append(want, r)
				}
			}
			require.Equal(t, len(all)-len(want), n, "prefix %d", prefix)
			all = want
			require.Equal(t, want, rows(), "prefix %d", prefix)
			require.Equal(t, byThroughKey(want), index(), "prefix %d", prefix)
		}
		require.Equal(t, []streamRow{{"a", 6, 9}}, rows())
		n, err = table.DeleteThrough(txn, math.MaxUint64, math.MaxInt)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.Empty(t, rows())
		require.Empty(t, index())
	})

	t.Run("DeleteThrough counts the rows it deletes", func(t *testing.T) {
		table, _, _, txn := newTx(t)
		for i, through := range []uint64{1, 2, 2, 3, 5} {
			_, err := table.Raise(txn, "t", uint64(i), through)
			require.NoError(t, err)
		}
		for _, step := range []struct {
			prefix uint64
			want   int
		}{{0, 0}, {1, 1}, {1, 0}, {2, 2}, {4, 1}, {4, 0}, {5, 1}, {5, 0}} {
			n, err := table.DeleteThrough(txn, step.prefix, math.MaxInt)
			require.NoError(t, err)
			require.Equal(t, step.want, n, "prefix %d", step.prefix)
		}
	})
}
