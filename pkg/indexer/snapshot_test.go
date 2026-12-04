package indexer

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

func TestCore_SnapshotAndRestore(t *testing.T) {
	t.Run("round trip", func(t *testing.T) {
		a := newIndexerCore(t)
		unit := unitRef("t", 5)
		web := streamDef(5001, map[string]string{"app": "web"})
		db := streamDef(5002, map[string]string{"app": "db"})
		late := streamDef(5003, map[string]string{"app": "late"})
		fresh := streamDef(5004, map[string]string{"app": "new"})
		addStreams(t, a, unit, web, db)
		addChunk(t, a, unit, 10, 20, web.Id, db.Id)
		snapshot := a.Snapshot()

		// updates after Snapshot() must not leak into the snapshot
		addStreams(t, a, unit, late)
		addChunk(t, a, unit, 30, 40, late.Id)
		addChunk(t, a, unit, 50, 60, web.Id)

		var buf bytes.Buffer
		require.NoError(t, snapshot.Write(&buf))
		snapshot.Release()

		b := newIndexerCore(t)
		junk := streamDef(9, map[string]string{"x": "y"})
		addStreams(t, b, unitRef("junk", 1), junk) // replaced by Restore
		require.NoError(t, b.Restore(io.NopCloser(&buf)))

		got := selectChunks(t, b, unit, 0, 100, eq("app", "web"))
		require.Equal(t, []string{summaryOf(web.Id, web.Labels, chunkRef(10, 20, 1))}, summarize(got), "the chunk before the snapshot only")
		require.Empty(t, selectChunks(t, b, unit, 0, 100, eq("app", "late")), "not in the snapshot")
		require.Empty(t, selectChunks(t, b, unitRef("junk", 1), 0, 100, eq("x", "y")), "restore has replace semantics")
		require.Equal(t, []bool{false}, knownStreams(t, b, unitRef("junk", 1), junk.Id))

		// ordinals continue where the snapshot left off
		require.EqualValues(t, 1, addStreams(t, b, unit, fresh))
		require.EqualValues(t, 3, ordinalOf(t, b, unit, fresh.Id))
		// ID lookups work after restore
		require.Equal(t, []bool{true, false, true, true}, knownStreams(t, b, unit, db.Id, late.Id, web.Id, fresh.Id))
		require.EqualValues(t, 2, ordinalOf(t, b, unit, db.Id))
		// the chunk registry works after restore
		require.EqualValues(t, 0, addChunk(t, b, unit, 10, 20, web.Id, db.Id), "the chunk is still registered")
		require.EqualValues(t, 1, addChunk(t, b, unit, 5, 6, fresh.Id), "this chunk was not in the snapshot")
		require.EqualValues(t, 1, addChunk(t, b, unit, 50, 60, web.Id), "nor was this")
		requireUnknownStream(t, addChunksWithError(t, b, unit, streamChunks(late.Id, chunkRef(1, 2, 3))), late.Id)
		require.Equal(t, []uint64{web.Id}, selectedIDs(t, b, unit, eq("app", "web")))
		require.Equal(t, []uint64{fresh.Id}, selectedIDs(t, b, unit, eq("app", "new")))

		// the original core is unaffected by the restore
		require.Equal(t, []bool{true}, knownStreams(t, a, unit, late.Id))
	})

	t.Run("restore replaces the state of the same core", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 5)
		web := streamDef(1, map[string]string{"app": "web"})
		late := streamDef(2, map[string]string{"app": "late"})
		addStreams(t, core, unit, web)
		addChunk(t, core, unit, 10, 20, web.Id)
		data := snapshotBytes(t, core)

		addStreams(t, core, unit, late)
		addStreams(t, core, unitRef("t", 6), late)
		addChunk(t, core, unit, 30, 40, web.Id, late.Id)

		require.NoError(t, core.Restore(io.NopCloser(bytes.NewReader(data))))

		require.Equal(t, []string{summaryOf(web.Id, web.Labels, chunkRef(10, 20, 1))}, summarize(selectChunks(t, core, unit, 0, 100, eq("app", "web"))))
		require.Empty(t, selectChunks(t, core, unit, 0, 100, eq("app", "late")))
		require.Empty(t, selectChunks(t, core, unitRef("t", 6), 0, 100, eq("app", "late")))
		require.Equal(t, []bool{false}, knownStreams(t, core, unitRef("t", 6), late.Id))
		require.Equal(t, []bool{false}, knownStreams(t, core, unit, late.Id))
		require.EqualValues(t, 1, addStreams(t, core, unit, late))
		require.EqualValues(t, 2, ordinalOf(t, core, unit, late.Id), "the ordinal of the late stream is free again")
		require.EqualValues(t, 2, addChunk(t, core, unit, 30, 40, web.Id, late.Id))
	})

	t.Run("restoring an empty snapshot empties the core", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 5)
		web := streamDef(1, map[string]string{"app": "web"})
		addStreams(t, core, unit, web)
		addChunk(t, core, unit, 10, 20, web.Id)

		restoreInto(t, core, newIndexerCore(t))

		require.Zero(t, countOwnedRows(t, core))
		require.Equal(t, []bool{false}, knownStreams(t, core, unit, web.Id))
		require.EqualValues(t, 1, addStreams(t, core, unit, web))
		require.EqualValues(t, 1, ordinalOf(t, core, unit, web.Id))
	})

	t.Run("every derived row is rebuilt", func(t *testing.T) {
		original := newIndexerCore(t)
		populate(t, original, 1)

		restored := restoreInto(t, newIndexerCore(t), original)

		// the primary rows, the ID index and every posting must be the same, bit by bit
		require.Equal(t, dumpRows(t, original, true), dumpRows(t, restored, true))
		require.Equal(t, countOwnedRows(t, original), countOwnedRows(t, restored))
		require.Greater(t, countOwnedRows(t, restored), 100)

		// and the queries must return the same answers
		for _, unit := range populatedUnits() {
			for _, matchers := range populatedQueries() {
				require.Equal(t,
					summarize(selectChunks(t, original, unit, math.MinInt64, math.MaxInt64, matchers...)),
					summarize(selectChunks(t, restored, unit, math.MinInt64, math.MaxInt64, matchers...)),
					"unit %v matchers %v", unit, matchers)
			}
		}
	})

	t.Run("a snapshot of a restored core is the snapshot it was restored from", func(t *testing.T) {
		original := newIndexerCore(t)
		populate(t, original, 2)
		data := snapshotBytes(t, original)

		restored := restoreInto(t, newIndexerCore(t), original)
		require.Equal(t, data, snapshotBytes(t, restored))
	})

	t.Run("cores that applied the same requests have the same state", func(t *testing.T) {
		// determinism: a replica must end up with exactly the same bytes as the others
		a := newIndexerCore(t)
		b := newIndexerCore(t)
		populate(t, a, 3)
		populate(t, b, 3)

		require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, b))
		require.Equal(t, dumpRows(t, a, false), dumpRows(t, b, false), "raw rows, postings included")
	})

	t.Run("ordinals continue and the chunks stay registered after restore", func(t *testing.T) {
		original := newIndexerCore(t)
		unit := unitRef("t", 1)
		n1 := streamDef(601, map[string]string{"n": "1"})
		n2 := streamDef(602, map[string]string{"n": "2"})
		n3 := streamDef(603, map[string]string{"n": "3"})
		n4 := streamDef(604, map[string]string{"n": "4"})
		addStreams(t, original, unit, n1, n2)
		addChunksTo(t, original, unit, streamChunks(n1.Id, chunkRef(100, 200, 7), chunkRef(-5, 50, 9)), streamChunks(n2.Id, chunkRef(100, 200, 7)))

		restored := restoreInto(t, newIndexerCore(t), original)
		// a stream the unit has is left alone after the restore too, so the ID index is back
		require.EqualValues(t, 0, addStreams(t, restored, unit, streamDef(n1.Id, map[string]string{"n": "other"})))
		require.Empty(t, selectChunks(t, restored, unit, 0, 1000, eq("n", "other")))
		require.EqualValues(t, 1, addStreams(t, restored, unit, n3, n1))
		require.EqualValues(t, 3, ordinalOf(t, restored, unit, n3.Id))
		require.EqualValues(t, 1, ordinalOf(t, restored, unit, n1.Id))
		require.EqualValues(t, 1, addChunksTo(t, restored, unit, streamChunks(n3.Id, chunkRef(100, 200, 7))))
		require.EqualValues(t, 0, addChunksTo(t, restored, unit, streamChunks(n2.Id, chunkRef(100, 200, 7))), "registered before the snapshot")
		require.EqualValues(t, 1, addChunksTo(t, restored, unit, streamChunks(n2.Id, chunkRef(100, 200, 8))), "another checksum")

		want := []string{
			summaryOf(n1.Id, n1.Labels, chunkRef(-5, 50, 9), chunkRef(100, 200, 7)),
			summaryOf(n2.Id, n2.Labels, chunkRef(100, 200, 7), chunkRef(100, 200, 8)),
			summaryOf(n3.Id, n3.Labels, chunkRef(100, 200, 7)),
		}
		require.Equal(t, want, summarize(selectChunks(t, restored, unit, -100, 1000, re("n", ".+"))))

		// a second round trip of the restored core still works
		again := restoreInto(t, newIndexerCore(t), restored)
		require.EqualValues(t, 1, addStreams(t, again, unit, n4))
		require.EqualValues(t, 4, ordinalOf(t, again, unit, n4.Id))
		require.Equal(t, want, summarize(selectChunks(t, again, unit, -100, 1000, re("n", ".+"))))
	})

	t.Run("restore into narrower bounds keeps only owned units", func(t *testing.T) {
		original := newIndexerCore(t)
		units := populatedUnits()
		populate(t, original, 4)
		require.GreaterOrEqual(t, len(units), 3)

		kept := units[1]
		only := newIndexerCoreWithBounds(t, cluster.ShardKey(kept.Key), cluster.ShardKey(kept.Key))
		restoreInto(t, only, original)

		for _, unit := range units {
			if unit.Key == kept.Key {
				want := selectChunks(t, original, unit, math.MinInt64, math.MaxInt64, re("app", ".*"))
				require.NotEmpty(t, want)
				require.Equal(t, summarize(want), summarize(selectChunks(t, only, unit, math.MinInt64, math.MaxInt64, re("app", ".*"))))
				require.Equal(t, chunkRowsOfUnit(t, original, unit), chunkRowsOfUnit(t, only, unit))
				continue
			}
			// the restored core does not own the unit, so it has no rows for it, no chunks either
			txn := only.badgerStore.View()
			_, err := only.units.Get(txn, unitID(unit))
			txn.Discard()
			require.ErrorIs(t, err, store.ErrNotFound)
			require.Empty(t, chunkRowsOfUnit(t, only, unit))
			require.NotEmpty(t, chunkRowsOfUnit(t, original, unit), "the original has chunks in every unit")
		}
		// the core has exactly the rows of the owned unit: postings, indexes and all
		require.Equal(t, rowsOfUnit(t, original, kept), dumpRows(t, only, true))

		// a core that owns none of the units restores to an empty state
		gap := kept.Key
		for taken := true; taken; {
			gap++
			taken = false
			for _, unit := range units {
				taken = taken || unit.Key == gap
			}
		}
		none := newIndexerCoreWithBounds(t, cluster.ShardKey(gap), cluster.ShardKey(gap))
		restoreInto(t, none, original)
		require.Zero(t, countOwnedRows(t, none))
	})

	t.Run("a restore that spans several transactions", func(t *testing.T) {
		// honey commits a restore in batches of 512 entities: the postings of one batch must
		// be read back by the next one, and the units and streams must be found by the
		// chunks that follow them
		original := newIndexerCore(t)
		unit := unitRef("t", 1)
		other := unitRef("t", 2)
		for _, u := range []*corepb.UnitRef{unit, other} {
			var streamIDs []uint64
			for batch := 0; batch < 4; batch++ {
				defs := make([]*corepb.StreamDef, 0, 400)
				for i := 0; i < 400; i++ {
					n := batch*400 + i
					id := spread(uint64(n))
					defs = append(defs, streamDef(id, map[string]string{"app": fmt.Sprintf("app-%d", n%9), "pod": fmt.Sprintf("pod-%d", n)}))
					streamIDs = append(streamIDs, id)
				}
				require.EqualValues(t, 400, addStreams(t, original, u, defs...))
			}
			for i := 0; i < 700; i++ {
				require.EqualValues(t, 2, addChunk(t, original, u, int64(i), int64(i)+5, streamIDs[i], streamIDs[len(streamIDs)-1-i]))
			}
		}

		restored := restoreInto(t, newIndexerCore(t), original)

		require.Equal(t, dumpRows(t, original, true), dumpRows(t, restored, true))
		require.Equal(t, snapshotBytes(t, original), snapshotBytes(t, restored))
		require.NotEmpty(t, selectChunks(t, original, unit, 0, 1000, eq("app", "app-3")))
		require.Equal(t, summarize(selectChunks(t, original, unit, 0, 1000, eq("app", "app-3"))),
			summarize(selectChunks(t, restored, unit, 0, 1000, eq("app", "app-3"))))
		fresh := streamDef(spread(5000), map[string]string{"app": "new"})
		require.EqualValues(t, 1, addStreams(t, restored, unit, fresh))
		require.EqualValues(t, 1601, ordinalOf(t, restored, unit, fresh.Id))
		require.EqualValues(t, 0, addStreams(t, restored, unit, streamDef(spread(1599), map[string]string{"app": "again"})), "the last stream is known")
		require.EqualValues(t, 0, addChunk(t, restored, other, 699, 704, spread(699), spread(900)), "the last chunks are there")
		require.EqualValues(t, 1, addChunk(t, restored, other, 700, 705, spread(0)))
	})

	t.Run("a merge seed is the union of two snapshots", func(t *testing.T) {
		original := newIndexerCore(t)
		populate(t, original, 5)

		// two cores that each own a half of the keyspace hold a half of the units
		low := newIndexerCoreWithBounds(t, 0, 0x7fffffff)
		high := newIndexerCoreWithBounds(t, 0x80000000, 0xffffffff)
		restoreInto(t, low, original)
		restoreInto(t, high, original)
		require.Equal(t, countOwnedRows(t, original), countOwnedRows(t, low)+countOwnedRows(t, high))

		merged := newIndexerCore(t)
		restoreInto(t, merged, low, high)
		require.Equal(t, dumpRows(t, original, true), dumpRows(t, merged, true))
	})
}

// A parent core is split into two children that share its Badger store but have
// different replica prefixes. Each child gets exactly the units in its half of the
// keyspace, with its postings and indexes rebuilt, and the parent is unaffected.
func TestCore_SplitSnapshotRestore(t *testing.T) {
	badgerStore, err := store.NewBadgerInMemoryStore()
	require.NoError(t, err)
	t.Cleanup(badgerStore.Close)

	parent := NewCore(badgerStore, []byte{0xaa, 0x00, 0x00, 0x01}, 0x00000000, 0xffffffff)
	child1 := NewCore(badgerStore, []byte{0xaa, 0x00, 0x00, 0x02}, 0x00000000, 0x7fffffff)
	child2 := NewCore(badgerStore, []byte{0xaa, 0x00, 0x00, 0x03}, 0x80000000, 0xffffffff)

	var lowUnits, highUnits []*corepb.UnitRef
	for window := int64(0); len(lowUnits) < 4 || len(highUnits) < 4; window++ {
		require.Less(t, window, int64(1000), "no units found in both halves of the keyspace")
		unit := unitRef("tenant", window)
		if unit.Key <= 0x7fffffff {
			lowUnits = append(lowUnits, unit)
		} else {
			highUnits = append(highUnits, unit)
		}
	}
	units := append(append([]*corepb.UnitRef{}, lowUnits...), highUnits...)
	const cacheID = 3000
	webOf := func(i int) *corepb.StreamDef {
		return streamDef(uint64(1000+i), map[string]string{"app": "web", "unit": fmt.Sprint(i)})
	}
	dbOf := func(i int) *corepb.StreamDef {
		return streamDef(uint64(2000+i), map[string]string{"app": "db", "unit": fmt.Sprint(i)})
	}
	for i, unit := range units {
		addStreams(t, parent, unit, webOf(i), dbOf(i), streamDef(cacheID, map[string]string{"app": "cache"}))
		addChunksTo(t, parent, unit,
			streamChunks(webOf(i).Id, chunkRef(int64(i), int64(i)+10, uint32(i)), chunkRef(int64(i)-100, int64(i), uint32(i))),
			streamChunks(dbOf(i).Id, chunkRef(int64(i), int64(i)+10, uint32(i))),
			streamChunks(cacheID, chunkRef(int64(i), int64(i)+10, uint32(i))))
	}

	restoreInto(t, child1, parent)
	restoreInto(t, child2, parent)

	parentRows := countOwnedRows(t, parent)
	require.Greater(t, parentRows, 0)
	require.Equal(t, parentRows, countOwnedRows(t, child1)+countOwnedRows(t, child2),
		"children must partition the parent's rows exactly")

	for i, unit := range units {
		owner := child1
		if unit.Key > 0x7fffffff {
			owner = child2
		}
		require.Len(t, selectChunks(t, parent, unit, -1000, 1000, eq("app", "web")), 1)
		require.Equal(t,
			summarize(selectChunks(t, parent, unit, -1000, 1000, eq("app", "web"))),
			summarize(selectChunks(t, owner, unit, -1000, 1000, eq("app", "web"))))
		require.Equal(t,
			summarize(selectChunks(t, parent, unit, -1000, 1000, re("app", "w.*|c.*"))),
			summarize(selectChunks(t, owner, unit, -1000, 1000, re("app", "w.*|c.*"))))
		require.Equal(t, chunkRowsOfUnit(t, parent, unit), chunkRowsOfUnit(t, owner, unit))
		require.Equal(t, []bool{true, true, false}, knownStreams(t, owner, unit, webOf(i).Id, cacheID, 12345))
		require.Equal(t, []bool{false}, knownStreams(t, owner, unit, webOf(i+1).Id), "the web stream of another unit")
		require.EqualValues(t, 1, addStreams(t, owner, unit, streamDef(4000, map[string]string{"app": "new"})))
		require.EqualValues(t, 4, ordinalOf(t, owner, unit, 4000))
	}

	// the parent is unaffected: it has everything, and nothing of what the children
	// did since
	for i, unit := range units {
		require.Len(t, selectChunks(t, parent, unit, -1000, 1000, eq("app", "web")), 1)
		require.Equal(t, []bool{false}, knownStreams(t, parent, unit, 4000), "unit %d", i)
	}
}

// restoreInto restores a snapshot of every source core into dst (several sources make a
// merge seed) and returns dst.
func restoreInto(t *testing.T, dst *Core, sources ...*Core) *Core {
	t.Helper()
	readers := make([]io.ReadCloser, len(sources))
	for i, source := range sources {
		readers[i] = io.NopCloser(bytes.NewReader(snapshotBytes(t, source)))
	}
	require.NoError(t, dst.Restore(readers...))
	return dst
}

// snapshotBytes returns the stream of a snapshot of the core.
func snapshotBytes(t *testing.T, core *Core) []byte {
	t.Helper()
	snapshot := core.Snapshot()
	defer snapshot.Release()
	var buf bytes.Buffer
	require.NoError(t, snapshot.Write(&buf))
	return buf.Bytes()
}

// tableIds lists the id of every table the core owns, with the name it is dumped under.
func tableIds(c *Core) map[string][]byte {
	return map[string][]byte{
		"units":         c.units.table.TableId(),
		"streams":       c.streams.table.TableId(),
		"streams-id":    c.streams.idIndex.TableId(),
		"postings-all":  c.streams.postings.all.TableId(),
		"postings-name": c.streams.postings.names.TableId(),
		"postings-val":  c.streams.postings.values.TableId(),
		"chunks":        c.chunks.table.TableId(),
	}
}

// countOwnedRows counts the physical rows under every table id the core owns.
func countOwnedRows(t *testing.T, c *Core) int {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()

	count := 0
	for _, prefix := range tableIds(c) {
		err := txn.EachPrefixKeys(prefix, func(key []byte) (bool, error) {
			count++
			return true, nil
		})
		require.NoError(t, err)
	}
	return count
}

// dumpRows returns every row of every table of the core as table name and key (relative
// to the table id, so cores with different replica prefixes can be compared) to value.
// Postings are decoded to ordinals unless raw is false.
func dumpRows(t *testing.T, c *Core, decode bool) map[string]string {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()

	rows := map[string]string{}
	for name, tableId := range tableIds(c) {
		err := txn.EachPrefix(tableId, func(key []byte, value []byte) (bool, error) {
			rowKey := name + "/" + hex.EncodeToString(key[len(tableId):])
			if decode && strings.HasPrefix(name, "postings-") {
				row := &corepb.Bitmap{}
				require.NoError(t, row.UnmarshalBinary(value))
				rows[rowKey] = fmt.Sprint(bitmapOf(t, row.Data).ToArray())
			} else {
				rows[rowKey] = hex.EncodeToString(value)
			}
			return true, nil
		})
		require.NoError(t, err)
	}
	return rows
}

func bitmapOf(t *testing.T, data []byte) *roaring.Bitmap {
	t.Helper()
	bitmap := roaring.New()
	require.NoError(t, bitmap.UnmarshalBinary(data))
	return bitmap
}

// rowsOfUnit returns the rows of dumpRows that belong to the unit.
func rowsOfUnit(t *testing.T, c *Core, unit *corepb.UnitRef) map[string]string {
	t.Helper()
	id := hex.EncodeToString(unitID(unit))
	rows := map[string]string{}
	for key, value := range dumpRows(t, c, true) {
		if strings.HasPrefix(strings.SplitN(key, "/", 2)[1], id) {
			rows[key] = value
		}
	}
	require.NotEmpty(t, rows)
	return rows
}

// chunkRowsOfUnit returns the rows of the chunks table that belong to the unit, by key
// relative to the table and as hex.
func chunkRowsOfUnit(t *testing.T, c *Core, unit *corepb.UnitRef) map[string]string {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()

	rows := map[string]string{}
	tableID := c.chunks.table.TableId()
	require.NoError(t, txn.EachPrefix(utils.ConcatBytes(tableID, unitID(unit)), func(key []byte, value []byte) (bool, error) {
		rows[hex.EncodeToString(key[len(tableID):])] = hex.EncodeToString(value)
		return true, nil
	}))
	return rows
}

// populatedUnits returns the units that populate fills, ordered by shard key.
func populatedUnits() []*corepb.UnitRef {
	var units []*corepb.UnitRef
	for _, tenant := range []string{"tenant-a", "tenant-b"} {
		for window := int64(10); window < 13; window++ {
			units = append(units, unitRef(tenant, window))
		}
	}
	units = append(units, &corepb.UnitRef{Tenant: "tenant-a", Window: 10, Bucket: 3, Key: uint32(sharding.ByUnit("tenant-a", 10, 3))})
	sort.Slice(units, func(i, j int) bool { return units[i].Key < units[j].Key })
	return units
}

func populatedQueries() [][]*corepb.Matcher {
	return [][]*corepb.Matcher{
		{eq("app", "web")},
		{eq("app", "web"), neq("env", "prod")},
		{re("app", "d.*|c.*")},
		{nre("env", "p.*")},
		{eq("zone", "")},
		{neq("zone", ""), re("env", ".*")},
		{eq("app", "nothing")},
	}
}

// populate fills the core with a few units, registering their streams in many small
// requests (some of them repeating known streams) and their chunks, from a seeded
// source of randomness. A stream has the same ID in every unit of its tenant, as it has
// in the IdService, and the IDs are arbitrary.
func populate(t *testing.T, core *Core, seed int64) {
	t.Helper()
	rnd := rand.New(rand.NewSource(seed))
	apps := []string{"web", "db", "cache", "queue"}
	envs := []string{"prod", "dev", "stage"}
	zones := []string{"", "eu", "us"}

	idOfStream := map[string]uint64{}
	used := map[uint64]bool{}
	idOf := func(tenant string, labels string) uint64 {
		key := tenant + "\x00" + labels
		if id, ok := idOfStream[key]; ok {
			return id
		}
		for {
			id := rnd.Uint64()
			if !used[id] {
				used[id] = true
				idOfStream[key] = id
				return id
			}
		}
	}

	for _, unit := range populatedUnits() {
		var known []*corepb.StreamDef
		seen := map[string]bool{}
		for len(known) < 60 {
			labels := map[string]string{
				"app": apps[rnd.Intn(len(apps))],
				"env": envs[rnd.Intn(len(envs))],
				"pod": fmt.Sprint(rnd.Intn(40)),
			}
			if zone := zones[rnd.Intn(len(zones))]; zone != "" {
				labels["zone"] = zone
			}
			_, canonical := ids.Canonical(labels)
			if !seen[canonical] {
				seen[canonical] = true
				known = append(known, &corepb.StreamDef{Id: idOf(unit.Tenant, canonical), Labels: canonical})
			}
		}

		for start := 0; start < len(known); {
			end := min(len(known), start+1+rnd.Intn(9))
			batch := append([]*corepb.StreamDef{}, known[start:end]...)
			if start > 0 { // repeat a known stream
				batch = append(batch, known[rnd.Intn(start)])
			}
			require.EqualValues(t, end-start, addStreams(t, core, unit, batch...))
			start = end
		}
		for i, def := range known {
			require.EqualValues(t, i+1, ordinalOf(t, core, unit, def.Id), "ordinals are dense and follow the request order")
		}

		// the chunks: some streams have none, some have several, some of them start before 0,
		// and some come again, which changes nothing
		var all []*corepb.StreamChunks
		total := 0
		for _, def := range known {
			var chunks []*corepb.ChunkRef
			for n := rnd.Intn(4); n > 0; n-- {
				from := int64(rnd.Intn(600)) - 100
				chunks = append(chunks, chunkRef(from, from+int64(rnd.Intn(300)), uint32(rnd.Intn(5))*0x40000000+uint32(rnd.Intn(3))))
			}
			if len(chunks) == 0 {
				continue
			}
			total += len(chunks)
			all = append(all, streamChunks(def.Id, chunks...))
		}
		added := addChunksTo(t, core, unit, all...)
		require.LessOrEqual(t, int(added), total)
		require.Positive(t, added)
		require.Zero(t, addChunksTo(t, core, unit, all...))
	}
}

// Corrupt rows in a snapshot make the restore fail instead of building a core that
// answers wrongly.
func TestCore_RestoreRejectsCorruptRows(t *testing.T) {
	restoreCorrupted := func(t *testing.T, corrupt func(txn *store.Txn, core *Core, unit []byte)) error {
		t.Helper()
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(1, map[string]string{"app": "a"}), streamDef(2, map[string]string{"app": "b"}))
		addChunk(t, core, unit, 0, 10, 1, 2)

		txn := core.badgerStore.Store().Update()
		defer txn.Discard()
		corrupt(txn, core, unitID(unit))
		require.NoError(t, txn.Commit())

		return newIndexerCore(t).Restore(io.NopCloser(bytes.NewReader(snapshotBytes(t, core))))
	}

	t.Run("an intact snapshot restores", func(t *testing.T) {
		require.NoError(t, restoreCorrupted(t, func(*store.Txn, *Core, []byte) {}))
	})

	t.Run("two streams of a unit with one ID", func(t *testing.T) {
		err := restoreCorrupted(t, func(txn *store.Txn, core *Core, unit []byte) {
			row := &corepb.IndexedStream{Id: 1, Labels: `{app="b"}`}
			require.NoError(t, core.streams.table.Set(txn, core.streams.tablePK(unit, 2), row))
		})
		require.ErrorContains(t, err, "same ID")
	})

	t.Run("a stream with an ordinal the unit never assigned", func(t *testing.T) {
		err := restoreCorrupted(t, func(txn *store.Txn, core *Core, unit []byte) {
			row := &corepb.IndexedStream{Id: 9, Labels: `{app="c"}`}
			require.NoError(t, core.streams.table.Set(txn, core.streams.tablePK(unit, 3), row))
		})
		require.ErrorContains(t, err, "outside of the unit's range")
	})

	t.Run("a stream with labels that do not parse", func(t *testing.T) {
		err := restoreCorrupted(t, func(txn *store.Txn, core *Core, unit []byte) {
			row := &corepb.IndexedStream{Id: 2, Labels: "garbage"}
			require.NoError(t, core.streams.table.Set(txn, core.streams.tablePK(unit, 2), row))
		})
		require.Error(t, err)
	})

	chunk := &corepb.IndexedChunk{Through: 20, Entries: 1, Size: 1}
	t.Run("a chunk of a stream the unit never had", func(t *testing.T) {
		for _, ordinal := range []uint32{0, 3, 4, 1 << 20} {
			err := restoreCorrupted(t, func(txn *store.Txn, core *Core, unit []byte) {
				require.NoError(t, core.chunks.put(txn, unit, ordinal, 10, 5, chunk))
			})
			require.ErrorContains(t, err, "does not have", "ordinal %d", ordinal)
		}
	})

	t.Run("a chunk of a stream whose row is missing", func(t *testing.T) {
		// the unit has handed out the ordinal, but the stream is gone
		err := restoreCorrupted(t, func(txn *store.Txn, core *Core, unit []byte) {
			require.NoError(t, core.streams.table.Delete(txn, core.streams.tablePK(unit, 2)))
			require.NoError(t, core.streams.idIndex.Delete(txn, core.streams.idIndexPK(unit, 2)))
		})
		require.ErrorContains(t, err, "does not have")
	})

	t.Run("a chunk that ends before it starts", func(t *testing.T) {
		err := restoreCorrupted(t, func(txn *store.Txn, core *Core, unit []byte) {
			require.NoError(t, core.chunks.put(txn, unit, 1, 21, 5, chunk))
		})
		require.ErrorContains(t, err, "before it starts")
	})

	t.Run("a chunk with no entries or no bytes", func(t *testing.T) {
		for name, bad := range map[string]*corepb.IndexedChunk{
			"no entries":       {Through: 20, Entries: 0, Size: 1},
			"negative entries": {Through: 20, Entries: -1, Size: 1},
			"no bytes":         {Through: 20, Entries: 1, Size: 0},
			"negative bytes":   {Through: 20, Entries: 1, Size: -7},
		} {
			err := restoreCorrupted(t, func(txn *store.Txn, core *Core, unit []byte) {
				require.NoError(t, core.chunks.put(txn, unit, 2, 10, 5, bad))
			})
			require.ErrorContains(t, err, "entries", name)
		}
	})

	t.Run("a chunk row with a key of the wrong size", func(t *testing.T) {
		for _, extra := range []int{-1, 1, 4} {
			err := restoreCorrupted(t, func(txn *store.Txn, core *Core, unit []byte) {
				key := chunkKey(unit, 1, 10, 5)
				if extra < 0 {
					key = key[:len(key)+extra]
				} else {
					key = append(key, make([]byte, extra)...)
				}
				value, err := chunk.MarshalBinary()
				require.NoError(t, err)
				require.NoError(t, txn.Set(utils.ConcatBytes(core.chunks.table.TableId(), key), value))
			})
			require.ErrorIs(t, err, errBadRowKey, "%d bytes more", extra)
		}
	})

	t.Run("chunks at the extremes and of an instant are fine", func(t *testing.T) {
		require.NoError(t, restoreCorrupted(t, func(txn *store.Txn, core *Core, unit []byte) {
			require.NoError(t, core.chunks.put(txn, unit, 1, math.MinInt64, 0, &corepb.IndexedChunk{Through: math.MaxInt64, Entries: math.MaxInt64, Size: math.MaxInt64}))
			require.NoError(t, core.chunks.put(txn, unit, 2, 7, math.MaxUint32, &corepb.IndexedChunk{Through: 7, Entries: 1, Size: 1}))
		}))
	})

	t.Run("a chunk of a unit that is not in the snapshot is not this core's", func(t *testing.T) {
		// chunks of the units that another shard owns are in a snapshot of a merge or a
		// split source; a core that has no row of the unit leaves them out
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(1, map[string]string{"app": "a"}))
		want := dumpRows(t, core, true)
		txn := core.badgerStore.Store().Update()
		require.NoError(t, core.chunks.put(txn, unitID(unitRef("ghost", 1)), 1, 10, 5, chunk))
		require.NoError(t, txn.Commit())
		require.NotEmpty(t, chunkRowsOfUnit(t, core, unitRef("ghost", 1)))

		restored := restoreInto(t, newIndexerCore(t), core)
		require.Empty(t, chunkRowsOfUnit(t, restored, unitRef("ghost", 1)))
		require.Equal(t, want, dumpRows(t, restored, true))
	})
}
