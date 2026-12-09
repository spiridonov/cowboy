package indexer

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"testing"

	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

func TestCore_AddChunks(t *testing.T) {
	t.Run("counts the new chunks and is idempotent", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(101, map[string]string{"a": "1"}), streamDef(102, map[string]string{"a": "2"}))

		first := []*corepb.StreamChunks{
			streamChunks(101, chunkRef(10, 20, 1), chunkRef(30, 40, 2)),
			streamChunks(102, chunkRef(10, 20, 3)),
		}
		require.EqualValues(t, 3, addChunksTo(t, core, unit, first...))
		before := dumpRows(t, core, false)
		require.EqualValues(t, 0, addChunksTo(t, core, unit, first...), "the same request again is a no-op")
		require.Equal(t, before, dumpRows(t, core, false), "not a single row changed")

		require.EqualValues(t, 1, addChunksTo(t, core, unit,
			streamChunks(101, chunkRef(10, 20, 1), chunkRef(50, 60, 4)),
			streamChunks(102, chunkRef(10, 20, 3))), "only the chunk that is new counts")
		require.Equal(t, []string{
			summaryOf(101, `{a="1"}`, chunkRef(10, 20, 1), chunkRef(30, 40, 2), chunkRef(50, 60, 4)),
			summaryOf(102, `{a="2"}`, chunkRef(10, 20, 3)),
		}, summarize(selectChunks(t, core, unit, 0, 100, re("a", ".+"))))
	})

	t.Run("a chunk is identified by its stream, from and checksum", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(101, map[string]string{"a": "1"}), streamDef(102, map[string]string{"a": "2"}))

		require.EqualValues(t, 1, addChunksTo(t, core, unit, streamChunks(101, chunkRef(10, 20, 7))))
		require.EqualValues(t, 1, addChunksTo(t, core, unit, streamChunks(101, chunkRef(10, 20, 8))), "same stream and from, another checksum")
		require.EqualValues(t, 1, addChunksTo(t, core, unit, streamChunks(101, chunkRef(11, 20, 7))), "same stream and checksum, another from")
		require.EqualValues(t, 1, addChunksTo(t, core, unit, streamChunks(102, chunkRef(10, 20, 7))), "same from and checksum, another stream")
		require.EqualValues(t, 0, addChunksTo(t, core, unit, streamChunks(101, chunkRef(10, 20, 7))))
		require.EqualValues(t, 0, addChunksTo(t, core, unit, streamChunks(101, chunkRef(10, 20, 8))))
		require.EqualValues(t, 0, addChunksTo(t, core, unit, streamChunks(101, chunkRef(11, 20, 7))))

		// the numbers do not belong to the identity: the chunk that is there stays as it is
		before := dumpRows(t, core, false)
		other := &corepb.ChunkRef{From: 10, Through: 99, Entries: 5000, Size: 6000, Checksum: 7}
		require.EqualValues(t, 0, addChunksTo(t, core, unit, streamChunks(101, other)))
		require.Equal(t, before, dumpRows(t, core, false))
		got := selectChunks(t, core, unit, 0, 1000, eq("a", "1"))
		require.Equal(t, []string{summaryOf(101, `{a="1"}`, chunkRef(10, 20, 7), chunkRef(10, 20, 8), chunkRef(11, 20, 7))}, summarize(got))

		// another unit has its own chunks, with the same stream, from and checksum
		unit2 := unitRef("t", 2)
		addStreams(t, core, unit2, streamDef(101, map[string]string{"a": "1"}))
		require.EqualValues(t, 1, addChunksTo(t, core, unit2, streamChunks(101, chunkRef(10, 20, 7))))
		require.EqualValues(t, 0, addChunksTo(t, core, unit2, streamChunks(101, chunkRef(10, 20, 7))))
	})

	t.Run("a chunk that comes twice in one request counts once", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(101, map[string]string{"a": "1"}), streamDef(102, map[string]string{"a": "2"}))

		same := chunkRef(10, 20, 7)
		require.EqualValues(t, 1, addChunksTo(t, core, unit, streamChunks(101, same, same)), "twice in one stream")
		require.EqualValues(t, 1, addChunksTo(t, core, unit,
			streamChunks(101, chunkRef(30, 40, 7)), streamChunks(101, chunkRef(30, 40, 7))), "twice in two entries of the stream")
		require.EqualValues(t, 3, addChunksTo(t, core, unit,
			streamChunks(102, chunkRef(1, 2, 1), chunkRef(1, 2, 2), chunkRef(1, 2, 1)),
			streamChunks(101, chunkRef(1, 2, 1), chunkRef(10, 20, 7))), "the same from and checksum in two streams are two chunks")

		// the first of two chunks with one identity wins
		first := chunkRef(100, 200, 5)
		second := &corepb.ChunkRef{From: 100, Through: 999, Entries: 77, Size: 78, Checksum: 5}
		require.EqualValues(t, 1, addChunksTo(t, core, unit, streamChunks(102, first, second)))
		require.Equal(t, []string{summaryOf(102, `{a="2"}`, chunkRef(1, 2, 1), chunkRef(1, 2, 2), first)},
			summarize(selectChunks(t, core, unit, 0, 1000, eq("a", "2"))))
	})

	t.Run("an unknown stream is refused and nothing is applied", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(101, map[string]string{"a": "1"}), streamDef(102, map[string]string{"a": "2"}))
		addChunksTo(t, core, unit, streamChunks(101, chunkRef(1, 2, 1)))
		before := dumpRows(t, core, false)
		rows := countOwnedRows(t, core)

		// known streams come before the unknown one, and one of the chunks is new
		request := []*corepb.StreamChunks{
			streamChunks(102, chunkRef(10, 20, 1), chunkRef(30, 40, 1)),
			streamChunks(101, chunkRef(10, 20, 1)),
			streamChunks(777, chunkRef(10, 20, 1)),
			streamChunks(102, chunkRef(50, 60, 1)),
			streamChunks(555, chunkRef(10, 20, 1)),
			streamChunks(777, chunkRef(10, 20, 2)),
		}
		requireUnknownStream(t, addChunksWithError(t, core, unit, request...), 777, "the first unknown ID is named")
		require.Equal(t, before, dumpRows(t, core, false), "not a single row changed")
		require.Equal(t, rows, countOwnedRows(t, core))
		require.Equal(t, []uint64{101}, selectedIDs(t, core, unit, re("a", ".+")), "no chunk of the known streams was registered")

		// the request can come again once the streams are known: the whole of it counts then
		addStreams(t, core, unit, streamDef(777, map[string]string{"a": "3"}), streamDef(555, map[string]string{"a": "4"}))
		require.EqualValues(t, 7, addChunksTo(t, core, unit, request...))
		require.Equal(t, []uint64{101, 102, 777, 555}, selectedIDs(t, core, unit, re("a", ".+")))
	})

	t.Run("the ordinal of a stream is not an ID", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(101, map[string]string{"a": "1"}), streamDef(102, map[string]string{"a": "2"}))
		for _, id := range []uint64{0, 1, 2, 3, 99, math.MaxUint64} {
			requireUnknownStream(t, addChunksWithError(t, core, unit,
				streamChunks(101, chunkRef(1, 2, 1)), streamChunks(id, chunkRef(1, 2, 1))), id)
		}
		require.Empty(t, selectChunks(t, core, unit, 0, 10, re("a", ".+")))
	})

	t.Run("the streams of another unit are unknown", func(t *testing.T) {
		core := newIndexerCore(t)
		unit1, unit2 := unitRef("t", 1), unitRef("t", 2)
		addStreams(t, core, unit1, streamDef(5, map[string]string{"a": "1"}))
		addStreams(t, core, unit2, streamDef(6, map[string]string{"a": "1"}))

		requireUnknownStream(t, addChunksWithError(t, core, unit2, streamChunks(6, chunkRef(1, 2, 1)), streamChunks(5, chunkRef(1, 2, 1))), 5)
		require.EqualValues(t, 1, addChunksTo(t, core, unit2, streamChunks(6, chunkRef(1, 2, 1))))
		require.Empty(t, selectChunks(t, core, unit1, 0, 10, re("a", ".+")))
	})

	t.Run("a unit that does not exist is not created", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)

		requireUnknownStream(t, addChunksWithError(t, core, unit, streamChunks(5, chunkRef(1, 2, 1)), streamChunks(6, chunkRef(1, 2, 1))), 5)
		require.Zero(t, countOwnedRows(t, core), "no unit, no chunks")
		require.Empty(t, selectChunks(t, core, unit, 0, 10, eq("a", "1")))

		// with no streams to name, it is still the same reason
		appErr := addChunksWithError(t, core, unit)
		require.Equal(t, mrpc.InvalidRequest, appErr.Code)
		require.Equal(t, "unknown_stream", errContext(appErr, "reason"))
		require.Empty(t, errContext(appErr, "id"))
		require.Zero(t, countOwnedRows(t, core))

		// the unit comes with its first streams
		addStreams(t, core, unit, streamDef(5, map[string]string{"a": "1"}), streamDef(6, map[string]string{"a": "2"}))
		require.EqualValues(t, 2, addChunk(t, core, unit, 0, 10, 5, 6))
	})

	t.Run("a request without chunks changes nothing", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(5, map[string]string{"a": "1"}))
		before := dumpRows(t, core, false)

		require.Zero(t, addChunksTo(t, core, unit))
		require.Zero(t, addChunksTo(t, core, unit, streamChunks(5)), "a known stream with no chunks")
		require.Equal(t, before, dumpRows(t, core, false))
		requireUnknownStream(t, addChunksWithError(t, core, unit, streamChunks(6)), 6, "an unknown stream with no chunks")
	})

	t.Run("a bad chunk is refused first, and nothing is applied", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(5, map[string]string{"a": "1"}))
		before := dumpRows(t, core, false)

		for name, bad := range map[string]*corepb.ChunkRef{
			"through before from": chunkRef(9, 8, 2),
			"no entries":          {From: 1, Through: 2, Entries: 0, Size: 1, Checksum: 3},
			"negative entries":    {From: 1, Through: 2, Entries: -1, Size: 1, Checksum: 3},
			"no bytes":            {From: 1, Through: 2, Entries: 1, Size: 0, Checksum: 3},
			"negative bytes":      {From: 1, Through: 2, Entries: 1, Size: -1, Checksum: 3},
			"nil":                 nil,
		} {
			appErr := addChunksWithError(t, core, unit, streamChunks(5, chunkRef(1, 2, 1), bad))
			require.Equal(t, mrpc.InvalidRequest, appErr.Code, name)
			require.Empty(t, errContext(appErr, "reason"), name)
			// the unknown stream after it is not the first thing that is wrong
			appErr = addChunksWithError(t, core, unit, streamChunks(5, chunkRef(1, 2, 1)), streamChunks(6, bad))
			require.Equal(t, mrpc.InvalidRequest, appErr.Code, name)
			require.Empty(t, errContext(appErr, "reason"), name)
			require.Equal(t, before, dumpRows(t, core, false), name)
		}
		// a chunk that is a single instant is fine
		require.EqualValues(t, 1, addChunksTo(t, core, unit, streamChunks(5, chunkRef(7, 7, 1))))
	})

	t.Run("extreme timestamps", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(5, map[string]string{"a": "1"}))
		all := chunkRef(math.MinInt64, math.MaxInt64, 1)
		low := chunkRef(math.MinInt64, math.MinInt64, 2)
		high := chunkRef(math.MaxInt64, math.MaxInt64, 3)
		require.EqualValues(t, 3, addChunksTo(t, core, unit, streamChunks(5, high, all, low)))

		require.Equal(t, []string{summaryOf(5, `{a="1"}`, all, low, high)},
			summarize(selectChunks(t, core, unit, math.MinInt64, math.MaxInt64, eq("a", "1"))), "from is the first sort key; the checksum breaks the tie")
		require.Equal(t, []string{summaryOf(5, `{a="1"}`, all, low)},
			summarize(selectChunks(t, core, unit, math.MinInt64, math.MinInt64, eq("a", "1"))))
		require.Equal(t, []string{summaryOf(5, `{a="1"}`, all, high)},
			summarize(selectChunks(t, core, unit, math.MaxInt64, math.MaxInt64, eq("a", "1"))))
		require.Equal(t, []string{summaryOf(5, `{a="1"}`, all)},
			summarize(selectChunks(t, core, unit, 0, 0, eq("a", "1"))))
	})

	t.Run("the numbers of a chunk survive a snapshot", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(5, map[string]string{"a": "1"}))
		chunk := &corepb.ChunkRef{From: -5, Through: 6, Entries: 77, Size: 1234, Checksum: 0xdeadbeef}
		require.EqualValues(t, 1, addChunksTo(t, core, unit, streamChunks(5, chunk)))

		restored := restoreInto(t, newIndexerCore(t), core)
		got := selectChunks(t, restored, unit, -10, 10, eq("a", "1"))
		require.Len(t, got, 1)
		require.Len(t, got[0].Chunks, 1)
		require.EqualValues(t, -5, got[0].Chunks[0].From)
		require.EqualValues(t, 6, got[0].Chunks[0].Through)
		require.EqualValues(t, 77, got[0].Chunks[0].Entries)
		require.EqualValues(t, 1234, got[0].Chunks[0].Size)
		require.EqualValues(t, 0xdeadbeef, got[0].Chunks[0].Checksum)
	})

	t.Run("a large request", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		var all []uint64
		for batch := 0; batch < 5; batch++ {
			defs := make([]*corepb.StreamDef, 0, 1000)
			for i := 0; i < 1000; i++ {
				n := uint64(batch*1000 + i)
				defs = append(defs, streamDef(spread(n), map[string]string{"app": "big", "pod": fmt.Sprint(n)}))
				all = append(all, spread(n))
			}
			require.EqualValues(t, 1000, addStreams(t, core, unit, defs...))
		}
		streams := make([]*corepb.StreamChunks, len(all))
		for i, id := range all {
			streams[i] = streamChunks(id, chunkRef(int64(i), int64(i)+5, uint32(i)), chunkRef(int64(i), int64(i)+9, uint32(i)+1))
		}
		require.EqualValues(t, 10000, addChunksTo(t, core, unit, streams...))
		require.EqualValues(t, 0, addChunksTo(t, core, unit, streams...))

		got := selectChunks(t, core, unit, math.MinInt64, math.MaxInt64, eq("app", "big"))
		require.Equal(t, all, idsOf(got))
		for _, s := range got {
			require.Len(t, s.Chunks, 2)
		}
	})
}

func TestCore_SelectChunks(t *testing.T) {
	t.Run("filters by time and stream", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		require.EqualValues(t, 3, addStreams(t, core, unit,
			streamDef(11, map[string]string{"app": "web", "env": "prod"}),
			streamDef(12, map[string]string{"app": "db", "env": "prod"}),
			streamDef(13, map[string]string{"app": "web", "env": "dev"})))
		late, early, db, dev := chunkRef(200, 300, 1), chunkRef(100, 150, 2), chunkRef(120, 180, 3), chunkRef(100, 150, 4)
		addChunksTo(t, core, unit, streamChunks(11, late, early), streamChunks(12, db), streamChunks(13, dev))

		got := selectChunks(t, core, unit, 0, 1000, eq("app", "web"))
		require.Equal(t, []string{
			summaryOf(11, `{app="web", env="prod"}`, early, late),
			summaryOf(13, `{app="web", env="dev"}`, dev),
		}, summarize(got), "streams in the order the unit learned them, chunks oldest first")

		require.Equal(t, []string{summaryOf(11, `{app="web", env="prod"}`, late)},
			summarize(selectChunks(t, core, unit, 160, 250, eq("app", "web"))), "the chunks that ended at 150 are out")
		require.Empty(t, selectChunks(t, core, unit, 0, 1000, eq("app", "nothing")))
		require.Empty(t, selectChunks(t, core, unitRef("t", 99), 0, 1000, eq("app", "web")), "unknown unit")
		require.Empty(t, selectChunks(t, core, unit, 0, 90, eq("app", "web")), "before every chunk")
		require.Empty(t, selectChunks(t, core, unit, 301, 400, eq("app", "web")), "after every chunk")
		require.Equal(t, []uint64{12}, idsOf(selectChunks(t, core, unit, 151, 199, eq("env", "prod"))), "a stream with no chunk in range is left out")
	})

	t.Run("the range is closed on both ends", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(1, map[string]string{"a": "b"}))
		addChunksTo(t, core, unit, streamChunks(1, chunkRef(100, 150, 1), chunkRef(200, 200, 2)))

		for _, tc := range []struct {
			name       string
			start, end int64
			want       []uint32
		}{
			{"ends exactly at start", 150, 160, []uint32{1}},
			{"ends just before start", 151, 160, nil},
			{"starts exactly at end", 50, 100, []uint32{1}},
			{"starts just after end", 50, 99, nil},
			{"a single instant inside", 120, 120, []uint32{1}},
			{"a single instant at the end of the chunk", 150, 150, []uint32{1}},
			{"a single instant at the start of the chunk", 100, 100, []uint32{1}},
			{"covers one chunk", 0, 1000, []uint32{1, 2}},
			{"inside the chunk", 110, 120, []uint32{1}},
			{"an instant chunk, as an instant", 200, 200, []uint32{2}},
			{"an instant chunk, at the end of the range", 190, 200, []uint32{2}},
			{"an instant chunk, at the start of the range", 200, 210, []uint32{2}},
			{"an instant chunk, just before the range", 201, 210, nil},
			{"an instant chunk, just after the range", 190, 199, nil},
			{"between the chunks", 151, 199, nil},
		} {
			var got []uint32
			for _, s := range selectChunks(t, core, unit, tc.start, tc.end, eq("a", "b")) {
				for _, c := range s.Chunks {
					got = append(got, c.Checksum)
				}
			}
			require.Equal(t, tc.want, got, tc.name)
		}
	})

	t.Run("negative timestamps", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(1, map[string]string{"a": "b"}))
		old, around, recent := chunkRef(-50, -10, 1), chunkRef(-5, 5, 2), chunkRef(10, 20, 3)
		// registered from the newest to the oldest
		addChunksTo(t, core, unit, streamChunks(1, recent), streamChunks(1, around), streamChunks(1, old))

		for _, tc := range []struct {
			name       string
			start, end int64
			want       []*corepb.ChunkRef
		}{
			{"everything", -100, 100, []*corepb.ChunkRef{old, around, recent}},
			{"everything, as wide as it gets", math.MinInt64, math.MaxInt64, []*corepb.ChunkRef{old, around, recent}},
			{"the old chunk", -100, -60, nil},
			{"the old chunk, at its start", -100, -50, []*corepb.ChunkRef{old}},
			{"the old chunk, at its end", -10, -10, []*corepb.ChunkRef{old}},
			{"after the old chunk", -9, -6, nil},
			{"around zero", 0, 0, []*corepb.ChunkRef{around}},
			{"just below zero", -1, -1, []*corepb.ChunkRef{around}},
			{"the negative side only", math.MinInt64, -1, []*corepb.ChunkRef{old, around}},
			{"the positive side only", 6, math.MaxInt64, []*corepb.ChunkRef{recent}},
			{"a negative range inside the old chunk", -30, -20, []*corepb.ChunkRef{old}},
		} {
			got := selectChunks(t, core, unit, tc.start, tc.end, eq("a", "b"))
			if len(tc.want) == 0 {
				require.Empty(t, got, tc.name)
				continue
			}
			require.Len(t, got, 1, tc.name)
			require.Equal(t, summaryOf(1, `{a="b"}`, tc.want...), summarize(got)[0], tc.name)
		}
	})

	t.Run("the chunks of a stream are ordered by from and then by checksum", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(1, map[string]string{"a": "b"}))
		// registered in an order that is neither by from nor by checksum; the checksums are
		// compared as unsigned numbers
		scrambled := []*corepb.ChunkRef{
			chunkRef(50, 60, 0xffffffff), chunkRef(10, 60, 1), chunkRef(-70, 60, 9), chunkRef(50, 70, 0x80000000),
			chunkRef(50, 65, 0), chunkRef(30, 60, 5), chunkRef(50, 61, 0x7fffffff), chunkRef(-70, 61, 2), chunkRef(-1, 5, 7),
		}
		for _, c := range scrambled {
			addChunksTo(t, core, unit, streamChunks(1, c))
		}
		want := []*corepb.ChunkRef{
			chunkRef(-70, 61, 2), chunkRef(-70, 60, 9), chunkRef(-1, 5, 7), chunkRef(10, 60, 1), chunkRef(30, 60, 5),
			chunkRef(50, 65, 0), chunkRef(50, 61, 0x7fffffff), chunkRef(50, 70, 0x80000000), chunkRef(50, 60, 0xffffffff),
		}
		require.Equal(t, []string{summaryOf(1, `{a="b"}`, want...)}, summarize(selectChunks(t, core, unit, -100, 100, eq("a", "b"))))
	})

	t.Run("streams come in the order the unit learned them", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		// IDs that are neither ascending nor related to the ordinals, in two requests
		addStreams(t, core, unit,
			streamDef(900, map[string]string{"app": "web", "n": "1"}),
			streamDef(30, map[string]string{"app": "web", "n": "2"}),
			streamDef(500, map[string]string{"app": "db", "n": "3"}))
		addStreams(t, core, unit,
			streamDef(7, map[string]string{"app": "web", "n": "4"}),
			streamDef(math.MaxUint64, map[string]string{"app": "web", "n": "5"}),
			streamDef(0, map[string]string{"app": "web", "n": "6"}))
		// the chunks come in yet another order
		for _, id := range []uint64{0, 7, 900, 500, math.MaxUint64, 30} {
			addChunk(t, core, unit, 0, 10, id)
		}

		require.Equal(t, []uint64{900, 30, 7, math.MaxUint64, 0}, selectedIDs(t, core, unit, eq("app", "web")))
		require.Equal(t, []uint64{900, 30, 500}, selectedIDs(t, core, unit, re("n", "[1-3]")))
		require.Equal(t, []uint64{900, 30, 500, 7, math.MaxUint64, 0}, selectedIDs(t, core, unit, re("n", ".+")))
	})

	t.Run("a stream without a chunk in range is left out", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit,
			streamDef(1, map[string]string{"app": "web", "n": "1"}),
			streamDef(2, map[string]string{"app": "web", "n": "2"}),
			streamDef(3, map[string]string{"app": "web", "n": "3"}),
			streamDef(4, map[string]string{"app": "web", "n": "4"}))
		addChunksTo(t, core, unit, streamChunks(1, chunkRef(0, 10, 1)), streamChunks(3, chunkRef(100, 110, 1)), streamChunks(4, chunkRef(0, 10, 1), chunkRef(100, 110, 2)))

		require.Equal(t, []uint64{1, 3, 4}, selectedIDs(t, core, unit, eq("app", "web")), "stream 2 has no chunk at all")
		require.Equal(t, []uint64{1, 4}, idsOf(selectChunks(t, core, unit, 0, 10, eq("app", "web"))))
		require.Equal(t, []uint64{3, 4}, idsOf(selectChunks(t, core, unit, 50, 200, eq("app", "web"))))
		got := selectChunks(t, core, unit, 50, 200, eq("app", "web"))
		require.Len(t, got[1].Chunks, 1, "only the chunk of stream 4 that is in range")
		require.EqualValues(t, 2, got[1].Chunks[0].Checksum)
		require.Empty(t, selectChunks(t, core, unit, 20, 90, eq("app", "web")))
	})

	t.Run("the labels are those the unit stores", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		odd := streamDef(11, map[string]string{"app": "q\"uote\\", "env": "line\nbreak", "zone": "tab\tnul\x00"})
		blank := streamDef(12, map[string]string{"app": "blank", "env": ""})
		plain := streamDef(13, map[string]string{"app": "plain"})
		addStreams(t, core, unit, odd, blank, plain)
		addChunk(t, core, unit, 0, 10, 13, 12, 11)

		got := selectChunks(t, core, unit, 0, 10, re("app", ".+"))
		require.Equal(t, []uint64{11, 12, 13}, idsOf(got))
		require.Equal(t, []string{odd.Labels, blank.Labels, plain.Labels}, []string{got[0].Labels, got[1].Labels, got[2].Labels})
		require.Equal(t, `{app="plain"}`, got[2].Labels)

		// a restored core keeps them too
		restored := restoreInto(t, newIndexerCore(t), core)
		require.Equal(t, summarize(got), summarize(selectChunks(t, restored, unit, 0, 10, re("app", ".+"))))
	})

	t.Run("all matchers must hold", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit,
			streamDef(11, map[string]string{"app": "web", "env": "prod"}),
			streamDef(12, map[string]string{"app": "db", "env": "prod"}),
			streamDef(13, map[string]string{"app": "web", "env": "dev"}))
		addChunk(t, core, unit, 0, 10, 11, 12, 13)

		require.Equal(t, []uint64{11}, selectedIDs(t, core, unit, eq("app", "web"), eq("env", "prod")))
		require.Equal(t, []uint64{13}, selectedIDs(t, core, unit, eq("app", "web"), neq("env", "prod")))
		require.Equal(t, []uint64{11, 13}, selectedIDs(t, core, unit, re("app", "w.*")))
		require.Equal(t, []uint64{12}, selectedIDs(t, core, unit, nre("app", "w.*")))
		require.Equal(t, []uint64{11, 12, 13}, selectedIDs(t, core, unit, eq("missing", "")), "an absent label is the empty string")
		require.Empty(t, selectedIDs(t, core, unit, neq("missing", "")))
		require.Empty(t, selectedIDs(t, core, unit, eq("app", "web"), eq("app", "db")))
		require.Equal(t, []uint64{11, 12, 13}, selectedIDs(t, core, unit, neq("app", "cache")), "!= matches streams without the value")
		require.Empty(t, selectedIDs(t, core, unit, re("app", "w")), "regexps are anchored, so w is not a prefix match")
		require.Empty(t, selectedIDs(t, core, unit, re("app", "we")), "regexps are anchored at the end too")
		require.Equal(t, []uint64{11, 13}, selectedIDs(t, core, unit, re("app", "we.")))
	})

	t.Run("label names that prefix each other do not mix postings", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit,
			streamDef(11, map[string]string{"a": "bc"}),
			streamDef(12, map[string]string{"ab": "c"}),
			streamDef(13, map[string]string{"a": "b", "abc": "x"}))
		addChunk(t, core, unit, 0, 10, 11, 12, 13)

		require.Equal(t, []uint64{11}, selectedIDs(t, core, unit, eq("a", "bc")))
		require.Equal(t, []uint64{12}, selectedIDs(t, core, unit, eq("ab", "c")))
		require.Equal(t, []uint64{11, 13}, selectedIDs(t, core, unit, re("a", ".+")), "only the values of label a")
		require.Equal(t, []uint64{12}, selectedIDs(t, core, unit, re("ab", ".+")))
		require.Equal(t, []uint64{13}, selectedIDs(t, core, unit, re("abc", ".+")))
		require.Equal(t, []uint64{12}, selectedIDs(t, core, unit, eq("a", "")), "streams without label a")
		require.Equal(t, []uint64{11, 13}, selectedIDs(t, core, unit, neq("a", "")), "streams with label a")
	})

	t.Run("regexps only look at the values of their own unit", func(t *testing.T) {
		core := newIndexerCore(t)
		unit1, unit2 := unitRef("t", 1), unitRef("t", 2)
		addStreams(t, core, unit1, streamDef(21, map[string]string{"app": "one"}))
		addStreams(t, core, unit2, streamDef(22, map[string]string{"app": "two"}), streamDef(21, map[string]string{"app": "one"}))
		addChunk(t, core, unit1, 0, 10, 21)
		addChunk(t, core, unit2, 0, 10, 21, 22)

		require.Equal(t, []uint64{21}, selectedIDs(t, core, unit1, re("app", ".+")))
		require.Equal(t, []uint64{22, 21}, selectedIDs(t, core, unit2, re("app", ".+")))
		require.Equal(t, []uint64{21}, selectedIDs(t, core, unit2, re("app", "one")))
	})

	t.Run("a regexp that matches the empty string includes streams without the label", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit,
			streamDef(11, map[string]string{"app": "a"}),
			streamDef(12, map[string]string{"env": "prod"}),
			streamDef(13, map[string]string{"app": "b", "env": "prod"}))
		addChunk(t, core, unit, 0, 10, 11, 12, 13)

		require.Equal(t, []uint64{11, 12}, selectedIDs(t, core, unit, re("app", "a?")))
		require.Equal(t, []uint64{13}, selectedIDs(t, core, unit, nre("app", "a?")))
		require.Equal(t, []uint64{11, 12, 13}, selectedIDs(t, core, unit, re("app", ".*")))
		require.Empty(t, selectedIDs(t, core, unit, nre("app", ".*")))
	})

	t.Run("the chunks of a stream do not mix with those of another stream or unit", func(t *testing.T) {
		// the ordinals 1, 2, 255, 256, 257 and 258 differ in the last two bytes of the key
		core := newIndexerCore(t)
		unit, other := unitRef("t", 1), unitRef("t", 2)
		var defs []*corepb.StreamDef
		for n := 1; n <= 300; n++ {
			defs = append(defs, streamDef(uint64(n)*1000, map[string]string{"n": fmt.Sprint(n)}))
		}
		addStreams(t, core, unit, defs...)
		addStreams(t, core, other, defs[:2]...)
		for _, n := range []int{1, 2, 255, 256, 257, 258} {
			addChunksTo(t, core, unit, streamChunks(uint64(n)*1000, chunkRef(int64(n), int64(n)+1000, uint32(n))))
		}
		addChunksTo(t, core, other, streamChunks(1000, chunkRef(0, 5, 99)))

		for _, n := range []int{1, 2, 255, 256, 257, 258} {
			got := selectChunks(t, core, unit, math.MinInt64, math.MaxInt64, eq("n", fmt.Sprint(n)))
			require.Equal(t, []string{summaryOf(uint64(n)*1000, fmt.Sprintf("{n=%q}", fmt.Sprint(n)), chunkRef(int64(n), int64(n)+1000, uint32(n)))}, summarize(got))
		}
		require.Empty(t, selectChunks(t, core, unit, math.MinInt64, math.MaxInt64, eq("n", "3")))
		require.Equal(t, []uint64{1, 2, 255, 256, 257, 258}, func() []uint64 {
			var ns []uint64
			for _, id := range selectedIDs(t, core, unit, re("n", ".+")) {
				ns = append(ns, id/1000)
			}
			return ns
		}())
		require.Equal(t, []string{summaryOf(1000, `{n="1"}`, chunkRef(0, 5, 99))},
			summarize(selectChunks(t, core, other, math.MinInt64, math.MaxInt64, re("n", ".+"))))
	})

	t.Run("a bad regexp is an application error", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(1, map[string]string{"a": "b"}))

		resp, err := core.SelectChunks(&coreapis.SelectChunksRequest{Payload: &corepb.SelectChunksRequest{
			Unit: unit, Matchers: []*corepb.Matcher{re("a", "(")}, EndNs: 1,
		}}, nil)
		require.NoError(t, err)
		require.Nil(t, resp.Payload)
		require.NotNil(t, resp.ApplicationError)
		require.Equal(t, mrpc.InvalidRequest, resp.ApplicationError.Code)

		resp, err = core.SelectChunks(&coreapis.SelectChunksRequest{Payload: &corepb.SelectChunksRequest{
			Unit: unit, Matchers: []*corepb.Matcher{eq("a", "b"), nre("a", "[")}, EndNs: 1,
		}}, nil)
		require.NoError(t, err)
		require.Equal(t, mrpc.InvalidRequest, resp.ApplicationError.Code, "the negative form is compiled too")

		// a bad regexp is an error even for an unknown unit
		resp, err = core.SelectChunks(&coreapis.SelectChunksRequest{Payload: &corepb.SelectChunksRequest{
			Unit: unitRef("nobody", 1), Matchers: []*corepb.Matcher{re("a", "(")}, EndNs: 1,
		}}, nil)
		require.NoError(t, err)
		require.NotNil(t, resp.ApplicationError)
	})

	t.Run("an unknown matcher type is an application error", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(1, map[string]string{"a": "b"}))

		resp, err := core.SelectChunks(&coreapis.SelectChunksRequest{Payload: &corepb.SelectChunksRequest{
			Unit: unit, Matchers: []*corepb.Matcher{{Name: "a", Type: corepb.MatchType(42), Value: "b"}}, EndNs: 1,
		}}, nil)
		require.NoError(t, err)
		require.NotNil(t, resp.ApplicationError)
		require.Equal(t, mrpc.InvalidRequest, resp.ApplicationError.Code)
	})

	t.Run("no matchers match nothing", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(1, map[string]string{"a": "b"}))
		addChunk(t, core, unit, 0, 10, 1)
		require.Empty(t, selectChunks(t, core, unit, 0, 10))
	})

	t.Run("an unknown unit has no chunks, and a read changes nothing", func(t *testing.T) {
		core := newIndexerCore(t)
		require.Empty(t, selectChunks(t, core, unitRef("t", 1), 0, 10, eq("a", "b")))
		require.Zero(t, countOwnedRows(t, core))

		unit := unitRef("t", 2)
		addStreams(t, core, unit, streamDef(1, map[string]string{"a": "b"}))
		addChunk(t, core, unit, 0, 10, 1)
		before := dumpRows(t, core, false)
		require.Len(t, selectChunks(t, core, unit, 0, 10, eq("a", "b")), 1)
		require.Empty(t, selectChunks(t, core, unit, 0, 10, eq("a", "c")))
		require.Equal(t, before, dumpRows(t, core, false))
	})

	t.Run("a stream row that is gone is an internal error, not a wrong answer", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(1, map[string]string{"a": "b"}))
		addChunk(t, core, unit, 0, 10, 1)

		txn := core.badgerStore.Store().Update()
		require.NoError(t, core.streams.table.Delete(txn, core.streams.tablePK(unitID(unit), 1)))
		require.NoError(t, txn.Commit())

		_, err := core.SelectChunks(&coreapis.SelectChunksRequest{Payload: &corepb.SelectChunksRequest{
			Unit: unit, Matchers: []*corepb.Matcher{eq("a", "b")}, EndNs: 10,
		}}, nil)
		require.Error(t, err)
	})
}

// A page ends after the stream that brings it to the limit, so the chunks of a stream are
// never split, and the cursor says where the next page starts.
func TestCore_SelectChunksPaging(t *testing.T) {
	// The stream with the ordinal k has chunksOf[k-1] chunks in [0, 1000], and one more chunk
	// far away from that range. The streams are all "app=web", so a query for it selects them
	// all.
	chunksOf := []int{3, 0, 1, 5, 2, 0, 4, 1, 1, 6}
	setup := func(t *testing.T) (*Core, *corepb.UnitRef) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		for k, n := range chunksOf {
			id := uint64(100 + k)
			addStreams(t, core, unit, streamDef(id, map[string]string{"app": "web", "n": fmt.Sprint(k)}))
			var chunks []*corepb.ChunkRef
			for i := 0; i < n; i++ {
				chunks = append(chunks, chunkRef(int64(i)*50, int64(i)*50+10, uint32(i)))
			}
			chunks = append(chunks, chunkRef(5000, 5001, 1)) // never in range
			addChunksTo(t, core, unit, streamChunks(id, chunks...))
		}
		return core, unit
	}
	request := func(unit *corepb.UnitRef, limit int32, cursor []byte) *corepb.SelectChunksRequest {
		return &corepb.SelectChunksRequest{
			Unit: unit, Matchers: []*corepb.Matcher{eq("app", "web")}, StartNs: 0, EndNs: 1000, Limit: limit, Cursor: cursor,
		}
	}
	pages := func(t *testing.T, core *Core, unit *corepb.UnitRef, limit int32) []*corepb.SelectChunksResponse {
		t.Helper()
		var out []*corepb.SelectChunksResponse
		var cursor []byte
		for {
			require.Less(t, len(out), 100)
			page := selectPage(t, core, request(unit, limit, cursor))
			out = append(out, page)
			if len(page.NextCursor) == 0 {
				return out
			}
			cursor = page.NextCursor
		}
	}

	t.Run("pages never split a stream, and together are the whole answer", func(t *testing.T) {
		core, unit := setup(t)
		whole := selectChunks(t, core, unit, 0, 1000, eq("app", "web"))
		// streams 2 and 6 have no chunks in range
		require.Equal(t, []uint64{100, 102, 103, 104, 106, 107, 108, 109}, idsOf(whole))
		total := 0
		for _, s := range whole {
			total += len(s.Chunks)
		}
		require.Equal(t, 3+1+5+2+4+1+1+6, total)

		for _, limit := range []int32{1, 2, 3, 4, 5, 6, 7, 10, 22, 23, 100} {
			var all []*corepb.SelectedStream
			got := pages(t, core, unit, limit)
			for i, page := range got {
				require.NotEmpty(t, page.Streams, "limit %d page %d", limit, i)
				n := 0
				for _, s := range page.Streams {
					n += len(s.Chunks)
				}
				last := page.Streams[len(page.Streams)-1]
				if i < len(got)-1 {
					require.GreaterOrEqual(t, n, int(limit), "a page that is not the last holds at least the limit: limit %d page %d", limit, i)
				} else {
					require.Empty(t, page.NextCursor)
				}
				require.Less(t, n-len(last.Chunks), int(limit), "the page ends at the stream that reaches the limit: limit %d page %d", limit, i)
				all = append(all, page.Streams...)
			}
			require.Equal(t, summarize(whole), summarize(all), "limit %d", limit)
		}
	})

	t.Run("a limit of 1 gives a stream per page", func(t *testing.T) {
		core, unit := setup(t)
		got := pages(t, core, unit, 1)
		require.Len(t, got, 8)
		var ids []uint64
		for _, page := range got {
			require.Len(t, page.Streams, 1)
			ids = append(ids, page.Streams[0].Id)
		}
		require.Equal(t, []uint64{100, 102, 103, 104, 106, 107, 108, 109}, ids)
	})

	t.Run("the cursor is the ordinal of the next stream with chunks in range", func(t *testing.T) {
		core, unit := setup(t)
		page := selectPage(t, core, request(unit, 3, nil))
		require.Equal(t, []uint64{100}, idsOf(page.Streams), "stream 100 brings the page to 3 chunks")
		// stream 101 (ordinal 2) has no chunks, so the next page starts at 102 (ordinal 3)
		require.Equal(t, []byte{0, 0, 0, 3}, page.NextCursor)

		page = selectPage(t, core, request(unit, 3, page.NextCursor))
		require.Equal(t, []uint64{102, 103}, idsOf(page.Streams), "1 chunk, then 5: the page ends after the stream that passes the limit")
		require.Equal(t, []byte{0, 0, 0, 5}, page.NextCursor)

		// the cursor does not have to be one that was issued
		page = selectPage(t, core, request(unit, 100, []byte{0, 0, 0, 10}))
		require.Equal(t, []uint64{109}, idsOf(page.Streams))
		require.Empty(t, page.NextCursor)
		page = selectPage(t, core, request(unit, 100, []byte{0, 0, 0, 6}))
		require.Equal(t, []uint64{106, 107, 108, 109}, idsOf(page.Streams), "stream 105 at the ordinal 6 has no chunks")
		page = selectPage(t, core, request(unit, 100, []byte{0, 0, 0, 0}))
		require.Len(t, page.Streams, 8, "the cursor 0 is the start")
	})

	t.Run("a cursor after the last stream gives an empty last page", func(t *testing.T) {
		core, unit := setup(t)
		for _, cursor := range [][]byte{{0, 0, 0, 11}, {0, 0, 0, 12}, {0, 0, 1, 0}, {0xff, 0xff, 0xff, 0xff}} {
			page := selectPage(t, core, request(unit, 2, cursor))
			require.Empty(t, page.Streams)
			require.Empty(t, page.NextCursor)
		}
	})

	t.Run("the last page has no cursor even when it is full", func(t *testing.T) {
		core, unit := setup(t)
		// 109 is the last stream with chunks and has 6; the limit is met exactly there
		page := selectPage(t, core, request(unit, 6, []byte{0, 0, 0, 10}))
		require.Equal(t, []uint64{109}, idsOf(page.Streams))
		require.Empty(t, page.NextCursor)

		// the streams after the page have no chunk in range: nothing is left
		page = selectPage(t, core, &corepb.SelectChunksRequest{
			Unit: unit, Matchers: []*corepb.Matcher{eq("app", "web")}, StartNs: 0, EndNs: 1000, Limit: 3, Cursor: []byte{0, 0, 0, 1},
		})
		require.Equal(t, []uint64{100}, idsOf(page.Streams))
		require.NotEmpty(t, page.NextCursor)
		page = selectPage(t, core, &corepb.SelectChunksRequest{
			Unit: unit, Matchers: []*corepb.Matcher{eq("app", "web"), eq("n", "0")}, StartNs: 0, EndNs: 1000, Limit: 3,
		})
		require.Equal(t, []uint64{100}, idsOf(page.Streams))
		require.Empty(t, page.NextCursor, "no other stream matches")
		page = selectPage(t, core, &corepb.SelectChunksRequest{
			Unit: unit, Matchers: []*corepb.Matcher{re("n", "0|1")}, StartNs: 0, EndNs: 1000, Limit: 3,
		})
		require.Equal(t, []uint64{100}, idsOf(page.Streams))
		require.Empty(t, page.NextCursor, "stream 101 matches but has no chunk in range")
	})

	t.Run("the default limit is 10000", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		for k := 0; k < 4; k++ {
			addStreams(t, core, unit, streamDef(uint64(k+1), map[string]string{"app": "web", "n": fmt.Sprint(k)}))
		}
		chunksOfStream := func(n int) []*corepb.ChunkRef {
			chunks := make([]*corepb.ChunkRef, n)
			for i := range chunks {
				chunks[i] = chunkRef(int64(i), int64(i), uint32(i))
			}
			return chunks
		}
		addChunksTo(t, core, unit, streamChunks(1, chunksOfStream(4000)...), streamChunks(2, chunksOfStream(5999)...),
			streamChunks(3, chunksOfStream(1)...), streamChunks(4, chunksOfStream(7)...))

		page := selectPage(t, core, &corepb.SelectChunksRequest{
			Unit: unit, Matchers: []*corepb.Matcher{eq("app", "web")}, StartNs: 0, EndNs: 1000000,
		})
		require.Equal(t, []uint64{1, 2, 3}, idsOf(page.Streams), "the page ends at the stream that brings it to 10000")
		require.Equal(t, []byte{0, 0, 0, 4}, page.NextCursor)
		page = selectPage(t, core, &corepb.SelectChunksRequest{
			Unit: unit, Matchers: []*corepb.Matcher{eq("app", "web")}, StartNs: 0, EndNs: 1000000, Cursor: page.NextCursor,
		})
		require.Equal(t, []uint64{4}, idsOf(page.Streams))
		require.Empty(t, page.NextCursor)
	})

	t.Run("a malformed cursor is an application error", func(t *testing.T) {
		core, unit := setup(t)
		for _, cursor := range [][]byte{{1}, {0, 0}, {0, 0, 1}, {0, 0, 0, 0, 1}, {1, 2, 3, 4, 5, 6, 7, 8}, []byte("junk")[:3], []byte("junkjunk")} {
			for _, u := range []*corepb.UnitRef{unit, unitRef("nobody", 1)} {
				resp, err := core.SelectChunks(&coreapis.SelectChunksRequest{Payload: request(u, 0, cursor)}, nil)
				require.NoError(t, err)
				require.Nil(t, resp.Payload)
				require.NotNil(t, resp.ApplicationError, "cursor %v", cursor)
				require.Equal(t, mrpc.InvalidRequest, resp.ApplicationError.Code)
			}
		}
	})

	t.Run("a cursor in an unknown unit is an empty answer", func(t *testing.T) {
		core, _ := setup(t)
		page := selectPage(t, core, request(unitRef("nobody", 1), 3, []byte{0, 0, 0, 2}))
		require.Empty(t, page.Streams)
		require.Empty(t, page.NextCursor)
	})

	t.Run("chunks added between two pages show up only if their stream is ahead of the cursor", func(t *testing.T) {
		core, unit := setup(t)
		page := selectPage(t, core, request(unit, 3, nil))
		require.Equal(t, []uint64{100}, idsOf(page.Streams))
		require.EqualValues(t, 2, addChunk(t, core, unit, 10, 20, 100, 102)) // 100 is behind the cursor
		page = selectPage(t, core, request(unit, 3, page.NextCursor))
		require.Equal(t, []uint64{102, 103}, idsOf(page.Streams))
		require.Len(t, page.Streams[0].Chunks, 2)
	})
}

// The key of a chunk sorts by (ordinal, from, checksum), whatever the sign of from, and a
// key reads back as what it was made of.
func TestChunkKey(t *testing.T) {
	unit := unitID(unitRef("t", 1))
	rnd := rand.New(rand.NewSource(3))
	pick := func() int64 {
		switch rnd.Intn(5) {
		case 0:
			return int64(rnd.Intn(5)) - 2
		case 1:
			return math.MinInt64 + int64(rnd.Intn(3))
		case 2:
			return math.MaxInt64 - int64(rnd.Intn(3))
		case 3:
			return int64(rnd.Uint64())
		default:
			return int64(rnd.Intn(2000)) - 1000
		}
	}
	type key struct {
		ordinal  uint32
		from     int64
		checksum uint32
	}
	var keys []key
	for i := 0; i < 120; i++ {
		keys = append(keys, key{uint32(rnd.Intn(3)) * 256, pick(), uint32(rnd.Uint64()) >> uint(rnd.Intn(32))})
	}
	less := func(a, b key) bool {
		if a.ordinal != b.ordinal {
			return a.ordinal < b.ordinal
		}
		if a.from != b.from {
			return a.from < b.from
		}
		return a.checksum < b.checksum
	}
	for _, a := range keys {
		suffix := chunkKey(unit, a.ordinal, a.from, a.checksum)[len(unit):]
		ordinal, from, checksum := splitChunkSuffix(suffix)
		require.Equal(t, a, key{ordinal, from, checksum})
		for _, b := range keys {
			ka, kb := chunkKey(unit, a.ordinal, a.from, a.checksum), chunkKey(unit, b.ordinal, b.from, b.checksum)
			require.Equal(t, less(a, b), bytes.Compare(ka, kb) < 0, "%v %v", a, b)
			require.Equal(t, a == b, bytes.Equal(ka, kb))
		}
	}
}

// summaryOf is the summary of a stream with these chunks, as summarize writes it.
func summaryOf(id uint64, labels string, chunks ...*corepb.ChunkRef) string {
	return summarize([]*corepb.SelectedStream{{Id: id, Labels: labels, Chunks: chunks}})[0]
}

// Loki's query frontend shards a query by a range of stream IDs; the Indexer answers with the streams of the range only, and pages as it does
// without one.
func TestCore_SelectChunksInARangeOfStreamIDs(t *testing.T) {
	core := newIndexerCore(t)
	unit := unitRef("t", 1)
	var defs []*corepb.StreamDef
	var chunks []*corepb.StreamChunks
	for id := uint64(10); id <= 90; id += 10 {
		defs = append(defs, streamDef(id, map[string]string{"app": "web"}))
		chunks = append(chunks, streamChunks(id, chunkRef(100, 150, uint32(id))))
	}
	require.EqualValues(t, 9, addStreams(t, core, unit, defs...))
	addChunksTo(t, core, unit, chunks...)

	inRange := func(minID, maxID uint64, limit int32) []uint64 {
		var ids []uint64
		var cursor []byte
		for {
			page := selectPage(t, core, &corepb.SelectChunksRequest{Unit: unit, Matchers: []*corepb.Matcher{eq("app", "web")}, StartNs: 0, EndNs: 1000, MinId: minID, MaxId: maxID, Limit: limit, Cursor: cursor})
			ids = append(ids, idsOf(page.Streams)...)
			if len(page.NextCursor) == 0 {
				return ids
			}
			cursor = page.NextCursor
		}
	}
	require.Equal(t, []uint64{10, 20, 30, 40, 50, 60, 70, 80, 90}, inRange(0, 0, 0), "no range is every stream")
	require.Equal(t, []uint64{30, 40, 50}, inRange(30, 50, 0), "both ends are in")
	require.Equal(t, []uint64{30, 40, 50}, inRange(25, 55, 1), "pages of one chunk each")
	require.Equal(t, []uint64{90}, inRange(90, math.MaxUint64, 0))
	require.Equal(t, []uint64{10}, inRange(0, 10, 0), "a range that starts at zero is a range")
	require.Empty(t, inRange(91, 100, 0))
}
