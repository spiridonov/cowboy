package indexer

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/evrblk/monstera/store"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

const full = cluster.ShardKey(0xffffffff)

func TestCore_AddStreams(t *testing.T) {
	t.Run("ordinals are dense and idempotent", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		a := streamDef(1001, map[string]string{"app": "a"})
		b := streamDef(1002, map[string]string{"app": "b"})
		c := streamDef(1003, map[string]string{"app": "c"})
		d := streamDef(1004, map[string]string{"app": "d"})
		e := streamDef(1005, map[string]string{"app": "e"})

		require.EqualValues(t, 2, addStreams(t, core, unit, a, b))
		require.EqualValues(t, 1, addStreams(t, core, unit, b, a, c), "only c is new")
		require.EqualValues(t, 0, addStreams(t, core, unit, a, a), "known streams are not added again")
		require.EqualValues(t, 2, addStreams(t, core, unit, d, d, e), "duplicates inside one request count once")
		require.Zero(t, addStreams(t, core, unit))

		// ordinals start at 1, are dense and follow the request order; known streams keep theirs
		for i, s := range []*corepb.StreamDef{a, b, c, d, e} {
			require.EqualValues(t, i+1, ordinalOf(t, core, unit, s.Id), "stream %d", s.Id)
		}

		// other units and tenants are independent
		require.EqualValues(t, 1, addStreams(t, core, unitRef("t", 2), b))
		require.EqualValues(t, 1, addStreams(t, core, unitRef("other", 1), c))
		require.EqualValues(t, 1, ordinalOf(t, core, unitRef("t", 2), b.Id))
		require.EqualValues(t, 1, ordinalOf(t, core, unitRef("other", 1), c.Id))

		require.Equal(t, []bool{true, false, true, false}, knownStreams(t, core, unit, c.Id, 12345, a.Id, 1))
		require.Equal(t, []bool{false}, knownStreams(t, core, unitRef("nobody", 1), a.Id), "unknown unit")
	})

	t.Run("a known ID is left alone, whatever its labels", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		a := streamDef(7, map[string]string{"app": "a"})
		b := streamDef(8, map[string]string{"app": "b"})
		addStreams(t, core, unit, a, b)
		addChunk(t, core, unit, 0, 10, 7, 8)
		before := dumpRows(t, core, false)

		// the same ID with other labels is the same stream: no collision, no change
		other := streamDef(7, map[string]string{"app": "different", "extra": "x"})
		require.EqualValues(t, 0, addStreams(t, core, unit, other))
		require.Equal(t, before, dumpRows(t, core, false), "not a single row changed")
		require.Empty(t, selectChunks(t, core, unit, 0, 10, eq("app", "different")))
		require.Empty(t, selectChunks(t, core, unit, 0, 10, eq("extra", "x")))
		require.Equal(t, []uint64{7}, selectedIDs(t, core, unit, eq("app", "a")))

		// a known stream next to a new one in the same request: the new one is added
		fresh := streamDef(9, map[string]string{"app": "fresh"})
		require.EqualValues(t, 1, addStreams(t, core, unit, other, fresh))
		require.EqualValues(t, 3, ordinalOf(t, core, unit, 9), "the ignored stream took no ordinal")

		// the same ID twice in a new unit: the first one wins
		first := streamDef(50, map[string]string{"app": "first"})
		second := streamDef(50, map[string]string{"app": "second"})
		unit2 := unitRef("t", 2)
		require.EqualValues(t, 1, addStreams(t, core, unit2, first, second))
		addChunk(t, core, unit2, 0, 10, 50)
		require.Equal(t, []uint64{50}, selectedIDs(t, core, unit2, eq("app", "first")))
		require.Empty(t, selectChunks(t, core, unit2, 0, 10, eq("app", "second")))
	})

	t.Run("different IDs are different streams, even with the same labels", func(t *testing.T) {
		// the Indexer does not identify streams by labels: that is the IdService's job
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		labels := map[string]string{"app": "a"}
		require.EqualValues(t, 2, addStreams(t, core, unit, streamDef(1, labels), streamDef(2, labels)))
		addChunk(t, core, unit, 0, 10, 1, 2)
		require.Equal(t, []uint64{1, 2}, idsOf(selectChunks(t, core, unit, 0, 10, eq("app", "a"))))
	})

	t.Run("0 and the largest ID are ordinary IDs", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit,
			streamDef(0, map[string]string{"app": "zero"}),
			streamDef(math.MaxUint64, map[string]string{"app": "max"}))
		require.Equal(t, []bool{true, true, false}, knownStreams(t, core, unit, 0, math.MaxUint64, 1))
		require.EqualValues(t, 2, addChunk(t, core, unit, 0, 10, 0, math.MaxUint64))
		require.Equal(t, []uint64{0}, selectedIDs(t, core, unit, eq("app", "zero")))
		require.Equal(t, []uint64{math.MaxUint64}, selectedIDs(t, core, unit, eq("app", "max")))
	})

	t.Run("a different bucket is a different unit", func(t *testing.T) {
		core := newIndexerCore(t)
		a := streamDef(1, map[string]string{"app": "a"})
		b := streamDef(2, map[string]string{"app": "b"})
		bucket0 := unitRef("t", 1)
		bucket1 := &corepb.UnitRef{Tenant: "t", Window: 1, Bucket: 1, Key: uint32(sharding.ByUnit("t", 1, 1))}

		require.EqualValues(t, 1, addStreams(t, core, bucket0, a))
		require.EqualValues(t, 1, addStreams(t, core, bucket1, b))
		require.Equal(t, []bool{true, false}, knownStreams(t, core, bucket0, a.Id, b.Id))
		require.Equal(t, []bool{false, true}, knownStreams(t, core, bucket1, a.Id, b.Id))
		require.EqualValues(t, 1, ordinalOf(t, core, bucket1, b.Id), "each unit counts its own ordinals")
	})

	t.Run("tenants that are prefixes of each other are isolated", func(t *testing.T) {
		core := newIndexerCore(t)
		a := streamDef(1, map[string]string{"app": "a"})
		b := streamDef(2, map[string]string{"app": "b"})
		short := &corepb.UnitRef{Tenant: "a", Window: 1, Key: 1}
		long := &corepb.UnitRef{Tenant: "a\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00", Window: 1, Key: 1}

		require.EqualValues(t, 1, addStreams(t, core, short, a))
		require.EqualValues(t, 1, addStreams(t, core, long, b))
		require.Equal(t, []bool{true, false}, knownStreams(t, core, short, a.Id, b.Id))
		require.Equal(t, []bool{false, true}, knownStreams(t, core, long, a.Id, b.Id))
		require.Len(t, selectChunks(t, core, short, 0, 10, eq("app", "a")), 0)
		addChunk(t, core, short, 0, 10, a.Id)
		require.Empty(t, selectChunks(t, core, long, 0, 10, eq("app", "a")))
		require.Len(t, selectChunks(t, core, short, 0, 10, eq("app", "a")), 1)
		require.Empty(t, selectChunks(t, core, short, 0, 10, eq("app", "b")))
		requireUnknownStream(t, addChunksWithError(t, core, long, streamChunks(a.Id, chunkRef(0, 10, 1))), a.Id,
			"the stream of the other unit is unknown")
	})

	t.Run("malformed labels are an application error and leave nothing behind", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		fine := streamDef(1, map[string]string{"app": "fine"})

		appErr := addStreamsWithError(t, core, unit, fine, &corepb.StreamDef{Id: 2, Labels: "garbage"})
		require.Equal(t, mrpc.InvalidRequest, appErr.Code)
		require.Equal(t, []bool{false}, knownStreams(t, core, unit, fine.Id),
			"the valid stream before the malformed one must not have been created")
		require.Zero(t, countOwnedRows(t, core), "not even the unit")

		// the same in an existing unit, where the malformed stream is a known ID: the whole
		// request is checked, so a known stream does not get a pass
		addStreams(t, core, unit, fine)
		before := dumpRows(t, core, false)
		fresh := streamDef(3, map[string]string{"app": "fresh"})
		appErr = addStreamsWithError(t, core, unit, fresh, &corepb.StreamDef{Id: fine.Id, Labels: `{app="x"`})
		require.Equal(t, mrpc.InvalidRequest, appErr.Code)
		require.Equal(t, before, dumpRows(t, core, false))

		// the rejected requests did not use up any ordinal
		addStreams(t, core, unit, fresh)
		require.EqualValues(t, 2, ordinalOf(t, core, unit, fresh.Id))
	})

	t.Run("a request without streams creates an empty unit", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		require.Zero(t, addStreams(t, core, unit))

		require.Zero(t, addChunksTo(t, core, unit), "a request with no chunks fits in an existing unit")
		require.EqualValues(t, 1, addStreams(t, core, unit, streamDef(1, map[string]string{"app": "a"})))
		require.EqualValues(t, 1, ordinalOf(t, core, unit, 1))
	})

	t.Run("labels with empty values and special characters", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		odd := streamDef(11, map[string]string{"app": "q\"uote\\", "env": "line\nbreak", "zone": "tab\tnul\x00"})
		blank := streamDef(12, map[string]string{"app": "blank", "env": ""})
		require.EqualValues(t, 2, addStreams(t, core, unit, odd, blank))
		addChunk(t, core, unit, 0, 10, 11, 12)

		got := selectChunks(t, core, unit, 0, 10, eq("app", "q\"uote\\"), eq("zone", "tab\tnul\x00"))
		require.Len(t, got, 1)
		require.Equal(t, odd.Labels, got[0].Labels)
		require.EqualValues(t, 11, got[0].Id)

		got = selectChunks(t, core, unit, 0, 10, eq("env", ""))
		require.Equal(t, []uint64{12}, idsOf(got), "an empty label value is an absent label")
		require.Equal(t, blank.Labels, got[0].Labels, "the labels are returned as they were sent")
		got = selectChunks(t, core, unit, 0, 10, neq("env", ""))
		require.Equal(t, []uint64{11}, idsOf(got))
	})
}

func TestCore_KnownStreams(t *testing.T) {
	t.Run("sees streams from earlier requests", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		var all []uint64
		var want []bool
		for i := 0; i < 50; i++ {
			id := spread(uint64(i))
			addStreams(t, core, unit, streamDef(id, map[string]string{"app": fmt.Sprintf("app-%d", i)}))
			all = append(all, id, spread(uint64(i)+1000)) // a known and an unknown ID, alternating
			want = append(want, true, false)
		}
		require.Equal(t, want, knownStreams(t, core, unit, all...))
		require.Empty(t, knownStreams(t, core, unit))
	})

	t.Run("answers per ID, in order, duplicates included", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(10, map[string]string{"a": "1"}), streamDef(20, map[string]string{"a": "2"}))
		require.Equal(t, []bool{false, true, true, false, true, true},
			knownStreams(t, core, unit, 30, 20, 10, 40, 10, 20))
	})

	t.Run("an unknown unit has no streams, and a read creates nothing", func(t *testing.T) {
		core := newIndexerCore(t)
		require.Equal(t, []bool{false, false}, knownStreams(t, core, unitRef("t", 1), 1, 2))
		require.Zero(t, countOwnedRows(t, core))
	})

	t.Run("the ordinal of a stream is not an ID", func(t *testing.T) {
		core := newIndexerCore(t)
		unit := unitRef("t", 1)
		addStreams(t, core, unit, streamDef(100, map[string]string{"a": "1"}), streamDef(200, map[string]string{"a": "2"}))
		require.Equal(t, []bool{false, false, false}, knownStreams(t, core, unit, 0, 1, 2))
	})
}

func TestCore_ShardBounds(t *testing.T) {
	unit := unitRef("t", 1)
	require.Less(t, unit.Key, uint32(0xffffffff), "this test needs a unit key that is not at the top of the keyspace")
	// the core owns everything above this unit's key
	core := newIndexerCoreWithBounds(t, cluster.ShardKey(unit.Key+1), full)

	requireRangeMismatch := func(t *testing.T, appErr *mrpc.Error) {
		t.Helper()
		require.NotNil(t, appErr)
		require.Equal(t, mrpc.InvalidRequest, appErr.Code)
		require.Equal(t, "range_mismatch", errContext(appErr, "reason"))
	}

	addStreamsResp, err := core.AddStreams(&coreapis.AddStreamsRequest{Payload: &corepb.AddStreamsRequest{
		Unit: unit, Streams: []*corepb.StreamDef{streamDef(1, map[string]string{"a": "b"})},
	}}, nil)
	require.NoError(t, err)
	require.Nil(t, addStreamsResp.Payload)
	requireRangeMismatch(t, addStreamsResp.ApplicationError)

	knownResp, err := core.KnownStreams(&coreapis.KnownStreamsRequest{Payload: &corepb.KnownStreamsRequest{
		Unit: unit, Ids: []uint64{1},
	}}, nil)
	require.NoError(t, err)
	requireRangeMismatch(t, knownResp.ApplicationError)

	addResp, err := core.AddChunks(&coreapis.AddChunksRequest{Payload: &corepb.AddChunksRequest{
		Unit: unit, Streams: []*corepb.StreamChunks{streamChunks(1, chunkRef(0, 1, 1))},
	}}, nil)
	require.NoError(t, err)
	requireRangeMismatch(t, addResp.ApplicationError)

	selectResp, err := core.SelectChunks(&coreapis.SelectChunksRequest{Payload: &corepb.SelectChunksRequest{
		Unit: unit, Matchers: []*corepb.Matcher{eq("a", "b")},
	}}, nil)
	require.NoError(t, err)
	requireRangeMismatch(t, selectResp.ApplicationError)

	require.Zero(t, countOwnedRows(t, core), "a rejected request writes nothing")

	// the inclusive ends of the range are owned
	upper := newIndexerCoreWithBounds(t, 0, cluster.ShardKey(unit.Key))
	require.EqualValues(t, 1, addStreams(t, upper, unit, streamDef(1, map[string]string{"a": "b"})))
	lower := newIndexerCoreWithBounds(t, cluster.ShardKey(unit.Key), full)
	require.EqualValues(t, 1, addStreams(t, lower, unit, streamDef(1, map[string]string{"a": "b"})))
}

func TestCore_MissingUnitIsAnApplicationError(t *testing.T) {
	core := newIndexerCore(t)

	addStreamsResp, err := core.AddStreams(&coreapis.AddStreamsRequest{Payload: &corepb.AddStreamsRequest{
		Streams: []*corepb.StreamDef{streamDef(1, map[string]string{"a": "b"})},
	}}, nil)
	require.NoError(t, err)
	require.Equal(t, mrpc.InvalidRequest, addStreamsResp.ApplicationError.Code)

	knownResp, err := core.KnownStreams(&coreapis.KnownStreamsRequest{Payload: &corepb.KnownStreamsRequest{Ids: []uint64{1}}}, nil)
	require.NoError(t, err)
	require.Equal(t, mrpc.InvalidRequest, knownResp.ApplicationError.Code)

	addResp, err := core.AddChunks(&coreapis.AddChunksRequest{Payload: &corepb.AddChunksRequest{
		Streams: []*corepb.StreamChunks{streamChunks(1, chunkRef(0, 1, 1))},
	}}, nil)
	require.NoError(t, err)
	require.Equal(t, mrpc.InvalidRequest, addResp.ApplicationError.Code)

	selectResp, err := core.SelectChunks(&coreapis.SelectChunksRequest{Payload: &corepb.SelectChunksRequest{
		Matchers: []*corepb.Matcher{eq("a", "b")},
	}}, nil)
	require.NoError(t, err)
	require.Equal(t, mrpc.InvalidRequest, selectResp.ApplicationError.Code)

	require.Zero(t, countOwnedRows(t, core))
}

func TestCore_ValidatingWrapper(t *testing.T) {
	inner := newIndexerCore(t)
	core := coreapis.NewCowboyIndexerValidatingCore(inner)
	unit := unitRef("t", 1)
	good := chunkRef(0, 10, 1)

	requireInvalid := func(t *testing.T, appErr *mrpc.Error, msg string) {
		t.Helper()
		require.NotNil(t, appErr, msg)
		require.Equal(t, mrpc.InvalidRequest, appErr.Code, msg)
		require.Empty(t, errContext(appErr, "reason"), "%s: an error of the wrapper, not of the core", msg)
	}

	resp, err := core.SelectChunks(&coreapis.SelectChunksRequest{Payload: &corepb.SelectChunksRequest{Unit: unit}}, nil)
	require.NoError(t, err)
	requireInvalid(t, resp.ApplicationError, "no matchers")

	addStreamsResp, err := core.AddStreams(&coreapis.AddStreamsRequest{Payload: &corepb.AddStreamsRequest{
		Unit: unitRef("", 1), Streams: []*corepb.StreamDef{{Id: 1, Labels: "{}"}},
	}}, nil)
	require.NoError(t, err)
	require.NotNil(t, addStreamsResp.ApplicationError, "no tenant")

	// valid requests pass through to the core
	def := streamDef(42, map[string]string{"app": "a"})
	addStreamsResp, err = core.AddStreams(&coreapis.AddStreamsRequest{Payload: &corepb.AddStreamsRequest{
		Unit: unit, Streams: []*corepb.StreamDef{def},
	}}, nil)
	require.NoError(t, err)
	require.Nil(t, addStreamsResp.ApplicationError)
	require.EqualValues(t, 1, addStreamsResp.Payload.Added)
	require.Equal(t, []bool{true, false}, knownStreams(t, core, unit, def.Id, 43))
	rows := countOwnedRows(t, inner)

	chunksResp, err := core.AddChunks(&coreapis.AddChunksRequest{Payload: &corepb.AddChunksRequest{
		Unit: unit, Streams: []*corepb.StreamChunks{streamChunks(def.Id, good)},
	}}, nil)
	require.NoError(t, err)
	require.Nil(t, chunksResp.ApplicationError)
	require.EqualValues(t, 1, chunksResp.Payload.Added)

	chunksResp, err = core.AddChunks(&coreapis.AddChunksRequest{Payload: &corepb.AddChunksRequest{
		Unit: unit, Streams: []*corepb.StreamChunks{streamChunks(43, good)},
	}}, nil)
	require.NoError(t, err)
	requireUnknownStream(t, chunksResp.ApplicationError, 43)

	selectResp, err := core.SelectChunks(&coreapis.SelectChunksRequest{Payload: &corepb.SelectChunksRequest{
		Unit: unit, Matchers: []*corepb.Matcher{eq("app", "a")}, StartNs: 0, EndNs: 10,
	}}, nil)
	require.NoError(t, err)
	require.Nil(t, selectResp.ApplicationError)
	require.Equal(t, []string{"42|" + def.Labels + "|0-10/4/101/1"}, summarize(selectResp.Payload.Streams))
	require.Equal(t, rows+1, countOwnedRows(t, inner))

	// what the wrapper refuses never reaches the core
	bad := map[string][]*corepb.StreamChunks{
		"no streams":              nil,
		"a stream without chunks": {streamChunks(def.Id)},
		"nil stream":              {nil},
		"a nil chunk":             {{Id: def.Id, Chunks: []*corepb.ChunkRef{nil}}},
		"through before from":     {streamChunks(def.Id, good, chunkRef(9, 8, 2))},
		"no entries":              {streamChunks(def.Id, good, &corepb.ChunkRef{From: 1, Through: 2, Entries: 0, Size: 1, Checksum: 3})},
		"no bytes":                {streamChunks(def.Id, good, &corepb.ChunkRef{From: 1, Through: 2, Entries: 1, Size: 0, Checksum: 3})},
		"negative size":           {streamChunks(def.Id, good, &corepb.ChunkRef{From: 1, Through: 2, Entries: 1, Size: -1, Checksum: 3})},
		"too many chunks": {streamChunks(def.Id, func() []*corepb.ChunkRef {
			chunks := make([]*corepb.ChunkRef, corepb.MaxBatch+1)
			for i := range chunks {
				chunks[i] = chunkRef(int64(i), int64(i), uint32(i))
			}
			return chunks
		}()...)},
	}
	for name, streams := range bad {
		chunksResp, err = core.AddChunks(&coreapis.AddChunksRequest{Payload: &corepb.AddChunksRequest{Unit: unit, Streams: streams}}, nil)
		require.NoError(t, err)
		requireInvalid(t, chunksResp.ApplicationError, name)
	}
	chunksResp, err = core.AddChunks(&coreapis.AddChunksRequest{Payload: &corepb.AddChunksRequest{
		Unit: unitRef("", 1), Streams: []*corepb.StreamChunks{streamChunks(def.Id, good)},
	}}, nil)
	require.NoError(t, err)
	requireInvalid(t, chunksResp.ApplicationError, "no tenant")
	require.Equal(t, rows+1, countOwnedRows(t, inner), "nothing of the refused requests was written")

	badSelects := map[string]*corepb.SelectChunksRequest{
		"end before start":   {Unit: unit, Matchers: []*corepb.Matcher{eq("app", "a")}, StartNs: 5, EndNs: 4},
		"negative limit":     {Unit: unit, Matchers: []*corepb.Matcher{eq("app", "a")}, Limit: -1},
		"limit over the max": {Unit: unit, Matchers: []*corepb.Matcher{eq("app", "a")}, Limit: corepb.MaxBatch + 1},
		"no matcher name":    {Unit: unit, Matchers: []*corepb.Matcher{eq("", "a")}},
		"bad matcher type":   {Unit: unit, Matchers: []*corepb.Matcher{{Name: "app", Type: corepb.MatchType(42)}}},
		"no tenant":          {Unit: unitRef("", 1), Matchers: []*corepb.Matcher{eq("app", "a")}},
	}
	for name, req := range badSelects {
		selectResp, err = core.SelectChunks(&coreapis.SelectChunksRequest{Payload: req}, nil)
		require.NoError(t, err)
		requireInvalid(t, selectResp.ApplicationError, name)
	}
	selectResp, err = core.SelectChunks(&coreapis.SelectChunksRequest{Payload: &corepb.SelectChunksRequest{
		Unit: unit, Matchers: []*corepb.Matcher{eq("app", "a")}, Limit: corepb.MaxBatch, EndNs: 10,
	}}, nil)
	require.NoError(t, err)
	require.Nil(t, selectResp.ApplicationError, "the largest limit is fine")
}

// Two cores on one Badger store with different replica prefixes own different rows: each
// one sees only its own data, and clearing one does not touch the other.
func TestCore_ReplicaPrefixesAreIsolated(t *testing.T) {
	badgerStore, err := store.NewBadgerInMemoryStore()
	require.NoError(t, err)
	t.Cleanup(badgerStore.Close)

	core1 := NewCore(badgerStore, []byte{0x1d, 0x36, 0x00, 0x01}, 0, full)
	core2 := NewCore(badgerStore, []byte{0x1d, 0x36, 0x00, 0x02}, 0, full)
	unit := unitRef("t", 1)
	a := streamDef(101, map[string]string{"app": "a"})
	b := streamDef(102, map[string]string{"app": "b"})
	c := streamDef(103, map[string]string{"app": "c"})

	require.EqualValues(t, 2, addStreams(t, core1, unit, a, b))
	addChunk(t, core1, unit, 0, 10, a.Id, b.Id)

	// core 2 knows nothing about the unit
	require.Equal(t, []bool{false, false}, knownStreams(t, core2, unit, a.Id, b.Id))
	require.Empty(t, selectChunks(t, core2, unit, 0, 10, eq("app", "a")))
	requireUnknownStream(t, addChunksWithError(t, core2, unit, streamChunks(a.Id, chunkRef(0, 10, 1))), a.Id)

	// core 2 assigns its own ordinals to the same unit, and registers the same chunk
	require.EqualValues(t, 2, addStreams(t, core2, unit, c, a))
	require.EqualValues(t, 2, addChunk(t, core2, unit, 0, 10, a.Id, c.Id))
	require.EqualValues(t, 2, ordinalOf(t, core2, unit, a.Id))
	require.EqualValues(t, 1, ordinalOf(t, core1, unit, a.Id))

	require.Equal(t, []bool{true, true, false, false}, knownStreams(t, core1, unit, a.Id, b.Id, c.Id, 42))
	require.Equal(t, []bool{true, false, true}, knownStreams(t, core2, unit, a.Id, b.Id, c.Id))
	require.Len(t, selectChunks(t, core1, unit, 0, 10, eq("app", "b")), 1)
	require.Empty(t, selectChunks(t, core2, unit, 0, 10, eq("app", "b")))

	// restoring core 1 from an empty snapshot clears core 1 only
	empty := newIndexerCore(t)
	restoreInto(t, core1, empty)
	require.Equal(t, []bool{false, false}, knownStreams(t, core1, unit, a.Id, b.Id))
	require.Empty(t, selectChunks(t, core1, unit, 0, 10, eq("app", "a")))
	require.Equal(t, []bool{true, false, true}, knownStreams(t, core2, unit, a.Id, b.Id, c.Id))
	require.Len(t, selectChunks(t, core2, unit, 0, 10, eq("app", "a")), 1)
}

// newIndexerCore returns a core over a fresh in-memory store that owns the whole
// keyspace.
func newIndexerCore(t *testing.T) *Core {
	t.Helper()
	return newIndexerCoreWithBounds(t, 0x00000000, 0xffffffff)
}

func newIndexerCoreWithBounds(t *testing.T, lower cluster.ShardKey, upper cluster.ShardKey) *Core {
	t.Helper()
	badgerStore, err := store.NewBadgerInMemoryStore()
	require.NoError(t, err)
	t.Cleanup(badgerStore.Close)
	return NewCore(badgerStore, []byte{0x1d, 0x36, 0x00, 0x00}, lower, upper)
}

// unitRef returns the bucket 0 unit of a tenant and a window, with its real shard key.
func unitRef(tenant string, window int64) *corepb.UnitRef {
	return &corepb.UnitRef{Tenant: tenant, Window: window, Bucket: 0, Key: uint32(sharding.ByUnit(tenant, window, 0))}
}

// streamDef returns the definition of a stream with an ID, as the flush worker sends it:
// the ID comes from the IdService, so tests pick it freely and it has no relation to the
// labels.
func streamDef(id uint64, labels map[string]string) *corepb.StreamDef {
	_, canonical := ids.Canonical(labels)
	return &corepb.StreamDef{Id: id, Labels: canonical}
}

// spread maps n to an ID that looks nothing like n; it is a bijection, so distinct n give
// distinct IDs.
func spread(n uint64) uint64 { return n * 0x9e3779b97f4a7c15 }

// addStreams adds streams to the unit and returns how many were new.
func addStreams(t *testing.T, core coreapis.CowboyIndexerCoreApi, unit *corepb.UnitRef, streams ...*corepb.StreamDef) int32 {
	t.Helper()
	resp, err := core.AddStreams(&coreapis.AddStreamsRequest{
		Payload: &corepb.AddStreamsRequest{Unit: unit, Streams: streams},
	}, nil)
	require.NoError(t, err)
	require.Nil(t, resp.ApplicationError, "%v", resp.ApplicationError)
	return resp.Payload.Added
}

func addStreamsWithError(t *testing.T, core coreapis.CowboyIndexerCoreApi, unit *corepb.UnitRef, streams ...*corepb.StreamDef) *mrpc.Error {
	t.Helper()
	resp, err := core.AddStreams(&coreapis.AddStreamsRequest{
		Payload: &corepb.AddStreamsRequest{Unit: unit, Streams: streams},
	}, nil)
	require.NoError(t, err)
	require.Nil(t, resp.Payload)
	require.NotNil(t, resp.ApplicationError)
	return resp.ApplicationError
}

func knownStreams(t *testing.T, core coreapis.CowboyIndexerCoreApi, unit *corepb.UnitRef, streamIDs ...uint64) []bool {
	t.Helper()
	resp, err := core.KnownStreams(&coreapis.KnownStreamsRequest{
		Payload: &corepb.KnownStreamsRequest{Unit: unit, Ids: streamIDs},
	}, nil)
	require.NoError(t, err)
	require.Nil(t, resp.ApplicationError, "%v", resp.ApplicationError)
	return resp.Payload.Known
}

// ordinalOf returns the ordinal the unit gave to the stream, 0 if it does not know it. The
// ordinals are internal; the tests look at them to check that they are dense and stable.
func ordinalOf(t *testing.T, core *Core, unit *corepb.UnitRef, id uint64) uint32 {
	t.Helper()
	txn := core.badgerStore.View()
	defer txn.Discard()
	ordinal, err := core.streams.LookupID(txn, unitID(unit), id)
	require.NoError(t, err)
	return ordinal
}

// chunkRef returns a chunk with numbers that depend on its arguments, so that a row that
// is mixed up with another one does not go unnoticed.
func chunkRef(from int64, through int64, checksum uint32) *corepb.ChunkRef {
	return &corepb.ChunkRef{
		From:     from,
		Through:  through,
		Entries:  1 + int64(uint64(through-from)%7),
		Size:     100 + int64(checksum%1000),
		Checksum: checksum,
	}
}

// streamChunks returns the chunks of one stream as AddChunks takes them.
func streamChunks(id uint64, chunks ...*corepb.ChunkRef) *corepb.StreamChunks {
	return &corepb.StreamChunks{Id: id, Chunks: chunks}
}

// addChunksTo registers the chunks and returns how many were new.
func addChunksTo(t *testing.T, core coreapis.CowboyIndexerCoreApi, unit *corepb.UnitRef, streams ...*corepb.StreamChunks) int32 {
	t.Helper()
	resp, err := core.AddChunks(&coreapis.AddChunksRequest{
		Payload: &corepb.AddChunksRequest{Unit: unit, Streams: streams},
	}, nil)
	require.NoError(t, err)
	require.Nil(t, resp.ApplicationError, "%v", resp.ApplicationError)
	return resp.Payload.Added
}

// addChunk registers one chunk with the checksum 1 and the times from and through in each
// of the streams and returns how many were new.
func addChunk(t *testing.T, core coreapis.CowboyIndexerCoreApi, unit *corepb.UnitRef, from int64, through int64, streamIDs ...uint64) int32 {
	t.Helper()
	streams := make([]*corepb.StreamChunks, len(streamIDs))
	for i, id := range streamIDs {
		streams[i] = streamChunks(id, chunkRef(from, through, 1))
	}
	return addChunksTo(t, core, unit, streams...)
}

func addChunksWithError(t *testing.T, core coreapis.CowboyIndexerCoreApi, unit *corepb.UnitRef, streams ...*corepb.StreamChunks) *mrpc.Error {
	t.Helper()
	resp, err := core.AddChunks(&coreapis.AddChunksRequest{
		Payload: &corepb.AddChunksRequest{Unit: unit, Streams: streams},
	}, nil)
	require.NoError(t, err)
	require.Nil(t, resp.Payload)
	require.NotNil(t, resp.ApplicationError)
	return resp.ApplicationError
}

// requireUnknownStream checks that appErr says the request has a stream the unit does not
// know, and names the stream id.
func requireUnknownStream(t *testing.T, appErr *mrpc.Error, id uint64, msgAndArgs ...any) {
	t.Helper()
	require.NotNil(t, appErr, msgAndArgs...)
	require.Equal(t, mrpc.InvalidRequest, appErr.Code, msgAndArgs...)
	require.Equal(t, "unknown_stream", errContext(appErr, "reason"), msgAndArgs...)
	require.Equal(t, strconv.FormatUint(id, 10), errContext(appErr, "id"), msgAndArgs...)
}

// selectPage runs one SelectChunks request and returns its response.
func selectPage(t *testing.T, core coreapis.CowboyIndexerCoreApi, req *corepb.SelectChunksRequest) *corepb.SelectChunksResponse {
	t.Helper()
	resp, err := core.SelectChunks(&coreapis.SelectChunksRequest{Payload: req}, nil)
	require.NoError(t, err)
	require.Nil(t, resp.ApplicationError, "%v", resp.ApplicationError)
	return resp.Payload
}

// selectChunks returns the streams with the chunks that overlap [start, end]: all pages of
// the answer, with the default limit, concatenated.
func selectChunks(t *testing.T, core coreapis.CowboyIndexerCoreApi, unit *corepb.UnitRef, start int64, end int64, matchers ...*corepb.Matcher) []*corepb.SelectedStream {
	t.Helper()
	var streams []*corepb.SelectedStream
	var cursor []byte
	for pages := 0; ; pages++ {
		require.Less(t, pages, 1000, "the cursor never ends")
		page := selectPage(t, core, &corepb.SelectChunksRequest{
			Unit: unit, Matchers: matchers, StartNs: start, EndNs: end, Cursor: cursor,
		})
		streams = append(streams, page.Streams...)
		if len(page.NextCursor) == 0 {
			return streams
		}
		cursor = page.NextCursor
	}
}

// selectedIDs returns the IDs of the streams that match and have a chunk at all, in the
// order of the answer.
func selectedIDs(t *testing.T, core coreapis.CowboyIndexerCoreApi, unit *corepb.UnitRef, matchers ...*corepb.Matcher) []uint64 {
	t.Helper()
	return idsOf(selectChunks(t, core, unit, math.MinInt64, math.MaxInt64, matchers...))
}

// idsOf returns the stream IDs of a selection.
func idsOf(streams []*corepb.SelectedStream) []uint64 {
	var out []uint64
	for _, s := range streams {
		out = append(out, s.Id)
	}
	return out
}

// summarize turns a selection into comparable plain strings, one per stream:
// id|labels|from-through/entries/size/checksum of each chunk.
func summarize(streams []*corepb.SelectedStream) []string {
	out := make([]string, len(streams))
	for i, s := range streams {
		var chunks []string
		for _, c := range s.Chunks {
			chunks = append(chunks, fmt.Sprintf("%d-%d/%d/%d/%d", c.From, c.Through, c.Entries, c.Size, c.Checksum))
		}
		out[i] = fmt.Sprintf("%d|%s|%s", s.Id, s.Labels, strings.Join(chunks, " "))
	}
	return out
}

func errContext(e *mrpc.Error, key string) string {
	for _, c := range e.Context {
		if c.Key == key {
			return c.Value
		}
	}
	return ""
}

func eq(name string, value string) *corepb.Matcher {
	return &corepb.Matcher{Name: name, Type: corepb.MatchType_MATCH_TYPE_EQUAL, Value: value}
}

func neq(name string, value string) *corepb.Matcher {
	return &corepb.Matcher{Name: name, Type: corepb.MatchType_MATCH_TYPE_NOT_EQUAL, Value: value}
}

func re(name string, value string) *corepb.Matcher {
	return &corepb.Matcher{Name: name, Type: corepb.MatchType_MATCH_TYPE_REGEXP, Value: value}
}

func nre(name string, value string) *corepb.Matcher {
	return &corepb.Matcher{Name: name, Type: corepb.MatchType_MATCH_TYPE_NOT_REGEXP, Value: value}
}
