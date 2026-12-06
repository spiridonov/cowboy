package indexer

import (
	"testing"

	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

func addUnits(t *testing.T, core coreapis.CowboyIndexerCoreApi, batches ...*corepb.UnitBatch) (*corepb.AddUnitsResponse, *mrpc.Error) {
	t.Helper()
	r, err := core.AddUnits(&coreapis.AddUnitsRequest{Payload: &corepb.AddUnitsRequest{Units: batches}}, nil)
	require.NoError(t, err)
	return r.Payload, r.ApplicationError
}

func batch(unit *corepb.UnitRef, streams []*corepb.StreamDef, chunks ...*corepb.StreamChunks) *corepb.UnitBatch {
	return &corepb.UnitBatch{Unit: unit, Streams: streams, Chunks: chunks}
}

// What AddUnits does to the core is what AddStreams and AddChunks for each unit, in the order of the units, do: the same rows.
func TestCore_AddUnitsIsAddStreamsAndAddChunksForEachUnit(t *testing.T) {
	a, b := streamDef(1, map[string]string{"app": "a"}), streamDef(2, map[string]string{"app": "b"})
	c := streamDef(3, map[string]string{"app": "c", "env": "prod"})
	u1, u2, u3 := unitRef("t1", 1), unitRef("t1", 2), unitRef("t2", 1)
	batches := []*corepb.UnitBatch{
		batch(u1, []*corepb.StreamDef{a, b}, streamChunks(1, chunkRef(0, 10, 1), chunkRef(11, 20, 2)), streamChunks(2, chunkRef(5, 15, 3))),
		batch(u2, []*corepb.StreamDef{b, c}, streamChunks(3, chunkRef(100, 110, 4))),
		batch(u3, nil), // a unit that has nothing in this batch: nothing to do for it
		batch(u1, []*corepb.StreamDef{a, c}, streamChunks(3, chunkRef(30, 40, 5)), streamChunks(1, chunkRef(0, 10, 1))), // the same unit again: a is known, one chunk is
	}

	one := newIndexerCore(t)
	for _, bt := range batches {
		if len(bt.Streams) > 0 {
			addStreams(t, one, bt.Unit, bt.Streams...)
		}
		if len(bt.Chunks) > 0 {
			addChunksTo(t, one, bt.Unit, bt.Chunks...)
		}
	}
	many := newIndexerCore(t)
	resp, appErr := addUnits(t, many, batches...)
	require.Nil(t, appErr)
	require.EqualValues(t, 5, resp.StreamsAdded, "a and b in u1, b and c in u2, and c in u1")
	require.EqualValues(t, 5, resp.ChunksAdded, "the repeated chunk is not new")
	require.Equal(t, dumpRows(t, one, true), dumpRows(t, many, true), "the same rows")
	require.Equal(t, selectedIDs(t, one, u1, eq("app", "c")), selectedIDs(t, many, u1, eq("app", "c")))
}

// A request that has one bad part writes nothing of the others.
func TestCore_AddUnitsIsAllOrNothing(t *testing.T) {
	a := streamDef(1, map[string]string{"app": "a"})
	good := batch(unitRef("t", 1), []*corepb.StreamDef{a}, streamChunks(1, chunkRef(0, 10, 1)))

	for name, bad := range map[string]*corepb.UnitBatch{
		"labels that do not parse":      batch(unitRef("t", 2), []*corepb.StreamDef{{Id: 9, Labels: "app=nope"}}),
		"a chunk of an unknown stream":  batch(unitRef("t", 3), nil, streamChunks(77, chunkRef(0, 1, 1))),
		"a chunk of a unit that is not": batch(unitRef("nobody", 3), nil, streamChunks(1, chunkRef(0, 1, 1))),
		"a bad chunk":                   batch(unitRef("t", 4), []*corepb.StreamDef{a}, streamChunks(1, &corepb.ChunkRef{From: 5, Through: 1, Entries: 1, Size: 1})),
		"no unit":                       {Streams: []*corepb.StreamDef{a}},
	} {
		core := newIndexerCore(t)
		before := dumpRows(t, core, false)
		_, appErr := addUnits(t, core, good, bad)
		require.NotNil(t, appErr, name)
		require.Equal(t, before, dumpRows(t, core, false), "%s: nothing of the good unit is there", name)
	}
	core := newIndexerCore(t)
	_, appErr := addUnits(t, core, batch(unitRef("t", 3), nil, streamChunks(77, chunkRef(0, 1, 1))))
	require.NotNil(t, appErr)
	require.Equal(t, "unknown_stream", errContext(appErr, "reason"), "the caller can tell, and send the streams with the chunks")
}

// A unit that is not this shard's is refused, like every other request that names one.
func TestCore_AddUnitsRefusesAUnitOfAnotherShard(t *testing.T) {
	u := unitRef("t", 1)
	key := cluster.ShardKey(u.Key)
	lo := newIndexerCoreWithBounds(t, 0, key-1)
	hi := newIndexerCoreWithBounds(t, key, full)
	b := batch(u, []*corepb.StreamDef{streamDef(1, map[string]string{"a": "b"})}, streamChunks(1, chunkRef(0, 1, 1)))
	_, appErr := addUnits(t, lo, b)
	require.NotNil(t, appErr)
	require.Equal(t, "range_mismatch", errContext(appErr, "reason"))
	resp, appErr := addUnits(t, hi, b)
	require.Nil(t, appErr)
	require.EqualValues(t, 1, resp.ChunksAdded)

	// two units of different shards in one request are refused whole
	var other *corepb.UnitRef
	for w := int64(2); ; w++ {
		if o := unitRef("t", w); cluster.ShardKey(o.Key) < key {
			other = o
			break
		}
	}
	core := newIndexerCoreWithBounds(t, key, full)
	before := dumpRows(t, core, false)
	_, appErr = addUnits(t, core, batch(unitRef("t", 1), []*corepb.StreamDef{streamDef(1, map[string]string{"a": "b"})}), batch(other, []*corepb.StreamDef{streamDef(2, map[string]string{"a": "b"})}))
	require.NotNil(t, appErr)
	require.Equal(t, before, dumpRows(t, core, false))
	_ = sharding.ByUnit
}

func TestCore_AddUnitsValidates(t *testing.T) {
	require.Error(t, (&corepb.AddUnitsRequest{}).Validate())
	require.Error(t, (&corepb.AddUnitsRequest{Units: []*corepb.UnitBatch{nil}}).Validate())
	require.Error(t, (&corepb.AddUnitsRequest{Units: []*corepb.UnitBatch{{Unit: unitRef("t", 1)}}}).Validate(), "a unit with nothing in it")
	require.Error(t, (&corepb.AddUnitsRequest{Units: []*corepb.UnitBatch{{Unit: unitRef("", 1), Streams: []*corepb.StreamDef{streamDef(1, map[string]string{"a": "b"})}}}}).Validate())
	require.NoError(t, (&corepb.AddUnitsRequest{Units: []*corepb.UnitBatch{{Unit: unitRef("t", 1), Streams: []*corepb.StreamDef{streamDef(1, map[string]string{"a": "b"})}}}}).Validate())
}
