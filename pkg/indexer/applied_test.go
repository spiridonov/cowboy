package indexer

import (
	"testing"

	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/evrblk/monstera/store"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

// appliedIndex is what the core says it has applied, which Monstera reads when the replica starts.
func appliedIndex(t *testing.T, c *Core) uint64 {
	t.Helper()
	v, err := c.AppliedIndex()
	require.NoError(t, err)
	return v
}

// Every update commits the log index of its entry together with its rows (DESIGN.md 9.8): a restart then skips the entries
// Raft replays into a core that already holds them. An update that opens its transaction on the raw store, and so records
// nothing, is what this test finds.
func TestCore_EveryUpdateRecordsItsLogIndex(t *testing.T) {
	c := newIndexerCore(t)
	require.EqualValues(t, 0, appliedIndex(t, c), "a core that has applied nothing")
	unit := unitRef("t", 1)

	updates := []struct {
		name string
		do   func(index uint64) *mrpc.Error
	}{
		{"AddStreams", func(i uint64) *mrpc.Error {
			r, err := c.AddStreams(&coreapis.AddStreamsRequest{Index: i, Payload: &corepb.AddStreamsRequest{
				Unit: unit, Streams: []*corepb.StreamDef{streamDef(1, map[string]string{"a": "b"})}}}, nil)
			require.NoError(t, err)
			return r.ApplicationError
		}},
		{"AddChunks", func(i uint64) *mrpc.Error {
			r, err := c.AddChunks(&coreapis.AddChunksRequest{Index: i, Payload: &corepb.AddChunksRequest{
				Unit: unit, Streams: []*corepb.StreamChunks{streamChunks(1, chunkRef(0, 1, 1))}}}, nil)
			require.NoError(t, err)
			return r.ApplicationError
		}},
		{"AddUnits", func(i uint64) *mrpc.Error {
			r, err := c.AddUnits(&coreapis.AddUnitsRequest{Index: i, Payload: &corepb.AddUnitsRequest{Units: []*corepb.UnitBatch{
				{Unit: unitRef("u", 1), Streams: []*corepb.StreamDef{streamDef(2, map[string]string{"a": "b"})}, Chunks: []*corepb.StreamChunks{streamChunks(2, chunkRef(0, 1, 1))}}}}}, nil)
			require.NoError(t, err)
			return r.ApplicationError
		}},
	}
	index := uint64(100)
	for _, u := range updates {
		index += 7 // the log has entries of other kinds in it too: the indexes are not consecutive
		require.Nil(t, u.do(index), u.name)
		require.EqualValues(t, index, appliedIndex(t, c), "%s records the index of its entry", u.name)
	}
}

// A request the core rejects changes nothing, and neither does the index move: replaying it changes nothing either.
func TestCore_ARejectedUpdateRecordsNoIndex(t *testing.T) {
	unit := unitRef("t", 1)
	c := newIndexerCoreWithBounds(t, 0x00000000, 0xffffffff)
	r, err := c.AddStreams(&coreapis.AddStreamsRequest{Index: 5, Payload: &corepb.AddStreamsRequest{
		Unit: unit, Streams: []*corepb.StreamDef{streamDef(1, map[string]string{"a": "b"})}}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	require.EqualValues(t, 5, appliedIndex(t, c))

	elsewhere := newIndexerCoreWithBounds(t, cluster.ShardKey(unit.Key+1), 0xffffffff) // a shard that does not hold the unit
	r, err = elsewhere.AddStreams(&coreapis.AddStreamsRequest{Index: 9, Payload: &corepb.AddStreamsRequest{
		Unit: unit, Streams: []*corepb.StreamDef{streamDef(1, map[string]string{"a": "b"})}}}, nil)
	require.NoError(t, err)
	require.Equal(t, "range_mismatch", errContext(r.ApplicationError, "reason"))
	require.EqualValues(t, 0, appliedIndex(t, elsewhere), "a rejected update is not applied")
}

// The index is on the disk with the rows: a core opened again on the same store, as after a restart, reports it, and the
// replicas of one store keep an index each.
func TestCore_TheAppliedIndexSurvivesAReopen(t *testing.T) {
	db, err := store.NewBadgerInMemoryStore()
	require.NoError(t, err)
	t.Cleanup(db.Close)
	prefix := []byte{0x1d, 0x36, 0x00, 0x00}

	c := NewCore(db, prefix, 0x00000000, 0xffffffff)
	_, err = c.AddStreams(&coreapis.AddStreamsRequest{Index: 42, Payload: &corepb.AddStreamsRequest{
		Unit: unitRef("t", 1), Streams: []*corepb.StreamDef{streamDef(1, map[string]string{"a": "b"})}}}, nil)
	require.NoError(t, err)

	again := NewCore(db, prefix, 0x00000000, 0xffffffff)
	require.EqualValues(t, 42, appliedIndex(t, again))

	other := NewCore(db, []byte{0x1d, 0x36, 0x00, 0x09}, 0x00000000, 0xffffffff)
	require.EqualValues(t, 0, appliedIndex(t, other), "a replica's index is its own")
}
