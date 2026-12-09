package ingester

import (
	"testing"

	mrpc "github.com/evrblk/monstera/rpc"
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
	c := newCore(t)
	require.EqualValues(t, 0, appliedIndex(t, c), "a core that has applied nothing")

	updates := []struct {
		name string
		do   func(index uint64) *mrpc.Error
	}{
		{"AdoptSlices", func(i uint64) *mrpc.Error {
			r, err := c.AdoptSlices(&coreapis.AdoptSlicesRequest{Now: 10, Index: i, Payload: &corepb.AdoptSlicesRequest{
				Slices: []*corepb.StagedSlice{staged(1), staged(2)}}}, nil)
			require.NoError(t, err)
			return r.ApplicationError
		}},
		{"AdvanceStreams", func(i uint64) *mrpc.Error {
			r, err := c.AdvanceStreams(&coreapis.AdvanceStreamsRequest{Now: 11, Index: i, Payload: &corepb.AdvanceStreamsRequest{
				Streams: []*corepb.StreamThrough{thru("t", 1, 1)}}}, nil)
			require.NoError(t, err)
			return r.ApplicationError
		}},
		{"SetStreamShards", func(i uint64) *mrpc.Error {
			r, err := c.SetStreamShards(&coreapis.SetStreamShardsRequest{Now: 11, Index: i, Payload: &corepb.SetStreamShardsRequest{
				Streams: []*corepb.StreamShardCount{shardCount("t", 1, 2)}}}, nil)
			require.NoError(t, err)
			return r.ApplicationError
		}},
		{"FinalizeThrough", func(i uint64) *mrpc.Error {
			r, err := c.FinalizeThrough(&coreapis.FinalizeThroughRequest{Now: 12, Index: i, Payload: &corepb.FinalizeThroughRequest{Seq: 1}}, nil)
			require.NoError(t, err)
			return r.ApplicationError
		}},
		{"AckReports", func(i uint64) *mrpc.Error {
			r, err := c.AckReports(&coreapis.AckReportsRequest{Now: 13, Index: i, Payload: &corepb.AckReportsRequest{Ids: []uint64{1}}}, nil)
			require.NoError(t, err)
			return r.ApplicationError
		}},
		{"RunGC", func(i uint64) *mrpc.Error {
			r, err := c.RunGC(&coreapis.RunGCRequest{Now: 14, Index: i, Payload: &corepb.RunGCRequest{}}, nil)
			require.NoError(t, err)
			return r.ApplicationError
		}},
		{"Tick", func(i uint64) *mrpc.Error {
			r, err := c.Tick(&coreapis.TickRequest{Now: 15, Index: i, Payload: &corepb.TickRequest{}}, nil)
			require.NoError(t, err)
			return r.ApplicationError
		}},
	}
	index := uint64(100)
	for _, u := range updates {
		index += 7 // the log has entries of other shards' kinds in it too: the indexes are not consecutive
		require.Nil(t, u.do(index), u.name)
		require.EqualValues(t, index, appliedIndex(t, c), "%s records the index of its entry", u.name)
	}
}

// A request the core rejects changes nothing, and neither does the index move: replaying it changes nothing either.
func TestCore_ARejectedUpdateRecordsNoIndex(t *testing.T) {
	half := newCoreWithBounds(t, 0x00000000, 0x7fffffff)
	r, err := half.AdoptSlices(&coreapis.AdoptSlicesRequest{Now: 10, Index: 5, Payload: &corepb.AdoptSlicesRequest{
		Slices: []*corepb.StagedSlice{staged(1)}}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	require.EqualValues(t, 5, appliedIndex(t, half))

	r, err = half.AdoptSlices(&coreapis.AdoptSlicesRequest{Now: 11, Index: 9, Payload: &corepb.AdoptSlicesRequest{
		Slices: []*corepb.StagedSlice{stagedKeys(9, 0x90000000, 0x90000001)}}}, nil)
	require.NoError(t, err)
	require.Equal(t, "range_mismatch", errReason(r.ApplicationError))
	require.EqualValues(t, 5, appliedIndex(t, half), "a rejected update is not applied")
}

// The index is on the disk with the rows: a core opened again on the same store, as after a restart, reports it.
func TestCore_TheAppliedIndexSurvivesAReopen(t *testing.T) {
	db := newStore(t)
	c := newCoreOn(t, db, replicaPrefix, 0x00000000, full)
	_, err := c.AdoptSlices(&coreapis.AdoptSlicesRequest{Now: 10, Index: 42, Payload: &corepb.AdoptSlicesRequest{
		Slices: []*corepb.StagedSlice{staged(1)}}}, nil)
	require.NoError(t, err)

	again := newCoreOn(t, db, replicaPrefix, 0x00000000, full)
	require.EqualValues(t, 42, appliedIndex(t, again))

	// the replicas of one store keep an index each
	other := newCoreOn(t, db, []byte{0x1d, 0x36, 0x00, 0x09}, 0x00000000, full)
	require.EqualValues(t, 0, appliedIndex(t, other), "a replica's index is its own")
}
