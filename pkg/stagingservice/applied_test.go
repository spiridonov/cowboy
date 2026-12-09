package stagingservice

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
		{"RegisterObjects", func(i uint64) *mrpc.Error {
			r, err := c.RegisterObjects(&coreapis.RegisterObjectsRequest{Now: t0, Index: i, Payload: &corepb.RegisterObjectsRequest{
				Objects: []*corepb.ObjectRegistration{synthetic(10, 0, 1023).request("a")}}}, nil)
			require.NoError(t, err)
			return r.ApplicationError
		}},
		{"ReportSlices", func(i uint64) *mrpc.Error {
			r, err := c.ReportSlices(&coreapis.ReportSlicesRequest{Now: t0 + 1, Index: i, Payload: &corepb.ReportSlicesRequest{
				Flushed: []*corepb.SliceMark{mark("a", 0, 0xffffffff)}}}, nil)
			require.NoError(t, err)
			return r.ApplicationError
		}},
		{"DropObjects", func(i uint64) *mrpc.Error {
			r, err := c.DropObjects(&coreapis.DropObjectsRequest{Now: t0 + 2, Index: i, Payload: &corepb.DropObjectsRequest{Paths: []string{"a"}}}, nil)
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
	low := newCoreWithBounds(t, lowHalfLo, lowHalfHi)
	r, err := low.RegisterObjects(&coreapis.RegisterObjectsRequest{Now: t0, Index: 5, Payload: &corepb.RegisterObjectsRequest{
		Objects: []*corepb.ObjectRegistration{synthetic(10, 1).request(pathIn(t, "p", lowHalfLo, lowHalfHi))}}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	require.EqualValues(t, 5, appliedIndex(t, low))

	r, err = low.RegisterObjects(&coreapis.RegisterObjectsRequest{Now: t0, Index: 9, Payload: &corepb.RegisterObjectsRequest{
		Objects: []*corepb.ObjectRegistration{synthetic(10, 1).request(pathIn(t, "p", highHalfLo, highHalfHi))}}}, nil)
	require.NoError(t, err)
	require.Equal(t, "range_mismatch", errReason(r.ApplicationError))
	require.EqualValues(t, 5, appliedIndex(t, low), "a rejected update is not applied")
}

// The index is on the disk with the rows: a core opened again on the same store, as after a restart, reports it, and the
// replicas of one store keep an index each.
func TestCore_TheAppliedIndexSurvivesAReopen(t *testing.T) {
	db := newStore(t)
	c := newCoreOn(t, db, replicaPrefix, 0x00000000, full)
	_, err := c.RegisterObjects(&coreapis.RegisterObjectsRequest{Now: t0, Index: 42, Payload: &corepb.RegisterObjectsRequest{
		Objects: []*corepb.ObjectRegistration{synthetic(10, 1).request("a")}}}, nil)
	require.NoError(t, err)

	again := newCoreOn(t, db, replicaPrefix, 0x00000000, full)
	require.EqualValues(t, 42, appliedIndex(t, again))

	other := newCoreOn(t, db, []byte{0x1d, 0x36, 0x00, 0x09}, 0x00000000, full)
	require.EqualValues(t, 0, appliedIndex(t, other), "a replica's index is its own")
}
