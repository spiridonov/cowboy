package idservice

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
	c := newCore(t, Config{})
	require.EqualValues(t, 0, appliedIndex(t, c), "a core that has applied nothing")

	created := resolve(t, c, "t", 10, `{a="1"}`)
	require.Len(t, created, 1)
	require.EqualValues(t, 0, appliedIndex(t, c), "the helpers send the requests of a core that is driven without Raft (index 0), which record nothing")

	updates := []struct {
		name string
		do   func(index uint64) *mrpc.Error
	}{
		{"ResolveStreams", func(i uint64) *mrpc.Error {
			r, err := c.ResolveStreams(&coreapis.ResolveStreamsRequest{Now: 20, Index: i, Payload: &corepb.ResolveStreamsRequest{
				Tenant: "t", Streams: regs(`{a="2"}`)}}, nil)
			require.NoError(t, err)
			return r.ApplicationError
		}},
		{"TouchStreams", func(i uint64) *mrpc.Error {
			r, err := c.TouchStreams(&coreapis.TouchStreamsRequest{Now: 30, Index: i, Payload: &corepb.TouchStreamsRequest{
				Streams: []*corepb.TouchedStream{touched("t", created[0].Id, 30)}}}, nil)
			require.NoError(t, err)
			return r.ApplicationError
		}},
		{"EvictStreams", func(i uint64) *mrpc.Error {
			r, err := c.EvictStreams(&coreapis.EvictStreamsRequest{Now: 40, Index: i, Payload: &corepb.EvictStreamsRequest{
				EvictAfterNanos: 1, ActiveAfterNanos: 1, Limit: 10}}, nil)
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

// The index is on the disk with the rows: a core opened again on the same store, as after a restart, reports it, and the
// replicas of one store keep an index each.
func TestCore_TheAppliedIndexSurvivesAReopen(t *testing.T) {
	db := newStore(t)
	c := newCoreOn(t, db, replicaPrefix, 0x00000000, full, Config{})
	_, err := c.ResolveStreams(&coreapis.ResolveStreamsRequest{Now: 10, Index: 42, Payload: &corepb.ResolveStreamsRequest{
		Tenant: "t", Streams: regs(`{a="1"}`)}}, nil)
	require.NoError(t, err)

	again := newCoreOn(t, db, replicaPrefix, 0x00000000, full, Config{})
	require.EqualValues(t, 42, appliedIndex(t, again))

	other := newCoreOn(t, db, []byte{0x1d, 0x36, 0x00, 0x09}, 0x00000000, full, Config{})
	require.EqualValues(t, 0, appliedIndex(t, other), "a replica's index is its own")
}
