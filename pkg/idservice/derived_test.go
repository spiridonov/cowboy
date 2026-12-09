package idservice

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
)

func resolveDerived(t *testing.T, c *Core, tenant string, now int64, labels ...string) []*corepb.StreamRegResult {
	t.Helper()
	r, err := c.ResolveStreams(&coreapis.ResolveStreamsRequest{Now: now, Payload: &corepb.ResolveStreamsRequest{Tenant: tenant, Streams: regs(labels...), Derived: true}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return r.Payload.Results
}

func shardLabels(base, i int) string {
	return fmt.Sprintf(`{n="%d", %s="%d"}`, base, ids.StreamShardLabel, i)
}

// The shards of a hot stream are made by an Ingester, not sent by a client, and they are not what a tenant's limit is for: they are stored, with
// their IDs and labels, and never counted, and a limit that is used up does not refuse them.
func TestDerivedStreamsAreStoredAndNeverCounted(t *testing.T) {
	c := newCore(t, Config{MaxStreamsPerTenant: 1})
	require.Equal(t, []corepb.StreamStatus{created}, statuses(resolve(t, c, "t", t0, lab(1))))
	require.Equal(t, []corepb.StreamStatus{limited}, statuses(resolve(t, c, "t", t0, lab(2))), "the limit is used up")
	require.Equal(t, 1, activeCount(t, c, "t"))

	res := resolveDerived(t, c, "t", t0, shardLabels(1, 0), shardLabels(1, 1), shardLabels(1, 2))
	require.Equal(t, []corepb.StreamStatus{created, created, created}, statuses(res), "created though the limit is used up")
	require.Equal(t, 1, activeCount(t, c, "t"), "and not counted")
	for i, r := range res {
		s := row(t, c, "t", r.Id)
		require.NotNil(t, s)
		require.Equal(t, shardLabels(1, i), s.Labels)
		require.True(t, s.Inactive, "stored as a stream that is not active, which is what is not counted")
		require.Equal(t, []string{shardLabels(1, i)}, getStreams(t, c, "t", &corepb.StreamRef{Id: r.Id}), "and its labels resolve")
	}

	again := resolveDerived(t, c, "t", t0+sec, shardLabels(1, 0), shardLabels(1, 1))
	require.Equal(t, []corepb.StreamStatus{exists, exists}, statuses(again))
	require.Equal(t, resultIDs(res)[:2], resultIDs(again), "the same IDs")
	require.Equal(t, t0+sec, row(t, c, "t", again[0].Id).LastSeen, "seen again, which keeps it from the eviction")
	require.True(t, row(t, c, "t", again[0].Id).Inactive, "and still not counted")
	require.Equal(t, 1, activeCount(t, c, "t"))
}

// A stream that is not a shard is no derived stream: the flag cannot be used to get round the limit.
func TestDerivedStreamsMustHaveTheShardLabel(t *testing.T) {
	c := newCore(t, Config{MaxStreamsPerTenant: 1})
	require.Equal(t, []corepb.StreamStatus{invalid}, statuses(resolveDerived(t, c, "t", t0, lab(1))))
	require.Equal(t, 0, rowCount(t, c))
	require.Equal(t, []corepb.StreamStatus{invalid}, statuses(resolveDerived(t, c, "t", t0, `not labels`)))
}

// A stream with the label that a client sends is a stream of the client's, counted as any other, and a derived one is not made a counted one
// by being found by it.
func TestAStreamOfAClientWithTheShardLabelIsCounted(t *testing.T) {
	c := newCore(t, Config{MaxStreamsPerTenant: 1})
	require.Equal(t, []corepb.StreamStatus{created}, statuses(resolve(t, c, "t", t0, shardLabels(7, 3))))
	require.Equal(t, 1, activeCount(t, c, "t"))
	require.Equal(t, []corepb.StreamStatus{limited}, statuses(resolve(t, c, "t", t0, shardLabels(8, 3))))
}
