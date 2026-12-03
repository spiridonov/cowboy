package workers

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/idservice"
	"github.com/spiridonov/cowboy/pkg/nodestore"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/topology"
)

// idShardsRig is an IdService of four shards, with streams of twelve tenants (one partition each, so each tenant is on the shard that holds
// the key of its partition 0), and the layout of the shards.
type idShardsRig struct {
	ids       coreapis.IdServiceClientApi
	layout    topology.Layout
	tenants   []string
	perTenant int
}

func newIDShardsRig(t *testing.T) *idShardsRig {
	t.Helper()
	ns, err := nodestore.Open("")
	require.NoError(t, err)
	t.Cleanup(ns.Close)
	var layout topology.Capture
	r := &idShardsRig{layout: &layout, perTenant: 3}
	r.ids = coreapis.NewIdServiceNonclusteredStub(4, &coreapis.IdServiceNonclusteredApplicationCoresFactory{
		CowboyIdServiceCoreFactoryFunc: func(id string, lo, hi cluster.ShardKey) coreapis.CowboyIdServiceCoreApi {
			layout.Add(id, lo, hi)
			return coreapis.NewCowboyIdServiceValidatingCore(idservice.NewCore(ns.DB, ns.Prefix(id), lo, hi, idservice.Config{}))
		},
	}, nil)
	for i := 0; i < 12; i++ {
		tenant := fmt.Sprintf("tenant-%d", i)
		r.tenants = append(r.tenants, tenant)
		var regs []*corepb.StreamReg
		for n := 0; n < r.perTenant; n++ {
			regs = append(regs, &corepb.StreamReg{Labels: fmt.Sprintf(`{n="%d"}`, n)})
		}
		resp, err := r.ids.ResolveStreams(context.Background(), &corepb.ResolveStreamsRequest{Tenant: tenant, Streams: regs})
		require.NoError(t, err)
		for _, res := range resp.Results {
			require.Equal(t, corepb.StreamStatus_STREAM_STATUS_CREATED, res.Status)
		}
	}
	return r
}

// stored is how many streams of a tenant the IdService knows, by lookup.
func (r *idShardsRig) stored(t *testing.T, tenant string) int {
	t.Helper()
	var regs []*corepb.StreamReg
	for n := 0; n < r.perTenant; n++ {
		regs = append(regs, &corepb.StreamReg{Labels: fmt.Sprintf(`{n="%d"}`, n)})
	}
	resp, err := r.ids.LookupStreams(context.Background(), &corepb.LookupStreamsRequest{Tenant: tenant, Streams: regs})
	require.NoError(t, err)
	n := 0
	for _, res := range resp.Results {
		if res.Status == corepb.StreamStatus_STREAM_STATUS_EXISTS {
			n++
		}
	}
	return n
}

// shardOf is the ID of the shard that holds a tenant's partition 0.
func (r *idShardsRig) shardOf(t *testing.T, tenant string) string {
	t.Helper()
	shards, err := r.layout.Shards()
	require.NoError(t, err)
	sh, ok := topology.Find(shards, sharding.ByPartition(tenant, 0))
	require.True(t, ok)
	return sh.ID
}

// failingEvict fails EvictStreams for one shard, as a shard that cannot be reached does.
type failingEvict struct {
	coreapis.IdServiceClientApi
	shard string
}

func (f failingEvict) EvictStreams(ctx context.Context, req *corepb.EvictStreamsRequest, shardID string, o ...mrpc.CallOption) (*corepb.EvictStreamsResponse, error) {
	if shardID == f.shard {
		return nil, errors.New("the shard is down")
	}
	return f.IdServiceClientApi.EvictStreams(ctx, req, shardID, o...)
}

// The streams of the tenants are on several shards, and the collector evicts them on every one.
func TestIdServiceGCEvictsOnEveryShard(t *testing.T) {
	r := newIDShardsRig(t)
	on := map[string]int{}
	for _, tenant := range r.tenants {
		on[r.shardOf(t, tenant)]++
		require.Equal(t, r.perTenant, r.stored(t, tenant))
	}
	require.GreaterOrEqual(t, len(on), 3, "twelve tenants on at least three of the four shards: %v", on)

	gc := NewIdServiceGC(IdServiceGCConfig{IdService: r.ids, IdLayout: r.layout, EvictAfter: time.Millisecond, PageSize: 2})
	time.Sleep(10 * time.Millisecond)
	evicted, demoted, err := gc.GCOnceStats(context.Background())
	require.NoError(t, err)
	require.Equal(t, 12*r.perTenant, evicted, "every stream of every tenant, in pages of two on each shard")
	require.Zero(t, demoted, "an evicted stream is not demoted first")
	for _, tenant := range r.tenants {
		require.Zero(t, r.stored(t, tenant), tenant)
	}
}

// A shard that fails does not hold up the others: its error is reported, the streams on the rest are evicted, and the next pass finds the
// failed shard's.
func TestIdServiceGCDoesNotLetAShardThatFailsHoldUpTheOthers(t *testing.T) {
	r := newIDShardsRig(t)
	down := r.shardOf(t, r.tenants[0])
	onDown := 0
	for _, tenant := range r.tenants {
		if r.shardOf(t, tenant) == down {
			onDown++
		}
	}
	require.Positive(t, onDown)
	require.Less(t, onDown, len(r.tenants), "some tenants are on the other shards")

	gc := NewIdServiceGC(IdServiceGCConfig{IdService: failingEvict{r.ids, down}, IdLayout: r.layout, EvictAfter: time.Millisecond})
	time.Sleep(10 * time.Millisecond)
	evicted, _, err := gc.GCOnceStats(context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), down)
	require.Equal(t, (len(r.tenants)-onDown)*r.perTenant, evicted, "the streams of the other shards")
	for _, tenant := range r.tenants {
		want := 0
		if r.shardOf(t, tenant) == down {
			want = r.perTenant
		}
		require.Equal(t, want, r.stored(t, tenant), tenant)
	}

	healed := NewIdServiceGC(IdServiceGCConfig{IdService: r.ids, IdLayout: r.layout, EvictAfter: time.Millisecond})
	n, err := healed.GCOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, onDown*r.perTenant, n)
}
