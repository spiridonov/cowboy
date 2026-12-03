package distributor

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/idservice"
	"github.com/spiridonov/cowboy/pkg/limits"
	"github.com/spiridonov/cowboy/pkg/nodestore"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/topology"
)

// The IdService is sharded by tenant partition (DESIGN.md D28): the Distributor sends one request for each partition of the streams its cache
// does not know, and reports the others to the shard that holds the partition of each.

// partitionedLimits give tenant "big" four partitions of 10 streams (each admits 11) and the others one.
var partitionedLimits = limits.Limits{Default: 5, Tenants: map[string]int{"big": 40}, PartitionStreams: 10}

// newShardedIdService is an IdService of several shards over one store, and the layout of its shards.
func newShardedIdService(t *testing.T, shards int, cfg idservice.Config) (coreapis.IdServiceClientApi, topology.Layout) {
	t.Helper()
	ns, err := nodestore.Open("")
	require.NoError(t, err)
	t.Cleanup(ns.Close)
	var layout topology.Capture
	client := coreapis.NewIdServiceNonclusteredStub(shards, &coreapis.IdServiceNonclusteredApplicationCoresFactory{
		CowboyIdServiceCoreFactoryFunc: func(id string, lo, hi cluster.ShardKey) coreapis.CowboyIdServiceCoreApi {
			layout.Add(id, lo, hi)
			return coreapis.NewCowboyIdServiceValidatingCore(idservice.NewCore(ns.DB, ns.Prefix(id), lo, hi, cfg))
		},
	}, nil)
	return client, &layout
}

// recordingIds records the requests the Distributor sends the IdService.
type recordingIds struct {
	coreapis.IdServiceClientApi

	mu      sync.Mutex
	lookups []*corepb.LookupStreamsRequest
	resolve []*corepb.ResolveStreamsRequest
	touches map[string][]*corepb.TouchStreamsRequest // by the shard it was sent to
}

func (r *recordingIds) LookupStreams(ctx context.Context, req *corepb.LookupStreamsRequest, o ...mrpc.CallOption) (*corepb.LookupStreamsResponse, error) {
	r.mu.Lock()
	r.lookups = append(r.lookups, req)
	r.mu.Unlock()
	return r.IdServiceClientApi.LookupStreams(ctx, req, o...)
}

func (r *recordingIds) ResolveStreams(ctx context.Context, req *corepb.ResolveStreamsRequest, o ...mrpc.CallOption) (*corepb.ResolveStreamsResponse, error) {
	r.mu.Lock()
	r.resolve = append(r.resolve, req)
	r.mu.Unlock()
	return r.IdServiceClientApi.ResolveStreams(ctx, req, o...)
}

func (r *recordingIds) TouchStreams(ctx context.Context, req *corepb.TouchStreamsRequest, shardID string, o ...mrpc.CallOption) (*corepb.TouchStreamsResponse, error) {
	r.mu.Lock()
	if r.touches == nil {
		r.touches = map[string][]*corepb.TouchStreamsRequest{}
	}
	r.touches[shardID] = append(r.touches[shardID], req)
	r.mu.Unlock()
	return r.IdServiceClientApi.TouchStreams(ctx, req, shardID, o...)
}

// partitionedStreams returns the streams of a tenant of four partitions, n to each, as pushed.
func partitionedStreams(n int) []Stream {
	perPartition := map[uint32]int{}
	var out []Stream
	for i := 0; len(out) < 4*n; i++ {
		labels := lbl(i)
		_, canon := ids.Canonical(labels)
		p := sharding.PartitionOf(ids.Hash(canon), 4)
		if perPartition[p] < n {
			perPartition[p]++
			out = append(out, Stream{Labels: labels, Entries: []Entry{{Ts: int64(i + 1), Line: fmt.Sprintf("line %d", i)}}})
		}
	}
	return out
}

func TestTheStreamsOfAMissAreRequestedOnePartitionAtATimeAndReportedToTheShardOfTheirPartition(t *testing.T) {
	inner, layout := newShardedIdService(t, 4, idservice.Config{MaxStreamsPerTenant: partitionedLimits.Default, TenantLimits: partitionedLimits.Tenants, PartitionStreams: partitionedLimits.PartitionStreams})
	rec := &recordingIds{IdServiceClientApi: inner}
	f := newFixture(t, func(c *Config) {
		c.IdService, c.IdLayout, c.Limits = rec, layout, partitionedLimits
		c.TouchGranularity = time.Nanosecond
	})
	ctx := context.Background()

	streams := partitionedStreams(5)
	require.NoError(t, f.d.Push(ctx, "big", streams))

	// one lookup and one resolve for each of the four partitions: all of a request's streams are in the partition it names, and it assumes four
	require.Len(t, rec.lookups, 4)
	require.Len(t, rec.resolve, 4)
	seen := map[uint32]bool{}
	for _, r := range rec.resolve {
		require.EqualValues(t, 4, r.Partitions)
		require.False(t, seen[r.Partition], "partition %d is in one request", r.Partition)
		seen[r.Partition] = true
		require.Len(t, r.Streams, 5)
		for _, s := range r.Streams {
			require.Equal(t, r.Partition, sharding.PartitionOf(ids.Hash(s.Labels), 4), "a stream in the request of partition %d", r.Partition)
		}
	}
	require.Len(t, seen, 4)
	for _, r := range rec.lookups {
		require.EqualValues(t, 4, r.Partitions)
		for _, s := range r.Streams {
			require.Equal(t, r.Partition, sharding.PartitionOf(ids.Hash(s.Labels), 4))
		}
	}

	// the other tenants are one partition: one request, assuming one
	before := len(rec.resolve)
	require.NoError(t, f.d.Push(ctx, "small", []Stream{streams[0], streams[1], streams[2]}))
	require.Len(t, rec.resolve, before+1)
	require.EqualValues(t, 1, max(rec.resolve[before].Partitions, 1))

	// the report goes to the shards that hold the partitions, each only the streams whose partitions it holds. A stream that was created
	// was reported by the resolve: it is due when a later push has moved its last_seen, a granularity on
	f.now.Add(int64(time.Hour))
	require.NoError(t, f.d.Push(ctx, "big", streams))
	require.NoError(t, f.d.Push(ctx, "small", []Stream{streams[0], streams[1], streams[2]}))
	f.d.Touch(ctx)
	shards, err := layout.Shards()
	require.NoError(t, err)
	byID := map[string]topology.Shard{}
	for _, s := range shards {
		byID[s.ID] = s
	}
	wantShards := map[string]bool{}
	for p := uint32(0); p < 4; p++ {
		sh, ok := topology.Find(shards, sharding.ByPartition("big", p))
		require.True(t, ok)
		wantShards[sh.ID] = true
	}
	sh, _ := topology.Find(shards, sharding.ByPartition("small", 0))
	wantShards[sh.ID] = true

	var sent []string
	reported := map[string]int{} // streams of tenant big, by the shard they were sent to
	for shardID, reqs := range rec.touches {
		sent = append(sent, shardID)
		for _, req := range reqs {
			for _, ts := range req.Streams {
				key := sharding.ByPartition(ts.Tenant, sharding.PartitionOf(ids.StreamID(ts.Id), partitionedLimits.Partitions(ts.Tenant)))
				require.True(t, byID[shardID].Contains(key), "stream %d of %q was sent to shard %s, which does not hold its partition", ts.Id, ts.Tenant, shardID)
				if ts.Tenant == "big" {
					reported[shardID]++
				}
			}
		}
	}
	sort.Strings(sent)
	var want []string
	for id := range wantShards {
		want = append(want, id)
	}
	sort.Strings(want)
	require.Equal(t, want, sent, "a shard that holds none of the reported partitions is not asked")
	total := 0
	for _, n := range reported {
		total += n
	}
	require.Equal(t, 20, total, "every stream of the tenant was reported once")
	require.Equal(t, 20, f.d.CacheLen()-3, "and all of them are still known to the IdService, so none was dropped from the cache")
}

// A partition that is at its share refuses a new stream with the limit, and the Distributor leaves nothing behind; the others go on.
func TestAPartitionAtItsShareRefusesTheStreamAndTheOthersGoOn(t *testing.T) {
	inner, layout := newShardedIdService(t, 4, idservice.Config{TenantLimits: partitionedLimits.Tenants, PartitionStreams: partitionedLimits.PartitionStreams})
	f := newFixture(t, func(c *Config) { c.IdService, c.IdLayout, c.Limits = inner, layout, partitionedLimits })
	ctx := context.Background()

	var inPartition0 []Stream
	for i := 0; len(inPartition0) < 12; i++ {
		_, canon := ids.Canonical(lbl(i))
		if sharding.PartitionOf(ids.Hash(canon), 4) == 0 {
			inPartition0 = append(inPartition0, Stream{Labels: lbl(i), Entries: []Entry{{Ts: int64(i + 1), Line: "x"}}})
		}
	}
	require.NoError(t, f.d.Push(ctx, "big", inPartition0[:11]), "a partition takes its share, 11")
	err := f.d.Push(ctx, "big", inPartition0[11:])
	var limit *LimitError
	require.ErrorAs(t, err, &limit, "and refuses the 12th")
	require.Equal(t, "big", limit.Tenant)
	require.NoError(t, f.d.Push(ctx, "big", inPartition0[:1]), "a stream that is registered goes on")

	other := partitionedStreams(3)
	var inOther []Stream
	for _, s := range other {
		_, canon := ids.Canonical(s.Labels)
		if sharding.PartitionOf(ids.Hash(canon), 4) != 0 {
			inOther = append(inOther, s)
		}
	}
	require.NoError(t, f.d.Push(ctx, "big", inOther), "the other partitions are not held back")
}

// A Distributor that is given no layout takes an IdService of one shard as it is, and refuses to guess for several.
func TestWithoutALayoutTheIdServiceIsOneShard(t *testing.T) {
	oneShard, _ := newShardedIdService(t, 1, idservice.Config{})
	one := &spyIds{IdServiceClientApi: oneShard}
	f := newFixture(t, func(c *Config) { c.IdService, c.IdLayout = one, nil; c.TouchGranularity = time.Nanosecond })
	require.NoError(t, f.d.Push(context.Background(), "t", partitionedStreams(1)))
	f.now.Add(int64(time.Hour))
	require.NoError(t, f.d.Push(context.Background(), "t", partitionedStreams(1)))
	f.d.Touch(context.Background())
	require.EqualValues(t, 1, one.touches.Load(), "one shard: the report is sent")

	fourShards, _ := newShardedIdService(t, 4, idservice.Config{})
	several := &spyIds{IdServiceClientApi: fourShards}
	g := newFixture(t, func(c *Config) { c.IdService, c.IdLayout = several, nil; c.TouchGranularity = time.Nanosecond })
	require.NoError(t, g.d.Push(context.Background(), "t", partitionedStreams(1)), "a push needs no layout")
	g.now.Add(int64(time.Hour))
	require.NoError(t, g.d.Push(context.Background(), "t", partitionedStreams(1)))
	g.d.Touch(context.Background()) // logs that it cannot route a report, and reports nothing
	require.EqualValues(t, 0, several.touches.Load())
	require.Equal(t, 4, g.d.CacheLen(), "nothing was forgotten")
}
