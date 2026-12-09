package cowboy

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// The IdService is sharded by tenant partition (DESIGN.md 5.3). A tenant with a limit above PartitionStreams has several partitions, which are
// routed by a hash of (tenant, partition) to the shards, so its streams are registered on several of them; a tenant of one partition is on one.

const (
	idShards             = 4
	widePartitionStreams = 100 // a small partition, so that a test has several without a hundred thousand streams
	wideLimit            = 400 // four partitions of 100, each admitting ceil(1.01 x 400 / 4) = 101
	widePartitions       = 4
	wideQuota            = 101
)

// spreadTenant is a tenant name whose four partitions are on at least three of the four IdService shards. Four shards cut the keyspace in
// four, so the shard of a key is its top two bits; the routing is a function of the name, so the name is found before the system is made.
func spreadTenant() string {
	for i := 0; i < 10000; i++ {
		tenant := fmt.Sprintf("wide-%d", i)
		on := map[uint32]bool{}
		for p := uint32(0); p < widePartitions; p++ {
			on[uint32(sharding.ByPartition(tenant, p))>>30] = true
		}
		if len(on) >= 3 {
			return tenant
		}
	}
	panic("no tenant name spreads its partitions over three shards")
}

// partitionOfStream is the IdService partition of a push stream of the wide tenant.
func partitionOfStream(labels map[string]string) uint32 {
	_, canon := ids.Canonical(labels)
	return sharding.PartitionOf(ids.Hash(canon), widePartitions)
}

// streamsInPartition returns n push streams that are in a partition of the wide tenant, searching from number first.
func streamsInPartition(partition uint32, n int, first int) []pushStream {
	var out []pushStream
	for i := first; len(out) < n; i++ {
		labels := map[string]string{"s": strconv.Itoa(i)}
		if partitionOfStream(labels) == partition {
			out = append(out, pushStream{Stream: labels, Values: [][]string{{ns(int64(i)), fmt.Sprintf("line %d", i)}}})
		}
	}
	return out
}

func runATenantOfSeveralPartitionsWorksAcrossTheIdServiceShards(t *testing.T, mk maker) {
	wide := spreadTenant()
	h := mk(t, func(c *Config) {
		c.IdServiceShards = idShards
		c.TenantLimits = map[string]int{wide: wideLimit}
		c.PartitionStreams = widePartitionStreams
		c.IdGC.ActiveAfter = 30 * time.Millisecond
		// the Distributor's cache and the delay of its reports must fit in the active window (DESIGN.md 5.1)
		c.Distributor.CacheIdleTTL, c.Distributor.TouchGranularity, c.Distributor.TouchInterval = 5*time.Millisecond, 5*time.Millisecond, 5*time.Millisecond
	})
	ctx := context.Background()
	require.Equal(t, widePartitions, h.sys.cfg.limits().Partitions(wide))
	require.Equal(t, 1, h.sys.cfg.limits().Partitions("anyone else"))
	shards, err := h.sys.IdLayout.Shards()
	require.NoError(t, err)
	require.Len(t, shards, idShards)

	// 40 streams are registered in the four partitions, on the shards that hold them, and read back live and from chunks: the Ingester worker
	// fetches their labels from the IdService one partition at a time
	h.mustPush(wide, many(40)...)
	live := h.query(wide, `{app=~".+"}`)
	require.Len(t, live, 40)
	h.flush()
	require.Equal(t, live, h.query(wide, `{app=~".+"}`), "the same after the flush")

	// every partition admits its quota and no more, whatever the others hold
	used := map[uint32]int{}
	for _, s := range many(40) {
		used[partitionOfStream(s.Stream)]++
	}
	room := wideQuota - used[0]
	require.Positive(t, room)
	h.mustPush(wide, streamsInPartition(0, room, 1000)...)
	resp := h.push(wide, streamsInPartition(0, 1, 5000)...)
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.Equal(t, 429, resp.StatusCode, string(b))
	require.Contains(t, string(b), "live stream limit")
	h.mustPush(wide, streamsInPartition(1, 1, 6000)...)      // the other partitions are not held back
	h.mustPush(wide, streamsInPartition(0, 1, 1000)...)      // and a stream of the full partition that is registered keeps working
	h.mustPush("someone", streamsInPartition(0, 1, 7000)...) // another tenant is one partition, with the default (no) limit
	total := 40 + room + 1

	// the collector walks every shard: the streams, which are on several, are all demoted
	time.Sleep(80 * time.Millisecond)
	evicted, demoted, err := h.sys.IdGC.GCOnceStats(ctx)
	require.NoError(t, err)
	require.Zero(t, evicted)
	require.Equal(t, total+1, demoted, "the streams of the wide tenant on every shard, and the other tenant's")
}

func TestATenantOfSeveralPartitionsWorksAcrossTheIdServiceShards(t *testing.T) {
	runATenantOfSeveralPartitionsWorksAcrossTheIdServiceShards(t, newHarness)
}

func TestClusteredATenantOfSeveralPartitionsWorksAcrossTheIdServiceShards(t *testing.T) {
	runATenantOfSeveralPartitionsWorksAcrossTheIdServiceShards(t, newClusteredHarness)
}

func TestTheIdServiceShardsAreAPowerOfTwoAndTwoByDefault(t *testing.T) {
	cfg := configWith(0, 0, 0)
	require.NoError(t, cfg.defaults())
	require.Equal(t, 2, cfg.IdServiceShards)

	for _, n := range []int{-1, 3, 6, MaxIdServiceShards * 2} {
		cfg := configWith(0, 0, 0)
		cfg.IdServiceShards = n
		err := cfg.defaults()
		require.Error(t, err, "IdService shards %d", n)
		require.Contains(t, err.Error(), "IdService shards")
	}
	for _, n := range []int{1, 2, 8, MaxIdServiceShards} {
		cfg := configWith(0, 0, 0)
		cfg.IdServiceShards = n
		require.NoError(t, cfg.defaults(), "IdService shards %d", n)
	}
	for name, mutate := range map[string]func(*Config){
		"a negative default limit":  func(c *Config) { c.MaxStreamsPerTenant = -1 },
		"a negative tenant limit":   func(c *Config) { c.TenantLimits = map[string]int{"a": -5} },
		"a negative partition size": func(c *Config) { c.PartitionStreams = -1 },
	} {
		cfg := configWith(0, 0, 0)
		mutate(&cfg)
		require.Error(t, cfg.defaults(), name)
	}
}
