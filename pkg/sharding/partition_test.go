package sharding

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/ids"
)

// Golden values: a partition of a tenant must always be routed to the same key, or the streams of the IdService would be looked up where
// they are not.
func TestPartitionGolden(t *testing.T) {
	require.EqualValues(t, 0x26549b33, ByPartition("tenant-a", 0))
	require.EqualValues(t, 0xba3f26a1, ByPartition("tenant-a", 1))
	require.EqualValues(t, 0x554bcbd8, ByPartition("tenant-b", 0))
	require.EqualValues(t, 0x08059c9f, ByPartition("tenant-a", 511))
}

func TestPartitionsFollowTheLimit(t *testing.T) {
	for _, tc := range []struct {
		limit, per, want int
	}{
		{0, 0, 1},                              // no limit
		{5_000, 0, 1},                          // the default tenant
		{100_000, 0, 1},                        // up to a partition's worth is one partition: its limit is exact
		{100_001, 0, 2},                        // one more is two
		{200_000, 0, 2},                        //
		{200_001, 0, 4},                        //
		{50_000_000, 0, 512},                   // 500 partitions of 100k, to the next power of two
		{1 << 40, 0, MaxPartitions},            // never more than the most
		{40, 10, 4},                            // a smaller partition, for a test
		{41, 10, 8},                            //
		{1, 10, 1},                             //
		{5_000_000, 100_000, 64},               // an explicit target is the default
		{5_000_000, 1_000_000, 8},              //
		{-1, 0, 1},                             // a limit below zero is none
		{100_000, -5, 1},                       // and a target below zero is the default
		{int(^uint(0) >> 1), 1, MaxPartitions}, // no overflow at the largest limit
	} {
		got := Partitions(tc.limit, tc.per)
		require.Equal(t, tc.want, got, "limit %d, %d to a partition", tc.limit, tc.per)
		require.True(t, ValidPartitions(got))
	}
	for _, n := range []int{0, -1, 3, 6, 4097, 8192} {
		require.False(t, ValidPartitions(n), n)
	}
	for _, n := range []int{1, 2, 4, 64, MaxPartitions} {
		require.True(t, ValidPartitions(n), n)
	}
}

// A partition admits its even share and a little more. The shares add up to the limit and at most the slack and a stream per partition
// more, so the limit holds to within the slack (DESIGN.md 5.3).
func TestPartitionQuotaIsTheEvenShareAndTheSlack(t *testing.T) {
	require.Equal(t, 5_000, PartitionQuota(5_000, 1), "one partition has its limit, exactly")
	require.Equal(t, 100_000, PartitionQuota(100_000, 1))
	require.Equal(t, 0, PartitionQuota(0, 8), "no limit, no quota")
	require.Equal(t, 0, PartitionQuota(-3, 1))
	require.Equal(t, 98_633, PartitionQuota(50_000_000, 512), "ceil(1.01 x 50M / 512)")
	require.Equal(t, 11, PartitionQuota(40, 4))
	require.Equal(t, 50_501, PartitionQuota(100_001, 2))

	for _, limit := range []int{100_001, 150_000, 1_000_000, 50_000_000, 400_000_000} {
		p := Partitions(limit, 0)
		q := PartitionQuota(limit, p)
		total := q * p
		require.GreaterOrEqual(t, total, limit, "limit %d: the quotas hold the limit", limit)
		require.LessOrEqual(t, total, limit+limit*PartitionSlackPercent/100+p, "limit %d: and not more than the slack and a stream per partition", limit)
	}
}

func TestPartitionOfIsTheLowBitsOfTheID(t *testing.T) {
	require.EqualValues(t, 0, PartitionOf(0xdeadbeef, 1), "one partition")
	require.EqualValues(t, 0, PartitionOf(0xdeadbeef, 0), "zero is one")
	require.EqualValues(t, 0xf, PartitionOf(0xdeadbeef, 16))
	require.EqualValues(t, 0xeef, PartitionOf(0xdeadbeef, MaxPartitions))
	require.EqualValues(t, 3, PartitionOf(ids.StreamID(0xffff_ffff_ffff_fffb), 8))

	// the eight slots of a collision chain differ only in bits 32 to 34, so they are in one partition (4.2)
	for _, home := range []ids.StreamID{0x0123456789abcdef, 0xfedcba9876543210, 42} {
		for _, p := range []int{1, 2, 64, MaxPartitions} {
			for i := uint64(0); i < 8; i++ {
				require.Equal(t, PartitionOf(home, p), PartitionOf(home^ids.StreamID(i<<32), p), "home %x, slot %d, %d partitions", uint64(home), i, p)
			}
		}
	}
}

// The partitions are points in the keyspace, so many tenants of one partition spread over the shards, and so do the partitions of one
// large tenant, whatever the number of shards is.
func TestPartitionsSpreadOverTheShards(t *testing.T) {
	const shards = 8
	span := uint64(1) << 32 / shards
	count := func(add func(add func(key uint32))) []int {
		got := make([]int, shards)
		add(func(key uint32) { got[uint64(key)/span]++ })
		return got
	}
	between := func(got []int, lo, hi int, what string) {
		for s, n := range got {
			require.GreaterOrEqual(t, n, lo, "%s: shard %d has %v", what, s, got)
			require.LessOrEqual(t, n, hi, "%s: shard %d has %v", what, s, got)
		}
	}
	between(count(func(add func(uint32)) {
		for i := 0; i < 2000; i++ {
			add(uint32(ByPartition(fmt.Sprintf("tenant-%d", i), 0)))
		}
	}), 200, 300, "2000 tenants of one partition (250 each on average)")
	between(count(func(add func(uint32)) {
		for p := uint32(0); p < 512; p++ {
			add(uint32(ByPartition("one-large-tenant", p)))
		}
	}), 40, 90, "512 partitions of one tenant (64 each on average)")
	// and the tenant's partitions are not in the places of another's
	require.NotEqual(t, ByPartition("tenant-a", 0), ByPartition("tenant-b", 0))
	require.NotEqual(t, ByPartition("tenant-a", 0), ByPartition("tenant-a", 1))
}
