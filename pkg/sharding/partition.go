package sharding

import (
	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/utils"

	"github.com/spiridonov/cowboy/pkg/ids"
)

// The partitions of the IdService (DESIGN.md 5.3, D28). A tenant's streams are divided among P partitions, P a power of two that
// follows from the tenant's active-stream limit; a stream is in the partition given by the low bits of its ID, which is a function of its
// labels, so every party finds the same partition for a stream. A request to the IdService names one partition and is routed by a hash of
// (tenant, partition): a point, not a range, so a split of a physical shard never divides a partition. Each partition enforces its share
// of the tenant's limit on a counter of its own.
const (
	// DefaultPartitionStreams is the number of active streams one partition is for: a tenant of up to this many streams is one partition and
	// has an exact limit.
	DefaultPartitionStreams = 100_000
	// MaxPartitions is the most partitions a tenant has.
	MaxPartitions = 4096
	// PartitionSlackPercent is how much more than its even share of the limit a partition of a tenant of several partitions admits: the
	// streams are spread by hash, so the busiest partition holds a little more than the average, and the slack keeps it from refusing
	// a tenant that is below its limit. A tenant is then admitted up to this much above its limit (5.3).
	PartitionSlackPercent = 1
)

// ValidPartitions says whether n is a number of partitions a tenant may have: a power of two from 1 to MaxPartitions.
func ValidPartitions(n int) bool { return n >= 1 && n <= MaxPartitions && n&(n-1) == 0 }

// Partitions is the number of partitions of a tenant whose active-stream limit is limit, with partitionStreams active streams to a
// partition (zero means DefaultPartitionStreams): the smallest power of two that holds the limit, from 1 to MaxPartitions. A tenant
// with no limit (zero or less) is one partition.
func Partitions(limit, partitionStreams int) int {
	if limit <= 0 {
		return 1
	}
	if partitionStreams <= 0 {
		partitionStreams = DefaultPartitionStreams
	}
	p := 1
	for p < MaxPartitions && int64(p)*int64(partitionStreams) < int64(limit) {
		p <<= 1
	}
	return p
}

// PartitionOf is the partition of a stream of a tenant that has this many partitions (a power of two): the low bits of its ID. A displaced
// stream (4.2) is in the partition of its home slot, since its slots differ only in bits 32 to 34 and a tenant has at most 4,096 partitions.
func PartitionOf(id ids.StreamID, partitions int) uint32 {
	return uint32(uint64(id) & uint64(max(partitions, 1)-1))
}

// ByPartition is the IdService shard key of a partition of a tenant: a hash of the two.
func ByPartition(tenant string, partition uint32) cluster.ShardKey {
	return utils.GetShardKey(utils.ConcatBytes(tenant, partition))
}

// PartitionQuota is the most active streams one partition of a tenant admits, the tenant having this limit and these partitions. A tenant
// of one partition has its limit, exactly. A tenant of several has its even share and PartitionSlackPercent more, rounded up. A tenant with
// no limit (zero or less) has no quota (zero).
func PartitionQuota(limit, partitions int) int {
	if limit <= 0 {
		return 0
	}
	if partitions <= 1 {
		return limit
	}
	l, p := int64(limit), int64(partitions)
	return int((l*(100+PartitionSlackPercent) + 100*p - 1) / (100 * p))
}
