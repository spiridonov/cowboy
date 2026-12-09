// Package sharding holds the functions that decide where things live: which Ingester
// shard owns a stream, which Indexer shard owns a unit, which Indexer bucket a stream
// falls in, and which staging-object group a shard key falls in. They are routing
// functions only and are part of the data layout: the same input must give the same
// output forever, and the golden tests pin them.
package sharding

import (
	"strings"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/utils"

	"github.com/spiridonov/cowboy/pkg/ids"
)

// The key bucket bits of a staging object: a key bucket is the top `bits` bits of a shard key, so a
// staging object is a sequence of frames, one per non-empty bucket, and a key range aligned to a bucket
// is a contiguous byte range. The bits are a property of each object (DESIGN.md 4.4): more bits refine
// every bucket exactly, and objects written with different bits live side by side.
const (
	// DefaultKeyBucketBits is the bits of the objects a Distributor writes unless it is told otherwise.
	DefaultKeyBucketBits = 10
	// MinKeyBucketBits and MaxKeyBucketBits bound the bits of an object. The minimum is the width of the
	// pending index of the StagingService (PendingBlockBits); the maximum is what the u16 bucket of the
	// object format holds.
	MinKeyBucketBits = 6
	MaxKeyBucketBits = 16
	// PendingBlockBits is the number of top key bits that the StagingService's pending index is by: 64
	// blocks of the key space.
	PendingBlockBits = 6
)

// ValidKeyBucketBits says whether bits is a number of bucket bits an object may have.
func ValidKeyBucketBits(bits int) bool { return bits >= MinKeyBucketBits && bits <= MaxKeyBucketBits }

// ByTenant is the 32-bit hash of a tenant name.
func ByTenant(tenant string) uint32 {
	return uint32(utils.GetShardKey([]byte(tenant)))
}

// ByStream is the Ingester shard key of a stream. keyBits is the width of the tenant's
// slice of the keyspace (32 means the whole keyspace): the tenant owns an aligned slice
// of 2^keyBits keys and the stream picks a key inside it from the low 32 bits of its
// ID. The Indexer bucket uses the top bits of the ID, so the two are independent.
func ByStream(tenant string, id ids.StreamID, keyBits int) cluster.ShardKey {
	if keyBits >= 32 {
		return cluster.ShardKey(uint32(id))
	}
	mask := uint32(1)<<uint(keyBits) - 1
	return cluster.ShardKey(ByTenant(tenant)&^mask | uint32(id)&mask)
}

// Bucket is the Indexer bucket of a stream: the top log2(buckets) bits of its ID.
// buckets must be a power of two.
func Bucket(id ids.StreamID, buckets int) int {
	if buckets <= 1 {
		return 0
	}
	bits := 0
	for 1<<uint(bits) < buckets {
		bits++
	}
	return int(uint64(id) >> uint(64-bits))
}

// ByUnit is the Indexer shard key of a (tenant, window, bucket) unit.
func ByUnit(tenant string, window int64, bucket int) cluster.ShardKey {
	return utils.GetShardKey(utils.ConcatBytes(tenant, window, int64(bucket)))
}

// RouteOf is the route of a staging object path: the part of it that picks the StagingService shard. For
// staging/<route>/<n>.cpb it is <route>: the second of the "/"-separated elements of a path that has at
// least three of them. Any other path is its own route.
func RouteOf(path string) string {
	first := strings.IndexByte(path, '/')
	if first < 0 {
		return path
	}
	rest := path[first+1:]
	second := strings.IndexByte(rest, '/')
	if second < 0 {
		return path
	}
	return rest[:second]
}

// ByObject is the StagingService shard key of a staging object: the hash of its route (RouteOf), whatever the
// rest of the path. RegisterObjects is routed by it, a StagingService shard owns the objects whose key falls in
// its range, and every party that knows a path knows its shard. The objects of one route are on one shard.
func ByObject(path string) cluster.ShardKey {
	return utils.GetShardKey([]byte(RouteOf(path)))
}

// KeyBucket is the staging object bucket of a shard key, for an object with this many bucket bits.
func KeyBucket(k cluster.ShardKey, bits int) uint16 { return uint16(uint32(k) >> (32 - uint(bits))) }

// BucketKeys is the range of shard keys of a bucket, both ends included, for an object with this many bucket bits.
func BucketKeys(bucket uint16, bits int) (lo, hi uint32) {
	shift := 32 - uint(bits)
	lo = uint32(bucket) << shift
	return lo, lo | (uint32(1)<<shift - 1)
}

// PendingBlock is the block of the StagingService's pending index that a shard key falls in.
func PendingBlock(k uint32) uint8 { return uint8(k >> (32 - PendingBlockBits)) }
