package corepb

import (
	"github.com/evrblk/monstera/cluster"

	"github.com/spiridonov/cowboy/pkg/sharding"
)

// ShardKey of a request is a routing key only: the caller computed it with the
// functions in pkg/sharding and put it in the request, so the routing logic lives in
// one place. Monstera routes the request to the shard whose range contains it.

// ---- IdService: sharded by tenant partition (DESIGN.md 5.3, D28). A request that names one partition of one tenant is routed by the hash of the
// two (sharding.ByPartition), a point in the keyspace, so a split of a physical shard divides no partition. TouchStreams and EvictStreams name
// their shard (monstera.yaml: sharded false): a Distributor groups its reports by the shard that holds each stream's partition, and the collector
// walks the shards.

func (r *LookupStreamsRequest) ShardKey() cluster.ShardKey {
	return sharding.ByPartition(r.Tenant, r.Partition)
}
func (r *ResolveStreamsRequest) ShardKey() cluster.ShardKey {
	return sharding.ByPartition(r.Tenant, r.Partition)
}
func (r *GetStreamsRequest) ShardKey() cluster.ShardKey {
	return sharding.ByPartition(r.Tenant, r.Partition)
}

// ---- StagingService: sharded by the hash of the route of the object path (sharding.ByObject). RegisterObjects
// is the only method routed by key; the others name their shard (monstera.yaml: sharded false), and the
// workers fan out over the shards the client lists and group their marks by the shard of each path.

// ShardKey of a batch is the key of its first path: all the paths of a valid batch have the same route, and so the same key.
// An empty batch, which the validator refuses, has key 0.
func (r *RegisterObjectsRequest) ShardKey() cluster.ShardKey {
	if len(r.Objects) == 0 {
		return 0
	}
	return sharding.ByObject(r.Objects[0].GetPath())
}

// ---- Indexer: routed by the unit's key.

func (r *KnownStreamsRequest) ShardKey() cluster.ShardKey { return cluster.ShardKey(r.Unit.GetKey()) }
func (r *AddStreamsRequest) ShardKey() cluster.ShardKey   { return cluster.ShardKey(r.Unit.GetKey()) }
func (r *AddChunksRequest) ShardKey() cluster.ShardKey    { return cluster.ShardKey(r.Unit.GetKey()) }
func (r *SelectChunksRequest) ShardKey() cluster.ShardKey { return cluster.ShardKey(r.Unit.GetKey()) }
