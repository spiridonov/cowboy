package cowboy

import (
	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/idservice"
	"github.com/spiridonov/cowboy/pkg/indexer"
	"github.com/spiridonov/cowboy/pkg/ingester"
	"github.com/spiridonov/cowboy/pkg/nodestore"
	"github.com/spiridonov/cowboy/pkg/stagingservice"
	"github.com/spiridonov/cowboy/pkg/topology"
)

// The cores run behind the generated validating wrapper, which runs each request's Validate()
// as the clustered adapters do.

func (c *Config) idServiceCore(s *nodestore.Store, replicaID string, lo, hi cluster.ShardKey) coreapis.CowboyIdServiceCoreApi {
	return coreapis.NewCowboyIdServiceValidatingCore(idservice.NewCore(s.DB, s.Prefix(replicaID), lo, hi,
		idservice.Config{MaxStreamsPerTenant: c.MaxStreamsPerTenant, TenantLimits: c.TenantLimits, PartitionStreams: c.PartitionStreams}))
}

func (c *Config) stagingServiceCore(s *nodestore.Store, replicaID string, lo, hi cluster.ShardKey) coreapis.CowboyStagingServiceCoreApi {
	return coreapis.NewCowboyStagingServiceValidatingCore(stagingservice.NewCore(s.DB, s.Prefix(replicaID), lo, hi))
}

// ingesterCore builds the core of one Ingester replica and the worker that runs next to it. The worker keeps this replica's
// copy of the lines the shard downloads and answers the core's recent reads from it, so the replica can serve a Querier on
// its own. The replica is returned too: its leader's parts are the shard worker of the core (IngesterLeaderWorker).
func (c *Config) ingesterCore(s *nodestore.Store, shardID, replicaID string, lo, hi cluster.ShardKey) (coreapis.CowboyIngesterCoreApi, *replica) {
	core := ingester.NewCore(s.DB, s.Prefix(replicaID), lo, hi)
	r := c.Workers().add(topology.Shard{ID: shardID, Lower: lo, Upper: hi}, replicaID)
	core.Attach(r)
	return coreapis.NewCowboyIngesterValidatingCore(core), r
}

func (c *Config) indexerCore(s *nodestore.Store, replicaID string, lo, hi cluster.ShardKey) coreapis.CowboyIndexerCoreApi {
	return coreapis.NewCowboyIndexerValidatingCore(indexer.NewCore(s.DB, s.Prefix(replicaID), lo, hi))
}

// ApplicationDescriptors returns the cores of a Monstera node over its store. The cores
// keep their data in Badger, so a restarted replica keeps it. Raft replays the log from the
// last snapshot into them, and Monstera skips the entries at or below the index each core
// recorded with its last update (ApplicationCore.AppliedIndex, DESIGN.md 9.8).
func (c *Config) ApplicationDescriptors(s *nodestore.Store) monstera.ApplicationCoreDescriptors {
	return monstera.ApplicationCoreDescriptors{
		IdServiceApp: {
			CoreType: monstera.CoreTypePersistedExclusive,
			CoreFactoryFunc: func(shard *cluster.Shard, replica *cluster.Replica) monstera.ApplicationCore {
				return coreapis.NewCowboyIdServiceCoreAdapter(
					replica.NodeId, shard.Id, replica.Id, shard.LowerKey(), shard.UpperKey(),
					c.idServiceCore(s, replica.Id, shard.LowerKey(), shard.UpperKey()))
			},
		},
		StagingServiceApp: {
			CoreType: monstera.CoreTypePersistedExclusive,
			CoreFactoryFunc: func(shard *cluster.Shard, replica *cluster.Replica) monstera.ApplicationCore {
				return coreapis.NewCowboyStagingServiceCoreAdapter(
					replica.NodeId, shard.Id, replica.Id, shard.LowerKey(), shard.UpperKey(),
					c.stagingServiceCore(s, replica.Id, shard.LowerKey(), shard.UpperKey()))
			},
		},
		IngesterApp: {
			CoreType: monstera.CoreTypePersistedExclusive,
			CoreFactoryFunc: func(shard *cluster.Shard, replica *cluster.Replica) monstera.ApplicationCore {
				core, r := c.ingesterCore(s, shard.Id, replica.Id, shard.LowerKey(), shard.UpperKey())
				return coreapis.NewCowboyIngesterCoreAdapter(
					replica.NodeId, shard.Id, replica.Id, shard.LowerKey(), shard.UpperKey(), core,
					coreapis.WithCowboyIngesterShardWorker(IngesterLeaderWorker, r.leaderWorker),
					coreapis.WithCowboyIngesterShardWorker(IngesterReplicaWorker, r.replicaWorker, monstera.OnEveryReplica()))
			},
		},
		IndexerApp: {
			CoreType: monstera.CoreTypePersistedExclusive,
			CoreFactoryFunc: func(shard *cluster.Shard, replica *cluster.Replica) monstera.ApplicationCore {
				return coreapis.NewCowboyIndexerCoreAdapter(
					replica.NodeId, shard.Id, replica.Id, shard.LowerKey(), shard.UpperKey(),
					c.indexerCore(s, replica.Id, shard.LowerKey(), shard.UpperKey()))
			},
		},
	}
}
