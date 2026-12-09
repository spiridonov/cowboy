package cowboy

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/transport/local"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/nodestore"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/topology"
)

// ClusterConfig configures an in-process Monstera cluster.
type ClusterConfig struct {
	Config
	// Nodes is the number of Monstera nodes, default 3.
	Nodes int
	// ReplicationFactor is the replicas per shard, default 3 (at most Nodes).
	ReplicationFactor int
	// BaseDir holds the nodes' data directories; a temporary one is made if empty.
	BaseDir string
	// Zones are the zones of the nodes: node i is in Zones[i % len(Zones)]. Empty means the nodes have no zone. The replicas of a
	// shard must be in different zones, and the cluster is refused if they are not: Monstera labels the nodes with their zones and
	// lets a client prefer its own, but it does not place replicas by them (DESIGN.md, section 9).
	Zones []string
	// ClientZone is the zone of the client of the cluster, the gateway: the reads that any replica can answer, which are the
	// recent reads and the ID lookups, go to the replicas in this zone first (DESIGN.md 9.1).
	ClientZone string
	// RaftStore is where the nodes keep the Raft log of their replicas (the zero value is Monstera's default, a Badger store of the node). The cluster
	// of a test keeps it in memory unless COWBOY_TEST_RAFT_STORE names one (badger-per-node, badger-per-replica, raft-wal) to run the tests on it.
	RaftStore monstera.RaftStoreType
}

// Cluster is a set of Monstera nodes running in this process, as in Grackle's
// debug-cluster: real Raft groups per shard, an in-memory transport between nodes,
// and a Monstera client that tracks the cluster config.
type Cluster struct {
	Config    *cluster.Config
	Nodes     []*monstera.Node
	Transport *local.LocalTransport
	Client    *monstera.Client
	// Stores are the Badger stores of the nodes, in node order.
	Stores []*nodestore.Store

	baseDir string
	ownsDir bool
}

// NewClustered starts an in-process cluster and builds the system on top of a
// monstera.Client. The shard layout comes from the client, so it follows the cluster
// config as it changes.
func NewClustered(cfg ClusterConfig) (*System, error) {
	if err := cfg.Config.defaults(); err != nil {
		return nil, err
	}
	if cfg.Nodes == 0 {
		cfg.Nodes = 3
	}
	if cfg.ReplicationFactor == 0 {
		cfg.ReplicationFactor = min(3, cfg.Nodes)
	}
	cl, err := StartCluster(cfg)
	if err != nil {
		return nil, err
	}
	sys, err := NewGateway(cfg.Config, cl.Client)
	if err != nil {
		cl.Stop()
		return nil, err
	}
	sys.Cluster = cl
	// the nodes are in this process, and so are the workers of their Ingester replicas
	sys.replicas = cfg.Config.Workers()
	sys.replicas.Bind(MonsteraWorkerClients(cl.Client))
	if err := cl.WaitReady(context.Background(), sys); err != nil {
		sys.Stop()
		return nil, err
	}
	return sys, nil
}

// clusterConfig builds the cluster config the way `monstera config add-application`
// does: each application's keyspace is cut into equal shards and each shard gets
// replicas on distinct nodes.
func clusterConfig(cfg ClusterConfig) (*cluster.Config, error) {
	c := cluster.CreateEmptyConfig()
	nodeIDs := make([]string, cfg.Nodes)
	for i := range nodeIDs {
		nodeIDs[i] = fmt.Sprintf("node-%d", i+1)
		// on the local transport a node's address is its id
		if _, err := c.CreateNode(nodeIDs[i], nodeIDs[i]); err != nil {
			return nil, err
		}
		if len(cfg.Zones) > 0 {
			if err := c.SetNodeZone(nodeIDs[i], cfg.Zones[i%len(cfg.Zones)]); err != nil {
				return nil, err
			}
		}
	}
	add := func(app string, shards int) error {
		if shards < 1 || shards&(shards-1) != 0 {
			return fmt.Errorf("%s: shard count must be a power of two, got %d", app, shards)
		}
		if _, err := c.CreateApplication(app, app, int32(cfg.ReplicationFactor)); err != nil {
			return err
		}
		size := int64(cluster.KeyspacePerApplication) / int64(shards)
		for i := 0; i < shards; i++ {
			sh, err := c.CreateShard(app, cluster.ShardKey(int64(i)*size), cluster.ShardKey(int64(i+1)*size-1), "")
			if err != nil {
				return err
			}
			for j := 0; j < cfg.ReplicationFactor; j++ {
				// rotate the replica set so leaders and load spread over the nodes
				if _, err := c.CreateReplica(app, sh.Id, nodeIDs[(i+j)%cfg.Nodes]); err != nil {
					return err
				}
			}
		}
		return nil
	}
	for _, a := range []struct {
		name   string
		shards int
	}{
		{IdServiceApp, cfg.IdServiceShards},
		{StagingServiceApp, cfg.StagingShards},
		{IngesterApp, cfg.IngesterShards},
		{IndexerApp, cfg.IndexerShards},
	} {
		if err := add(a.name, a.shards); err != nil {
			return nil, err
		}
	}
	c.IncrementVersion()
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return c, CheckReplicaZones(c)
}

// CheckReplicaZones says whether every shard of the config has its replicas in different zones, which is what makes a read from the
// zone of the client, and the loss of a zone, safe. Monstera does not check it: a node's zone is only a label to it. Nodes with no
// zone are not compared.
func CheckReplicaZones(c *cluster.Config) error {
	zoneOf := map[string]string{}
	for _, n := range c.ListNodes() {
		zoneOf[n.Id] = n.Zone()
	}
	for _, a := range c.Applications {
		for _, sh := range a.Shards {
			seen := map[string]string{}
			for _, r := range sh.Replicas {
				z := zoneOf[r.NodeId]
				if z == "" {
					continue
				}
				if other, ok := seen[z]; ok {
					return fmt.Errorf("cowboy: shard %s of %s has replicas on nodes %s and %s, both in zone %s: replicas of a shard must be in different zones", sh.Id, a.Name, other, r.NodeId, z)
				}
				seen[z] = r.NodeId
			}
		}
	}
	return nil
}

// StartCluster starts the nodes and the client, without building the system on top.
func StartCluster(cfg ClusterConfig) (*Cluster, error) {
	cc, err := clusterConfig(cfg)
	if err != nil {
		return nil, err
	}
	cl := &Cluster{Config: cc, Transport: local.NewLocalTransport(), baseDir: cfg.BaseDir}
	if cl.baseDir == "" {
		if cl.baseDir, err = os.MkdirTemp("", "cowboy-cluster-"); err != nil {
			return nil, err
		}
		cl.ownsDir = true
	}

	nodeCfg := monstera.DefaultMonsteraNodeConfig
	nodeCfg.RaftStore = monstera.RaftStoreInMemory
	switch os.Getenv("COWBOY_TEST_RAFT_STORE") {
	case "badger-per-node":
		nodeCfg.RaftStore = monstera.RaftStoreBadgerPerNode
	case "badger-per-replica":
		nodeCfg.RaftStore = monstera.RaftStoreBadgerPerReplica
	case "raft-wal":
		nodeCfg.RaftStore = monstera.RaftStoreRaftWal
	}
	if cfg.RaftStore != monstera.RaftStoreBadgerPerNode {
		nodeCfg.RaftStore = cfg.RaftStore
	}
	for i := 0; i < cfg.Nodes; i++ {
		id := fmt.Sprintf("node-%d", i+1)
		dir := filepath.Join(cl.baseDir, id)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			cl.Stop()
			return nil, err
		}
		// persistent cores keep their data in the node's Badger store, in memory here
		ns, err := nodestore.Open("")
		if err != nil {
			cl.Stop()
			return nil, err
		}
		cl.Stores = append(cl.Stores, ns)
		node, err := monstera.NewNode(dir, cfg.Config.ApplicationDescriptors(ns), nodeCfg, cl.Transport)
		if err != nil {
			cl.Stop()
			return nil, fmt.Errorf("node %s: %w", id, err)
		}
		node.Start()
		// a fresh data dir comes up unprovisioned: hand it its id and the cluster config
		if node.NodeState() == monstera.NodeStateUnprovisioned {
			if err := node.Bootstrap(context.Background(), id, cc); err != nil {
				cl.Stop()
				return nil, fmt.Errorf("bootstrap %s: %w", id, err)
			}
		}
		cl.Transport.Register(node)
		cl.Nodes = append(cl.Nodes, node)
	}

	clientCfg := ClientConfig(cfg.ClientZone)
	cl.Client = monstera.NewMonsteraClient(monstera.NewStaticClusterConfigProvider(cc), cl.Transport, clientCfg)
	if err := cl.Client.Start(context.Background()); err != nil {
		cl.Stop()
		return nil, err
	}
	return cl, nil
}

// WaitReady blocks until every shard of the four applications has a leader that answers.
func (c *Cluster) WaitReady(ctx context.Context, sys *System) error {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	each := func(app string, ping func(sh topology.Shard) error) error {
		shards, err := topology.ClientLayout{Client: c.Client, App: app}.Shards()
		if err != nil {
			return err
		}
		for _, sh := range shards {
			if err := until(ctx, func() error { return ping(sh) }); err != nil {
				return fmt.Errorf("%s shard %s never became ready: %w", app, sh.ID, err)
			}
		}
		return nil
	}
	// a shard of the IdService answers for the partitions whose key it holds: ask it about a partition of a tenant whose key is in its range
	if err := each(IdServiceApp, func(sh topology.Shard) error {
		tenant := idServiceProbeTenant(sh)
		_, err := sys.IdService.LookupStreams(ctx, &corepb.LookupStreamsRequest{Tenant: tenant, Streams: []*corepb.StreamReg{{Labels: `{a="b"}`}}})
		return err
	}); err != nil {
		return err
	}
	if err := each(StagingServiceApp, func(sh topology.Shard) error {
		_, err := sys.Staging.ListDeletableObjects(ctx, &corepb.ListDeletableObjectsRequest{Limit: 1}, sh.ID)
		return err
	}); err != nil {
		return err
	}
	if err := each(IngesterApp, func(sh topology.Shard) error {
		_, err := sys.Ingester.ListSlices(ctx, &corepb.ListSlicesRequest{}, sh.ID)
		return err
	}); err != nil {
		return err
	}
	return each(IndexerApp, func(sh topology.Shard) error {
		unit := &corepb.UnitRef{Tenant: "ready", Window: 0, Key: uint32(sh.Lower)}
		_, err := sys.Indexer.KnownStreams(ctx, &corepb.KnownStreamsRequest{Unit: unit})
		return err
	})
}

// idServiceProbeTenant is a tenant whose partition 0 is on the shard, so that a lookup for it reaches the shard.
func idServiceProbeTenant(sh topology.Shard) string {
	for i := 0; ; i++ {
		tenant := fmt.Sprintf("ready-%d", i)
		if sh.Contains(sharding.ByPartition(tenant, 0)) {
			return tenant
		}
	}
}

func until(ctx context.Context, f func() error) error {
	var err error
	for {
		if err = f(); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// Stop stops the client and the nodes and removes a temporary data directory.
func (c *Cluster) Stop() {
	if c.Client != nil {
		c.Client.Stop()
	}
	for _, n := range c.Nodes {
		n.Stop()
	}
	if c.Transport != nil {
		_ = c.Transport.Close()
	}
	for _, ns := range c.Stores {
		ns.Close()
	}
	if c.ownsDir {
		_ = os.RemoveAll(c.baseDir)
	}
}
