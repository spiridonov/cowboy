// Package cowboy wires the components into a running system in one process. There are
// two modes with the same Distributor, Querier, workers and HTTP API on top:
//
//   - nonclustered: Monstera's nonclustered stubs run the cores in-process, with real
//     shard routing but no Raft. This is single-node mode.
//   - clustered: several real Monstera nodes run in this process, replicate the cores
//     with Raft over an in-memory transport, and a monstera.Client talks to them, as in
//     Grackle's debug-cluster. The shard layout is read live from the client.
//
// Four Monstera applications make up the system: the IdService (stream IDs), the
// StagingService (the index of staging objects), the Ingester and the Indexer.
package cowboy

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"path/filepath"
	"time"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/distributor"
	"github.com/spiridonov/cowboy/pkg/limits"
	"github.com/spiridonov/cowboy/pkg/lokiquery"
	"github.com/spiridonov/cowboy/pkg/nodestore"
	"github.com/spiridonov/cowboy/pkg/objstore"
	"github.com/spiridonov/cowboy/pkg/server/loki"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/topology"
	"github.com/spiridonov/cowboy/pkg/workers"
)

// Application names, as registered in the Monstera cluster config.
const (
	IdServiceApp      = topology.IdServiceApp
	StagingServiceApp = "CowboyStagingService"
	IngesterApp       = "CowboyIngester"
	IndexerApp        = "CowboyIndexer"
)

// Config configures the system.
type Config struct {
	// DataDir holds the object store (when Bucket is nil) and the cores' Badger store. With
	// no DataDir the cores run on an in-memory store, which needs a Bucket.
	DataDir string
	// Bucket overrides the object store.
	Bucket objstore.Bucket
	// ObjectDir is the directory of the object store when Bucket is nil; it defaults to DataDir/objects. Processes that share
	// the object store (the gateway and the nodes) must name the same one.
	ObjectDir string
	// ObjectNoSync: the object store that is a directory does not fsync an object before it is renamed into place (objstore.FS.NoSync), as a
	// bucket does not make a client wait for a disk. For a dev cluster, so that the writes of its stand-in for a bucket are not counted with the
	// volumes of the nodes.
	ObjectNoSync bool

	IngesterShards int // power of two, at most 4096, default 4
	IndexerShards  int // power of two, default 2
	// StagingShards is the number of StagingService shards, a power of two (DESIGN.md 5.4). Zero means 2, the prototype default,
	// so that every run exercises the fan-out of the workers over the shards; one is valid. It is used where the shards are
	// created (the nonclustered system, the in-process cluster); a gateway and a node read the layout from the cluster config.
	StagingShards int
	// IdServiceShards is the number of IdService shards, a power of two (DESIGN.md 5.3). Zero means 2, the prototype default, so that every
	// run exercises the routing by partition; one is valid. Like StagingShards it is used where the shards are created (the nonclustered
	// system, the in-process cluster); a gateway and a node read the layout from the cluster config.
	IdServiceShards int

	// MaxStreamsPerTenant is the active-stream limit L of a tenant that has none of its own (0 = unlimited).
	MaxStreamsPerTenant int
	// TenantLimits are the limits of the tenants that have one of their own (0 = unlimited). A tenant with a limit above PartitionStreams has
	// several IdService partitions (5.3), so a tenant larger than the default needs one. The limits are the same in every process of a
	// cluster: the Distributors and the workers compute the partitions of a tenant from them, and a core refuses a request that assumes another count.
	TenantLimits map[string]int
	// PartitionStreams is the active streams one IdService partition is for; zero means sharding.DefaultPartitionStreams (100k).
	PartitionStreams int

	// Distributor is the template of the Distributor: the clients and the bucket are filled in. Its BucketBits is the bits of the
	// key buckets of the staging objects it writes (DESIGN.md 4.4); zero means the default, and a value outside 6 to 16 is refused.
	Distributor distributor.Config
	// Worker is the template of the worker of every Ingester replica: the shard, the clients, the directory and the bucket are
	// filled in.
	Worker    workers.IngesterWorkerConfig
	StagingGC workers.StagingGCConfig // the client, the StagingService layout and the bucket are filled in
	IdGC      workers.IdServiceGCConfig

	Logger *slog.Logger

	// Query is the configuration of the query side (Loki's); nil means Loki's defaults (lokiquery.DefaultConfig).
	Query *lokiquery.Config

	// replicaWorkers hosts the worker of every Ingester replica in this process; copies of the Config share it
	replicaWorkers *ReplicaWorkers
}

// Prepare fills in the defaults and checks the configuration. The constructors do it themselves; a process that only hosts cores
// calls it before it asks for the cores or the workers.
func (c *Config) Prepare() error { return c.defaults() }

// Workers returns the workers of the Ingester replicas this process hosts. A process that hosts Ingester cores binds them to
// the clients of the cluster and starts them (ReplicaWorkers).
func (c *Config) Workers() *ReplicaWorkers {
	if c.replicaWorkers == nil {
		c.replicaWorkers = newReplicaWorkers(*c)
	}
	return c.replicaWorkers
}

// DefaultStagingShards is the number of StagingService shards when a Config does not say: two, so that the workers' fan-out over
// the shards is exercised in every run of the prototype.
const DefaultStagingShards = 2

// MaxStagingShards is the most StagingService shards a Config accepts.
const MaxStagingShards = 4096

// DefaultIdServiceShards is the number of IdService shards when a Config does not say: two, so that the routing of the requests by
// partition, and the collector's walk over the shards, are exercised in every run of the prototype.
const DefaultIdServiceShards = 2

// MaxIdServiceShards is the most IdService shards a Config accepts.
const MaxIdServiceShards = 4096

// limits are the stream limits of the configuration, which the cores, the Distributor and the workers share.
func (c *Config) limits() limits.Limits {
	return limits.Limits{Default: c.MaxStreamsPerTenant, Tenants: c.TenantLimits, PartitionStreams: c.PartitionStreams}
}

// DefaultEvictAfter is how long a stream may go unseen before the IdService forgets it: two
// days, much longer than the 12 h that data may wait unflushed, so a stream's labels are
// still there when the flush needs them. A deployment that lets data wait unflushed for longer
// than that gets the flush age plus the touch granularity and an hour instead.
const DefaultEvictAfter = 48 * time.Hour

// DefaultActiveAfter is how long a stream counts as active, against its tenant's limit, after it
// was last seen: two hours. Past that it stays stored, with its ID and labels, until
// DefaultEvictAfter, and counts again if it comes back and the tenant has room.
const DefaultActiveAfter = 2 * time.Hour

func (c *Config) defaults() error {
	if c.IngesterShards == 0 {
		c.IngesterShards = 4
	}
	if c.IndexerShards == 0 {
		c.IndexerShards = 2
	}
	if c.StagingShards == 0 {
		c.StagingShards = DefaultStagingShards
	}
	if n := c.StagingShards; n < 1 || n > MaxStagingShards || n&(n-1) != 0 {
		return fmt.Errorf("cowboy: the number of StagingService shards must be a power of two from 1 to %d, got %d", MaxStagingShards, n)
	}
	if c.IdServiceShards == 0 {
		c.IdServiceShards = DefaultIdServiceShards
	}
	if n := c.IdServiceShards; n < 1 || n > MaxIdServiceShards || n&(n-1) != 0 {
		return fmt.Errorf("cowboy: the number of IdService shards must be a power of two from 1 to %d, got %d", MaxIdServiceShards, n)
	}
	if err := c.limits().Validate(); err != nil {
		return fmt.Errorf("cowboy: %w", err)
	}
	if bits := c.Distributor.BucketBits; bits != 0 && !sharding.ValidKeyBucketBits(bits) {
		return fmt.Errorf("cowboy: the key bucket bits must be from %d to %d, got %d", sharding.MinKeyBucketBits, sharding.MaxKeyBucketBits, bits)
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Bucket == nil {
		if c.DataDir == "" && c.ObjectDir == "" {
			return fmt.Errorf("cowboy: one of DataDir, ObjectDir and Bucket is required")
		}
		dir := c.ObjectDir
		if dir == "" {
			dir = filepath.Join(c.DataDir, "objects")
		}
		b, err := objstore.NewFS(dir)
		if err != nil {
			return err
		}
		b.NoSync = c.ObjectNoSync
		c.Bucket = b
	}

	// A stream's labels must stay resolvable until its data is flushed, because the flush
	// needs them (DESIGN.md 5.3). Data can sit unflushed for FlushMaxAge (at most
	// 12 h in the intended deployment), and the IdService learns of activity with the
	// Distributor's touch granularity of delay. Streams are evicted much later than that
	// (DefaultEvictAfter), so the check is a guard against a bad setting, not a tight bound.
	flushAge := c.Worker.FlushMaxAge
	if flushAge == 0 {
		flushAge = 2 * time.Hour
	}
	gran := c.Distributor.TouchGranularity
	if gran == 0 {
		gran = distributor.DefaultTouchGranularity
	}
	touchEvery := c.Distributor.TouchInterval
	if touchEvery == 0 {
		touchEvery = time.Minute
	}
	cacheTTL := c.Distributor.CacheIdleTTL
	if cacheTTL == 0 {
		cacheTTL = time.Hour
	}
	if c.IdGC.EvictAfter == 0 {
		// two days, or a bit more than the flush age if someone keeps unflushed data longer than that
		c.IdGC.EvictAfter = max(DefaultEvictAfter, flushAge+gran+time.Hour)
	}
	if c.IdGC.ActiveAfter == 0 {
		c.IdGC.ActiveAfter = DefaultActiveAfter
	}
	if c.IdGC.ActiveAfter > c.IdGC.EvictAfter {
		return fmt.Errorf("cowboy: streams stop counting as active after %s but are evicted after %s; they would be evicted while still counted", c.IdGC.ActiveAfter, c.IdGC.EvictAfter)
	}
	if c.IdGC.EvictAfter < flushAge+gran {
		return fmt.Errorf("cowboy: streams are evicted after %s but data can stay unflushed for %s (plus %s of touch delay); the labels would be gone at flush time",
			c.IdGC.EvictAfter, flushAge, gran)
	}
	// A Distributor caches a stream for CacheIdleTTL after its last push, and the IdService last heard of it up to the touch granularity
	// plus the touch interval before that push. The cache must not outlive the IdService's counting of the stream (the active window,
	// which is not after the eviction time), or the Distributor would go on pushing a stream the IdService has stopped counting
	// without a limit check.
	if late := cacheTTL + gran + touchEvery; late >= c.IdGC.ActiveAfter {
		return fmt.Errorf("cowboy: the distributor cache keeps a stream for %s after its last push (touch granularity %s, touch interval %s), "+
			"which is not shorter than the %s after which a stream stops counting as active", cacheTTL, gran, touchEvery, c.IdGC.ActiveAfter)
	}
	c.Workers()
	return nil
}

// System is a running instance.
type System struct {
	Bucket        objstore.Bucket
	Layout        topology.Layout // the Ingester layout
	StagingLayout topology.Layout // the StagingService layout
	IdLayout      topology.Layout // the IdService layout
	IdService     coreapis.IdServiceClientApi
	Staging       coreapis.StagingServiceClientApi
	Ingester      coreapis.IngesterClientApi
	Indexer       coreapis.IndexerClientApi
	StagingGC     *workers.StagingGC
	IdGC          *workers.IdServiceGC
	Distributor   *distributor.Distributor
	// Query is the query side: Loki's query frontend and querier over the Indexer, the bucket and the Ingesters.
	Query   *lokiquery.Engine
	Handler http.Handler
	// Cluster is set in clustered mode.
	Cluster *Cluster

	cfg    Config
	stores []*nodestore.Store
	// replicas are the workers of the Ingester replicas that run in this process: all of them in the single-node and
	// in-process cluster modes, none in a gateway
	replicas *ReplicaWorkers
	// ingesterStub is the nonclustered stub of the Ingester in single-node mode: it runs the shard workers, which the nodes of a
	// cluster run themselves
	ingesterStub *coreapis.IngesterNonclusteredStub
}

// clients are the four application clients and the layouts of the three applications that are walked or routed by shard: the Ingester
// (the Querier's recent reads), the StagingService (the workers' poll, reports and collection) and the IdService (the Distributors'
// touches and the collector).
type clients struct {
	id        coreapis.IdServiceClientApi
	staging   coreapis.StagingServiceClientApi
	ing       coreapis.IngesterClientApi
	idx       coreapis.IndexerClientApi
	ingLayout topology.Layout
	stgLayout topology.Layout
	idLayout  topology.Layout
}

// NewNonclustered builds the single-node system over Monstera's nonclustered stubs.
func NewNonclustered(cfg Config) (*System, error) {
	if err := cfg.defaults(); err != nil {
		return nil, err
	}
	dir := ""
	if cfg.DataDir != "" {
		dir = filepath.Join(cfg.DataDir, "cores")
	}
	ns, err := nodestore.Open(dir)
	if err != nil {
		return nil, err
	}
	// The stub tells the core factory each shard's ID and range as it builds the shards,
	// so the layout is captured from there instead of recomputed.
	var ingLayout, stgLayout, idLayout, idxLayout topology.Capture
	idsvc := coreapis.NewIdServiceNonclusteredStub(cfg.IdServiceShards, &coreapis.IdServiceNonclusteredApplicationCoresFactory{
		CowboyIdServiceCoreFactoryFunc: func(id string, lo, hi cluster.ShardKey) coreapis.CowboyIdServiceCoreApi {
			idLayout.Add(id, lo, hi)
			return cfg.idServiceCore(ns, id, lo, hi)
		},
	}, cfg.Logger)
	stg := coreapis.NewStagingServiceNonclusteredStub(cfg.StagingShards, &coreapis.StagingServiceNonclusteredApplicationCoresFactory{
		CowboyStagingServiceCoreFactoryFunc: func(id string, lo, hi cluster.ShardKey) coreapis.CowboyStagingServiceCoreApi {
			stgLayout.Add(id, lo, hi)
			return cfg.stagingServiceCore(ns, id, lo, hi)
		},
	}, cfg.Logger)
	ing := coreapis.NewIngesterNonclusteredStub(cfg.IngesterShards, &coreapis.IngesterNonclusteredApplicationCoresFactory{
		CowboyIngesterCoreFactoryFunc: func(id string, lo, hi cluster.ShardKey) coreapis.CowboyIngesterCoreApi {
			ingLayout.Add(id, lo, hi)
			core, _ := cfg.ingesterCore(ns, id, id, lo, hi)
			return core
		},
		// the one replica of each shard leads it: the stub runs the shard worker from its Start
		CowboyIngesterWorkers: cfg.Workers().shardWorkers(),
	}, cfg.Logger)
	idx := coreapis.NewIndexerNonclusteredStub(cfg.IndexerShards, &coreapis.IndexerNonclusteredApplicationCoresFactory{
		CowboyIndexerCoreFactoryFunc: func(id string, lo, hi cluster.ShardKey) coreapis.CowboyIndexerCoreApi {
			idxLayout.Add(id, lo, hi)
			return cfg.indexerCore(ns, id, lo, hi)
		},
	}, cfg.Logger)
	sys, err := assemble(cfg, clients{id: idsvc, staging: stg, ing: ing, idx: idx, ingLayout: &ingLayout, stgLayout: &stgLayout, idLayout: &idLayout}, nil)
	if err != nil {
		ns.Close()
		return nil, err
	}
	sys.stores = []*nodestore.Store{ns}
	sys.ingesterStub = ing
	sys.replicas = cfg.Workers()
	sys.replicas.Bind(WorkerClients{IdService: idsvc, Staging: stg, StagingLayout: &stgLayout, Ingester: ing, Indexer: idx, IndexerLayout: &idxLayout})
	return sys, nil
}

// NewGateway builds the system on a monstera.Client, which follows the cluster config
// of a running cluster: the gateway process of a real deployment, and the in-process
// cluster of the tests. The shard layouts are read from the client every time they are
// needed.
func NewGateway(cfg Config, client *monstera.Client) (*System, error) {
	if err := cfg.defaults(); err != nil {
		return nil, err
	}
	return assemble(cfg, clients{
		id: coreapis.NewIdServiceMonsteraStub(client), staging: coreapis.NewStagingServiceMonsteraStub(client),
		ing: coreapis.NewIngesterMonsteraStub(client), idx: coreapis.NewIndexerMonsteraStub(client),
		ingLayout: topology.ClientLayout{Client: client, App: IngesterApp},
		stgLayout: topology.ClientLayout{Client: client, App: StagingServiceApp},
		idLayout:  topology.ClientLayout{Client: client, App: IdServiceApp},
	}, nil)
}

// assemble builds the parts that do not depend on the mode.
func assemble(cfg Config, c clients, cl *Cluster) (*System, error) {
	dc := cfg.Distributor
	dc.IdService, dc.Staging, dc.Bucket, dc.Logger = c.id, c.staging, cfg.Bucket, cfg.Logger
	dc.Limits, dc.IdLayout = cfg.limits(), c.idLayout

	sg := cfg.StagingGC
	sg.Staging, sg.StagingLayout, sg.Bucket, sg.Logger = c.staging, c.stgLayout, cfg.Bucket, cfg.Logger
	ig := cfg.IdGC
	ig.IdService, ig.IdLayout, ig.Logger = c.id, c.idLayout, cfg.Logger

	dist, err := distributor.New(dc)
	if err != nil {
		return nil, err
	}
	s := &System{
		Bucket: cfg.Bucket, Layout: c.ingLayout, StagingLayout: c.stgLayout, IdLayout: c.idLayout, IdService: c.id, Staging: c.staging,
		Ingester: c.ing, Indexer: c.idx, Cluster: cl, cfg: cfg,
		StagingGC: workers.NewStagingGC(sg), IdGC: workers.NewIdServiceGC(ig), Distributor: dist,
	}
	qc := lokiquery.DefaultConfig()
	if cfg.Query != nil {
		qc = *cfg.Query
	}
	s.Query, err = lokiquery.NewEngine(qc, cfg.Bucket, c.idx, lokiquery.NewRecent(c.ing, c.ingLayout), lokiquery.GoKitLogger(cfg.Logger), nil)
	if err != nil {
		return nil, fmt.Errorf("cowboy: query: %w", err)
	}
	s.Handler = loki.NewServer(s.Distributor, s.Query.Handler()).Routes()
	return s, nil
}

// Start runs the workers of the replicas this process hosts, if any, and the collectors. In single-node mode it also starts the
// shard workers of the Ingester, the leader's parts of the replica workers.
func (s *System) Start(ctx context.Context) error {
	if s.replicas != nil {
		s.replicas.Start(ctx)
	}
	if s.ingesterStub != nil {
		s.ingesterStub.Start()
	}
	s.StagingGC.Start(ctx)
	s.IdGC.Start(ctx)
	return nil
}

// Stop flushes the Distributor, stops the workers and, in clustered mode, the cluster.
func (s *System) Stop() {
	s.Query.Stop()
	s.Distributor.Close()
	s.StagingGC.Stop()
	s.IdGC.Stop()
	if s.ingesterStub != nil {
		s.ingesterStub.Stop()
	}
	if s.replicas != nil {
		s.replicas.Stop()
	}
	if s.Cluster != nil {
		s.Cluster.Stop()
	}
	for _, ns := range s.stores {
		ns.Close()
	}
}

// Workers returns the Ingester workers that run in this process, one per replica.
func (s *System) Workers() []*workers.IngesterWorker {
	if s.replicas == nil {
		return nil
	}
	return s.replicas.Workers()
}

// FlushNow makes every worker of this process tick, sync and flush until nothing is left, and waits for it (ReplicaWorkers.FlushAll).
func (s *System) FlushNow(ctx context.Context) error {
	if s.replicas == nil {
		return nil
	}
	return s.replicas.FlushAll(ctx)
}
