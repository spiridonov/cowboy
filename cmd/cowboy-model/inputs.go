package main

import "time"

// Inputs describe one cell: what is pushed into it, how many of each component run, and the parameters of the system. Everything
// the model needs that is not here is a constant in constants.go. Edit a profile (or add one) and run again.
//
// Where a field says "prod", the value of the reference profile comes from a large production cell, taken with gcx on
// 2026-11-30 (see workload.go for the queries).
type Inputs struct {
	Name string
	// Calibrate prints how the model compares with the reference cell it was calibrated on (only meaningful for its own profile).
	Calibrate bool

	// ---- Workload

	// IngestBytesPerSec is the average raw bytes of log content per second, what Loki's received-bytes metric reports.
	IngestBytesPerSec float64
	// ActiveStreams is the number of streams of the whole cell seen in the last 2 h.
	ActiveStreams float64
	// Tenants is the number of tenants that push.
	Tenants float64
	// AvgLineBytes overrides the mean line size of the whole cell (the line sizes of the tenant classes are scaled to it). Zero keeps
	// the sizes of the reference cell.
	AvgLineBytes float64
	// DistinctPerWindow overrides the churn of every tenant class: the distinct streams in a 12 h window divided by the active
	// streams (DESIGN.md 8: 3 to 5). Zero keeps the churn of each class of the reference cell, which is 4.3 over the cell (2.6 to 6.2 by class).
	DistinctPerWindow float64
	// PeakFactor is the highest 5-minute rate divided by the average (prod: 1.49). It scales the rate-driven rows in the peak column.
	PeakFactor float64
	// SustainedPeakFactor is the highest rate averaged over FlushMaxAge, divided by the average. Disk and staging bytes follow it,
	// since they hold about FlushMaxAge of data. Zero takes it from the reference cell for that length (1.38 at 2 h,
	// 1.25 at 6 h, 1.14 at 12 h).
	SustainedPeakFactor float64
	// QueriesPerSec is the number of LogQL queries per second the cell serves (prod: 291 instant and 70 range).
	QueriesPerSec float64
	// QueryChunkGetsPerSec is the object-store GETs per second the Queriers issue (prod: 58,000, summed over the querier jobs).
	QueryChunkGetsPerSec float64
	// RecentQueryFraction is the share of queries that reach the unflushed data, and so ask every Ingester shard.
	RecentQueryFraction float64

	// ---- Topology

	Distributors   int
	IngesterShards int // a power of two
	IngesterNodes  int // Monstera nodes that run Ingester replicas
	StagingShards  int // a power of two
	IndexerShards  int
	// IdServiceShards is a power of two. The IdService is sharded by tenant partition (DESIGN.md 5.3), and the model takes the partitions
	// to spread evenly over the shards: what it reports for the IdService is what one shard sees.
	IdServiceShards int
	Replication     int // replicas per shard
	Zones           int // availability zones
	RetentionDays   int // how long chunks are kept

	// ---- Parameters of the system (defaults of the prototype unless a comment says otherwise)

	BucketBits int // key bucket bits of a staging object (4.4): 6 to 16

	DistributorFlushBytes float64 // a staging object is cut at this many raw bytes (DESIGN.md 8 assumes 128 MiB, the default of the prototype's Distributor)
	// ObjectsPerFlush is how many objects a Distributor cuts each buffer into, by key range (a power of two; 0 or 1 is one object), and
	// writes in parallel. Each is smaller, so it is written faster, and an Ingester shard reads only the object or objects that overlap
	// its range, so with at most as many as there are shards the slice GETs do not change. It costs PUTs, registrations and deletes.
	ObjectsPerFlush int
	// DistributorFlushInterval is how long a push may wait in the buffer. It is the biggest part of the ack latency, which must not be
	// more than today's (DESIGN.md 5.1), so it is 250 ms: with a larger one the objects are bigger and fewer, and the ack is slower.
	DistributorFlushInterval time.Duration
	TouchInterval            time.Duration
	TouchGranularity         time.Duration
	CacheIdleTTL             time.Duration

	// ChunkTargetBytes is the size of a chunk that a run is cut at, compressed (DESIGN.md 5.7): the local store measures a run by the chunk it
	// would make, so a stream whose lines compress well has a longer run than one whose lines do not.
	ChunkTargetBytes float64
	FlushMaxAge      time.Duration
	FlushBatch       int // runs a flush cycle takes at most
	// FlushSpread delays the writing of each closed run by up to this long, by a delay taken from the stream ID (not in the design). The
	// lines in a chunk are fixed when the run closes, so the flush stays a function of the replicated state; only when the work is
	// done changes, and the slices are released that much later. Zero writes everything as fast as the Ingester can.
	FlushSpread    time.Duration
	LocalRetain    time.Duration
	SyncInterval   time.Duration
	FlushInterval  time.Duration
	TickInterval   time.Duration
	ReportInterval time.Duration
	GCInterval     time.Duration // the Ingester's RunGC
	StagingGC      time.Duration // the StagingGC collector

	// DeleteBatch is how many staging objects one delete request to the object store carries (StagingGCConfig.DeleteBatch); 1 is an
	// object store that cannot delete in batches. A page of 1000 is cut into requests of this many.
	DeleteBatch int
	// DeleteConcurrency is how many delete requests the collector has in flight at once, all shards together (StagingGCConfig.Concurrency).
	DeleteConcurrency int

	// DownloadConcurrency is how many slices a replica fetches at once (IngesterWorkerConfig.DownloadConcurrency). With one, a replica
	// downloads at the rate of one object-store GET after another.
	DownloadConcurrency int
	// AppendConcurrency is how many streams of a slice a replica appends to its local store at once (IngesterWorkerConfig.AppendConcurrency).
	AppendConcurrency int

	// ---- Options that change the shape of the system

	// LeaderWorkersNative says the leader's parts of the Ingester worker (the poll, the tick, the flush, the reports and the GC) run
	// on the replica that leads the shard, as a Monstera shard worker (DESIGN.md 9.2): they are done once per shard. False is a deployment in
	// which every replica runs them, and the calls multiply by the replication factor.
	LeaderWorkersNative bool
	// IncrementalSliceList says the worker lists only the slices it has not seen (after its highest sequence), and learns from the
	// finalized prefix which ones are done. False is a worker that lists all the unfinalized slices from the start every sync.
	IncrementalSliceList bool
	// DistributorCacheByHash keys the Distributor's stream cache by a 64-bit hash instead of the label string (DESIGN.md 11.1, not built).
	DistributorCacheByHash bool
	// NodeCoalescedFetch makes one range GET serve all replicas of a node (DESIGN.md 8, not built).
	NodeCoalescedFetch bool
}

// Reference numbers of the production cell, used to scale the defaults of the profiles.
const (
	prodIngest     = 2.2e9   // B/s
	prodStreams    = 1.41e6  // active streams, one zone
	prodTenants    = 3700    // tenants with data
	prodQueries    = 360     // queries/s (291 instant + 70 range)
	prodChunkGets  = 58000.0 // object-store GETs/s from the Queriers
	prodDistrib    = 28      // Distributor pods
	prodPeakFactor = 1.49    // 5-minute peak / average over 7 days
)

// base is the common part of the profiles: the prototype's defaults and the reference cell's shape.
func base(name string, ingest, streams, tenants float64) Inputs {
	scale := ingest / prodIngest
	return Inputs{
		Name:                 name,
		IngestBytesPerSec:    ingest,
		ActiveStreams:        streams,
		Tenants:              tenants,
		PeakFactor:           prodPeakFactor,
		QueriesPerSec:        prodQueries * scale,
		QueryChunkGetsPerSec: prodChunkGets * scale,
		RecentQueryFraction:  0.5,

		IdServiceShards: 1,
		Replication:     3,
		Zones:           3,
		RetentionDays:   30,

		BucketBits: 10,

		DistributorFlushBytes:    128 << 20,
		DistributorFlushInterval: 250 * time.Millisecond,
		TouchInterval:            time.Minute,
		TouchGranularity:         30 * time.Minute,
		CacheIdleTTL:             time.Hour,

		ChunkTargetBytes: chunkTargetBytes,
		FlushMaxAge:      2 * time.Hour,
		FlushBatch:       1000,
		LocalRetain:      10 * time.Minute,
		SyncInterval:     100 * time.Millisecond,
		FlushInterval:    time.Second,
		TickInterval:     time.Second,
		ReportInterval:   2 * time.Second,
		GCInterval:       10 * time.Second,
		StagingGC:        5 * time.Second,

		DeleteBatch:       100,
		DeleteConcurrency: 16,

		LeaderWorkersNative:  true,
		IncrementalSliceList: true,
		DownloadConcurrency:  16,
		AppendConcurrency:    8,
	}
}

// profileOrder is the order profiles are listed and compared in.
var profileOrder = []string{"prod", "fixed", "A", "B", "C"}

// prodInputs is the reference cell as Cowboy would carry it.
func prodInputs() Inputs {
	in := base("prod: today's cell (loki-prod-021, 2.2 GB/s)", prodIngest, prodStreams, prodTenants)
	in.Distributors, in.IngesterShards, in.IngesterNodes = prodDistrib, 32, 12
	in.StagingShards, in.IndexerShards = 2, 16
	in.Calibrate = true
	return in
}

// profiles are the cells the model knows by name. "prod" is the reference cell as Cowboy would carry it; A, B and C are the
// profiles of DESIGN.md section 8.
var profiles = map[string]Inputs{
	"prod": prodInputs(),
	"fixed": func() Inputs {
		in := prodInputs()
		in.Name = "fixed: prod, without the calibration"
		in.Calibrate = false
		return in
	}(),
	"A": func() Inputs {
		in := base("A: today's largest cell (5 GB/s, 2M streams)", 5e9, 2e6, 16000)
		in.Distributors, in.IngesterShards, in.IngesterNodes = 25, 64, 24
		in.StagingShards, in.IndexerShards = 2, 32
		in.ObjectsPerFlush = 4 // 200 MB/s a Distributor makes 50 MB objects: four of them keep the ack within today's (DESIGN.md 5.1)
		return in
	}(),
	"B": func() Inputs {
		in := base("B: the throughput target (10 GB/s, 4M streams)", 10e9, 4e6, 16000)
		in.Distributors, in.IngesterShards, in.IngesterNodes = 50, 128, 48
		in.StagingShards, in.IndexerShards = 4, 64
		in.IdServiceShards = 4 // 88,000 touches a second at the peak is 22,000 on a shard (limit 50,000)
		in.ObjectsPerFlush = 4 // 200 MB/s a Distributor makes 50 MB objects: four of them keep the ack within today's (DESIGN.md 5.1)
		return in
	}(),
	"C": func() Inputs {
		in := base("C: throughput and cardinality target (10 GB/s, 50M streams)", 10e9, 50e6, 16000)
		in.Distributors, in.IngesterShards, in.IngesterNodes = 50, 128, 48
		in.StagingShards, in.IndexerShards = 4, 128
		in.IdServiceShards = 32 // 666,000 touches a second at the peak is 21,000 on a shard; 16 shards would leave 42,000, too close to 50,000 for an uneven spread
		in.ObjectsPerFlush = 4  // 200 MB/s a Distributor makes 50 MB objects: four of them keep the ack within today's (DESIGN.md 5.1)
		return in
	}(),
}
