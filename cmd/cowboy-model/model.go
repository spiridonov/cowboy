package main

import (
	"math"
)

// The model evaluates the system at a load factor f (1 is the average, PeakFactor the five-minute peak, the sustained factor the
// peak over a flush bucket) and returns, per component, the rates and sizes the report prints. A rate is per second unless the name
// says otherwise; "Shard" and "Replica" fields are one shard's or one replica's share, the others are the whole cell's.
//
// A stream's run is cut from its own first record, FlushMaxAge later at most, and never across a 12 h window (DESIGN.md 5.5). A thin
// stream makes a run when it has lines; a continuous one makes a run each FlushMaxAge from the start of the window, and its last
// run of the window is cut at the window's end. So most chunk writes and slice releases are spread over time, except at the window
// boundary: every open run closes at that instant, and every staging object adopted in the last FlushMaxAge completes with them.
// The "Edge" fields are that burst; its drain time says how long it lasts. "Bucket" in a field name means a stretch of FlushMaxAge:
// the per-bucket counts are per FlushMaxAge of time, averaged over the window.

// Flow is the whole cell at one load factor.
type Flow struct {
	F     float64
	Dist  DistFlow
	Chunk ChunkFlow
	Stg   StagingFlow
	Ing   IngesterFlow
	Idx   IndexerFlow
	Ids   IdFlow
	S3    S3Flow
}

// DistFlow is the Distributors: staging objects, memory and CPU.
type DistFlow struct {
	RateCell, RateDist float64 // raw bytes/s
	Lines              float64 // lines/s
	Batches            float64 // (stream, push request) pairs per second, cell: what the Distributors parse
	PushReq            float64 // push requests/s, cell
	PushReqDist        float64
	WireIn             float64 // bytes/s on the wire into one Distributor

	ObjDist, Obj    float64 // staging objects/s
	CutDist         float64 // buffer cuts/s of one Distributor: each is cut into ObjectsPerFlush objects
	CutRaw          float64 // raw bytes of a buffer cut
	Fill            float64 // seconds to fill one object
	ObjRaw          float64 // raw bytes in an object (a cut is ObjectsPerFlush of them)
	ObjStaged       float64 // bytes of an object in the object store
	Entries         float64 // stream entries in an object
	NonEmptyBuckets float64
	Staged          float64 // staged bytes/s, cell
	StagedDist      float64

	EncodeSec, PutSec, Pipeline float64 // seconds
	AckAvg, AckMax              float64 // seconds a push waits for its ack
	InFlight                    float64 // objects being encoded, PUT or registered while the next one fills

	CacheEntries, CacheBytes float64
	BufferBytes              float64 // staging buffers: the one filling and those in flight
	LineBytes                float64 // heap besides the text of the buffered lines
	RequestBytes             float64 // push requests in flight
	RAM                      float64 // peak resident set
	CPU                      float64 // cores
}

// ChunkFlow is what the flush turns the lines into.
type ChunkFlow struct {
	BucketSize, BucketEdge, BucketTransient float64 // chunks per flush bucket, cell
	PerSec                                  float64 // averaged over a bucket
	PerDay                                  float64
	Bytes                                   float64   // chunk bytes/s
	Avg                                     float64   // mean chunk size
	P10, P50, P90, P99                      float64   // chunk size quantiles
	Hist                                    []float64 // the share of the chunks in each bucket of Loki's chunk size histogram (lokiChunkBuckets)
	StreamsPerBucket                        float64   // streams that have data in a bucket
	OpenAtBoundary                          float64   // runs open at a window boundary, which all close at once
	AgeEdgeRuns                             float64   // runs that close by age within edgeBlurSeconds of each other, at the first age edge after a boundary
	AgeEdgeShard                            float64   // of them, per Ingester shard
	AgeEdgeSec                              float64   // seconds the flush takes for them
	AgeEdgePut                              float64   // object-store PUTs/s of the whole cell while it does
	EdgeShard                               float64   // chunks one shard closes at the window boundary
	DrainRate                               float64   // chunks/s one shard can flush
	DrainSec                                float64   // seconds the edge takes: the flush at full speed, or the spread
	EdgeRate                                float64   // chunks/s one shard writes during the edge
	PutBurst                                float64   // object-store PUTs/s of the whole cell during the edge
}

// StagingFlow is the StagingService (per shard unless it says cell).
type StagingFlow struct {
	Obj               float64 // cell
	Reg               float64 // RegisterObjects/s per shard: one for the objects of a cut
	RegObjs           float64 // objects registered per second per shard
	RegEntry          float64 // bytes of one
	PollsShard        float64 // ListPending calls/s per shard (an Ingester worker's poll of one shard is one call)
	PollsCell         float64
	PagesPerPoll      float64
	PendingObjs       float64 // objects a poll finds waiting
	BadgerReadsPerSec float64
	MarksShard        float64 // marks/s per shard, steady (adopted and flushed)
	ReportCalls       float64 // ReportSlices/s per shard
	DropEntries       float64
	ListDeletable     float64
	RaftEntries       float64 // per shard, steady
	RaftBytes         float64
	LiveObjs          float64 // objects registered and not dropped, cell
	LiveShard         float64
	StateShard        float64 // bytes per replica
	LifeAvg, LifePeak float64 // seconds an object stays
	EdgeMarksShard    float64 // flushed marks one shard receives for one bucket
	EdgeMarkRate      float64 // marks/s per shard during the edge
	EdgeWorkerRate    float64 // marks/s per shard the Ingester workers would send
	EdgeEntries       float64 // ReportSlices calls/s per shard during the edge
	EdgeBytesRate     float64 // Raft payload bytes/s per shard during the edge
	EdgeSec           float64
	EdgeObjs          float64 // objects that complete at an edge, cell
	GCNeeded, GCCap   float64 // deletes/s needed and what the collector does
	GCInflight        float64 // delete requests in flight at once
	GCBatch           float64 // objects one delete request carries
	GCPageSec         float64 // seconds the delete requests of one page on every shard take
	GCEdgeSec         float64 // seconds to delete an edge's objects
}

// IngesterFlow is the Ingester shards and their replicas.
type IngesterFlow struct {
	SlicesPerObj float64
	SlicesShard  float64 // slices adopted per second per shard
	SliceBytes   float64 // bytes of a slice in the object store
	Gets         float64 // slice range GETs/s, cell
	DownReplica  float64 // bytes/s one replica downloads
	DownNode     float64
	ShardRaw     float64 // raw bytes/s one shard takes
	Appends      float64 // local-store appends/s per replica
	// DownCapacity is the slices a second a replica can fetch and append: DownloadConcurrency fetches at once, each a GET and a decode,
	// and the appends one slice after another at the store's rate. The shard adopts SlicesShard a second.
	DownCapacity float64
	// StoreCapacity is the appends a second the local store takes: one writer's rate, times what several writers gain.
	StoreCapacity float64
	StoreWrite    float64 // bytes/s written to disk per replica

	RaftAdopt, RaftTick, RaftAck, RaftGC float64 // updates/s per shard
	RaftEntries, RaftBytes               float64 // per shard
	RaftEdgeBytes                        float64 // per shard, while the window boundary's runs are written
	ProgressRows                         float64 // streams with a progress row in a core
	ProgressState                        float64 // bytes of them per replica
	AdvanceRows, AdvanceUpdates          float64 // AdvanceStreams rows and requests per second per shard (the replicas that flush)
	ProgressReads                        float64 // GetStreamProgress rows per second the replicas of a shard read, each from its own core
	ListSlices                           float64 // calls/s per replica
	ListSliceBytes                       float64 // bytes/s one replica reads from its own core, in the process
	Unfinalized                          float64 // slices a core lists at the end of a bucket
	ListReports                          float64 // calls/s per replica that reports
	RebuildBytes, RebuildGets            float64 // what a new or empty replica downloads: the slices still listed, at the end of a bucket
	RebuildSec, RebuildNodeSec           float64 // a replica; a whole node of replicas through its network

	Files       float64 // stream files per replica
	DiskReplica float64
	DiskNode    float64
	HeapReplica float64
	RAMReplica  float64
	RAMNode     float64
	RecentShard float64 // QueryRecent/s per shard
	RecentRep   float64 // per replica
	RecentBytes float64 // bytes/s read from disk per replica
}

// IndexerFlow is the Indexer shards.
type IndexerFlow struct {
	Refs        float64 // chunk references added per second, cell
	AddUpdates  float64 // AddChunks updates/s, cell
	AddStreams  float64 // streams registered per second, cell
	RaftEntries float64 // per shard
	RaftBytes   float64
	EdgeEntries float64
	EdgeBytes   float64
	WindowBytes float64 // AddStreams payload at a window boundary, per shard
	Units       float64 // (tenant, bucket) units per window
	StatePerWin float64 // bytes per window, cell
	StateTotal  float64 // retention windows, cell, one replica of each
	StateShard  float64 // per replica
	Select      float64 // SelectChunks calls/s, cell
	SelectShard float64
}

// IdFlow is the IdService, per shard: the cell's work divided by the shards, the tenants' partitions being taken to spread evenly over
// them (DESIGN.md 5.3).
type IdFlow struct {
	NewStreams   float64 // IDs created per second
	LookupRows   float64 // streams looked up per second (reads)
	LookupCalls  float64
	TouchRows    float64 // streams touched per second
	TouchEntries float64
	ResolveEntry float64
	RaftEntries  float64
	RaftBytes    float64
	LabelRows    float64 // streams whose labels the Ingester workers fetch per second
	LabelCalls   float64
	Stored       float64 // stored streams
	StateReplica float64 // bytes
}

// S3Flow is the object store.
type S3Flow struct {
	PutStaging, PutChunk               float64
	GetSlice, GetQuery, Head, Delete   float64
	PutDay, GetDay, HeadDay, DeleteDay float64
	StagingLive                        float64 // staging objects in the store
	StagingBytes                       float64 // bytes of them at the peak
	ChunkObjs                          float64 // chunk objects over the retention
	ChunkBytes                         float64
	CostPut, CostGet, CostStorage      float64 // USD per day
	CrossAZBytesDay, CostCrossAZ       float64
	RaftPayloadCell                    float64 // bytes/s of Raft payload over all apps
}

// ctx is the inputs in the units the formulas use.
type ctx struct {
	in Inputs
	w  *Workload
	f  float64

	K                                                  float64 // objects a buffer is cut into
	D, S, Ss, I, Id, R, wm                             float64
	fma, target, retain, sync, cycle, report, tick, gc float64
	sgc                                                float64
	replicasNode                                       float64
	windows                                            float64 // windows kept
}

func newCtx(in Inputs, w *Workload, f float64) *ctx {
	c := &ctx{in: in, w: w, f: f}
	c.D, c.S, c.Ss, c.I, c.R = float64(in.Distributors), float64(in.IngesterShards), float64(in.StagingShards), float64(in.IndexerShards), float64(in.Replication)
	c.Id = float64(max(1, in.IdServiceShards))
	c.K = math.Max(1, float64(in.ObjectsPerFlush))
	c.wm = 1
	if !in.LeaderWorkersNative {
		c.wm = c.R
	}
	c.fma, c.target = in.FlushMaxAge.Seconds(), in.ChunkTargetBytes
	c.retain, c.sync, c.cycle = in.LocalRetain.Seconds(), in.SyncInterval.Seconds(), in.FlushInterval.Seconds()
	c.report, c.tick, c.gc, c.sgc = in.ReportInterval.Seconds(), in.TickInterval.Seconds(), in.GCInterval.Seconds(), in.StagingGC.Seconds()
	c.replicasNode = c.S * c.R / float64(in.IngesterNodes)
	c.windows = float64(in.RetentionDays) * 86400 / windowSeconds
	return c
}

// evaluate computes the whole cell at load factor f.
func evaluate(in Inputs, w *Workload, f float64) *Flow {
	c := newCtx(in, w, f)
	fl := &Flow{F: f}
	c.distributors(fl)
	c.chunks(fl)
	c.ingester(fl)
	c.disk(fl)
	c.staging(fl)
	c.indexer(fl)
	c.idservice(fl)
	c.objectStore(fl)
	return fl
}

// transientPerBucket is how many short-lived streams have data in one flush bucket: the distinct streams of a window beyond the
// active ones, spread over the window's buckets.
func (c *ctx) transientPerBucket() float64 {
	return c.w.NewPerSec * c.fma
}

// newStreamsPerSec is how many stream IDs the IdService creates per second.
func (c *ctx) newStreamsPerSec() float64 {
	return c.w.NewPerSec
}

func (c *ctx) distributors(fl *Flow) {
	in, w, f := c.in, c.w, c.f
	d := &fl.Dist
	d.RateCell = in.IngestBytesPerSec * f
	d.RateDist = d.RateCell / c.D
	d.Lines = w.Lines * f
	d.PushReq = d.RateCell / pushRequestRawBytes
	d.PushReqDist = d.PushReq / c.D
	d.WireIn = d.RateDist / wireCompression

	fi := in.DistributorFlushInterval.Seconds()
	// A buffer is cut every FlushInterval, or when it holds FlushBytes, and each cut becomes K objects by key range, written in parallel.
	d.CutDist = math.Max(d.RateDist/in.DistributorFlushBytes, 1/fi)
	d.ObjDist = d.CutDist * c.K
	d.Obj = c.D * d.ObjDist
	d.Fill = 1 / d.CutDist
	d.CutRaw = d.RateDist * d.Fill
	d.ObjRaw = d.CutRaw / c.K

	// A stream has an entry in an object if one of its batches reached this Distributor while the object was filling.
	for _, p := range w.Points {
		d.Entries += p.N * (1 - math.Exp(-p.Arrivals(f)/c.D*d.Fill))
		d.Batches += p.N * p.Arrivals(f)
	}
	buckets := math.Pow(2, float64(in.BucketBits))
	// each stream is in one object of the K, so an object has a K-th of the entries, and of the key buckets it could have
	d.Entries /= c.K
	perObjectBuckets := buckets / c.K
	d.NonEmptyBuckets = perObjectBuckets * (1 - math.Exp(-d.Entries/perObjectBuckets))
	d.ObjStaged = d.ObjRaw/stagingCompression + d.Entries*stagingEntryBytes +
		d.NonEmptyBuckets*(stagingFrameBytes+stagingIndexBytes) + stagingFixedBytes
	d.Staged = d.Obj * d.ObjStaged
	d.StagedDist = d.ObjDist * d.ObjStaged

	// the objects are encoded on the same cores, and put in parallel: each is smaller, so each takes less
	d.EncodeSec = d.CutRaw / (encodeBytesPerCore * encodeCores)
	d.PutSec = putLatency + d.ObjStaged/putBandwidth
	d.Pipeline = d.EncodeSec + d.PutSec + registerLatency
	// A push waits in the buffer for the object to be cut (half its fill time on average, all of it at worst), then for the object to be
	// encoded, put and registered, on top of what a push costs today besides the Kafka produce.
	d.AckAvg = handlingSeconds + d.Fill/2 + d.Pipeline
	d.AckMax = handlingSeconds + d.Fill + d.Pipeline
	d.InFlight = math.Max(1, math.Ceil(d.Pipeline*d.CutDist))

	// The stream cache: streams seen here within the idle time, and the short-lived ones among them.
	for _, p := range w.Points {
		d.CacheEntries += p.N * (1 - math.Exp(-p.Arrivals(f)/c.D*in.CacheIdleTTL.Seconds()))
	}
	d.CacheEntries += w.NewPerSec * in.CacheIdleTTL.Seconds() * (1 - math.Exp(-transientArrivals/c.D))
	entryBytes := labelBytes + cacheEntryOverhead
	if in.DistributorCacheByHash {
		entryBytes = cacheHashEntryBytes
	}
	d.CacheBytes = d.CacheEntries * (entryBytes + touchStateBytes)

	d.BufferBytes = d.CutRaw + d.InFlight*(d.CutRaw+c.K*d.ObjStaged)
	d.LineBytes = d.CutRaw / w.LineBytes * (1 + d.InFlight) * lineEntryOverhead
	d.RequestBytes = d.PushReqDist * d.AckAvg * perRequestMemory
	d.RAM = runtimeBaseBytes + heapHeadroom*(d.BufferBytes+d.LineBytes+d.CacheBytes+d.RequestBytes)
	d.CPU = d.RateDist/encodeBytesPerCore + d.RateDist/parseBytesPerCore
}

func (c *ctx) chunks(fl *Flow) {
	in, w, f := c.in, c.w, c.f
	ch := &fl.Chunk
	var sizes []weighted
	var compBytes, count float64
	wd := windowSeconds
	n := math.Ceil(wd / c.fma) // runs a continuous stream makes in a window: the last one is cut at the window's end
	clip := n * c.fma / wd     // >= 1: how much longer than the window the runs add up to
	perBucket := c.fma / wd    // a window's count to a count per FlushMaxAge
	for _, p := range w.Points {
		r, lam := p.Rate*f, p.Lam*f
		g := lam * c.fma
		u := g / (1 + g) // the share of time the stream has an open run (a renewal: a run, then a wait for the next line)
		pne := 1 - math.Exp(-g)
		bytesW := r * wd
		ch.StreamsPerBucket += p.N * pne
		ch.OpenAtBoundary += p.N * u
		// A run is cut at a compressed size, so the raw size it takes depends on the stream's lines: each class of the compression
		// ratio has its own, and a stream in it reaches it only if it has that many raw bytes in FlushMaxAge.
		for _, rc := range ratioClasses {
			pn := p.N * rc.Share
			thr := c.target * rc.Ratio // raw bytes of a run cut by size
			b := r * c.fma             // raw bytes of the stream in FlushMaxAge
			x := b / thr
			var sizeW, edgeW float64 // size cuts and other runs, per window
			if x >= 1 {
				// A thick stream's runs end by size (the age rule hardly fires: it fills a run first), and the one run the window's end cuts
				// is a partial one.
				sizeW, edgeW = math.Max(0, bytesW/thr-0.5), u
			} else {
				// Runs end by age or by the window: a thin stream makes one when it has lines, a continuous one makes n, and the last of
				// them is shorter.
				edgeW = n * u * (1 + (clip-1)*u)
			}
			sizeN, edgeN := pn*sizeW*perBucket, pn*edgeW*perBucket
			if sizeN > 0 {
				sizes = append(sizes, weighted{c.target + chunkFixedBytes, sizeN})
			}
			if edgeN > 1e-12 {
				// the raw bytes of the window that the size cuts leave, over the other runs
				rest := math.Max(bytesW-sizeW*thr, 0)
				sizes = append(sizes, weighted{rest/math.Max(edgeW, 1e-12)/rc.Ratio + chunkFixedBytes, edgeN})
			}
			ch.BucketSize += sizeN
			ch.BucketEdge += edgeN
			if x < 1 {
				// a stream whose run ends by age restarts a gap after the boundary, so its ends come together if the gap is short
				ch.AgeEdgeRuns += pn * u * (1 - math.Exp(-p.Arrivals(f)*edgeBlurSeconds))
			}
			compBytes += pn * b / rc.Ratio
		}
	}
	tr := c.transientPerBucket()
	ch.BucketTransient = tr
	ch.StreamsPerBucket += tr
	ch.OpenAtBoundary += tr // a short-lived stream's one run, open when it is cut by the boundary
	sizes = append(sizes, weighted{transientChunkRawBytes/chunkCompression + chunkFixedBytes, tr})
	count = ch.BucketSize + ch.BucketEdge + tr
	ch.Bytes = (compBytes + count*chunkFixedBytes) / c.fma
	ch.PerSec = count / c.fma
	ch.PerDay = ch.PerSec * 86400
	if ch.PerSec > 0 {
		ch.Avg = ch.Bytes / ch.PerSec
	}
	q := quantiles(sizes, 0.1, 0.5, 0.9, 0.99)
	ch.P10, ch.P50, ch.P90, ch.P99 = q[0], q[1], q[2], q[3]
	ch.Hist = histogram(sizes, lokiChunkBuckets)

	ch.EdgeShard = ch.OpenAtBoundary / c.S
	ch.DrainRate = math.Min(float64(in.FlushBatch)/c.cycle, chunkPutConcurrency/chunkPutLatency)
	ch.DrainSec = math.Max(ch.EdgeShard/ch.DrainRate, in.FlushSpread.Seconds())
	ch.EdgeRate = ch.EdgeShard / math.Max(ch.DrainSec, c.cycle)
	ch.PutBurst = c.S * ch.EdgeRate
	ch.AgeEdgeShard = ch.AgeEdgeRuns / c.S
	ch.AgeEdgeSec = math.Max(ch.AgeEdgeShard/ch.DrainRate, edgeBlurSeconds)
	ch.AgeEdgePut = c.S * ch.AgeEdgeShard / ch.AgeEdgeSec
}

func (c *ctx) ingester(fl *Flow) {
	in, w := c.in, c.w
	g := &fl.Ing
	d := &fl.Dist

	// An object covers a K-th of the key space, so it has data for the S/K shards in that part (all S when K is 1, one when K reaches S),
	// and the slices a cut makes are the same however it is cut: each shard reads the one object, or the few, that overlap it.
	shardsPerObj := math.Max(1, c.S/c.K)
	g.SlicesPerObj = shardsPerObj * (1 - math.Exp(-d.Entries/shardsPerObj))
	g.SlicesShard = d.Obj * g.SlicesPerObj / c.S
	g.SliceBytes = d.ObjStaged / shardsPerObj
	coalesce := 1.0
	if in.NodeCoalescedFetch {
		coalesce = c.replicasNode
	}
	g.Gets = d.Obj * g.SlicesPerObj * c.R / coalesce
	g.DownReplica = d.Staged / c.S
	g.DownNode = g.DownReplica * c.replicasNode / coalesce
	g.ShardRaw = d.RateCell / c.S
	g.Appends = d.Obj * d.Entries / c.S
	fetchSec := getLatency + sliceDecodeSec
	g.StoreCapacity = localStoreCapacity * math.Min(float64(max(1, c.in.AppendConcurrency)), appendScaling)
	g.DownCapacity = math.Min(float64(max(1, c.in.DownloadConcurrency))/fetchSec, g.StoreCapacity*g.SlicesShard/math.Max(g.Appends, 1e-9))
	g.StoreWrite = g.ShardRaw*(1+lineRecordOverhead/w.LineBytes) + g.Appends*recordHeaderBytes

	// The core's Raft log. Without leader workers every replica sends the same updates.
	g.RaftAdopt = (1 - math.Exp(-g.SlicesShard*c.sync)) / c.sync * c.wm
	adoptBytes := g.SlicesShard*sliceRecordBytes*c.wm + g.RaftAdopt*raftEntryOverhead
	g.RaftTick = c.wm / c.tick
	g.RaftAck = (1 - math.Exp(-g.SlicesShard*2*c.report)) / c.report * c.wm
	ackBytes := g.SlicesShard * 2 * reportIDBytes * c.wm
	g.RaftGC = c.wm / c.gc
	// The progress of the streams: every flushed run advances a row, in one request per flush cycle that flushed something.
	g.ProgressRows = fl.Chunk.StreamsPerBucket / c.S
	g.ProgressState = g.ProgressRows * progressRowBytes
	g.AdvanceRows = fl.Chunk.PerSec / c.S * c.wm
	g.AdvanceUpdates = (1 - math.Exp(-g.AdvanceRows/c.wm*c.cycle)) / c.cycle * c.wm
	advanceBytes := g.AdvanceRows*progressWireBytes + g.AdvanceUpdates*raftEntryOverhead
	g.RaftEntries = g.RaftAdopt + g.RaftTick + g.RaftAck + g.RaftGC + g.AdvanceUpdates
	g.RaftBytes = adoptBytes + ackBytes + advanceBytes + (g.RaftTick+g.RaftGC)*smallUpdateBytes + (g.RaftTick+g.RaftAck+g.RaftGC)*raftEntryOverhead
	g.RaftEdgeBytes = g.RaftBytes - advanceBytes + fl.Chunk.EdgeRate*c.wm*progressWireBytes + c.wm/c.cycle*raftEntryOverhead

	// What a replica reads from its own core every sync: the unfinalized slices. They pile up for a whole bucket.
	g.Unfinalized = g.SlicesShard * (c.fma + fl.Chunk.DrainSec)
	if in.IncrementalSliceList {
		g.ListSliceBytes = g.SlicesShard * sliceInfoWireBytes
		g.ListSlices = 1 / c.sync
	} else {
		g.ListSliceBytes = g.Unfinalized * sliceInfoWireBytes / c.sync
		g.ListSlices = math.Ceil(g.Unfinalized/sliceListPage) / c.sync
	}
	g.ListReports = c.wm / c.report

	// A replica that starts empty downloads every slice the core still lists: a bucket, the drain and the retain period.
	held := c.fma + fl.Chunk.DrainSec + c.retain
	g.RebuildBytes = g.DownReplica * held
	g.RebuildGets = g.SlicesShard * held
	g.RebuildSec = g.RebuildBytes / math.Min(rebuildBandwidth, nodeBandwidth)
	g.RebuildNodeSec = c.replicasNode * g.RebuildBytes / math.Min(nodeBandwidth, c.replicasNode*rebuildBandwidth)

	g.RecentShard = in.QueriesPerSec * in.RecentQueryFraction
	g.RecentRep = g.RecentShard / c.R
	g.RecentBytes = g.RecentRep * recentBytesPerShard
}

// disk fills the local-store sizes of a replica. It is evaluated at the sustained peak, since a replica holds about one flush
// age of lines.
func (c *ctx) disk(fl *Flow) {
	w, f := c.w, c.f
	g := &fl.Ing
	d := &fl.Dist
	window := c.fma + c.retain
	var disk, files float64
	for _, p := range w.Points {
		r, lam := p.Rate*f, p.Lam*f
		n := p.N / c.S
		lineBytes := w.Classes[p.Class].LineBytes
		perLine := 1 + lineRecordOverhead/lineBytes
		// The lines of a thin stream wait for the edge. A thick stream's run is cut by size, so it holds at most one run; its
		// flushed lines stay for the retain period either way.
		// The run that waits for the edge, the lines of the next run that arrive while the edge is written (a thick stream's next run is
		// cut by size, so it never holds more than one), and what was flushed, kept for the retain period.
		// A run is cut at a compressed size, and what that is in raw bytes depends on the stream's lines (ratioClasses).
		var held float64
		for _, rc := range ratioClasses {
			thr := c.target * rc.Ratio
			held += rc.Share * (math.Min(r*c.fma, thr) + math.Min(r*fl.Chunk.DrainSec, thr))
		}
		held += r * c.retain
		records := d.CutDist * (1 - math.Exp(-p.Arrivals(f)/c.D*d.Fill)) * window
		disk += n * (held*perLine + records*recordHeaderBytes)
		files += n * (1 - math.Exp(-lam*(window+fl.Chunk.DrainSec)))
	}
	tr := w.NewPerSec * window / c.S
	files += tr
	disk += tr * transientChunkRawBytes
	g.Files = files
	g.DiskReplica = disk*diskSlack + files*fileSlackBytes
	g.DiskNode = g.DiskReplica * c.replicasNode

	g.HeapReplica = replicaBaseBytes + files*replicaHeapPerStream + g.Unfinalized*sliceMetaBytes +
		float64(max(1, c.in.DownloadConcurrency))*(g.SliceBytes+d.ObjRaw/math.Max(1, c.S/c.K)) + flushConcurrency*(2*c.target*meanRatio+c.target)
	g.RAMReplica = g.HeapReplica * heapHeadroom
	g.RAMNode = g.RAMReplica * c.replicasNode
}

func (c *ctx) staging(fl *Flow) {
	in := c.in
	s := &fl.Stg
	d, g := &fl.Dist, &fl.Ing
	s.Obj = d.Obj
	s.RegObjs = d.Obj / c.Ss
	s.Reg = s.RegObjs / c.K                                                  // the objects of a cut have one route, so they are one call to one shard
	s.RegEntry = c.K * (pathBytes + 24 + d.NonEmptyBuckets*bucketRangeBytes) // the K objects of a cut in one request

	// Polls: every Ingester shard asks every StagingService shard.
	s.PollsShard = c.S * c.wm / c.sync
	linger := c.report + c.sync + registerLatency
	s.PendingObjs = s.RegObjs * linger / math.Min(c.K, c.S) // an Ingester shard lists only the objects that overlap its range
	blocksShard := math.Max(1, stagingBlocks/c.S)
	s.PagesPerPoll = math.Max(1, math.Ceil(s.PendingObjs*blocksShard/listPendingLimit))
	s.PollsShard *= s.PagesPerPoll
	s.PollsCell = s.PollsShard * c.Ss
	s.BadgerReadsPerSec = c.S * c.wm / c.sync * s.PendingObjs * (blocksShard + 1)

	// Marks, steady: an adopted and a flushed mark for every slice.
	marksCell := d.Obj * g.SlicesPerObj * 2 * c.wm
	s.MarksShard = marksCell / c.Ss
	perPair := d.Obj / c.Ss * (g.SlicesPerObj / c.S) * 2 * c.report
	s.ReportCalls = c.S * (1 - math.Exp(-perPair)) / c.report * c.wm
	markBytes := pathBytes + markExtraBytes
	s.DropEntries = (1 - math.Exp(-s.RegObjs*c.sgc)) / c.sgc
	s.ListDeletable = 1 / c.sgc
	regBytes := s.Reg * s.RegEntry
	dropBytes := s.RegObjs*(pathBytes+4) + s.DropEntries*callOverhead
	s.RaftEntries = s.Reg + s.ReportCalls + s.DropEntries
	s.RaftBytes = regBytes + s.MarksShard*markBytes + s.ReportCalls*callOverhead + dropBytes + s.RaftEntries*raftEntryOverhead

	// The window boundary: every object adopted in the last FlushMaxAge completes together, and each Ingester shard owes a flushed mark per slice.
	s.EdgeObjs = d.Obj * c.fma
	s.EdgeMarksShard = s.EdgeObjs * g.SlicesPerObj / c.Ss * c.wm
	workerRate := c.S * float64(maxReportPages) * reportBatchMarks / c.report / c.Ss * c.wm // what the workers can send
	rate := math.Min(workerRate, markApplyCapacity)
	s.EdgeWorkerRate = workerRate
	s.EdgeEntries = rate / (reportBatchMarks / c.Ss)
	s.EdgeMarkRate = rate
	s.EdgeSec = s.EdgeMarksShard / rate
	s.EdgeBytesRate = rate * markBytes

	// Collection: the collector collects the shards at once, and each shard lists a page, deletes it and drops it before the next. A page
	// is cut into requests of DeleteBatch objects that go out together, DeleteConcurrency at a time, all shards together; a request takes
	// as long as the object store takes for its keys. The list and the drop of a page are a round trip each to a core: small next to that.
	batch := math.Max(1, math.Min(float64(in.DeleteBatch), maxDeleteBatch))
	reqSec := deleteLatency + (batch-1)*deleteKeySeconds
	reqs := math.Ceil(gcPageObjects/batch) * c.Ss // requests of one page on every shard
	s.GCBatch = batch
	s.GCInflight = math.Min(math.Max(1, float64(in.DeleteConcurrency)), reqs)
	s.GCPageSec = math.Ceil(reqs/s.GCInflight) * reqSec
	s.GCNeeded = d.Obj
	s.GCCap = c.Ss * gcPageObjects / s.GCPageSec
	s.GCEdgeSec = s.EdgeObjs / s.GCCap

	// State: an object lives from its registration until its last run is flushed, and its deletion.
	// An object waits for the streams in it: the last of their runs ends FlushMaxAge after its first record, or at the window's end.
	s.LifeAvg = c.fma*(1-c.fma/(2*windowSeconds)) + fl.Chunk.DrainSec + math.Max(c.sgc, s.GCEdgeSec/2)
	s.LifePeak = c.fma + fl.Chunk.DrainSec + math.Max(c.sgc, s.GCEdgeSec)
	s.LiveObjs = d.Obj * s.LifePeak
	s.LiveShard = s.LiveObjs / c.Ss
	s.StateShard = s.LiveShard*stagingLiveRowBytes +
		s.PendingObjs*(d.NonEmptyBuckets*bucketRangeBytes+stagingBlocks*pendingRowBytes)
}

func (c *ctx) indexer(fl *Flow) {
	in := c.in
	x := &fl.Idx
	ch := &fl.Chunk
	x.Refs = ch.PerSec * c.wm
	// One AddChunks per (tenant, window, bucket) unit per flush cycle that has chunks for it.
	tn := in.Tenants
	cpc := ch.PerSec / c.S * c.cycle
	perShard := tn * (1 - math.Exp(-cpc/tn)) / c.cycle
	x.AddUpdates = perShard * c.S * c.wm
	x.AddStreams = c.w.Distinct / windowSeconds
	addStreamBytes := x.AddStreams * (labelBytes + 20)
	x.RaftEntries = (x.AddUpdates + x.AddStreams/512) / c.I
	x.RaftBytes = (x.Refs*chunkRefBytes + x.AddUpdates*indexUpdateBytes + addStreamBytes + (x.AddUpdates)*raftEntryOverhead) / c.I

	// The edge: chunks come at the drain rate, one AddChunks per tenant per cycle.
	edgeCpc := ch.EdgeRate * c.cycle
	edgePerShard := tn * (1 - math.Exp(-edgeCpc/tn)) / c.cycle
	edgeUpdates := edgePerShard * c.S * c.wm
	x.EdgeEntries = edgeUpdates / c.I
	x.EdgeBytes = (c.S*ch.EdgeRate*c.wm*chunkRefBytes + edgeUpdates*(indexUpdateBytes+raftEntryOverhead)) / c.I
	// The first flush after a window boundary registers every stream of the bucket: a burst of labels.
	x.WindowBytes = ch.StreamsPerBucket * (labelBytes + 20) / c.I

	// State.
	for _, cl := range c.w.Classes {
		if cl.Tenants <= 0 {
			continue
		}
		perTenant := cl.Streams / cl.Tenants * cl.Distinct
		x.Units += cl.Tenants * math.Min(1024, pow2ceil(perTenant/1e6))
	}
	x.StatePerWin = c.w.Distinct*streamIndexBytes + ch.PerSec*windowSeconds*chunkRefBytes
	x.StateTotal = x.StatePerWin * c.windows
	x.StateShard = x.StateTotal / c.I

	x.Select = in.QueriesPerSec * selectWindows * selectShards
	x.SelectShard = x.Select / c.I
}

func (c *ctx) idservice(fl *Flow) {
	in, w, f := c.in, c.w, c.f
	id := &fl.Ids
	// The IdService is sharded by tenant partition (DESIGN.md 5.3, D28) and the model takes the partitions to spread evenly: the rows
	// of the cell are computed first, and what the IdFlow holds is what one shard sees of them (the cell has c.Id shards).
	newStreams := c.newStreamsPerSec()
	var touchRows, lookupRows, labelRows float64

	// Every Distributor sees every stream: each reports it at most once per touch granularity.
	gran := in.TouchGranularity.Seconds()
	ttl := in.CacheIdleTTL.Seconds()
	for _, p := range w.Points {
		a := p.Arrivals(f) / c.D
		touchRows += p.N * c.D * (1 - math.Exp(-a*gran)) / gran
		lookupRows += p.N * p.Arrivals(f) * math.Exp(-a*ttl) // a cache miss: the first batch after the idle time
	}
	lookupRows += newStreams * transientArrivals

	id.NewStreams = newStreams / c.Id
	id.LookupRows = lookupRows / c.Id
	id.LookupCalls = id.LookupRows / lookupBatch
	id.TouchRows = touchRows / c.Id

	// A Distributor sends each shard a batch of its own every touch interval, so a shard has an entry from every Distributor each time.
	perSend := touchRows / c.D / c.Id * in.TouchInterval.Seconds()
	rowsPerEntry := math.Floor(maxPayloadBytes / touchRowBytes)
	id.TouchEntries = c.D * math.Ceil(perSend/rowsPerEntry) / in.TouchInterval.Seconds()
	id.ResolveEntry = id.NewStreams / resolveBatch
	id.RaftEntries = id.TouchEntries + id.ResolveEntry
	id.RaftBytes = id.TouchRows*touchRowBytes + id.NewStreams*(labelBytes+idRowOverhead) + id.RaftEntries*raftEntryOverhead

	// Labels the Ingester workers fetch: a stream whose local data is gone when its next batch arrives, on every replica.
	window := c.fma + c.retain
	for _, p := range w.Points {
		a := p.Arrivals(f)
		labelRows += p.N * a * math.Exp(-a*window)
	}
	labelRows = (labelRows + newStreams) * c.R
	id.LabelRows = labelRows / c.Id
	id.LabelCalls = id.LabelRows / labelFetchBatch

	// The Ingester workers read the progress of a stream the first time they see it (as they read its labels), and of the streams of
	// the runs they are about to flush.
	fl.Ing.ProgressReads = labelRows/c.S + fl.Ing.AdvanceRows

	id.Stored = (in.ActiveStreams + c.w.NewPerSec*evictAfterSeconds) / c.Id
	id.StateReplica = id.Stored * (labelBytes + idRowOverhead)
}

func (c *ctx) objectStore(fl *Flow) {
	in := c.in
	s := &fl.S3
	d, g, ch, st := &fl.Dist, &fl.Ing, &fl.Chunk, &fl.Stg
	s.PutStaging = d.Obj
	s.PutChunk = ch.PerSec
	s.GetSlice = g.Gets
	s.GetQuery = in.QueryChunkGetsPerSec
	s.Head = ch.PerSec * c.wm
	s.Delete = d.Obj
	day := 86400.0
	s.PutDay, s.GetDay, s.HeadDay, s.DeleteDay = (s.PutStaging+s.PutChunk)*day, (s.GetSlice+s.GetQuery)*day, s.Head*day, s.Delete*day

	s.StagingLive = st.LiveObjs
	s.StagingBytes = d.Staged * st.LifePeak
	s.ChunkObjs = ch.PerDay * float64(in.RetentionDays)
	s.ChunkBytes = ch.Bytes * day * float64(in.RetentionDays)

	s.CostPut = s.PutDay / 1e6 * pricePutPerMillion
	s.CostGet = (s.GetDay + s.HeadDay) / 1e6 * priceGetPerMillion
	s.CostStorage = (s.StagingBytes + s.ChunkBytes) / 1e9 * priceStorageGBMonth / 30

	// Raft payload of every application, and what it costs to carry it across AZs: replication to the followers, and the share of
	// client requests that reach a leader in another AZ.
	s.RaftPayloadCell = st.RaftBytes*c.Ss + fl.Ing.RaftBytes*c.S + fl.Idx.RaftBytes*c.I + fl.Ids.RaftBytes*c.Id
	perByte := (c.R - 1) + (float64(in.Zones)-1)/float64(in.Zones)
	s.CrossAZBytesDay = s.RaftPayloadCell * perByte * day
	s.CostCrossAZ = s.CrossAZBytesDay / 1e9 * priceCrossAZPerGB
}

// Model is the cell at the three load factors.
type Model struct {
	In   Inputs
	W    *Workload
	Avg  *Flow // the average
	Peak *Flow // the five-minute peak
	Sust *Flow // the two-hour peak: disk, memory and bytes held
}

// sustainedPeak is the highest rate averaged over a flush bucket, relative to the mean.
func sustainedPeak(in Inputs) float64 {
	if in.SustainedPeakFactor > 0 {
		return in.SustainedPeakFactor
	}
	t := sustainedPeakByHours
	h := (in.FlushMaxAge + in.LocalRetain).Hours()
	if h <= t[0].hours {
		return t[0].factor
	}
	for i := 1; i < len(t); i++ {
		if h <= t[i].hours {
			// interpolate on the logarithm of the window
			x := (math.Log(h) - math.Log(t[i-1].hours)) / (math.Log(t[i].hours) - math.Log(t[i-1].hours))
			return t[i-1].factor + x*(t[i].factor-t[i-1].factor)
		}
	}
	return t[len(t)-1].factor
}

// Run builds the workload and evaluates the cell.
func Run(in Inputs) *Model {
	w := BuildWorkload(in)
	return &Model{
		In:   in,
		W:    w,
		Avg:  evaluate(in, w, 1),
		Peak: evaluate(in, w, in.PeakFactor),
		Sust: evaluate(in, w, sustainedPeak(in)),
	}
}
