package main

// Every constant of the model, with where it comes from:
//
//	[prod]    measured on the reference production cell with gcx (2026-11-30, see workload.go)
//	[design]  a number DESIGN.md states (section 8 and the risks)
//	[code]    a default or a limit of the prototype's code
//	[assumed] a guess; tune it, or replace it by a measurement of the prototype
//
// Tune a number and run again: nothing else needs to change.

// ---- Workload shape

var (
	quantilePoints = 200 // [assumed] points per tenant class to integrate over the stream-rate distribution (the heavy tail needs many)

	// A stream's byte rate inside a tenant class is lognormal with this sigma (mean fixed by the class), and a stream sends at most
	// one batch per agent push period. The two are fitted together to the Distributors' measured stream arrivals of the reference
	// cell: 135,600 (stream, push request) pairs a second, 2.67 streams in each of 50,900 requests a second, against 1.4M active
	// streams and 2.4M lines a second. Most streams are thin (more than half see less than one line in ten seconds) and a few carry
	// most of the lines. The chunk count hardly depends on the spread; the arrivals, and with them the stream entries of a staging
	// object and the appends to the local store, do. Zero for the period means one entry per line (DESIGN.md 11.1, the worst case).
	streamRateSigma = 2.5 // [prod] fitted to the arrivals
	agentPushPeriod = 5.0 // [prod] fitted to the arrivals; seconds, a mix of agents that batch for 1 s and for 10 s or more

	// Runs that end by age end FlushMaxAge after their stream's first line after the window boundary, so a stream with a line every few
	// seconds ends at the boundary plus FlushMaxAge plus a few seconds, and the ends of all such streams come together. The closes that
	// fall within this long of one another count as one burst.
	edgeBlurSeconds = 60.0 // [assumed]

	transientArrivals = 3.0 // [assumed] batches a short-lived stream pushes before it is gone
	// A short-lived stream's lines, raw: it makes one small chunk.
	transientChunkRawBytes = 64.0 * 1024 // [assumed]

	pushRequestRawBytes = 44800.0 // [prod] 2.2 GB/s over 49,100 push requests/s: about 50 lines, 10 KB on the wire
	wireCompression     = 4.4     // [prod] decoded bytes / bytes on the wire (0.50 GB/s for 2.2 GB/s)
	labelBytes          = 270.0   // [prod] label bytes per stream in an Ingester (269); DESIGN.md assumes 300
	windowSeconds       = 43200.0 // [design] a window is 12 h
)

// ---- Staging objects and the Distributor

var (
	stagingCompression  = 4.0         // [assumed] raw / zstd bytes of the lines in a staging frame; DESIGN.md assumes 3, prod chunks reach 7
	stagingEntryBytes   = 29.0        // [design] measured: bytes of one stream entry (8 B ID, first timestamp) that do not compress
	stagingFrameBytes   = 10.0        // [design] per non-empty bucket: frame header (bucket u16, rawLen u32, compLen u32)
	stagingIndexBytes   = 14.0        // [design] per non-empty bucket: header entry (bucket u16, offset u64, length u32)
	stagingFixedBytes   = 16.0        // [design] magic, bits, group count
	bucketRangeBytes    = 12.0        // [assumed] a BucketRange as a protobuf row in RegisterObjects and in the object record
	pathBytes           = 80.0        // [assumed] an object path: prefix, date, Distributor, random suffix
	encodeBytesPerCore  = 200e6       // [design] measured: zstd encode of a staging object, one core
	encodeCores         = 4.0         // [assumed] frames are independent and are encoded in parallel
	parseBytesPerCore   = 250e6       // [assumed] snappy decode, protobuf parse, validate, canonicalize labels
	putLatency          = 0.035       // [prod] seconds before an object-store PUT moves bytes: WarpStream's 0.97 MB files take 44 ms (p99 99 ms), which with the bandwidth below is 35 ms + size/bandwidth
	putBandwidth        = 100e6       // [assumed] bytes/s of one PUT; only the 1 MB point is measured (see putLatency)
	registerLatency     = 0.015       // [assumed] seconds to commit RegisterObjects on the StagingService
	lineEntryOverhead   = 40.0        // [assumed] bytes of Go heap for one buffered line besides its text
	cacheEntryOverhead  = 80.0        // [design] DESIGN.md 11.1: 350 B per cached stream = 270 B labels + overhead
	cacheHashEntryBytes = 13.0        // [design] DESIGN.md 11.1: the cache keyed by the label hash
	touchStateBytes     = 24.0        // [assumed] per cached stream: when it was last reported
	perRequestMemory    = 40.0 * 1024 // [assumed] goroutine stacks and gRPC buffers of one push request in flight
	runtimeBaseBytes    = 300e6       // [assumed] Go runtime, code and fixed buffers of a Distributor
	heapHeadroom        = 1.4         // [assumed] heap in use at the peak / live heap (GC pacing)
	lookupBatch         = 16.0        // [assumed] streams in one LookupStreams call
	touchRowBytes       = 24.0        // [assumed] one (tenant, ID, last_seen) in TouchStreams
	idRowOverhead       = 60.0        // [design] bytes per stored stream besides its labels
)

// ---- Ack latency: what a push must not exceed (measured on the reference cell, 2026-11-30, one-hour rates)

var (
	// A push is acked after the Kafka produce it waits for: the agent's batch timeout is 250 ms (deployment_tools warpstream.libsonnet),
	// Loki's client lingers 50 ms, and a produce ack takes 0.38 s on average (p50 0.37 s, p90 0.49 s, p99 0.92 s). The whole push request
	// takes 0.513 s on average at the Distributor, and 99.99% of them take between 0.5 s and 1 s.
	todayAckMean  = 0.513 // [prod] seconds: the mean push request duration at a Distributor (and 0.507 s at the gateway)
	todayAckWorst = 1.0   // [prod] seconds: 99.99% of pushes are acked within this
	// What a push costs besides the Kafka produce: parsing, limits, partition lookup. It is today's mean push request minus its
	// mean produce wait (0.513 s - 0.378 s), and the model assumes a Cowboy Distributor has the same.
	handlingSeconds = 0.135 // [prod] seconds
)

// ---- Raft and Monstera

var (
	raftEntryOverhead = 64.0  // [assumed] log entry header, method and shard identifiers
	badgerWriteAmp    = 4.0   // [assumed] bytes Badger writes per payload byte (WAL, flush, compaction)
	sliceRecordBytes  = 100.0 // [design] a slice pointer in the Ingester core's Raft log
	smallUpdateBytes  = 16.0  // [assumed] Tick, FinalizeThrough, RunGC payloads
	reportIDBytes     = 8.0   // [assumed] one id in AckReports
	progressRowBytes  = 100.0 // [assumed] a stream's progress in the Ingester core: the row, its index entry and Badger's overhead
	progressWireBytes = 28.0  // [assumed] one stream in AdvanceStreams: tenant (about 12 B), ID, slice number
)

// ---- StagingService

var (
	stagingBlocks       = 64.0     // [code] blocks of the pending index (top 6 key bits)
	stagingLiveRowBytes = 300.0    // [assumed] record without its index + marks row + deletable row of a live object
	pendingRowBytes     = 90.0     // [assumed] one (block, path) row
	listPendingLimit    = 100.0    // [code] objects per ListPending page
	callOverhead        = 40.0     // [assumed] bytes of a ReportSlices or DropObjects request besides its marks or paths
	markExtraBytes      = 12.0     // [assumed] key_lo and key_hi of a mark
	reportBatchMarks    = 5000.0   // [code] reports one page of ReportSlicesOnce reads
	maxReportPages      = 20.0     // [code] pages one ReportSlicesOnce call reads
	markApplyCapacity   = 100000.0 // [assumed] marks one StagingService shard applies per second (a read-modify-write of a marks row)
	activeWindowSeconds = 7200.0   // [design] a stream counts against its tenant's limit for 2 h after it was last seen (DESIGN.md 4.2)
	deleteLatency       = 0.03     // [assumed] seconds of one object-store DELETE (a request for one object)
	deleteKeySeconds    = 0.001    // [assumed] seconds a delete request takes for each key after the first: 1000 keys take about a second
	gcPageObjects       = 1000.0   // [code] StagingGCConfig.PageSize: objects the collector lists, deletes and drops at a time on a shard
	maxDeleteBatch      = 1000.0   // [code] objstore.MaxDeleteBatch, the limit of S3's DeleteObjects
)

// ---- Ingester

var (
	sliceInfoWireBytes   = 130.0     // [assumed] one SliceInfo in a ListSlices response
	sliceMetaBytes       = 200.0     // [assumed] heap per unfinalized slice in a replica's worker
	sliceListPage        = 1000.0    // [code] slices per ListSlices page
	recordHeaderBytes    = 24.0      // [code] a local-store record: sequence number, count, CRC
	lineRecordOverhead   = 8.0       // [code] per line in a record: time delta and length
	fileSlackBytes       = 2048.0    // [assumed] filesystem rounding, per stream file
	diskSlack            = 1.15      // [assumed] compaction lag and filesystem overhead
	replicaHeapPerStream = 385.0     // [design] 8.1: about 150 MB of heap at 390k streams
	replicaBaseBytes     = 400e6     // [assumed] runtime, code, Badger cache of the core
	getLatency           = 0.025     // [assumed] seconds a range GET of a slice waits before its bytes come (S3 Standard, a small range: 15 to 30 ms)
	sliceDecodeSec       = 0.0005    // [assumed] seconds to decode a slice of about 155 KB and look up its labels, on one core
	flushConcurrency     = 8.0       // [assumed] runs being built into chunks at once
	chunkCompression     = 7.0       // [prod] raw bytes / chunk bytes: 2.2 GB/s in, 0.31 GB/s stored
	chunkFixedBytes      = 400.0     // [assumed] a chunk's header, block index and checksums
	chunkTargetBytes     = 2621440.0 // [design] the compressed size of the chunk a run is cut at (2.5 MiB, DESIGN.md 5.7)
	lokiChunkTargetBytes = 1572864.0 // [prod] Loki's target size of a compressed chunk (1.5 MiB)
	chunkPutConcurrency  = 64.0      // [assumed] chunk PUTs in flight per shard
	chunkPutLatency      = 0.06      // [assumed] seconds of a chunk PUT
	localStoreCapacity   = 11000.0   // [design] DESIGN.md 11.2: measured appends/s of the local store in the prototype, one writer
	appendScaling        = 1.6       // [measured, macOS] how many times more appends/s the store takes with several writers on files of their own: 1.3 to 1.6 with 2 to 16 (BenchmarkAppend); most of an append's time is open, write and close in the kernel
	recentBytesPerShard  = 2e6       // [assumed] bytes a replica reads from disk for one QueryRecent
)

// compressionBuckets is how the chunks of the reference cell are spread over the compression ratio (loki_ingester_chunk_compression_ratio,
// the chunks one ingester zone stored in 7 days, by bucket of width 2). A chunk of a thick stream is as big as the target, so a share of
// these chunks is a share of the compressed bytes. The buckets under 2.75 are left out: they are the chunks of idle and short streams, whose
// header is most of them.
var compressionBuckets = []struct{ Ratio, Chunks float64 }{ // [prod]
	{3.75, 29.42e6}, {5.75, 30.91e6}, {7.75, 19.79e6}, {9.75, 8.31e6}, {11.75, 2.64e6}, {13.75, 3.43e6},
}

// ratioClass is a share of the stream bytes whose lines compress by Ratio.
type ratioClass struct{ Ratio, Share float64 }

// ratioClasses is the spread of the compression ratio between streams: a run is cut at a compressed size, so it is Ratio times the
// target in raw bytes, and the spread decides which streams reach it. The ratio does not depend on the stream's rate. The shape is the
// reference cell's chunks (compressionBuckets); the level is scaled so that the raw bytes over the chunk bytes of the whole cell is
// chunkCompression, the cell's own figure (2.2 GB/s in, 0.31 GB/s stored), which the chunks alone do not give.
var ratioClasses = func() []ratioClass {
	var total, mean float64
	for _, b := range compressionBuckets {
		total += b.Chunks
		mean += b.Chunks * b.Ratio
	}
	scale := chunkCompression / (mean / total) // the compressed bytes are in proportion to the chunk counts
	out := make([]ratioClass, len(compressionBuckets))
	var raw float64
	for i, b := range compressionBuckets {
		out[i] = ratioClass{Ratio: b.Ratio * scale, Share: b.Chunks / total * b.Ratio} // raw bytes: the compressed ones times the ratio
		raw += out[i].Share
	}
	for i := range out {
		out[i].Share /= raw
	}
	return out
}()

// meanRatio is the mean of the ratio over the stream bytes: the raw size of the average run, over the target.
var meanRatio = func() float64 {
	var m float64
	for _, c := range ratioClasses {
		m += c.Share * c.Ratio
	}
	return m
}()

// ---- Indexer

var (
	chunkRefBytes    = 50.0  // [design] a chunk reference
	indexUpdateBytes = 80.0  // [assumed] unit key and framing of one AddChunks or AddStreams request
	streamIndexBytes = 360.0 // [design] Indexer state per distinct stream per window
	selectWindows    = 1.3   // [assumed] windows a query's time range meets
	selectShards     = 2.0   // [assumed] Indexer shards one query's units are spread over per window
)

// ---- IdService

var (
	maxPayloadBytes   = float64(1 << 20) // [code] Monstera's default update payload limit
	resolveBatch      = 3.0              // [assumed] new streams in one ResolveStreams call
	labelFetchBatch   = 500.0            // [assumed] streams in one GetStreams call of an Ingester worker
	evictAfterSeconds = 2 * 86400.0      // [design] DESIGN.md 4.2: a stream is stored for 2 days after it was last seen
)

// ---- Object store prices (AWS list prices, from memory; DESIGN.md 8 uses the same)

var (
	pricePutPerMillion  = 5.0   // USD per million PUT
	priceGetPerMillion  = 0.4   // USD per million GET and HEAD
	priceStorageGBMonth = 0.023 // USD per GB-month, S3 Standard
	priceCrossAZPerGB   = 0.02  // USD per GB across AZs (both directions together)
)

// ---- Peak over a longer average, and rebuilding a replica

// The highest average rate over a window of this many hours in 7 days, divided by the 7-day mean (reference cell, one-hour steps
// of a 30 min subquery). A disk or a staging store holds about FlushMaxAge of data, so it picks the factor.
var sustainedPeakByHours = []struct{ hours, factor float64 }{
	{0.5, 1.398}, {1, 1.388}, {2, 1.377}, {3, 1.368}, {4, 1.322}, {6, 1.254}, {12, 1.137}, // [prod]
}

var (
	rebuildBandwidth = 400e6  // [assumed] bytes/s one rebuilding replica downloads and writes
	nodeBandwidth    = 1.25e9 // [assumed] bytes/s of a node's network (10 Gbit/s)
)

// ---- Warnings: where the report says a number is a problem. All are guesses until the prototype is measured.

var (
	warnRaftEntries   = 20000.0 // [assumed] Raft proposals per second one group can commit
	warnRaftBytes     = 20e6    // [assumed] Raft payload bytes per second one group can replicate
	warnDiskPerNode   = 8e12    // [assumed] local disk of one node, bytes
	warnReplicaRAM    = 16e9    // [assumed] heap of one Ingester replica, bytes
	warnPutBurst      = 50000.0 // [assumed] object-store PUTs per second before S3 answers SlowDown
	warnListBytes     = 50e6    // [assumed] bytes per second one replica should read from its own core
	warnStateBytes    = 100e9   // [assumed] state of one Monstera replica, bytes
	warnRebuildSec    = 3600.0  // [assumed] seconds a node may take to rebuild its replicas after a loss
	warnPollsPerShard = 5000.0  // [assumed] polls per second one StagingService shard serves
	warnRowsPerSec    = 50000.0 // [assumed] rows one IdService shard updates per second (touches, creates, evictions)
)
