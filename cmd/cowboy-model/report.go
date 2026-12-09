package main

import (
	"fmt"
	"io"
	"math"
	"strings"
	"text/tabwriter"
	"time"
)

// ---- formatting

func fb(x float64) string { // bytes
	switch ax := math.Abs(x); {
	case ax >= 1e15:
		return fmt.Sprintf("%.2f PB", x/1e15)
	case ax >= 1e12:
		return fmt.Sprintf("%.2f TB", x/1e12)
	case ax >= 1e9:
		return fmt.Sprintf("%.2f GB", x/1e9)
	case ax >= 1e6:
		return fmt.Sprintf("%.2f MB", x/1e6)
	case ax >= 1e3:
		return fmt.Sprintf("%.1f KB", x/1e3)
	}
	return fmt.Sprintf("%.0f B", x)
}

func fbs(x float64) string { return fb(x) + "/s" }

func fn(x float64) string { // a count
	switch ax := math.Abs(x); {
	case ax >= 1e9:
		return fmt.Sprintf("%.2fG", x/1e9)
	case ax >= 1e6:
		return fmt.Sprintf("%.2fM", x/1e6)
	case ax >= 1e4:
		return fmt.Sprintf("%.1fk", x/1e3)
	case ax >= 100:
		return fmt.Sprintf("%.0f", x)
	case ax >= 10:
		return fmt.Sprintf("%.1f", x)
	}
	return fmt.Sprintf("%.2f", x)
}

func fr(x float64) string { return fn(x) + "/s" }

func fd(sec float64) string { // a duration
	switch {
	case sec >= 7200:
		return fmt.Sprintf("%.1f h", sec/3600)
	case sec >= 120:
		return fmt.Sprintf("%.1f min", sec/60)
	case sec >= 1:
		return fmt.Sprintf("%.1f s", sec)
	}
	return fmt.Sprintf("%.0f ms", sec*1000)
}

func fi(x float64) string { return fmt.Sprintf("%.0f", x) } // a count shown whole

func fp(x float64) string   { return fmt.Sprintf("%.1f%%", x*100) }
func fusd(x float64) string { return fmt.Sprintf("$%.0f", x) }

func dur(d time.Duration) string { return fd(d.Seconds()) }

// ---- layout

type table struct{ tw *tabwriter.Writer }

func newTable(w io.Writer) *table { return &table{tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)} }

func (t *table) row(cols ...string) { fmt.Fprintln(t.tw, "  "+strings.Join(cols, "\t")) }
func (t *table) flush()             { t.tw.Flush() }

func section(w io.Writer, title string) {
	fmt.Fprintf(w, "\n== %s %s\n\n", title, strings.Repeat("=", max(2, 74-len(title))))
}

func note(w io.Writer, format string, a ...any) { fmt.Fprintf(w, "  "+format+"\n", a...) }

// ---- report

// Report prints the whole model.
func Report(w io.Writer, m *Model) {
	in := m.In
	fmt.Fprintf(w, "Cowboy model: %s\n", in.Name)
	reportInputs(w, m)
	reportWorkload(w, m)
	reportDistributors(w, m)
	reportChunks(w, m)
	reportIngester(w, m)
	reportStaging(w, m)
	reportIndexer(w, m)
	reportIdService(w, m)
	reportObjectStore(w, m)
	reportRaft(w, m)
	reportPolls(w, m)
	reportFindings(w, m)
	if in.Calibrate {
		reportCalibration(w, m)
	}
}

func onoff(b bool, yes, no string) string {
	if b {
		return yes
	}
	return no
}

func reportInputs(w io.Writer, m *Model) {
	in := m.In
	section(w, "Inputs")
	t := newTable(w)
	t.row("ingest", fbs(in.IngestBytesPerSec), fmt.Sprintf("peak x%.2f (5 min), x%.2f (%s, FlushMaxAge)", in.PeakFactor, sustainedPeak(in), dur(in.FlushMaxAge)))
	t.row("active streams", fn(in.ActiveStreams), onoff(in.DistinctPerWindow > 0, fmt.Sprintf("%.1f distinct per 12 h window per active stream, every class", in.DistinctPerWindow), "churn of each class as in the reference cell"))
	t.row("tenants", fi(in.Tenants), "")
	t.row("queries", fr(in.QueriesPerSec), fmt.Sprintf("%s of them reach unflushed data; queriers GET %s from the object store", fp(in.RecentQueryFraction), fr(in.QueryChunkGetsPerSec)))
	t.row("Distributors", fmt.Sprint(in.Distributors), fmt.Sprintf("staging object at %s or %s", fb(in.DistributorFlushBytes), dur(in.DistributorFlushInterval)))
	t.row("Ingester shards", fmt.Sprint(in.IngesterShards), fmt.Sprintf("x%d replicas on %d nodes (%.1f replicas per node)", in.Replication, in.IngesterNodes, float64(in.IngesterShards*in.Replication)/float64(in.IngesterNodes)))
	t.row("StagingService shards", fmt.Sprint(in.StagingShards), fmt.Sprintf("key buckets: %d bits = %d", in.BucketBits, 1<<in.BucketBits))
	t.row("Indexer shards", fmt.Sprint(in.IndexerShards), "")
	t.row("IdService shards", fmt.Sprint(in.IdServiceShards), "by tenant partition (5.3); what the report gives for the IdService is one shard's, the partitions spread evenly")
	t.row("flush", fmt.Sprintf("run cut at a chunk of %s or %s", fb(in.ChunkTargetBytes), dur(in.FlushMaxAge)), fmt.Sprintf("local retain %s, retention %d days", dur(in.LocalRetain), in.RetentionDays))
	t.row("loops", fmt.Sprintf("sync %s, flush %s, report %s", dur(in.SyncInterval), dur(in.FlushInterval), dur(in.ReportInterval)), fmt.Sprintf("tick %s, GC %s, staging GC %s", dur(in.TickInterval), dur(in.GCInterval), dur(in.StagingGC)))
	t.row("leader workers (DESIGN.md 9.2)", onoff(in.LeaderWorkersNative, "native: leader's work once per shard", fmt.Sprintf("no: every replica repeats it, x%d", in.Replication)), "")
	t.row("slice listing", onoff(in.IncrementalSliceList, "incremental", "full list of unfinalized slices every sync"), "")
	t.row("Distributor cache", onoff(in.DistributorCacheByHash, "keyed by hash (DESIGN.md 11.1 fix)", "keyed by label string"), "")
	t.row("slice fetch", onoff(in.NodeCoalescedFetch, "one range GET per node", "one range GET per replica"), "")
	t.flush()
}

func reportWorkload(w io.Writer, m *Model) {
	in, wl, a := m.In, m.W, m.Avg
	section(w, "Workload (shape from the reference cell)")
	t := newTable(w)
	t.row("lines", fr(wl.Lines), fmt.Sprintf("mean line %s", fb(wl.LineBytes)))
	t.row("push requests", fr(a.Dist.PushReq), fmt.Sprintf("%s decoded each; %s on the wire", fb(pushRequestRawBytes), fbs(a.Dist.RateCell/wireCompression)))
	t.row("stream batches", fr(a.Dist.Batches), fmt.Sprintf("%.2f streams in each push request", a.Dist.Batches/a.Dist.PushReq))
	t.row("distinct streams / 12 h window", fn(wl.Distinct), fmt.Sprintf("%.1f per active stream; %s new IDs a second", wl.Distinct/in.ActiveStreams, fn(a.Ids.NewStreams*float64(in.IdServiceShards))))
	t.flush()
	fmt.Fprintln(w)
	t = newTable(w)
	t.row("tenant class", "tenants", "bytes/s", "share", "streams", "bytes/s per stream", "line", "distinct / 12 h per active")
	for _, c := range wl.Classes {
		t.row(c.Name, fi(c.Tenants), fbs(c.Bytes), fp(c.Bytes/in.IngestBytesPerSec), fn(c.Streams), fbs(c.Bytes/math.Max(c.Streams, 1)), fb(c.LineBytes), fmt.Sprintf("%.1f", c.Distinct))
	}
	t.flush()
}

func reportDistributors(w io.Writer, m *Model) {
	a, p := &m.Avg.Dist, &m.Peak.Dist
	section(w, fmt.Sprintf("Distributors (%d)", m.In.Distributors))
	t := newTable(w)
	t.row("", "average", "peak (5 min)")
	t.row("raw ingest per Distributor", fbs(a.RateDist), fbs(p.RateDist))
	t.row("push requests per Distributor", fr(a.PushReqDist), fr(p.PushReqDist))
	t.row("bytes on the wire in", fbs(a.WireIn), fbs(p.WireIn))
	t.row("staging objects (PUT, registered K to a call)", fr(a.Obj), fr(p.Obj))
	t.row("  per Distributor", fr(a.ObjDist), fr(p.ObjDist))
	t.row("  time to fill one", fd(a.Fill), fd(p.Fill))
	t.row("  raw bytes of an object", fb(a.ObjRaw), fb(p.ObjRaw))
	t.row("  bytes in the object store", fb(a.ObjStaged), fb(p.ObjStaged))
	t.row("  stream entries", fn(a.Entries), fn(p.Entries))
	t.row("  entries per line", fp(a.Entries/(a.ObjRaw/m.W.LineBytes)), fp(p.Entries/(p.ObjRaw/m.W.LineBytes)))
	t.row("  non-empty key buckets", fn(a.NonEmptyBuckets), fn(p.NonEmptyBuckets))
	t.row("staged bytes to the object store", fbs(a.Staged), fbs(p.Staged))
	t.row("push ack latency (mean / worst)", fd(a.AckAvg)+" / "+fd(a.AckMax), fd(p.AckAvg)+" / "+fd(p.AckMax)+fmt.Sprintf("   (today: %s mean, 99.99%% within %s)", fd(todayAckMean), fd(todayAckWorst)))
	t.row("objects in the pipeline", fn(a.InFlight), fn(p.InFlight))
	t.row("stream cache entries", fn(a.CacheEntries), fn(p.CacheEntries))
	t.row("CPU (encode + parse)", fmt.Sprintf("%.1f cores", a.CPU), fmt.Sprintf("%.1f cores", p.CPU))
	t.flush()
	fmt.Fprintln(w)
	note(w, "peak RAM of a Distributor: %s", fb(p.RAM))
	t = newTable(w)
	t.row("  staging buffers (filling + in flight)", fb(p.BufferBytes))
	t.row("  heap of the buffered lines besides text", fb(p.LineBytes))
	t.row("  stream cache", fb(p.CacheBytes))
	t.row("  push requests in flight", fb(p.RequestBytes))
	t.row("  runtime base, and heap headroom x"+fmt.Sprintf("%.1f", heapHeadroom), fb(runtimeBaseBytes))
	t.flush()
}

func reportChunks(w io.Writer, m *Model) {
	a, p := &m.Avg.Chunk, &m.Peak.Chunk
	in := m.In
	section(w, "Flush: runs and chunks")
	t := newTable(w)
	t.row("", "average", "peak (5 min)")
	t.row("chunks (object-store PUT + Indexer ref)", fr(a.PerSec), fr(p.PerSec))
	t.row("chunks a day", fn(a.PerDay), fn(p.PerDay))
	t.row("chunk bytes", fbs(a.Bytes), fbs(p.Bytes))
	t.row("  a day", fb(a.Bytes*86400), fb(p.Bytes*86400))
	t.row("chunk size mean", fb(a.Avg), fb(p.Avg))
	t.row("chunk size p10 / p50 / p90 / p99", fmt.Sprintf("%s / %s / %s / %s", fb(a.P10), fb(a.P50), fb(a.P90), fb(a.P99)), "")
	t.row("per FlushMaxAge: closed by size / by age or the window / short-lived streams", fmt.Sprintf("%s / %s / %s", fn(a.BucketSize), fn(a.BucketEdge), fn(a.BucketTransient)), "")
	t.row("streams with data in a FlushMaxAge", fn(a.StreamsPerBucket), "")
	t.flush()
	fmt.Fprintln(w)
	note(w, "window boundary (every 12 h: every open run closes at once; runs also close on their own, FlushMaxAge after their first line), at the peak:")
	s := &m.Sust.Chunk
	t = newTable(w)
	t.row("  chunks to write", fmt.Sprintf("%s in all, %s per Ingester shard", fn(s.EdgeShard*float64(in.IngesterShards)), fn(s.EdgeShard)))
	if in.FlushSpread > 0 {
		t.row("  spread", fmt.Sprintf("each run is written up to %s after it closes", dur(in.FlushSpread)))
	}
	t.row("  flush rate of a shard", fmt.Sprintf("%s (batch %d runs per %s, %s PUTs in flight at %s)", fr(s.DrainRate), in.FlushBatch, dur(in.FlushInterval), fn(chunkPutConcurrency), fd(chunkPutLatency)))
	t.row("  time to write them", fd(s.DrainSec))
	t.row("  object-store PUTs during the drain", fr(s.PutBurst))
	t.row("age edges: runs that end together (first one after a boundary)", fmt.Sprintf("%s in all, %s per shard, in about %s: %s PUTs/s", fn(s.AgeEdgeRuns), fn(s.AgeEdgeShard), fd(s.AgeEdgeSec), fr(s.AgeEdgePut)))
	t.flush()
}

func reportIngester(w io.Writer, m *Model) {
	a, p, s := &m.Avg.Ing, &m.Peak.Ing, &m.Sust.Ing
	in := m.In
	section(w, fmt.Sprintf("Ingesters (%d shards x %d replicas on %d nodes)", in.IngesterShards, in.Replication, in.IngesterNodes))
	t := newTable(w)
	t.row("", "average", "peak (5 min)")
	t.row("raw ingest per shard", fbs(a.ShardRaw), fbs(p.ShardRaw))
	t.row("slices per staging object", fn(a.SlicesPerObj), fn(p.SlicesPerObj))
	t.row("slices adopted per shard", fr(a.SlicesShard), fr(p.SlicesShard))
	t.row("bytes of a slice", fb(a.SliceBytes), fb(p.SliceBytes))
	t.row("slice range GETs (all replicas)", fr(a.Gets), fr(p.Gets))
	t.row("download per replica", fbs(a.DownReplica), fbs(p.DownReplica))
	t.row("  slices adopted a second / a replica can fetch and append", fr(a.SlicesShard)+" / "+fr(a.DownCapacity), fr(p.SlicesShard)+" / "+fr(p.DownCapacity))
	t.row("download per node", fbs(a.DownNode), fbs(p.DownNode))
	t.row("local store appends per replica", fr(a.Appends), fr(p.Appends)+fmt.Sprintf("  (the store takes %s with %d writers, %s with one: measured)", fr(p.StoreCapacity), max(1, in.AppendConcurrency), fr(localStoreCapacity)))
	t.row("local store writes per replica", fbs(a.StoreWrite), fbs(p.StoreWrite))
	t.row("AdvanceStreams per shard (rows / requests)", fr(a.AdvanceRows)+" / "+fr(a.AdvanceUpdates), fr(p.AdvanceRows)+" / "+fr(p.AdvanceUpdates))
	t.row("GetStreamProgress rows, per shard (each replica from its own core)", fr(a.ProgressReads), fr(p.ProgressReads))
	t.row("QueryRecent per shard / per replica", fr(a.RecentShard)+" / "+fr(a.RecentRep), "")
	t.row("  disk read per replica", fbs(a.RecentBytes), "")
	t.flush()
	fmt.Fprintln(w)
	note(w, "at the 2 h peak:")
	t = newTable(w)
	t.row("  unfinalized slices a core lists (just before a window boundary)", fn(s.Unfinalized))
	t.row("  stream files per replica", fn(s.Files))
	t.row("  progress rows in a core / state per replica", fn(s.ProgressRows)+" / "+fb(s.ProgressState))
	t.row("  disk per replica (peak)", fb(s.DiskReplica))
	t.row("  disk per node (peak)", fb(s.DiskNode))
	t.row("  bytes per stream file (what a recent read pays per stream)", fb(s.DiskReplica/math.Max(s.Files, 1)))
	t.row("  RAM per replica (peak)", fb(s.RAMReplica))
	t.row("  RAM per node (peak)", fb(s.RAMNode))
	t.row("  rebuild of a replica", fmt.Sprintf("%s in %s GETs, %s", fb(s.RebuildBytes), fn(s.RebuildGets), fd(s.RebuildSec)))
	t.row("  rebuild of a node's replicas", fd(s.RebuildNodeSec))
	t.flush()
	fmt.Fprintln(w)
	note(w, "reads of a replica from its own core, every sync:")
	t = newTable(w)
	t.row("  ListSlices", fr(a.ListSlices), fbs(s.ListSliceBytes))
	t.row("  ListReports (on the replicas that report)", fr(a.ListReports), "")
	t.flush()
}

func reportStaging(w io.Writer, m *Model) {
	a, p, s := &m.Avg.Stg, &m.Peak.Stg, &m.Sust.Stg
	in := m.In
	section(w, fmt.Sprintf("StagingService (%d shards)", in.StagingShards))
	t := newTable(w)
	t.row("per shard", "average", "peak (5 min)")
	t.row("RegisterObjects (one for a cut)", fr(a.Reg), fr(p.Reg))
	t.row("  bytes of one request", fb(a.RegEntry), fb(p.RegEntry))
	t.row("ListPending calls (the polls)", fr(a.PollsShard), fr(p.PollsShard))
	t.row("  objects a poll finds waiting / pages", fmt.Sprintf("%s / %s", fn(a.PendingObjs), fn(a.PagesPerPoll)), fmt.Sprintf("%s / %s", fn(p.PendingObjs), fn(p.PagesPerPoll)))
	t.row("  Badger reads for the polls", fr(a.BadgerReadsPerSec), fr(p.BadgerReadsPerSec))
	t.row("marks received (adopted + flushed)", fr(a.MarksShard), fr(p.MarksShard))
	t.row("ReportSlices calls", fr(a.ReportCalls), fr(p.ReportCalls))
	t.row("DropObjects calls", fr(a.DropEntries), fr(p.DropEntries))
	t.row("Raft entries", fr(a.RaftEntries), fr(p.RaftEntries))
	t.row("Raft payload", fbs(a.RaftBytes), fbs(p.RaftBytes))
	t.flush()
	fmt.Fprintln(w)
	note(w, "state, at the 2 h peak: %s live objects (%s per shard), %s per replica; an object lives %s on average, %s at most", fn(s.LiveObjs), fn(s.LiveShard), fb(s.StateShard), fd(s.LifeAvg), fd(s.LifePeak))
	fmt.Fprintln(w)
	note(w, "bucket edge: %s objects complete together (at the 2 h peak):", fn(s.EdgeObjs))
	t = newTable(w)
	t.row("  flushed marks per shard", fn(s.EdgeMarksShard))
	t.row("  mark rate per shard", fr(s.EdgeMarkRate), fmt.Sprintf("(workers could send %s; a shard applies %s)", fr(s.EdgeWorkerRate), fr(markApplyCapacity)))
	t.row("  Raft payload per shard", fbs(s.EdgeBytesRate))
	t.row("  time to take them", fd(s.EdgeSec))
	t.row("  StagingGC", fmt.Sprintf("needs %s on average; %.0f requests in flight of %.0f objects each delete %s; the edge's %s objects take %s", fr(s.GCNeeded), s.GCInflight, s.GCBatch, fr(s.GCCap), fn(s.EdgeObjs), fd(s.GCEdgeSec)))
	t.flush()
}

func reportIndexer(w io.Writer, m *Model) {
	a, p, s := &m.Avg.Idx, &m.Peak.Idx, &m.Sust.Idx
	in := m.In
	section(w, fmt.Sprintf("Indexer (%d shards)", in.IndexerShards))
	t := newTable(w)
	t.row("", "average", "peak (5 min)")
	t.row("chunk references added", fr(a.Refs), fr(p.Refs))
	t.row("AddChunks updates (cell)", fr(a.AddUpdates), fr(p.AddUpdates))
	t.row("streams registered (cell)", fr(a.AddStreams), fr(p.AddStreams))
	t.row("Raft entries per shard", fr(a.RaftEntries), fr(p.RaftEntries))
	t.row("Raft payload per shard", fbs(a.RaftBytes), fbs(p.RaftBytes))
	t.row("SelectChunks (cell / per shard)", fr(a.Select)+" / "+fr(a.SelectShard), "")
	t.flush()
	fmt.Fprintln(w)
	note(w, "bucket edge, per shard: %s Raft entries, %s payload while the flush drains", fr(s.EdgeEntries), fbs(s.EdgeBytes))
	note(w, "window boundary, per shard: %s of labels to register in the first flush after it", fb(s.WindowBytes))
	note(w, "units per window: %s", fn(s.Units))
	note(w, "state: %s per window, %s over %d days; %s per replica", fb(s.StatePerWin), fb(s.StateTotal), in.RetentionDays, fb(s.StateShard))
}

func reportIdService(w io.Writer, m *Model) {
	a, p := &m.Avg.Ids, &m.Peak.Ids
	section(w, fmt.Sprintf("IdService (%d shards, per shard)", m.In.IdServiceShards))
	t := newTable(w)
	t.row("", "average", "peak (5 min)")
	t.row("new stream IDs", fr(a.NewStreams), fr(p.NewStreams))
	t.row("LookupStreams (reads: streams / calls)", fr(a.LookupRows)+" / "+fr(a.LookupCalls), fr(p.LookupRows)+" / "+fr(p.LookupCalls))
	t.row("TouchStreams (updates: streams / entries)", fr(a.TouchRows)+" / "+fr(a.TouchEntries), fr(p.TouchRows)+" / "+fr(p.TouchEntries))
	t.row("ResolveStreams updates", fr(a.ResolveEntry), fr(p.ResolveEntry))
	t.row("Raft entries", fr(a.RaftEntries), fr(p.RaftEntries))
	t.row("Raft payload", fbs(a.RaftBytes), fbs(p.RaftBytes))
	t.row("labels fetched by Ingester workers (streams / calls)", fr(a.LabelRows)+" / "+fr(a.LabelCalls), fr(p.LabelRows)+" / "+fr(p.LabelCalls))
	t.flush()
	fmt.Fprintln(w)
	note(w, "stored streams (%s): %s in the cell, %s on a shard, %s per replica", dur(time.Duration(evictAfterSeconds)*time.Second), fn(a.Stored*float64(m.In.IdServiceShards)), fn(a.Stored), fb(a.StateReplica))
}

func reportObjectStore(w io.Writer, m *Model) {
	a, p, e := &m.Avg.S3, &m.Peak.S3, &m.Sust.Chunk
	in := m.In
	section(w, "Object store")
	t := newTable(w)
	t.row("requests", "average", "peak (5 min)", "a day (average)")
	t.row("PUT staging objects", fr(a.PutStaging), fr(p.PutStaging), fn(a.PutStaging*86400))
	t.row("PUT chunks", fr(a.PutChunk), fr(p.PutChunk), fn(a.PutChunk*86400))
	t.row("GET slices (range)", fr(a.GetSlice), fr(p.GetSlice), fn(a.GetSlice*86400))
	t.row("GET chunks for queries", fr(a.GetQuery), fr(p.GetQuery), fn(a.GetQuery*86400))
	t.row("HEAD chunks (flush)", fr(a.Head), fr(p.Head), fn(a.Head*86400))
	t.row("DELETE staging objects", fr(a.Delete), fr(p.Delete), fn(a.Delete*86400))
	t.flush()
	fmt.Fprintln(w)
	note(w, "chunk PUTs at a window boundary: %s for %s (the average is %s)", fr(e.PutBurst), fd(e.DrainSec), fr(a.PutChunk))
	fmt.Fprintln(w)
	t = newTable(w)
	t.row("objects and bytes", "")
	t.row("  staging objects live (2 h peak)", fn(m.Sust.S3.StagingLive), fb(m.Sust.S3.StagingBytes))
	t.row(fmt.Sprintf("  chunk objects over %d days", in.RetentionDays), fn(a.ChunkObjs), fb(a.ChunkBytes))
	t.flush()
	fmt.Fprintln(w)
	t = newTable(w)
	t.row("cost a day (list prices)", "")
	t.row("  PUT", fusd(a.CostPut))
	t.row("  GET and HEAD", fusd(a.CostGet))
	t.row("  storage (steady state)", fusd(a.CostStorage))
	t.row("  Raft across AZs", fusd(a.CostCrossAZ), fmt.Sprintf("%s a day", fb(a.CrossAZBytesDay)))
	t.flush()
}

func reportRaft(w io.Writer, m *Model) {
	in := m.In
	section(w, "Raft traffic per shard")
	note(w, "payload bytes of the log, per shard; the leader sends each entry to %d followers, in other AZs", in.Replication-1)
	fmt.Fprintln(w)
	t := newTable(w)
	t.row("application", "shards", "entries/s avg", "peak", "boundary", "payload avg", "peak", "boundary", "leader out (peak)")
	e := func(x float64) string { return fr(x) }
	b := func(x float64) string { return fbs(x) }
	out := func(x float64) string { return fbs(x * float64(in.Replication-1)) }
	sg, ig, xg := m.Avg, m.Peak, m.Sust
	t.row("StagingService", fmt.Sprint(in.StagingShards),
		e(sg.Stg.RaftEntries), e(ig.Stg.RaftEntries), e(xg.Stg.EdgeEntries),
		b(sg.Stg.RaftBytes), b(ig.Stg.RaftBytes), b(xg.Stg.EdgeBytesRate), out(math.Max(ig.Stg.RaftBytes, xg.Stg.EdgeBytesRate)))
	t.row("Ingester", fmt.Sprint(in.IngesterShards),
		e(sg.Ing.RaftEntries), e(ig.Ing.RaftEntries), "-",
		b(sg.Ing.RaftBytes), b(ig.Ing.RaftBytes), b(xg.Ing.RaftEdgeBytes), out(math.Max(ig.Ing.RaftBytes, xg.Ing.RaftEdgeBytes)))
	t.row("Indexer", fmt.Sprint(in.IndexerShards),
		e(sg.Idx.RaftEntries), e(ig.Idx.RaftEntries), e(xg.Idx.EdgeEntries),
		b(sg.Idx.RaftBytes), b(ig.Idx.RaftBytes), b(xg.Idx.EdgeBytes), out(math.Max(ig.Idx.RaftBytes, xg.Idx.EdgeBytes)))
	t.row("IdService", fmt.Sprint(in.IdServiceShards),
		e(sg.Ids.RaftEntries), e(ig.Ids.RaftEntries), "-",
		b(sg.Ids.RaftBytes), b(ig.Ids.RaftBytes), "-", out(ig.Ids.RaftBytes))
	t.flush()
	fmt.Fprintln(w)
	note(w, "Badger writes per replica at the peak, at x%.0f write amplification: StagingService %s, Ingester %s, Indexer %s, IdService %s",
		badgerWriteAmp, fbs(badgerWriteAmp*ig.Stg.RaftBytes), fbs(badgerWriteAmp*ig.Ing.RaftBytes), fbs(badgerWriteAmp*ig.Idx.RaftBytes), fbs(badgerWriteAmp*ig.Ids.RaftBytes))
}

func reportPolls(w io.Writer, m *Model) {
	in := m.In
	a, p := m.Avg, m.Peak
	section(w, "Polls and periodic calls")
	t := newTable(w)
	t.row("call", "who asks", "cell", "per target shard", "per replica of the asker")
	shards := float64(in.IngesterShards)
	t.row("ListPending", "Ingester workers -> every StagingService shard", fr(a.Stg.PollsCell), fr(a.Stg.PollsShard)+" per StagingService shard", fr(1/in.SyncInterval.Seconds())+" per StagingService shard")
	t.row("ListSlices", "every replica -> its core", fr(a.Ing.ListSlices*shards*float64(in.Replication)), fr(a.Ing.ListSlices*float64(in.Replication))+" per Ingester shard", fr(a.Ing.ListSlices))
	t.row("ListReports + AckReports", "report loop -> its core", fr(a.Ing.ListReports*shards), fr(a.Ing.ListReports)+" per Ingester shard", fr(1/in.ReportInterval.Seconds()))
	t.row("ReportSlices", "report loop -> every StagingService shard", fr(a.Stg.ReportCalls*float64(in.StagingShards)), fr(a.Stg.ReportCalls)+" per StagingService shard", fr(float64(in.StagingShards)/in.ReportInterval.Seconds()))
	t.row("Tick", "tick loop -> its core", fr(a.Ing.RaftTick*shards), fr(a.Ing.RaftTick)+" per Ingester shard", fr(1/in.TickInterval.Seconds()))
	t.row("ListDeletableObjects + DropObjects", "StagingGC", fr((a.Stg.ListDeletable+a.Stg.DropEntries)*float64(in.StagingShards)), fr(a.Stg.ListDeletable+a.Stg.DropEntries)+" per StagingService shard", "-")
	idShards := float64(in.IdServiceShards)
	t.row("TouchStreams", "Distributors -> IdService", fr(a.Ids.TouchEntries*idShards), fr(a.Ids.TouchEntries)+" per IdService shard", fr(idShards/in.TouchInterval.Seconds()))
	t.row("LookupStreams", "Distributors -> IdService", fr(a.Ids.LookupCalls*idShards), fr(a.Ids.LookupCalls)+" per IdService shard", "-")
	t.row("GetStreams", "Ingester workers -> IdService", fr(a.Ids.LabelCalls*idShards), fr(a.Ids.LabelCalls)+" per IdService shard", "-")
	t.row("AddChunks", "flush loops -> Indexer", fr(a.Idx.AddUpdates), fr(a.Idx.AddUpdates/float64(in.IndexerShards))+" per Indexer shard", "-")
	t.row("SelectChunks", "Queriers -> Indexer", fr(a.Idx.Select), fr(a.Idx.SelectShard)+" per Indexer shard", "-")
	t.row("QueryRecent", "Queriers -> every Ingester shard", fr(a.Ing.RecentShard*shards), fr(a.Ing.RecentShard)+" per Ingester shard", fr(a.Ing.RecentRep))
	t.flush()
	fmt.Fprintln(w)
	note(w, "at the 5-minute peak ListPending is %s per StagingService shard", fr(p.Stg.PollsShard))
}

// findings are the places where a number is past a warning threshold of constants.go.
func findings(m *Model) []string {
	in := m.In
	var out []string
	warn := func(format string, a ...any) { out = append(out, fmt.Sprintf(format, a...)) }
	p, s := m.Peak, m.Sust

	if x := p.Dist.AckAvg; x > todayAckMean {
		warn("Push ack: %s on average at the peak, more than today's %s: the buffer is %s and a PUT takes %s (DESIGN.md 5.1).", fd(x), fd(todayAckMean), dur(in.DistributorFlushInterval), fd(p.Dist.PutSec))
	}
	if x := p.Dist.AckMax; x > todayAckWorst {
		warn("Push ack: %s at worst at the peak, more than the %s that 99.99%% of pushes take today (DESIGN.md 5.1).", fd(x), fd(todayAckWorst))
	}
	if x := p.Ids.RaftEntries; x > warnRaftEntries {
		warn("IdService: %s Raft entries/s on a shard of %d (limit %s). Touches dominate: every Distributor reports every stream.", fr(x), in.IdServiceShards, fr(warnRaftEntries))
	}
	if x := p.Ids.RaftBytes; x > warnRaftBytes {
		warn("IdService: %s of Raft payload on a shard of %d (limit %s); %s touched streams a second.", fbs(x), in.IdServiceShards, fbs(warnRaftBytes), fn(p.Ids.TouchRows))
	}
	if x := p.Ids.TouchRows + p.Ids.NewStreams*2; x > warnRowsPerSec {
		warn("IdService: %s stream rows updated per second on a shard of %d (limit %s): %s touches from %d Distributors, each reporting every stream it sees once per %s.", fr(x), in.IdServiceShards, fr(warnRowsPerSec), fr(p.Ids.TouchRows), in.Distributors, dur(in.TouchGranularity))
	}
	if late := in.CacheIdleTTL + in.TouchGranularity + in.TouchInterval; late.Seconds() >= activeWindowSeconds {
		warn("IdService: a Distributor caches a stream for %s after its last push and the IdService hears of it up to %s late (touch granularity %s, interval %s): not shorter than the active window of %s, so a stream could be pushed from the cache after the IdService stopped counting it (the gateway refuses this).",
			fd(in.CacheIdleTTL.Seconds()), fd((in.TouchGranularity + in.TouchInterval).Seconds()), dur(in.TouchGranularity), dur(in.TouchInterval), fd(activeWindowSeconds))
	}
	if x := s.Ids.StateReplica; x > warnStateBytes {
		warn("IdService: %s of state per replica, on a shard of %d (limit %s).", fb(x), in.IdServiceShards, fb(warnStateBytes))
	}
	for _, c := range []struct {
		name         string
		e, b, ee, eb float64
	}{
		{"StagingService", p.Stg.RaftEntries, p.Stg.RaftBytes, 0, s.Stg.EdgeBytesRate},
		{"Indexer", p.Idx.RaftEntries, p.Idx.RaftBytes, s.Idx.EdgeEntries, s.Idx.EdgeBytes},
	} {
		if c.e > warnRaftEntries {
			warn("%s: %s Raft entries/s per shard (limit %s).", c.name, fr(c.e), fr(warnRaftEntries))
		}
		if c.b > warnRaftBytes {
			warn("%s: %s of Raft payload per shard (limit %s).", c.name, fbs(c.b), fbs(warnRaftBytes))
		}
		if c.eb > warnRaftBytes {
			warn("%s: %s of Raft payload per shard at a window boundary (limit %s).", c.name, fbs(c.eb), fbs(warnRaftBytes))
		}
		if c.ee > warnRaftEntries {
			warn("%s: %s Raft entries/s per shard at a window boundary (limit %s).", c.name, fr(c.ee), fr(warnRaftEntries))
		}
	}
	if x := p.Stg.PollsShard; x > warnPollsPerShard {
		warn("StagingService: %s ListPending calls/s per shard (limit %s)%s.", fr(x), fr(warnPollsPerShard), onoff(!in.LeaderWorkersNative, ", multiplied by the replicas, which all poll", ""))
	}
	if s.Stg.EdgeSec > 30 {
		warn("StagingService: a bucket edge takes %s to deliver %s flushed marks per shard.", fd(s.Stg.EdgeSec), fn(s.Stg.EdgeMarksShard))
	}
	if x := in.ChunkTargetBytes; x < lokiChunkTargetBytes/2 {
		warn("Chunks: ChunkTargetBytes of %s is %s of Loki's %s target: the chunks are smaller and there are more of them. The cell writes %s chunks a day.", fb(x), fp(x/lokiChunkTargetBytes), fb(lokiChunkTargetBytes), fn(s.Chunk.PerDay))
	}
	if s.Stg.GCCap < s.Stg.GCNeeded {
		warn("StagingGC: %.0f requests in flight of %.0f objects each delete %s but %s are needed: staging objects pile up.", s.Stg.GCInflight, s.Stg.GCBatch, fr(s.Stg.GCCap), fr(s.Stg.GCNeeded))
	} else if s.Stg.GCEdgeSec > in.FlushMaxAge.Seconds()/2 {
		warn("StagingGC: the %s objects of a bucket edge take %s to delete (%.0f requests in flight of %.0f objects each), more than half a bucket; they stay in the object store that long.", fn(s.Stg.EdgeObjs), fd(s.Stg.GCEdgeSec), s.Stg.GCInflight, s.Stg.GCBatch)
	}
	if x := s.Ing.RebuildNodeSec; x > warnRebuildSec {
		warn("Ingester: a node that loses its disk takes %s to rebuild its %.0f replicas (%s each, %s GETs); limit %s.", fd(x), float64(in.IngesterShards*in.Replication)/float64(in.IngesterNodes), fb(s.Ing.RebuildBytes), fn(s.Ing.RebuildGets), fd(warnRebuildSec))
	}
	if x := s.Ing.ListSliceBytes; x > warnListBytes {
		warn("Ingester: every replica reads %s from its own core (limit %s): ListSlices returns %s unfinalized slices every sync.", fbs(x), fbs(warnListBytes), fn(s.Ing.Unfinalized))
	}
	if x := p.Ing.DownCapacity; x < p.Ing.SlicesShard {
		warn("Ingester: a replica can fetch and append slices at %s (%d fetches at once, a GET of %s each, and the store's appends) and its shard adopts them at %s: the replicas fall behind, and a pushed line is visible later and later.", fr(x), max(1, in.DownloadConcurrency), fd(getLatency), fr(p.Ing.SlicesShard))
	}
	if x := p.Ing.Appends; x > p.Ing.StoreCapacity {
		warn("Ingester: %s local-store appends/s per replica, past the %s the prototype measured with %d writers (DESIGN.md 11.2).", fr(x), fr(p.Ing.StoreCapacity), max(1, in.AppendConcurrency))
	}
	if x := s.Ing.DiskNode; x > warnDiskPerNode {
		warn("Ingester: %s of disk per node (limit %s).", fb(x), fb(warnDiskPerNode))
	}
	if x := s.Ing.RAMReplica; x > warnReplicaRAM {
		warn("Ingester: %s of RAM per replica (limit %s).", fb(x), fb(warnReplicaRAM))
	}
	if x := s.Chunk.PutBurst; x > warnPutBurst {
		warn("Object store: %s chunk PUTs/s for %s at every window boundary (limit %s before SlowDown).", fr(x), fd(s.Chunk.DrainSec), fr(warnPutBurst))
	}
	if x := s.Idx.StateShard; x > warnStateBytes {
		warn("Indexer: %s of state per replica (limit %s).", fb(x), fb(warnStateBytes))
	}
	if !in.LeaderWorkersNative {
		warn("Without leader workers every replica repeats the leader's work: polls, reports, ticks, finalizes, HEADs and AddChunks are x%d.", in.Replication)
	}
	return out
}

func reportFindings(w io.Writer, m *Model) {
	section(w, "Findings")
	fs := findings(m)
	if len(fs) == 0 {
		note(w, "nothing is past a warning threshold")
		return
	}
	for _, f := range fs {
		note(w, "! %s", f)
	}
}

// The reference cell, for the calibration block.
const (
	prodChunksPerDayZoneA = 35.26e6 // chunks stored by one ingester zone in a day
	prodChunkBytesPerSec  = 3.10e8
	prodChunksFull        = 16.2e6 // of them cut because the chunk was full (reason "full"), a day
	prodDistributorRSS    = 4.75e9
	prodIngesterRAM       = 9.76e9
	prodIngesterDisk      = 10.17e9
	prodIngesters         = 182   // both zones
	todayProduceMean      = 0.378 // seconds: the Kafka produce a Distributor waits for
	prodPutMean           = 0.044 // seconds: WarpStream's PUT of a 0.97 MB file
	prodPutP99            = 0.099
	prodBatches           = 135.6e3 // stream batches per second at the Distributors
	prodStreamsPerPush    = 2.67
	prodEvictedPerSec     = 4.175e6 / 43200 // ingest-limits evictions, one zone
	prodCreatedPerSec     = 8.254e6 / 43200 // Ingester creations, one zone
)

// prodChunkShares is the share of the chunks of one ingester zone in each bucket of lokiChunkBuckets (and above the last), over 7 days.
var prodChunkShares = [...]float64{0.3867, 0.0338, 0.0288, 0.0247, 0.0244, 0.0232, 0.1161, 0.3623, 0, 0, 0}

func reportCalibration(w io.Writer, m *Model) {
	section(w, "Calibration against the reference cell (today's Loki, same traffic)")
	// The chunk rows are the model with the run cut at Loki's target, the size the reference cell cuts at; the rest is as configured.
	cm := m
	if m.In.ChunkTargetBytes != lokiChunkTargetBytes {
		in := m.In
		in.ChunkTargetBytes = lokiChunkTargetBytes
		cm = Run(in)
	}
	c := cm.Avg.Chunk
	t := newTable(w)
	t.row("", "model", "today")
	t.row("chunks a day", fn(c.PerDay), fn(prodChunksPerDayZoneA)+" (one zone)")
	t.row("chunk bytes/s", fbs(c.Bytes), fbs(prodChunkBytesPerSec))
	t.row("chunk size, mean", fb(c.Avg), fb(prodChunkBytesPerSec*86400/prodChunksPerDayZoneA))
	t.row("chunks closed by size / by age, idle or the window", fmt.Sprintf("%s / %s", fn((c.BucketSize/cm.In.FlushMaxAge.Seconds())*86400), fn(((c.BucketEdge+c.BucketTransient)/cm.In.FlushMaxAge.Seconds())*86400)), fmt.Sprintf("%s / %s (reason full / the rest)", fn(prodChunksFull), fn(prodChunksPerDayZoneA-prodChunksFull)))
	for _, b := range []struct {
		name       string
		from, upto int // the buckets from..upto of the histogram, upto included
		today      float64
	}{
		{"chunks up to 20 KB", 0, 0, prodChunkShares[0]},
		{"chunks of 20 to 640 KB", 1, 5, prodChunkShares[1] + prodChunkShares[2] + prodChunkShares[3] + prodChunkShares[4] + prodChunkShares[5]},
		{"chunks of 640 KB to 1.28 MB", 6, 6, prodChunkShares[6]},
		{"chunks of 1.28 to 2.56 MB (the full ones: Loki cuts at 1.5 MiB)", 7, 7, prodChunkShares[7]},
		{"chunks over 2.56 MB", 8, len(c.Hist) - 1, 0},
	} {
		var x float64
		for i := b.from; i <= b.upto; i++ {
			x += c.Hist[i]
		}
		t.row(b.name, fp(x), fp(b.today))
	}
	t.row("Distributors", fmt.Sprintf("%d, %s RAM at the peak", m.In.Distributors, fb(m.Peak.Dist.RAM)), fmt.Sprintf("%d, %s RSS on average", prodDistrib, fb(prodDistributorRSS)))
	t.row("Ingester replicas", fmt.Sprintf("%d, %s RAM, %s disk", m.In.IngesterShards*m.In.Replication, fb(m.Sust.Ing.RAMReplica), fb(m.Sust.Ing.DiskReplica)), fmt.Sprintf("%d (2 zones), %s RAM, %s disk (WAL)", prodIngesters, fb(prodIngesterRAM), fb(prodIngesterDisk)))
	t.row("object-store GETs from queries", fr(m.Avg.S3.GetQuery), fr(prodChunkGets))
	t.row("push ack latency (mean / worst)", fd(m.Avg.Dist.AckAvg)+" / "+fd(m.Avg.Dist.AckMax), fmt.Sprintf("%s mean (a Kafka produce %s of it), 99.99%% within %s", fd(todayAckMean), fd(todayProduceMean), fd(todayAckWorst)))
	t.row("object-store PUT of a 1 MB file", fd(putLatency+1e6/putBandwidth), fmt.Sprintf("%s (WarpStream's 0.97 MB files; p99 %s)", fd(prodPutMean), fd(prodPutP99)))
	t.row("stream batches (the Distributors' parse)", fr(m.Avg.Dist.Batches), fr(prodBatches))
	t.row("streams per push request", fmt.Sprintf("%.2f", m.Avg.Dist.Batches/m.Avg.Dist.PushReq), fmt.Sprintf("%.2f", prodStreamsPerPush))
	t.row("new stream IDs a second", fr(m.Avg.Ids.NewStreams*float64(m.In.IdServiceShards)), fmt.Sprintf("%s evicted by ingest-limits, %s created by an Ingester (zone a)", fr(prodEvictedPerSec), fr(prodCreatedPerSec)))
	t.flush()
	fmt.Fprintln(w)
	note(w, "Today's Ingester cuts a chunk at 1.5 MiB compressed, after 30 min idle or at 2 h; Cowboy cuts a run when the chunk it makes is ChunkTargetBytes")
	note(w, "(%s here), and at the window boundary. The chunk rows above are the model with ChunkTargetBytes at Loki's %s, so they compare like with like.", fb(m.In.ChunkTargetBytes), fb(lokiChunkTargetBytes))
	note(w, "Loki's chunk size histogram has buckets that double, so a quantile read off it (p90 2.23 MB) is")
	note(w, "interpolated inside the 1.28 to 2.56 MB bucket, where no chunk is bigger than 1.57 MB: the shares of the buckets are what is compared. The stream-rate")
	note(w, "spread (sigma %.1f) moves the chunk count and the small-chunk tail; tune it against this block.", streamRateSigma)
}
