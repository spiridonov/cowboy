package main

import (
	"fmt"
	"io"
	"time"
)

// A sweep runs one profile again and again with one thing changed, and prints the numbers that move side by side. Add one here to
// ask "what if" without touching a profile.

type variant struct {
	label string
	apply func(*Inputs)
}

type sweep struct {
	name  string
	about string
	vars  []variant
}

func hours(h float64) func(*Inputs) {
	return func(in *Inputs) { in.FlushMaxAge = time.Duration(h * float64(time.Hour)) }
}

func mib(n float64) func(*Inputs) {
	return func(in *Inputs) { in.ChunkTargetBytes = n * (1 << 20) }
}

func both(fs ...func(*Inputs)) func(*Inputs) {
	return func(in *Inputs) {
		for _, f := range fs {
			f(in)
		}
	}
}

func spread(minutes float64) func(*Inputs) {
	return func(in *Inputs) { in.FlushSpread = time.Duration(minutes * float64(time.Minute)) }
}

func objects(k int) func(*Inputs) { return func(in *Inputs) { in.ObjectsPerFlush = k } }

func interval(ms float64) func(*Inputs) {
	return func(in *Inputs) { in.DistributorFlushInterval = time.Duration(ms * float64(time.Millisecond)) }
}

func deletes(batch, concurrency int) func(*Inputs) {
	return func(in *Inputs) { in.DeleteBatch, in.DeleteConcurrency = batch, concurrency }
}

func touches(minutes float64) func(*Inputs) {
	return func(in *Inputs) { in.TouchGranularity = time.Duration(minutes * float64(time.Minute)) }
}

func idShards(n int) func(*Inputs) {
	return func(in *Inputs) { in.IdServiceShards = n }
}

func shards(n int) func(*Inputs) {
	return func(in *Inputs) {
		perNode := float64(in.IngesterShards*in.Replication) / float64(in.IngesterNodes)
		in.IngesterShards = n
		in.IngesterNodes = max(1, int(float64(n*in.Replication)/perNode+0.5))
	}
}

var sweeps = []sweep{
	{"flush-max-age", "how long a stream's lines wait at most, counted from its first line; a run is also cut at the end of a 12 h window, so it need not divide 12 h.", []variant{
		{"1h", hours(1)}, {"2h", hours(2)}, {"3h", hours(3)}, {"4h", hours(4)}, {"5h", hours(5)}, {"6h", hours(6)}, {"8h", hours(8)}, {"12h", hours(12)},
	}},
	{"flush", "FlushMaxAge together with the size of the chunk at which a run is cut.", []variant{
		{"2h 2.5MiB", both(hours(2), mib(2.5))}, {"2h 5MiB", both(hours(2), mib(5))}, {"4h 2.5MiB", both(hours(4), mib(2.5))},
		{"6h 2.5MiB", both(hours(6), mib(2.5))}, {"12h 2.5MiB", both(hours(12), mib(2.5))}, {"12h 5MiB", both(hours(12), mib(5))},
	}},
	{"distributor-flush-interval", "how long a push waits in the Distributor's buffer: the ack latency against the number of staging objects (DESIGN.md 5.1).", []variant{
		{"100ms", interval(100)}, {"200ms", interval(200)}, {"250ms", interval(250)}, {"300ms", interval(300)}, {"500ms", interval(500)}, {"1s", interval(1000)},
	}},
	{"objects-per-flush", "how many objects a Distributor cuts each buffer into, by key range, and writes in parallel (DESIGN.md 5.1).", []variant{
		{"1", objects(1)}, {"2", objects(2)}, {"4", objects(4)}, {"8", objects(8)}, {"16", objects(16)}, {"32", objects(32)},
	}},
	{"flush-spread", "how long after a run closes it may be written (a delay from the stream ID, not in the design; the chunk is the same).", []variant{
		{"0", func(in *Inputs) { in.FlushSpread = 0 }}, {"10m", spread(10)}, {"30m", spread(30)}, {"1h", spread(60)}, {"2h", spread(120)},
	}},
	{"chunk-target-bytes", "the compressed size of the chunk at which a stream's run is cut (the default is 2.5 MiB, Loki's target is 1.5 MiB).", []variant{
		{"1.5MiB", mib(1.5)}, {"2MiB", mib(2)}, {"2.5MiB", mib(2.5)}, {"3MiB", mib(3)}, {"4MiB", mib(4)}, {"5MiB", mib(5)},
	}},
	{"staging-gc", "how the collector deletes the staging objects: one DELETE at a time, requests in parallel, and the object store's multi-object delete (batch, concurrency).", []variant{
		{"1, 1", deletes(1, 1)}, {"1, 16", deletes(1, 16)}, {"100, 4", deletes(100, 4)}, {"100, 16", deletes(100, 16)}, {"1000, 16", deletes(1000, 16)},
	}},
	{"touch-granularity", "how often a Distributor reports a stream it keeps seeing to the IdService (the cache time plus this must stay below the active window of 2 h).", []variant{
		{"1m", touches(1)}, {"5m", touches(5)}, {"10m", touches(10)}, {"15m", touches(15)}, {"30m", touches(30)}, {"45m", touches(45)},
	}},
	{"idservice-shards", "the number of IdService shards (DESIGN.md 5.3): the touches, lookups, resolves and stored rows are divided between them.", []variant{
		{"1", idShards(1)}, {"2", idShards(2)}, {"4", idShards(4)}, {"8", idShards(8)}, {"16", idShards(16)}, {"32", idShards(32)},
	}},
	{"ingester-shards", "the number of Ingester shards, with as many replicas per node as the profile has.", []variant{
		{"16", shards(16)}, {"32", shards(32)}, {"64", shards(64)}, {"128", shards(128)},
	}},
	{"distributors", "the number of Distributors.", []variant{
		{"14", func(in *Inputs) { in.Distributors = 14 }}, {"28", func(in *Inputs) { in.Distributors = 28 }},
		{"56", func(in *Inputs) { in.Distributors = 56 }}, {"112", func(in *Inputs) { in.Distributors = 112 }},
	}},
}

func findSweep(name string) (sweep, bool) {
	for _, s := range sweeps {
		if s.name == name {
			return s, true
		}
	}
	return sweep{}, false
}

func perDay(m *Model, perBucket float64) float64 {
	return perBucket * 86400 / m.In.FlushMaxAge.Seconds()
}

// sweepRows are the numbers a flush or topology change moves.
var sweepRows = []matrixRow{
	{"chunks a day", func(m *Model) string { return fn(m.Avg.Chunk.PerDay) }},
	{"  closed by size / by age or the window / short-lived", func(m *Model) string {
		c := m.Avg.Chunk
		return fmt.Sprintf("%s / %s / %s", fn(perDay(m, c.BucketSize)), fn(perDay(m, c.BucketEdge)), fn(perDay(m, c.BucketTransient)))
	}},
	{"chunk size: mean / p10", func(m *Model) string { return fb(m.Avg.Chunk.Avg) + " / " + fb(m.Avg.Chunk.P10) }},
	{"chunk and staging PUT cost a day", func(m *Model) string { return fusd(m.Avg.S3.CostPut) }},
	{"Indexer state per window", func(m *Model) string { return fb(m.Avg.Idx.StatePerWin) }},
	{"window boundary: chunks per shard / time to write", func(m *Model) string {
		return fn(m.Sust.Chunk.EdgeShard) + " / " + fd(m.Sust.Chunk.DrainSec)
	}},
	{"window boundary: chunk PUTs/s (whole cell)", func(m *Model) string { return fr(m.Sust.Chunk.PutBurst) }},
	{"age edge (first after a boundary): runs / chunk PUTs/s", func(m *Model) string {
		return fn(m.Sust.Chunk.AgeEdgeRuns) + " / " + fr(m.Sust.Chunk.AgeEdgePut)
	}},
	{"window boundary: Indexer Raft entries/s per shard", func(m *Model) string { return fr(m.Sust.Idx.EdgeEntries) }},
	{"window boundary: marks per StagingService shard / time", func(m *Model) string {
		return fn(m.Sust.Stg.EdgeMarksShard) + " / " + fd(m.Sust.Stg.EdgeSec)
	}},
	{"window boundary: objects to delete / time (StagingGC)", func(m *Model) string {
		return fn(m.Sust.Stg.EdgeObjs) + " / " + fd(m.Sust.Stg.GCEdgeSec)
	}},
	{"IdService touched streams / Raft payload (per shard, peak)", func(m *Model) string {
		return fr(m.Peak.Ids.TouchRows) + " / " + fbs(m.Peak.Ids.RaftBytes)
	}},
	{"peak over FlushMaxAge", func(m *Model) string { return fmt.Sprintf("x%.2f", sustainedPeak(m.In)) }},
	{"Ingester disk per replica / per node", func(m *Model) string { return fb(m.Sust.Ing.DiskReplica) + " / " + fb(m.Sust.Ing.DiskNode) }},
	{"stream files per replica / bytes per file", func(m *Model) string {
		return fn(m.Sust.Ing.Files) + " / " + fb(m.Sust.Ing.DiskReplica/m.Sust.Ing.Files)
	}},
	{"Ingester RAM per replica", func(m *Model) string { return fb(m.Sust.Ing.RAMReplica) }},
	{"unfinalized slices per core", func(m *Model) string { return fn(m.Sust.Ing.Unfinalized) }},
	{"ListSlices read per replica", func(m *Model) string { return fbs(m.Sust.Ing.ListSliceBytes) }},
	{"staging objects live / bytes in the object store", func(m *Model) string {
		return fn(m.Sust.S3.StagingLive) + " / " + fb(m.Sust.S3.StagingBytes)
	}},
	{"rebuild of a replica: bytes / GETs / time", func(m *Model) string {
		g := m.Sust.Ing
		return fb(g.RebuildBytes) + " / " + fn(g.RebuildGets) + " / " + fd(g.RebuildSec)
	}},
	{"rebuild of a node's replicas", func(m *Model) string { return fd(m.Sust.Ing.RebuildNodeSec) }},
	{"object store cost a day (PUT + GET + storage)", func(m *Model) string {
		return fusd(m.Avg.S3.CostPut + m.Avg.S3.CostGet + m.Avg.S3.CostStorage)
	}},
	{"findings", func(m *Model) string { return fmt.Sprint(len(findings(m))) }},
}

// ackRows are the numbers the Distributor's buffer interval moves: the latency of a push, and the cost of the objects that follow.
var ackRows = []matrixRow{
	{"push ack at the peak: mean / worst (today 0.51 s / 1 s)", func(m *Model) string {
		return fd(m.Peak.Dist.AckAvg) + " / " + fd(m.Peak.Dist.AckMax)
	}},
	{"  within today's limits", func(m *Model) string {
		if m.Peak.Dist.AckAvg <= todayAckMean && m.Peak.Dist.AckMax <= todayAckWorst {
			return "yes"
		}
		return "NO"
	}},
	{"staging objects/s (average)", func(m *Model) string { return fr(m.Avg.Dist.Obj) }},
	{"  slices per object", func(m *Model) string { return fn(m.Avg.Ing.SlicesPerObj) }},
	{"object: raw / in the object store", func(m *Model) string { return fb(m.Avg.Dist.ObjRaw) + " / " + fb(m.Avg.Dist.ObjStaged) }},
	{"  stream entries per object / share of the bytes", func(m *Model) string {
		d := m.Avg.Dist
		return fn(d.Entries) + " / " + fp(d.Entries*stagingEntryBytes/d.ObjStaged)
	}},
	{"staged bytes to the object store", func(m *Model) string { return fbs(m.Avg.Dist.Staged) }},
	{"slice range GETs (all replicas)", func(m *Model) string { return fr(m.Avg.Ing.Gets) }},
	{"slice GET cost a day", func(m *Model) string { return fusd(m.Avg.Ing.Gets * 86400 / 1e6 * priceGetPerMillion) }},
	{"staging PUT cost a day", func(m *Model) string { return fusd(m.Avg.Dist.Obj * 86400 / 1e6 * pricePutPerMillion) }},
	{"RegisterObjects per StagingService shard (one for a cut)", func(m *Model) string { return fr(m.Avg.Stg.Reg) }},
	{"StagingService Raft payload per shard (average)", func(m *Model) string { return fbs(m.Avg.Stg.RaftBytes) }},
	{"StagingService marks per shard", func(m *Model) string { return fr(m.Avg.Stg.MarksShard) }},
	{"Ingester local-store appends per replica", func(m *Model) string { return fr(m.Avg.Ing.Appends) }},
	{"Ingester Raft entries per shard", func(m *Model) string { return fr(m.Avg.Ing.RaftEntries) }},
	{"Distributor RAM (peak)", func(m *Model) string { return fb(m.Peak.Dist.RAM) }},
	{"findings", func(m *Model) string { return fmt.Sprint(len(findings(m))) }},
}

// rowsOf are the rows of the sweeps that print something other than sweepRows.
var rowsOf = map[string][]matrixRow{"distributor-flush-interval": ackRows, "objects-per-flush": ackRows}

// Sweep runs a sweep on a profile and prints the numbers side by side.
func Sweep(w io.Writer, sw sweep, in Inputs) {
	fmt.Fprintf(w, "Sweep %s on %s\n%s\n\n", sw.name, in.Name, sw.about)
	var heads []string
	var ms []*Model
	for _, v := range sw.vars {
		x := in
		v.apply(&x)
		heads = append(heads, v.label)
		ms = append(ms, Run(x))
	}
	rows := sweepRows
	if r, ok := rowsOf[sw.name]; ok {
		rows = r
	}
	printMatrix(w, heads, ms, rows)
}
