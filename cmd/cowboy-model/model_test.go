package main

import (
	"bytes"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBuildWorkloadConservesTheInputs(t *testing.T) {
	for _, name := range profileOrder {
		in := profiles[name]
		w := BuildWorkload(in)

		var bytesSum, streams, tenants, lines, pointBytes, pointStreams, pointLines float64
		for _, c := range w.Classes {
			bytesSum += c.Bytes
			streams += c.Streams
			tenants += c.Tenants
			lines += c.Lines
		}
		for _, p := range w.Points {
			pointBytes += p.N * p.Rate
			pointStreams += p.N
			pointLines += p.N * p.Lam
		}
		require.InEpsilon(t, in.IngestBytesPerSec, bytesSum, 1e-9, name)
		require.InEpsilon(t, in.ActiveStreams, streams, 1e-9, name)
		require.InEpsilon(t, in.Tenants, tenants, 1e-9, name)
		require.InEpsilon(t, in.IngestBytesPerSec, pointBytes, 1e-9, name)
		require.InEpsilon(t, in.ActiveStreams, pointStreams, 1e-9, name)
		require.InEpsilon(t, lines, pointLines, 1e-9, name)
		require.InEpsilon(t, w.Lines, lines, 1e-9, name)
		require.InEpsilon(t, in.IngestBytesPerSec/w.Lines, w.LineBytes, 1e-9, name)
	}
}

func TestBuildWorkloadKeepsTheShapeOfTheReferenceCell(t *testing.T) {
	var refBytes, refStreams float64
	for _, c := range prodClasses {
		refBytes += c.Bytes
		refStreams += c.Streams
	}
	in := profiles["B"]
	w := BuildWorkload(in)
	for i, c := range prodClasses {
		require.InEpsilon(t, c.Bytes/refBytes, w.Classes[i].Bytes/in.IngestBytesPerSec, 1e-9)
		require.InEpsilon(t, c.Streams/refStreams, w.Classes[i].Streams/in.ActiveStreams, 1e-9)
	}
}

func TestAvgLineBytesOverridesTheMeanLine(t *testing.T) {
	in := profiles["prod"]
	in.AvgLineBytes = 150
	w := BuildWorkload(in)
	require.InEpsilon(t, 150.0, w.LineBytes, 1e-9)
	// fewer bytes per line means more lines for the same bytes
	require.Greater(t, w.Lines, BuildWorkload(profiles["prod"]).Lines*5)
}

func TestLognormalMultipliers(t *testing.T) {
	m := lognormalMultipliers(40, 1.5)
	var sum float64
	for i, x := range m {
		sum += x
		if i > 0 {
			require.Greater(t, x, m[i-1], "ascending")
		}
	}
	require.InEpsilon(t, 40.0, sum, 1e-12, "unit mean")
	// a wider spread puts more of the mass in the thick end
	wide := lognormalMultipliers(40, 2.5)
	require.Greater(t, wide[39], m[39])
	require.Less(t, wide[0], m[0])
	// no spread, no difference
	for _, x := range lognormalMultipliers(10, 0) {
		require.InEpsilon(t, 1.0, x, 1e-12)
	}
}

func TestQuantiles(t *testing.T) {
	xs := []weighted{{v: 100, n: 1}, {v: 1, n: 8}, {v: 10, n: 1}}
	got := quantiles(xs, 0.1, 0.5, 0.85, 0.95, 1)
	require.Equal(t, []float64{1, 1, 10, 100, 100}, got)
	require.Equal(t, []float64{0, 0}, quantiles(nil, 0.5, 0.9))
}

func TestPow2ceil(t *testing.T) {
	for in, want := range map[float64]float64{0: 1, 1: 1, 1.01: 2, 2: 2, 3: 4, 1024: 1024, 1025: 2048} {
		require.EqualValues(t, want, pow2ceil(in), in)
	}
}

// DESIGN.md section 8 once gave the staging PUTs and the slice GETs of profiles A and B for a buffer of 128 MiB or 1 s. The model, with
// the same Distributors, flush size and shards and that interval, must give the same: it is the arithmetic, not the choice of the
// interval, that this pins (the interval is 250 ms now, DESIGN.md 5.1).
func TestDesignSectionEightIsReproducedForAOneSecondBuffer(t *testing.T) {
	oneSecond := func(in Inputs) Inputs { in.DistributorFlushInterval = time.Second; in.ObjectsPerFlush = 1; return in }
	a := Run(oneSecond(profiles["A"])).Avg
	require.InDelta(t, 37, a.Dist.Obj, 1.5, "profile A: 37 staging PUTs a second")
	require.InEpsilon(t, 7200, a.Ing.Gets, 0.05, "profile A: 7.2k slice GETs a second")

	b := Run(oneSecond(profiles["B"])).Avg
	require.InDelta(t, 75, b.Dist.Obj, 2, "profile B: 75 staging PUTs a second")
	require.InEpsilon(t, 28600, b.Ing.Gets, 0.05, "profile B: 28.6k slice GETs a second")
	// a slice is a 128th of an object, and every object has data for every shard at this size
	require.InDelta(t, 128, b.Ing.SlicesPerObj, 0.01)
	require.InEpsilon(t, b.Dist.ObjStaged/128, b.Ing.SliceBytes, 1e-9)
}

// DESIGN.md 11.2 says one entry per line puts 525,000 appends a second on a shard at profile B (lines of 150 B). That is the worst case, in
// which every line is a stream of its own; the traffic of the reference cell is far more skewed (most lines are in few streams), so
// without any agent batching the model is below it, and with batching far below.
func TestOneEntryPerLineIsTheWorstCaseOfR17(t *testing.T) {
	in := profiles["B"]
	in.AvgLineBytes = 150
	old := agentPushPeriod
	t.Cleanup(func() { agentPushPeriod = old })

	agentPushPeriod = 0
	worst := Run(in).Avg.Ing.Appends
	require.LessOrEqual(t, worst, 525000*1.05, "DESIGN.md 11.2's bound")
	require.Greater(t, worst, 100000.0)

	agentPushPeriod = 5
	batched := Run(in).Avg.Ing.Appends
	require.Less(t, batched, worst/2)
}

// The Distributors of the reference cell count 135,600 (stream, push request) pairs a second, 2.67 streams in each push request.
// The spread of stream rates and the agent period are fitted to it, so the model must stay on it.
func TestStreamArrivalsMatchTheReferenceCell(t *testing.T) {
	d := Run(profiles["prod"]).Avg.Dist
	require.InEpsilon(t, prodBatches, d.Batches, 0.05)
	require.InEpsilon(t, prodStreamsPerPush, d.Batches/d.PushReq, 0.10)
	// and the arrivals are far below the lines: a stream batch carries about 18 lines
	require.InEpsilon(t, 18, Run(profiles["prod"]).W.Lines/d.Batches, 0.15)
}

// Evictions of the ingest-limits service need a stream to be gone for a whole window, which is stricter than an Ingester removing
// it after it idled, so a class never has more evictions than creations.
func TestEvictionsAreNeverMoreThanCreations(t *testing.T) {
	for _, c := range prodClasses {
		require.LessOrEqual(t, c.Evicted12h, c.Created12h, c.Name)
		require.Positive(t, c.ActiveLim, c.Name)
	}
}

func TestChurnComesFromTheClassTableUnlessOverridden(t *testing.T) {
	in := profiles["prod"]
	require.Zero(t, in.DistinctPerWindow)
	w := BuildWorkload(in)
	var want, streams float64
	for i, c := range prodClasses {
		d := 1 + c.Evicted12h/c.ActiveLim
		require.InEpsilon(t, d, w.Classes[i].Distinct, 1e-12, c.Name)
		want += (d - 1) * w.Classes[i].Streams / windowSeconds
		streams += w.Classes[i].Streams
	}
	require.InEpsilon(t, want, w.NewPerSec, 1e-9)
	// small tenants churn more than the big ones
	require.Greater(t, w.Classes[0].Distinct, w.Classes[len(w.Classes)-1].Distinct)
	// and the cell is inside DESIGN.md 8's 3 to 5
	require.InDelta(t, 4, w.Distinct/streams, 1)

	in.DistinctPerWindow = 3
	w = BuildWorkload(in)
	for _, c := range w.Classes {
		require.EqualValues(t, 3, c.Distinct)
	}
	require.InEpsilon(t, 2*in.ActiveStreams/windowSeconds, w.NewPerSec, 1e-9)
	require.InEpsilon(t, 3*in.ActiveStreams, w.Distinct, 1e-9)
}

func TestMoreChurnMeansMoreNewIDsAndStoredStreams(t *testing.T) {
	in := profiles["prod"]
	in.DistinctPerWindow = 2
	low := Run(in)
	in.DistinctPerWindow = 8
	high := Run(in)
	require.Greater(t, high.Avg.Ids.NewStreams, 6*low.Avg.Ids.NewStreams)
	require.Greater(t, high.Avg.Ids.Stored, low.Avg.Ids.Stored)
	require.Greater(t, high.Avg.Chunk.BucketTransient, low.Avg.Chunk.BucketTransient)
	require.Greater(t, high.Avg.Idx.StatePerWin, low.Avg.Idx.StatePerWin)
	// the active streams stay the same, so what a Distributor holds in its cache grows only by the short-lived ones
	require.Greater(t, high.Avg.Dist.CacheEntries, low.Avg.Dist.CacheEntries)
	require.Less(t, high.Avg.Dist.CacheEntries, low.Avg.Dist.CacheEntries*1.5)
}

func TestPeakIsNotBelowAverage(t *testing.T) {
	for _, name := range profileOrder {
		m := Run(profiles[name])
		a, p := m.Avg, m.Peak
		for what, pair := range map[string][2]float64{
			"objects":         {a.Dist.Obj, p.Dist.Obj},
			"staged bytes":    {a.Dist.Staged, p.Dist.Staged},
			"chunks":          {a.Chunk.PerSec, p.Chunk.PerSec},
			"chunk bytes":     {a.Chunk.Bytes, p.Chunk.Bytes},
			"slice GETs":      {a.Ing.Gets, p.Ing.Gets},
			"staging bytes":   {a.Stg.RaftBytes, p.Stg.RaftBytes},
			"indexer bytes":   {a.Idx.RaftBytes, p.Idx.RaftBytes},
			"id touches":      {a.Ids.TouchRows, p.Ids.TouchRows},
			"distributor ram": {a.Dist.RAM, p.Dist.RAM},
		} {
			require.GreaterOrEqual(t, pair[1], pair[0]*(1-1e-9), "%s: %s", name, what)
		}
		require.GreaterOrEqual(t, m.Sust.Ing.DiskReplica, m.Avg.Ing.DiskReplica, name)
	}
}

func TestChunkAccounting(t *testing.T) {
	for _, name := range profileOrder {
		m := Run(profiles[name])
		c := m.Avg.Chunk
		require.InEpsilon(t, c.BucketSize+c.BucketEdge+c.BucketTransient, c.PerSec*m.In.FlushMaxAge.Seconds(), 1e-9, name)
		require.InEpsilon(t, c.PerSec*86400, c.PerDay, 1e-9, name)
		require.InEpsilon(t, c.Bytes/c.PerSec, c.Avg, 1e-9, name)
		// the bytes are the lines over the compression, plus a header on every chunk
		wantBytes := m.In.IngestBytesPerSec/chunkCompression + c.PerSec*chunkFixedBytes
		// the short-lived streams add their own chunks and bytes, so the model's bytes are a little above
		require.InEpsilon(t, wantBytes, c.Bytes, 0.1, name)
		require.LessOrEqual(t, c.P10, c.P50, name)
		require.LessOrEqual(t, c.P50, c.P90, name)
		require.LessOrEqual(t, c.P90, c.P99, name)
		// no chunk is bigger than a run cut at ChunkTargetBytes makes
		require.LessOrEqual(t, c.P99, m.In.ChunkTargetBytes+chunkFixedBytes+1, name)
		require.InDelta(t, 1, sum(c.Hist), 1e-9, name)
	}
}

func TestEntriesAreBoundedByLinesAndStreams(t *testing.T) {
	for _, name := range profileOrder {
		m := Run(profiles[name])
		d := m.Avg.Dist
		require.LessOrEqual(t, d.Entries, d.ObjRaw/m.W.LineBytes+1e-6, name)
		require.LessOrEqual(t, d.Entries, m.In.ActiveStreams, name)
		require.LessOrEqual(t, d.NonEmptyBuckets, math.Pow(2, float64(m.In.BucketBits)), name)
		require.LessOrEqual(t, m.Avg.Ing.SlicesPerObj, float64(m.In.IngesterShards), name)
	}
}

func TestOneObjectPerIntervalPerDistributorWhenTheIntervalLimits(t *testing.T) {
	in := profiles["prod"]
	d := Run(in).Avg.Dist
	interval := in.DistributorFlushInterval.Seconds()
	// 78 MB/s per Distributor is below the 128 MiB cut for the interval, so the interval cuts the object
	require.InDelta(t, 1/interval, d.ObjDist, 1e-9)
	require.InDelta(t, interval, d.Fill, 1e-9)
	require.InEpsilon(t, in.IngestBytesPerSec/float64(in.Distributors)*interval, d.ObjRaw, 1e-9)

	// fewer Distributors push each over the size cut: objects are 128 MiB and come faster than one an interval
	in.Distributors = 4
	d = Run(in).Avg.Dist
	require.InEpsilon(t, in.DistributorFlushBytes, d.ObjRaw, 1e-9)
	require.Greater(t, d.ObjDist, 1/interval)
}

func TestNoLeaderWorkersMultipliesTheRepeatedWork(t *testing.T) {
	in := profiles["prod"]
	require.True(t, in.LeaderWorkersNative, "the leader's parts run on the leader only")
	with := Run(in)
	in.LeaderWorkersNative = false
	without := Run(in)
	r := float64(in.Replication)

	require.InEpsilon(t, r, without.Avg.Stg.PollsShard/with.Avg.Stg.PollsShard, 1e-9, "ListPending polls")
	require.InEpsilon(t, r, without.Avg.Ing.RaftTick/with.Avg.Ing.RaftTick, 1e-9, "Tick updates")
	require.InEpsilon(t, r, without.Avg.S3.Head/with.Avg.S3.Head, 1e-9, "HEADs of chunks")
	require.InEpsilon(t, r, without.Avg.Idx.AddUpdates/with.Avg.Idx.AddUpdates, 1e-9, "AddChunks updates")
	require.InEpsilon(t, r, without.Avg.Stg.MarksShard/with.Avg.Stg.MarksShard, 1e-9, "marks")
	// what is not repeated stays
	require.InEpsilon(t, with.Avg.Dist.Obj, without.Avg.Dist.Obj, 1e-9)
	require.InEpsilon(t, with.Avg.Ing.Gets, without.Avg.Ing.Gets, 1e-9)
	require.InEpsilon(t, with.Avg.Chunk.PerSec, without.Avg.Chunk.PerSec, 1e-9)
}

func TestIncrementalSliceListCutsTheReads(t *testing.T) {
	in := profiles["B"]
	require.True(t, in.IncrementalSliceList, "the worker lists only the slices it has not seen")
	inc := Run(in).Sust.Ing
	in.IncrementalSliceList = false
	full := Run(in).Sust.Ing
	require.Greater(t, full.ListSliceBytes, 1000*inc.ListSliceBytes)
	require.Greater(t, full.ListSlices, inc.ListSlices)
	// the full list is every unfinalized slice, every sync
	require.InEpsilon(t, full.Unfinalized*sliceInfoWireBytes/in.SyncInterval.Seconds(), full.ListSliceBytes, 1e-9)
}

func TestMoreIngesterShardsShrinkWhatAReplicaHolds(t *testing.T) {
	in := profiles["B"]
	small := Run(in).Sust.Ing
	in.IngesterShards *= 2
	in.IngesterNodes *= 2
	big := Run(in).Sust.Ing
	require.Less(t, big.DiskReplica, small.DiskReplica*0.6)
	require.Less(t, big.Files, small.Files*0.6)
	require.Less(t, big.DownReplica, small.DownReplica*0.6)
	// the node count grew with the shards, so a node has as many replicas as before and each holds half: the cell's disk is the same
	require.InEpsilon(t, small.DiskNode/2, big.DiskNode, 0.15)
}

func TestNodeCoalescedFetchDividesTheGETs(t *testing.T) {
	in := profiles["B"]
	plain := Run(in).Avg
	in.NodeCoalescedFetch = true
	coalesced := Run(in).Avg
	per := float64(in.IngesterShards*in.Replication) / float64(in.IngesterNodes)
	require.InEpsilon(t, per, plain.Ing.Gets/coalesced.Ing.Gets, 1e-9)
}

func TestACacheKeyedByHashShrinksTheDistributor(t *testing.T) {
	in := profiles["C"]
	str := Run(in).Peak.Dist
	in.DistributorCacheByHash = true
	hash := Run(in).Peak.Dist
	require.Less(t, hash.CacheBytes, str.CacheBytes/5)
	require.Less(t, hash.RAM, str.RAM)
	require.InEpsilon(t, str.CacheEntries, hash.CacheEntries, 1e-9)
}

func sum(xs []float64) float64 {
	var t float64
	for _, x := range xs {
		t += x
	}
	return t
}

func TestChunkTargetBytesMovesTheChunkCount(t *testing.T) {
	in := profiles["prod"]
	in.ChunkTargetBytes = 0.5 * (1 << 20)
	small := Run(in).Avg.Chunk
	in.ChunkTargetBytes = 3 << 20
	big := Run(in).Avg.Chunk
	require.Less(t, big.PerDay, small.PerDay)
	require.Greater(t, big.Avg, small.Avg)
	// the bytes written are the same either way, up to the header of each chunk
	require.InEpsilon(t, small.Bytes, big.Bytes, 0.05)
}

func TestAnIdleCellStillWritesAnObjectEachInterval(t *testing.T) {
	in := profiles["prod"]
	in.IngestBytesPerSec = 1e6
	in.ActiveStreams = 1000
	m := Run(in)
	require.InDelta(t, float64(in.Distributors)/in.DistributorFlushInterval.Seconds(), m.Avg.Dist.Obj, 1e-9)
	require.Less(t, m.Avg.Dist.ObjStaged, 100e3)
	require.False(t, math.IsNaN(m.Avg.Ing.DiskReplica))
}

func TestStagingEdgeBurstIsBoundedByTheApplyRate(t *testing.T) {
	m := Run(profiles["B"])
	s := m.Sust.Stg
	require.LessOrEqual(t, s.EdgeMarkRate, markApplyCapacity+1e-9)
	require.InEpsilon(t, s.EdgeMarksShard/s.EdgeMarkRate, s.EdgeSec, 1e-9)
	// every slice of the bucket is flushed once, by the leader that reports it
	want := m.Sust.Dist.Obj * m.In.FlushMaxAge.Seconds() * m.Sust.Ing.SlicesPerObj / float64(m.In.StagingShards)
	require.InEpsilon(t, want, s.EdgeMarksShard, 1e-9)
	// and once per replica if every replica reported
	in := profiles["B"]
	in.LeaderWorkersNative = false
	every := Run(in).Sust.Stg
	require.InEpsilon(t, want*float64(in.Replication), every.EdgeMarksShard, 1e-9)
}

func TestACollectorThatDeletesOneAtATimeFallsBehind(t *testing.T) {
	in := profiles["B"]
	in.DeleteBatch, in.DeleteConcurrency = 1, 1
	one := Run(in).Sust.Stg
	require.InEpsilon(t, 1/deleteLatency, one.GCCap, 1e-9, "one DELETE after another")
	require.Less(t, one.GCCap, one.GCNeeded)
	require.EqualValues(t, 1, one.GCInflight)

	// requests in parallel: the rate is the requests in flight times the rate of one
	in.DeleteConcurrency = 16
	parallel := Run(in).Sust.Stg
	require.EqualValues(t, 16, parallel.GCInflight)
	require.InEpsilon(t, 16*one.GCCap, parallel.GCCap, 1e-9)

	// a request that carries a batch deletes many objects in the time of a few: a second for a thousand, against the 30 ms of one
	in.DeleteBatch = 1000
	batched := Run(in).Sust.Stg
	require.EqualValues(t, 1000, batched.GCBatch)
	require.Greater(t, batched.GCCap, 5*parallel.GCCap)
	require.Greater(t, batched.GCCap, batched.GCNeeded)
	require.Less(t, batched.GCEdgeSec, parallel.GCEdgeSec/5)
	require.Less(t, batched.GCEdgeSec, one.GCEdgeSec/50)
	// a shard has one page in flight, and a page is one request: as many requests in flight as there are shards
	require.EqualValues(t, in.StagingShards, batched.GCInflight)
	require.InEpsilon(t, float64(in.StagingShards)*1000/(deleteLatency+999*deleteKeySeconds), batched.GCCap, 1e-9)

	// objects wait for deletion, so more of them are live when the collector is slow
	require.Greater(t, one.LiveObjs, batched.LiveObjs)
}

func TestTheCollectorsRequestsAreBoundedByItsConcurrencyAndByTheLimitOfARequest(t *testing.T) {
	in := profiles["B"]
	in.DeleteBatch, in.DeleteConcurrency = 100, 4
	m := Run(in).Sust.Stg
	// ten requests of a page on each of 4 shards, four at a time
	require.EqualValues(t, 4, m.GCInflight)
	require.EqualValues(t, 100, m.GCBatch)
	require.InEpsilon(t, 4*1000/(10*float64(in.StagingShards)/4*(deleteLatency+99*deleteKeySeconds)), m.GCCap, 1e-9)

	// more than a request may carry is the limit, and a page cut into one request has no more in flight than there are shards
	in.DeleteBatch, in.DeleteConcurrency = 5000, 1000
	m = Run(in).Sust.Stg
	require.EqualValues(t, 1000, m.GCBatch)
	require.EqualValues(t, in.StagingShards, m.GCInflight)

	// zero is the smallest, not a stop
	in.DeleteBatch, in.DeleteConcurrency = 0, 0
	m = Run(in).Sust.Stg
	require.EqualValues(t, 1, m.GCBatch)
	require.EqualValues(t, 1, m.GCInflight)
	require.Positive(t, m.GCCap)
}

func TestFindingsAreStable(t *testing.T) {
	m := Run(profiles["prod"])
	var got string
	for _, f := range findings(m) {
		got += f + "\n"
	}
	// the problems the model exists to show
	require.NotContains(t, got, "ListSlices", "the worker lists only the slices that are new")
	require.NotContains(t, got, "StagingGC", "the collector deletes in batches, in parallel")
	slow := profiles["prod"]
	slow.DeleteBatch, slow.DeleteConcurrency = 1, 1
	var sl string
	for _, f := range findings(Run(slow)) {
		sl += f + "\n"
	}
	require.Contains(t, sl, "StagingGC", "one object at a time cannot keep up")
	require.NotContains(t, got, "repeats the leader's work", "the leader's work is done once per shard")
	full := profiles["prod"]
	full.IncrementalSliceList = false
	var fl string
	for _, f := range findings(Run(full)) {
		fl += f + "\n"
	}
	require.Contains(t, fl, "ListSlices")
	repeated := profiles["prod"]
	repeated.LeaderWorkersNative = false
	var rep string
	for _, f := range findings(Run(repeated)) {
		rep += f + "\n"
	}
	require.Contains(t, rep, "repeats the leader's work")
	require.NotContains(t, got, "local-store appends", "the measured arrivals keep the reference cell under the local store's limit")

	var big string
	for _, f := range findings(Run(profiles["C"])) {
		big += f + "\n"
	}
	require.Contains(t, big, "local-store appends")
	require.NotContains(t, big, "IdService", "32 IdService shards take the touches of profile C under the limit")
	oneShard := profiles["C"]
	oneShard.IdServiceShards = 1
	var one string
	for _, f := range findings(Run(oneShard)) {
		one += f + "\n"
	}
	require.Contains(t, one, "IdService", "one shard cannot take them (the reason it is sharded, DESIGN.md 5.3)")

	in := profiles["prod"]
	for _, f := range findings(Run(in)) {
		require.NotContains(t, f, "ListSlices")
		require.NotContains(t, f, "repeats the leader's work")
		require.NotContains(t, f, "StagingGC")
		require.NotContains(t, f, "Chunks:")
	}
}

func TestReportIsCompleteAndFinite(t *testing.T) {
	for _, name := range profileOrder {
		var buf bytes.Buffer
		Report(&buf, Run(profiles[name]))
		out := buf.String()
		for _, bad := range []string{"NaN", "Inf", "-0 ", "%!"} {
			require.NotContains(t, out, bad, "%s: %q", name, bad)
		}
		for _, want := range []string{"== Inputs", "== Workload", "== Distributors", "== Flush", "== Ingesters", "== StagingService", "== Indexer",
			"== IdService", "== Object store", "== Raft traffic per shard", "== Polls", "== Findings"} {
			require.Contains(t, out, want, name)
		}
	}
}

func TestCalibrationBlockIsForTheReferenceProfileOnly(t *testing.T) {
	var ref, other bytes.Buffer
	Report(&ref, Run(profiles["prod"]))
	Report(&other, Run(profiles["B"]))
	require.Contains(t, ref.String(), "== Calibration")
	require.NotContains(t, other.String(), "== Calibration")
}

func TestCompareListsEveryProfile(t *testing.T) {
	var buf bytes.Buffer
	Compare(&buf)
	head := strings.Fields(strings.SplitN(buf.String(), "\n", 2)[0])
	require.Equal(t, profileOrder, head)
	require.NotContains(t, buf.String(), "NaN")
}

func TestProfilesAreComplete(t *testing.T) {
	for _, name := range profileOrder {
		in, ok := profiles[name]
		require.True(t, ok, name)
		require.NotEmpty(t, in.Name)
		require.Positive(t, in.Distributors, name)
		require.Positive(t, in.IngesterShards, name)
		require.Positive(t, in.IngesterNodes, name)
		require.Positive(t, in.StagingShards, name)
		require.Positive(t, in.IndexerShards, name)
		require.Positive(t, in.IdServiceShards, name)
		require.Positive(t, in.Replication, name)
		// the stubs need a power of two
		require.EqualValues(t, 0, in.IngesterShards&(in.IngesterShards-1), "%s: Ingester shards", name)
		require.EqualValues(t, 0, in.StagingShards&(in.StagingShards-1), "%s: StagingService shards", name)
		require.EqualValues(t, 0, in.IdServiceShards&(in.IdServiceShards-1), "%s: IdService shards", name)
		require.GreaterOrEqual(t, in.BucketBits, 6, name)
		require.LessOrEqual(t, in.BucketBits, 16, name)
		require.True(t, in.DistinctPerWindow == 0 || in.DistinctPerWindow >= 1, "%s: zero takes the churn of the reference cell", name)
		require.GreaterOrEqual(t, in.PeakFactor, 1.0, name)
		require.True(t, in.SustainedPeakFactor == 0 || in.SustainedPeakFactor >= 1, name)
		require.Greater(t, in.FlushMaxAge, time.Duration(0), name)
		// the Ingester shards must not outnumber the key buckets (4.4)
		require.LessOrEqual(t, in.IngesterShards, 1<<in.BucketBits, name)
	}
	require.Len(t, profiles, len(profileOrder))
}

func TestSustainedPeakFallsAsTheBucketGrows(t *testing.T) {
	in := profiles["prod"]
	prev := math.Inf(1)
	for _, h := range []float64{0.5, 1, 2, 3, 4, 6, 9, 12, 24} {
		in.FlushMaxAge = time.Duration(h * float64(time.Hour))
		in.LocalRetain = 0
		got := sustainedPeak(in)
		require.LessOrEqual(t, got, prev+1e-12, "%v h", h)
		prev = got
	}
	// the measured points are hit exactly, and the factor never leaves the measured range
	for _, p := range sustainedPeakByHours {
		in.FlushMaxAge = time.Duration(p.hours * float64(time.Hour))
		require.InEpsilon(t, p.factor, sustainedPeak(in), 1e-9, "%v h", p.hours)
	}
	in.FlushMaxAge = 100 * time.Hour
	require.InEpsilon(t, 1.137, sustainedPeak(in), 1e-9)
	in.SustainedPeakFactor = 1.7
	require.EqualValues(t, 1.7, sustainedPeak(in), "an explicit factor wins")
}

func TestRebuildIsOneBucketOfSlices(t *testing.T) {
	in := profiles["prod"]
	two := Run(in).Sust.Ing
	in.FlushMaxAge = 6 * time.Hour
	six := Run(in).Sust.Ing
	// what a replica downloads grows with the bucket (a little less than 3x: the retain period and the lower peak do not scale)
	require.Greater(t, six.RebuildBytes, 2.2*two.RebuildBytes)
	require.Less(t, six.RebuildBytes, 3.0*two.RebuildBytes)
	require.Greater(t, six.RebuildGets, 2.5*two.RebuildGets)
	require.InEpsilon(t, six.RebuildBytes/rebuildBandwidth, six.RebuildSec, 1e-9)
	// a node rebuilds all its replicas through one network, so it is slower than one replica
	require.Greater(t, two.RebuildNodeSec, two.RebuildSec)
}

func TestALongerBucketTradesChunksForRebuildAndEdges(t *testing.T) {
	in := profiles["fixed"]
	short := Run(in)
	in.FlushMaxAge = 6 * time.Hour
	long := Run(in)

	// the chunks closed by the edge fall with the number of edges; the ones closed by size do not move
	require.Less(t, perDay(long, long.Avg.Chunk.BucketEdge), perDay(short, short.Avg.Chunk.BucketEdge)/2)
	require.InEpsilon(t, perDay(short, short.Avg.Chunk.BucketSize), perDay(long, long.Avg.Chunk.BucketSize), 0.1)
	// a short-lived stream makes one chunk however long the bucket is
	require.InEpsilon(t, perDay(short, short.Avg.Chunk.BucketTransient), perDay(long, long.Avg.Chunk.BucketTransient), 1e-9)
	require.Less(t, long.Avg.Chunk.PerDay, short.Avg.Chunk.PerDay)
	require.Less(t, long.Avg.S3.CostPut, short.Avg.S3.CostPut)

	// and everything that waits for the end of a bucket grows
	require.Greater(t, long.Sust.Ing.Unfinalized, 2.5*short.Sust.Ing.Unfinalized)
	require.Greater(t, long.Sust.S3.StagingLive, 2.5*short.Sust.S3.StagingLive)
	require.Greater(t, long.Sust.S3.StagingBytes, 2.5*short.Sust.S3.StagingBytes)
	require.Greater(t, long.Sust.Stg.EdgeMarksShard, 2.5*short.Sust.Stg.EdgeMarksShard)
	require.Greater(t, long.Sust.Stg.EdgeObjs, 2.5*short.Sust.Stg.EdgeObjs)
	require.Greater(t, long.Sust.Ing.RebuildSec, 2*short.Sust.Ing.RebuildSec)
	require.Greater(t, long.Sust.Ing.DiskReplica, short.Sust.Ing.DiskReplica)
	// disk grows much less than the bucket: a thick stream holds one run whatever the bucket
	require.Less(t, long.Sust.Ing.DiskReplica, 2*short.Sust.Ing.DiskReplica)
}

func TestListingEveryUnfinalizedSliceInALongBucketReadsTheCoreToDeath(t *testing.T) {
	in := profiles["prod"]
	in.FlushMaxAge = 12 * time.Hour
	require.Less(t, Run(in).Sust.Ing.ListSliceBytes, 1e5, "only the new slices")
	in.IncrementalSliceList = false
	require.Greater(t, Run(in).Sust.Ing.ListSliceBytes, 1e9)
}

// Every replica reads the list of the slices from its own core, in the process, the followers too (a worker on every replica, DESIGN.md 9.2): the
// list does not cross the network or a zone, whatever its size.
func TestTheListOfTheSlicesNeverLeavesTheReplica(t *testing.T) {
	in := profiles["prod"]
	inc := Run(in).Sust
	in.IncrementalSliceList = false
	full := Run(in).Sust
	require.Greater(t, full.Ing.ListSliceBytes, 1e4*inc.Ing.ListSliceBytes)
	require.InEpsilon(t, inc.S3.CrossAZBytesDay, full.S3.CrossAZBytesDay, 1e-9)
	require.InEpsilon(t, inc.S3.CostCrossAZ, full.S3.CostCrossAZ, 1e-9)
}

func TestFixedProfileHasNoneOfTheProblemsLeftToFix(t *testing.T) {
	var got string
	for _, f := range findings(Run(profiles["fixed"])) {
		got += f + "\n"
	}
	require.NotContains(t, got, "ListSlices")
	require.NotContains(t, got, "StagingGC")
	require.NotContains(t, got, "repeats the leader's work")
	require.NotContains(t, got, "IdService", "a report every half hour is under what one IdService shard updates")
	// what is left is real: the bucket edge
	require.Contains(t, got, "StagingService")
}

func TestHalfAnHourBetweenTouchesTakesTheIdServiceUnderItsLimit(t *testing.T) {
	in := profiles["prod"]
	in.TouchGranularity = 5 * time.Minute
	five := Run(in)
	in.TouchGranularity = 30 * time.Minute
	thirty := Run(in)

	// fewer reports, though not six times fewer: a stream that is pushed less often than once per granularity is reported whenever it is pushed
	require.Less(t, thirty.Peak.Ids.TouchRows, five.Peak.Ids.TouchRows/3)
	require.Greater(t, thirty.Peak.Ids.TouchRows, five.Peak.Ids.TouchRows/6)
	require.Less(t, thirty.Peak.Ids.RaftBytes, five.Peak.Ids.RaftBytes/3)
	require.Greater(t, five.Peak.Ids.TouchRows, warnRowsPerSec)
	require.Less(t, thirty.Peak.Ids.TouchRows, warnRowsPerSec)

	var f5, f30 string
	for _, f := range findings(five) {
		f5 += f + "\n"
	}
	for _, f := range findings(thirty) {
		f30 += f + "\n"
	}
	require.Contains(t, f5, "once per 5.0 min")
	require.NotContains(t, f30, "IdService")
}

// The IdService is sharded by tenant partition (DESIGN.md 5.3) and the model takes the partitions to spread evenly: a shard sees its share of the
// cell's rows, and every Distributor still sends each shard a batch of its own on every touch interval.
func TestMoreIdServiceShardsDivideWhatAShardSees(t *testing.T) {
	in := profiles["B"]
	in.IdServiceShards = 1
	one := Run(in)
	for _, n := range []int{2, 4, 32} {
		in.IdServiceShards = n
		got := Run(in)
		s := float64(n)
		require.InEpsilon(t, one.Peak.Ids.TouchRows, got.Peak.Ids.TouchRows*s, 1e-9, "%d shards: the rows of the cell are the same", n)
		require.InEpsilon(t, one.Peak.Ids.NewStreams, got.Peak.Ids.NewStreams*s, 1e-9, "%d shards: so are the new IDs", n)
		require.InEpsilon(t, one.Avg.Ids.Stored, got.Avg.Ids.Stored*s, 1e-9, "%d shards: so are the stored streams", n)
		require.InEpsilon(t, one.Avg.Ids.StateReplica, got.Avg.Ids.StateReplica*s, 1e-9, "%d shards: a replica holds its share", n)
		require.Less(t, got.Peak.Ids.RaftBytes, one.Peak.Ids.RaftBytes, "%d shards", n)
		// a Distributor sends every shard a batch every interval, so a shard takes no fewer entries than there are Distributors
		require.GreaterOrEqual(t, got.Peak.Ids.TouchEntries, float64(in.Distributors)/in.TouchInterval.Seconds(), "%d shards", n)
		// the work on the Ingester side does not depend on how the IdService is cut
		require.InEpsilon(t, one.Peak.Ing.ProgressReads, got.Peak.Ing.ProgressReads, 1e-9, "%d shards", n)
	}
	// the Raft traffic of the cell grows a little with the shards (an entry for each Distributor on each), never more than the overhead
	in.IdServiceShards = 32
	require.Less(t, Run(in).Peak.S3.RaftPayloadCell, one.Peak.S3.RaftPayloadCell*1.1)

	// profiles B and C carry their IdService with room to spare, and A needs one shard
	for _, name := range []string{"A", "B", "C"} {
		p := Run(profiles[name]).Peak.Ids
		require.Less(t, p.TouchRows+p.NewStreams*2, warnRowsPerSec*0.6, "%s: the shards take at most 60%% of the limit, for an uneven spread", name)
	}
}

// The cache of a Distributor, the touch granularity and the touch interval must add up to less than the active window of 2 h; the model
// says so, like the gateway, at the minute.
func TestACacheThatOutlivesTheActiveWindowIsAFinding(t *testing.T) {
	in := profiles["prod"] // a cache of 1 h
	rule := func(granMinutes float64) bool {
		in.TouchGranularity = time.Duration(granMinutes * float64(time.Minute))
		for _, f := range findings(Run(in)) {
			if strings.Contains(f, "active window") {
				return true
			}
		}
		return false
	}
	require.False(t, rule(30))
	require.False(t, rule(58), "60 + 58 + 1 is 119 minutes")
	require.True(t, rule(59), "60 + 59 + 1 is the window")
	require.True(t, rule(90))
}

func TestEverySweepRunsAndKeepsItsLabels(t *testing.T) {
	require.NotEmpty(t, sweeps)
	for _, sw := range sweeps {
		var buf bytes.Buffer
		Sweep(&buf, sw, profiles["prod"])
		out := buf.String()
		require.NotContains(t, out, "NaN", sw.name)
		require.NotContains(t, out, "Inf", sw.name)
		header := strings.Fields(strings.SplitN(strings.SplitN(out, "\n\n", 2)[1], "\n", 2)[0])
		// a label with a space ("2h 4MiB") is two fields, so compare the joined text
		require.Equal(t, len(strings.Join(labelsOf(sw), " ")), len(strings.Join(header, " ")), sw.name)
		f, ok := findSweep(sw.name)
		require.True(t, ok)
		require.Equal(t, sw.name, f.name)
	}
	_, ok := findSweep("nope")
	require.False(t, ok)
}

func labelsOf(sw sweep) []string {
	var out []string
	for _, v := range sw.vars {
		out = append(out, v.label)
	}
	return out
}

func TestShardSweepKeepsReplicasPerNode(t *testing.T) {
	in := profiles["prod"]
	want := float64(in.IngesterShards*in.Replication) / float64(in.IngesterNodes)
	for _, n := range []int{16, 64, 128} {
		x := in
		shards(n)(&x)
		require.EqualValues(t, n, x.IngesterShards)
		require.InEpsilon(t, want, float64(x.IngesterShards*x.Replication)/float64(x.IngesterNodes), 0.1)
	}
}

func TestFlushSpreadSmoothsTheWritesAndKeepsTheChunks(t *testing.T) {
	in := profiles["fixed"]
	fast := Run(in)
	in.FlushSpread = 30 * time.Minute
	slow := Run(in)

	// the same chunks, written over half an hour instead of in a minute
	require.InEpsilon(t, fast.Avg.Chunk.PerDay, slow.Avg.Chunk.PerDay, 1e-9)
	require.InEpsilon(t, fast.Avg.Chunk.Bytes, slow.Avg.Chunk.Bytes, 1e-9)
	require.GreaterOrEqual(t, slow.Sust.Chunk.DrainSec, 1800.0)
	require.Less(t, slow.Sust.Chunk.PutBurst, fast.Sust.Chunk.PutBurst/10)
	require.InEpsilon(t, slow.Sust.Chunk.EdgeShard*float64(in.IngesterShards)/1800, slow.Sust.Chunk.PutBurst, 1e-6)
	require.Less(t, slow.Sust.Idx.EdgeEntries, fast.Sust.Idx.EdgeEntries/10)

	// what it costs: everything that waits for the edge waits that much longer
	require.Greater(t, slow.Sust.Ing.Unfinalized, fast.Sust.Ing.Unfinalized)
	require.Greater(t, slow.Sust.Stg.LifePeak, fast.Sust.Stg.LifePeak+1700)
	require.Greater(t, slow.Sust.Ing.RebuildBytes, fast.Sust.Ing.RebuildBytes)
	require.Greater(t, slow.Sust.Ing.DiskReplica, fast.Sust.Ing.DiskReplica)
	// the marks still arrive together: the slices are released when the last run is written
	require.InEpsilon(t, fast.Sust.Stg.EdgeMarksShard, slow.Sust.Stg.EdgeMarksShard, 1e-9)

	// a spread shorter than the flush needs anyway changes nothing
	in.FlushSpread = time.Second
	require.InEpsilon(t, fast.Sust.Chunk.PutBurst, Run(in).Sust.Chunk.PutBurst, 1e-9)
}

func TestProgressRowsFollowTheStreamsThatFlush(t *testing.T) {
	in := profiles["prod"]
	m := Run(in)
	g := m.Sust.Ing
	// a row for every stream with a run flushed since the finalized prefix: the streams with data in FlushMaxAge
	require.InEpsilon(t, m.Sust.Chunk.StreamsPerBucket/float64(in.IngesterShards), g.ProgressRows, 1e-9)
	require.InEpsilon(t, g.ProgressRows*progressRowBytes, g.ProgressState, 1e-9)
	// every flushed run advances a row, sent by the leader only; every replica would send it if each of them flushed
	native := m.Avg.Ing
	require.InEpsilon(t, m.Avg.Chunk.PerSec/float64(in.IngesterShards), native.AdvanceRows, 1e-9)
	in.LeaderWorkersNative = false
	a := Run(in).Avg.Ing
	require.InEpsilon(t, float64(in.Replication), a.AdvanceRows/native.AdvanceRows, 1e-9)
	// the progress is a small part of the core's Raft log: 28 bytes a run
	require.Less(t, native.AdvanceRows*progressWireBytes, native.RaftBytes)
	require.Less(t, native.AdvanceRows*progressWireBytes, 100e3, "tens of KB a second, not MB")
	require.Greater(t, native.ProgressReads, 0.0)
	// and more updates make a bigger log
	require.Greater(t, a.RaftEntries, a.RaftAdopt+a.RaftTick+a.RaftAck+a.RaftGC)
}

func TestARunIsCutAtTheWindowNotAtAGrid(t *testing.T) {
	in := profiles["fixed"]
	perDay := func(h float64) float64 {
		x := in
		x.FlushMaxAge = time.Duration(h * float64(time.Hour))
		m := Run(x)
		return perDay(m, m.Avg.Chunk.BucketEdge)
	}
	// a continuous stream makes ceil(12 h / FlushMaxAge) runs in a window: 3 for 4 h and for 5 h, 2 for 6 h and 1 for 12 h
	require.Less(t, perDay(6), perDay(5))
	require.Less(t, perDay(12), perDay(6))
	// 5 h is not a divisor of the window, so its last run is short: a little more than 4 h, which also makes three, would
	require.GreaterOrEqual(t, perDay(5), perDay(4)*0.98)
	require.Less(t, perDay(5), perDay(4)*1.25)
}

func TestTheBurstIsTheRunsOpenAtTheWindowBoundary(t *testing.T) {
	for _, name := range profileOrder {
		m := Run(profiles[name])
		c := m.Sust.Chunk
		// every stream with an open run, at most the streams with data in FlushMaxAge
		require.Positive(t, c.OpenAtBoundary, name)
		require.LessOrEqual(t, c.OpenAtBoundary, c.StreamsPerBucket+1e-6, name)
		require.InEpsilon(t, c.OpenAtBoundary/float64(m.In.IngesterShards), c.EdgeShard, 1e-9, name)
		// the average chunk rate is far below the burst
		require.Greater(t, c.PutBurst, 5*m.Avg.Chunk.PerSec, name)
	}
}

func TestAnObjectLivesAboutFlushMaxAge(t *testing.T) {
	in := profiles["fixed"]
	s := Run(in).Sust.Stg
	age := in.FlushMaxAge.Seconds()
	// it waits for the runs of its streams, which end FlushMaxAge after their first line, or at the window's end
	require.Greater(t, s.LifeAvg, 0.85*age)
	require.Less(t, s.LifeAvg, s.LifePeak)
	require.Greater(t, s.LifePeak, age)
	// on average a clipped lifetime is a little under FlushMaxAge; a 12 h FlushMaxAge is cut at the window by half
	in.FlushMaxAge = 12 * time.Hour
	long := Run(in).Sust.Stg
	require.Less(t, long.LifeAvg, 0.8*in.FlushMaxAge.Seconds()+1800)
}

// With a run counted from its stream's first line after the window boundary, most streams restart within seconds of it, so their runs
// end together again FlushMaxAge later, blurred by the gaps between their lines. The first age edge is a burst of its own.
func TestAgeEdgesAreBlurredBurstsNotSmoothLoad(t *testing.T) {
	for _, name := range profileOrder {
		m := Run(profiles[name])
		c := m.Sust.Chunk
		require.Positive(t, c.AgeEdgeRuns, name)
		require.LessOrEqual(t, c.AgeEdgeRuns, c.OpenAtBoundary+1e-6, name)
		require.InEpsilon(t, c.AgeEdgeRuns/float64(m.In.IngesterShards), c.AgeEdgeShard, 1e-9, name)
		require.GreaterOrEqual(t, c.AgeEdgeSec, edgeBlurSeconds, name)
		// far above what the average asks of the object store
		require.Greater(t, c.AgeEdgePut, 3*m.Avg.Chunk.PerSec, name)
		// and no more than the boundary, when every open run closes
		require.LessOrEqual(t, c.AgeEdgePut, c.PutBurst*1.0001, name)
	}
}

// A push waits for the object to be cut and then for the PUT, on top of what it costs today besides the Kafka produce (DESIGN.md 5.1).
func TestAckLatencyIsTheBufferThePutAndTheHandling(t *testing.T) {
	for _, name := range profileOrder {
		d := Run(profiles[name]).Avg.Dist
		require.InEpsilon(t, handlingSeconds+d.Fill/2+d.EncodeSec+d.PutSec+registerLatency, d.AckAvg, 1e-9, name)
		require.InEpsilon(t, handlingSeconds+d.Fill+d.EncodeSec+d.PutSec+registerLatency, d.AckMax, 1e-9, name)
		require.Greater(t, d.AckMax, d.AckAvg, name)
		require.Greater(t, d.AckAvg, handlingSeconds, name)
	}
}

// The reference cell, with the buffer the design now has, must not be slower than it is today; the model flags a cell that is.
func TestTheDefaultBufferKeepsTheReferenceCellWithinTodaysAck(t *testing.T) {
	for _, name := range []string{"prod", "fixed"} {
		m := Run(profiles[name])
		require.Equal(t, 250*time.Millisecond, m.In.DistributorFlushInterval, name)
		require.LessOrEqual(t, m.Peak.Dist.AckAvg, todayAckMean, name)
		require.LessOrEqual(t, m.Peak.Dist.AckMax, todayAckWorst, name)
		for _, f := range findings(m) {
			require.NotContains(t, f, "Push ack", name)
		}
	}
	// at 200 MB/s a Distributor, a 250 ms buffer makes objects of 50 MB, and the ack is slower than today's, unless it is cut into several
	one := profiles["B"]
	one.ObjectsPerFlush = 1
	b := Run(one)
	require.Greater(t, b.Peak.Dist.AckAvg, todayAckMean)
	var got string
	for _, f := range findings(b) {
		got += f + "\n"
	}
	require.Contains(t, got, "Push ack")
	// the same cell is within today's limits with a shorter buffer
	in := one
	in.DistributorFlushInterval = 100 * time.Millisecond
	require.LessOrEqual(t, Run(in).Peak.Dist.AckAvg, todayAckMean)
	require.LessOrEqual(t, Run(in).Peak.Dist.AckMax, todayAckWorst)
}

func TestAShorterBufferIsFasterAndMakesMoreObjects(t *testing.T) {
	in := profiles["prod"]
	var prev *Model
	for _, ms := range []float64{1000, 500, 250, 100} {
		interval(ms)(&in)
		m := Run(in)
		if prev != nil {
			require.Less(t, m.Avg.Dist.AckAvg, prev.Avg.Dist.AckAvg, "%v ms", ms)
			require.Greater(t, m.Avg.Dist.Obj, prev.Avg.Dist.Obj, "%v ms", ms)
			require.Greater(t, m.Avg.Ing.Gets, prev.Avg.Ing.Gets, "%v ms", ms)
			require.Greater(t, m.Avg.Stg.MarksShard, prev.Avg.Stg.MarksShard, "%v ms", ms)
			require.Less(t, m.Avg.Dist.ObjStaged, prev.Avg.Dist.ObjStaged, "%v ms", ms)
		}
		// the bytes the cell stages do not depend on how they are cut, apart from the stream entries
		require.InEpsilon(t, 556e6, m.Avg.Dist.Staged, 0.01, "%v ms", ms)
		prev = m
	}
}

// The object-store PUT is calibrated on WarpStream's: a file of 0.97 MB takes 44 ms on average at the reference cell.
func TestThePutTimeMatchesWhatWarpStreamSees(t *testing.T) {
	require.InEpsilon(t, prodPutMean, putLatency+0.97e6/putBandwidth, 0.1)
	// the handling is today's push request minus its Kafka produce
	require.InDelta(t, todayAckMean-todayProduceMean, handlingSeconds, 0.001)
}

// A buffer cut into K objects by key range: each object is a K-th of the size, so it is written faster, and an Ingester shard reads
// only the object or objects that overlap its range, so the slice GETs, the expensive line, do not change (DESIGN.md 5.1).
func TestAnObjectPerKeyRangeLeavesTheSliceGETsAndShrinksTheObjects(t *testing.T) {
	in := profiles["B"]
	in.ObjectsPerFlush = 1
	one := Run(in)
	for _, k := range []int{2, 4, 8, 32} {
		in.ObjectsPerFlush = k
		m := Run(in)
		kf := float64(k)
		require.InEpsilon(t, kf*one.Avg.Dist.Obj, m.Avg.Dist.Obj, 1e-9, "K=%d objects", k)
		require.InEpsilon(t, one.Avg.Dist.ObjRaw/kf, m.Avg.Dist.ObjRaw, 1e-9, "K=%d raw", k)
		require.InEpsilon(t, one.Avg.Ing.SlicesPerObj/kf, m.Avg.Ing.SlicesPerObj, 1e-9, "K=%d slices per object", k)
		require.InEpsilon(t, one.Avg.Ing.Gets, m.Avg.Ing.Gets, 1e-9, "K=%d slice GETs", k)
		require.InEpsilon(t, one.Avg.Stg.MarksShard, m.Avg.Stg.MarksShard, 1e-9, "K=%d marks", k)
		require.InEpsilon(t, one.Avg.Ing.Appends, m.Avg.Ing.Appends, 1e-9, "K=%d appends", k)
		// the bytes staged are the same: the stream entries and the key-bucket index just move between the objects
		require.InEpsilon(t, one.Avg.Dist.Staged, m.Avg.Dist.Staged, 0.001, "K=%d staged", k)
		// the PUTs are what it costs
		require.InEpsilon(t, kf*one.Avg.S3.PutStaging, m.Avg.S3.PutStaging, 1e-9, "K=%d PUTs", k)
		require.Less(t, m.Peak.Dist.AckAvg, one.Peak.Dist.AckAvg, "K=%d ack", k)
		require.Less(t, m.Peak.Dist.PutSec, one.Peak.Dist.PutSec, "K=%d PUT time", k)
		// the encode runs on the same cores, so it takes as long
		require.InEpsilon(t, one.Peak.Dist.EncodeSec, m.Peak.Dist.EncodeSec, 1e-9, "K=%d encode", k)
		require.Greater(t, m.Sust.Stg.EdgeObjs, one.Sust.Stg.EdgeObjs*(kf-0.01), "K=%d objects to delete", k)
	}
	// more objects than shards: each object overlaps less than a shard, so a shard reads several, and the GETs grow
	in.ObjectsPerFlush = in.IngesterShards
	atShards := Run(in)
	in.ObjectsPerFlush = 2 * in.IngesterShards
	beyond := Run(in)
	require.InEpsilon(t, one.Avg.Ing.Gets, atShards.Avg.Ing.Gets, 1e-9)
	require.Greater(t, beyond.Avg.Ing.Gets, 1.5*atShards.Avg.Ing.Gets)
	require.InDelta(t, 1.0, beyond.Avg.Ing.SlicesPerObj, 0.01)
}

func TestTheDesignProfilesCutTheirBuffersSoThatAckStaysWithinToday(t *testing.T) {
	for _, name := range []string{"A", "B", "C"} {
		m := Run(profiles[name])
		require.Equal(t, 4, m.In.ObjectsPerFlush, name)
		require.LessOrEqual(t, m.Peak.Dist.AckAvg, todayAckMean, name)
		require.LessOrEqual(t, m.Peak.Dist.AckMax, todayAckWorst, name)
		for _, f := range findings(m) {
			require.NotContains(t, f, "Push ack", name)
		}
		// without it they would not
		in := profiles[name]
		in.ObjectsPerFlush = 1
		require.Greater(t, Run(in).Peak.Dist.AckAvg, todayAckMean, name)
	}
}

// The objects of a cut have one route, so they are one call to one StagingService shard: the writes the service takes fall with the
// objects per cut while the bytes in them do not (DESIGN.md 5.4 and 5.1).
func TestTheObjectsOfACutAreOneRegistration(t *testing.T) {
	in := profiles["B"]
	in.ObjectsPerFlush = 1
	one := Run(in)
	for _, k := range []int{2, 4, 8} {
		in.ObjectsPerFlush = k
		m := Run(in)
		kf := float64(k)
		// as many registrations as cuts, whatever the objects per cut
		require.InEpsilon(t, one.Avg.Stg.Reg, m.Avg.Stg.Reg, 1e-9, "K=%d", k)
		require.InEpsilon(t, m.Avg.Stg.RegObjs, kf*m.Avg.Stg.Reg, 1e-9, "K=%d", k)
		require.InEpsilon(t, kf*one.Avg.Stg.RegObjs, m.Avg.Stg.RegObjs, 1e-9, "K=%d", k)
		// the request is the objects together; the index of all of them is the index of the whole cut, so the bytes hardly move
		require.InEpsilon(t, one.Avg.Stg.RegEntry, m.Avg.Stg.RegEntry, 0.35, "K=%d", k)
		require.Greater(t, m.Avg.Stg.RegEntry, one.Avg.Stg.RegEntry, "K=%d: a path for each object", k)
		require.InEpsilon(t, one.Avg.Stg.RaftBytes, m.Avg.Stg.RaftBytes, 0.1, "K=%d", k)
		// and the deletes are per object
		require.InEpsilon(t, kf, m.Sust.Stg.EdgeObjs/one.Sust.Stg.EdgeObjs, 1e-9, "K=%d", k)
	}
}

func TestTheRatioClassesAreTheCellsCompression(t *testing.T) {
	var share, inverse float64
	for _, c := range ratioClasses {
		require.Greater(t, c.Share, 0.0)
		share += c.Share
		inverse += c.Share / c.Ratio
	}
	require.InDelta(t, 1, share, 1e-9)
	require.InEpsilon(t, chunkCompression, 1/inverse, 1e-9, "the raw bytes of the cell over its chunk bytes")
	require.Greater(t, meanRatio, chunkCompression, "the mean over the bytes is above the harmonic one")
	for i := 1; i < len(ratioClasses); i++ {
		require.Greater(t, ratioClasses[i].Ratio, ratioClasses[i-1].Ratio)
	}
}

// A run is cut at the compressed size of its chunk, so the chunks it closes by size are all the target, and together they are no
// more of the cell's chunk bytes than the cell has.
func TestChunksClosedBySizeAreTheTarget(t *testing.T) {
	for _, name := range profileOrder {
		m := Run(profiles[name])
		c := m.Avg.Chunk
		require.InDelta(t, m.In.ChunkTargetBytes+chunkFixedBytes, c.P99, 1, name)
		sizeBytes := c.BucketSize / m.In.FlushMaxAge.Seconds() * (m.In.ChunkTargetBytes + chunkFixedBytes)
		require.Less(t, sizeBytes, c.Bytes, name)
		require.Greater(t, sizeBytes, 0.5*c.Bytes, name+": the thick streams hold most of the bytes")
	}
}

// What a run holds in raw bytes follows the ratio, but the chunk count of a cell does not depend on how the ratio is spread, only
// on what the chunks add up to: with every stream at the cell's mean ratio the count is about the same.
func TestTheSpreadOfTheRatioMovesTheChunkCountLittle(t *testing.T) {
	in := profiles["prod"]
	spread := Run(in).Avg.Chunk.PerDay
	saved := ratioClasses
	defer func() { ratioClasses = saved }()
	ratioClasses = []ratioClass{{Ratio: chunkCompression, Share: 1}}
	flat := Run(in).Avg.Chunk.PerDay
	require.InEpsilon(t, flat, spread, 0.1)
}

// A replica that fetches one slice at a time downloads at the rate of one GET after another, which is not what a shard adopts in a
// busy cell; the replicas fetch many at once, and then the store's appends are what limits them.
func TestADownloadOfOneSliceAtATimeFallsBehindAndManyAtOnceDoesNot(t *testing.T) {
	in := profiles["prod"]
	require.Equal(t, 16, in.DownloadConcurrency)
	many := Run(in).Avg.Ing
	require.Greater(t, many.DownCapacity, 2*many.SlicesShard, "a replica keeps up with room to spare")
	require.LessOrEqual(t, many.DownCapacity, many.StoreCapacity*many.SlicesShard/many.Appends+1e-6, "and the store's appends are the limit")
	require.NotContains(t, strings.Join(findings(Run(in)), "\n"), "fall behind")

	in.DownloadConcurrency = 1
	one := Run(in).Avg.Ing
	require.InEpsilon(t, 1/(getLatency+sliceDecodeSec), one.DownCapacity, 1e-9)
	require.Less(t, one.DownCapacity, one.SlicesShard, "one at a time cannot follow the prod cell")
	require.Contains(t, strings.Join(findings(Run(in)), "\n"), "fall behind")
}

func TestMoreFetchesAtOnceHoldMoreSlicesInMemory(t *testing.T) {
	in := profiles["prod"]
	few := Run(in)
	in.DownloadConcurrency = 64
	many := Run(in)
	require.Greater(t, many.Sust.Ing.RAMReplica, few.Sust.Ing.RAMReplica)
}

// Several writers take more appends than one, by what the files' system gives (measured), not by their number.
func TestSeveralAppendWritersTakeMoreAppendsUpToWhatTheDiskGives(t *testing.T) {
	in := profiles["prod"]
	one := in
	one.AppendConcurrency = 1
	two := in
	two.AppendConcurrency = 2
	many := in
	many.AppendConcurrency = 64
	c1, c2, c8, c64 := Run(one).Avg.Ing.StoreCapacity, Run(two).Avg.Ing.StoreCapacity, Run(in).Avg.Ing.StoreCapacity, Run(many).Avg.Ing.StoreCapacity
	require.InEpsilon(t, localStoreCapacity, c1, 1e-9)
	require.InEpsilon(t, localStoreCapacity*appendScaling, c2, 1e-9)
	require.InEpsilon(t, c2, c8, 1e-9, "past what the disk gives, more writers do not help")
	require.InEpsilon(t, c2, c64, 1e-9)
}
