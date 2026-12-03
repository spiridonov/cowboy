package main

import (
	"fmt"
	"io"
)

// compareRows are the headline numbers of a cell.
var compareRows = []matrixRow{
	{"ingest", func(m *Model) string { return fbs(m.In.IngestBytesPerSec) }},
	{"active streams / tenants", func(m *Model) string { return fn(m.In.ActiveStreams) + " / " + fn(m.In.Tenants) }},
	{"Distributors / Ingester shards / nodes", func(m *Model) string {
		return fmt.Sprintf("%d / %d / %d", m.In.Distributors, m.In.IngesterShards, m.In.IngesterNodes)
	}},
	{"staging objects", func(m *Model) string { return fr(m.Avg.Dist.Obj) }},
	{"staging object (raw / staged)", func(m *Model) string { return fb(m.Avg.Dist.ObjRaw) + " / " + fb(m.Avg.Dist.ObjStaged) }},
	{"slice GETs", func(m *Model) string { return fr(m.Avg.Ing.Gets) }},
	{"chunks a day", func(m *Model) string { return fn(m.Avg.Chunk.PerDay) }},
	{"chunk PUTs at a window boundary", func(m *Model) string { return fr(m.Sust.Chunk.PutBurst) }},
	{"S3 requests/s (PUT / GET incl. queries)", func(m *Model) string {
		return fr(m.Avg.S3.PutStaging+m.Avg.S3.PutChunk) + " / " + fr(m.Avg.S3.GetSlice+m.Avg.S3.GetQuery)
	}},
	{"S3 cost a day (PUT + GET + storage)", func(m *Model) string {
		return fusd(m.Avg.S3.CostPut + m.Avg.S3.CostGet + m.Avg.S3.CostStorage)
	}},
	{"Distributor RAM (peak)", func(m *Model) string { return fb(m.Peak.Dist.RAM) }},
	{"Ingester disk per replica / per node", func(m *Model) string { return fb(m.Sust.Ing.DiskReplica) + " / " + fb(m.Sust.Ing.DiskNode) }},
	{"Ingester RAM per replica", func(m *Model) string { return fb(m.Sust.Ing.RAMReplica) }},
	{"ListPending per StagingService shard", func(m *Model) string { return fr(m.Avg.Stg.PollsShard) }},
	{"StagingService Raft payload per shard (avg / boundary)", func(m *Model) string {
		return fbs(m.Avg.Stg.RaftBytes) + " / " + fbs(m.Sust.Stg.EdgeBytesRate)
	}},
	{"IdService shards", func(m *Model) string { return fmt.Sprint(m.In.IdServiceShards) }},
	{"IdService Raft entries / payload (per shard, peak)", func(m *Model) string { return fr(m.Peak.Ids.RaftEntries) + " / " + fbs(m.Peak.Ids.RaftBytes) }},
	{"Indexer Raft payload per shard (avg / boundary)", func(m *Model) string {
		return fbs(m.Avg.Idx.RaftBytes) + " / " + fbs(m.Sust.Idx.EdgeBytes)
	}},
	{"ListSlices read per replica", func(m *Model) string { return fbs(m.Sust.Ing.ListSliceBytes) }},
	{"findings", func(m *Model) string { return fmt.Sprint(len(findings(m))) }},
}

// Compare prints the headline numbers of every profile in columns.
func Compare(w io.Writer) {
	var ms []*Model
	for _, name := range profileOrder {
		ms = append(ms, Run(profiles[name]))
	}
	printMatrix(w, profileOrder, ms, compareRows)
}
