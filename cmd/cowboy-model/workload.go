package main

import (
	"math"
	"sort"
)

// The shape of the traffic comes from a large production cell: loki-prod-021 on prod-us-west-0, the multi-tenant cell with the
// most ingest after the internal one (2.2 GB/s, 49,000 push requests/s, 3,700 tenants, 1.4M active streams), taken with gcx on
// 2026-11-30 (one-hour rates, ingester zone a). Tenants are grouped into classes by their ingest rate, one class per decade, and
// for each class the table has what the model needs to scale it to another cell: how many tenants, how many bytes and lines per
// second, how many active streams, how many streams are created per second and how many chunks the Ingesters store.
//
// To refresh the table, with R = sum by (tenant) (rate(loki_distributor_bytes_received_total{...}[1h])) and a class [lo, hi):
//
//	tenants        count((R >= lo) and (R < hi))
//	bytes/s        sum((R >= lo) and (R < hi))
//	lines/s        sum(sum by (tenant) (rate(loki_distributor_lines_received_total[1h])) and on(tenant) (in class))
//	streams        sum(sum by (tenant) (loki_ingester_memory_streams{job=~".*partition-ingester-a"}) and on(tenant) (in class))
//	created/12 h   the same with increase(loki_ingester_streams_created_total[12h]) (the "Streams Created/Sec" panel of the Loki
//	               operational dashboard; an Ingester recreates a stream that idled out, so it overstates distinct streams)
//	evicted/12 h   the same with increase(loki_ingest_limits_stream_evictions_total{job=~".*ingest-limits-a"}[12h]): streams the
//	               ingest-limits service dropped after the window without a line (reason=expired), a stricter measure
//	active (limits) the same with loki_ingest_limits_active_streams
//	chunks/s       the same with rate(loki_ingester_chunks_stored_total[1h])
//	chunk bytes/s  the same with rate(loki_ingester_chunk_stored_bytes_total[1h])
//
// Other numbers of the same cell that the model uses (constants.go): 49,100 push requests/s over httpgrpc (44.8 KB decoded, 10 KB on
// the wire), 135,600 (stream, push request) pairs a second at the Distributors (loki_distributor_streams_per_push_request: 2.67
// streams per request, 18 lines per stream batch), churn as in the table (the Ingesters create 8.3M streams in 12 h, 5.9 per active
// stream, over a week at 7-day-steady 130 to 225 a second; ingest-limits evicts 4.2M, 3.3 per active stream; WAL recovery after a
// restart is 3% of the creations), 269 B of labels per stream, a 1.49 five-minute and 1.38 two-hour peak over the 7-day mean, 440 chunks/s stored per
// ingester zone (35M a day; by size, 39% up to 20 KB, 36% between 1.28 and 2.56 MB, none above, a mean of 760 KB), 58,000 object-store GETs/s from the Queriers, 28 Distributors
// at 4.75 GB RSS and 3.5 cores each, 91 Ingesters per zone at 9.8 GB RSS and 10 GB of disk.
type prodClass struct {
	Name       string
	Tenants    float64
	Bytes      float64 // raw bytes/s
	Lines      float64 // lines/s
	Streams    float64 // active streams (one ingester zone)
	Created12h float64 // streams the Ingesters created in 12 h; a stream that idled out and came back counts again
	Evicted12h float64 // streams the ingest-limits service evicted in 12 h; one that came back after the window counts again
	ActiveLim  float64 // active streams of the ingest-limits service
	Chunks     float64 // chunks stored/s
	ChunkBytes float64 // chunk bytes stored/s
}

var prodClasses = []prodClass{
	{"< 1 KB/s", 3173, 390187, 1503.59, 39598, 328471, 223307, 42835, 7.10899, 54556.9},
	{"1-10 KB/s", 501, 1.68999e6, 5940.39, 47228, 316290, 218919, 44789, 10.2243, 239696},
	{"10-100 KB/s", 272, 9.78802e6, 22664.2, 78410, 547996, 375891, 84535, 14.5634, 1.25338e6},
	{"100 KB-1 MB/s", 152, 5.02965e7, 104133, 222912, 1.39847e6, 882415, 224882, 38.4155, 6.88071e6},
	{"1-10 MB/s", 51, 1.80897e8, 333983, 208355, 1.31131e6, 762211, 193250, 52.0604, 2.62418e7},
	{"10-100 MB/s", 23, 6.68123e8, 828704, 421352, 2.16124e6, 822843, 351461, 133.037, 1.05417e8},
	{"> 100 MB/s", 5, 1.30316e9, 1.16301e6, 390589, 2.19768e6, 889429, 338319, 187.618, 1.7179e8},
}

// Class is one tenant class scaled to the cell being modelled.
type Class struct {
	Name      string
	Tenants   float64
	Streams   float64 // active streams
	Bytes     float64 // raw bytes/s at the average load
	Lines     float64
	LineBytes float64
	// Distinct is the distinct streams of a 12 h window per active stream: one, plus the streams the class evicts in 12 h per
	// active stream (an upper bound: a stream that comes back after the window counts again).
	Distinct float64
}

// Point stands for a share of the streams of a class that have the same rate. A class is integrated over quantile points of a
// lognormal distribution of the stream rate.
type Point struct {
	Class int
	N     float64 // streams this point stands for
	Rate  float64 // raw bytes/s of one stream at the average load
	Lam   float64 // lines/s of one stream at the average load
}

// Arrivals is how many batches per second one stream sends at load factor f: its lines, but at most one batch per agent push period.
func (p Point) Arrivals(f float64) float64 {
	lam := p.Lam * f
	if agentPushPeriod <= 0 {
		return lam
	}
	return math.Min(lam, 1/agentPushPeriod)
}

// Workload is the traffic of a cell, ready to integrate over.
type Workload struct {
	Classes   []Class
	Points    []Point
	Lines     float64 // lines/s at the average load
	LineBytes float64 // mean line size of the cell
	Streams   float64
	Distinct  float64 // distinct streams in a 12 h window, cell
	NewPerSec float64 // stream IDs that did not exist before, per second
}

// BuildWorkload scales the reference classes to the tenants, bytes and streams of the inputs: the share of tenants, bytes and
// streams of each class stays as in the reference cell.
func BuildWorkload(in Inputs) *Workload {
	var tTen, tBytes, tStreams, tLines float64
	for _, c := range prodClasses {
		tTen += c.Tenants
		tBytes += c.Bytes
		tStreams += c.Streams
		tLines += c.Lines
	}
	natural := tBytes / tLines // the reference cell's mean line size
	lineScale := 1.0
	if in.AvgLineBytes > 0 {
		lineScale = in.AvgLineBytes / natural
	}
	w := &Workload{}
	// Unit-mean multipliers of a lognormal, one for each of quantilePoints equal-probability slices.
	mult := lognormalMultipliers(quantilePoints, streamRateSigma)
	for i, c := range prodClasses {
		cl := Class{
			Name:      c.Name,
			Tenants:   in.Tenants * c.Tenants / tTen,
			Streams:   in.ActiveStreams * c.Streams / tStreams,
			Bytes:     in.IngestBytesPerSec * c.Bytes / tBytes,
			LineBytes: c.Bytes / c.Lines * lineScale,
		}
		cl.Lines = cl.Bytes / cl.LineBytes
		cl.Distinct = in.DistinctPerWindow
		if cl.Distinct <= 0 {
			cl.Distinct = 1 + c.Evicted12h/c.ActiveLim
		}
		w.Distinct += cl.Distinct * cl.Streams
		w.NewPerSec += (cl.Distinct - 1) * cl.Streams / windowSeconds
		w.Classes = append(w.Classes, cl)
		w.Lines += cl.Lines
		w.Streams += cl.Streams
		if cl.Streams <= 0 {
			continue
		}
		mean := cl.Bytes / cl.Streams
		for _, m := range mult {
			w.Points = append(w.Points, Point{
				Class: i,
				N:     cl.Streams / float64(len(mult)),
				Rate:  mean * m,
				Lam:   mean * m / cl.LineBytes,
			})
		}
	}
	w.LineBytes = in.IngestBytesPerSec / w.Lines
	return w
}

// lognormalMultipliers returns n multipliers of a lognormal distribution with the given sigma, one for each of n slices of equal
// probability, scaled so that their mean is exactly one.
func lognormalMultipliers(n int, sigma float64) []float64 {
	out := make([]float64, n)
	var sum float64
	for k := range out {
		p := (float64(k) + 0.5) / float64(n)
		z := math.Sqrt2 * math.Erfinv(2*p-1)
		out[k] = math.Exp(sigma * z)
		sum += out[k]
	}
	for k := range out {
		out[k] *= float64(n) / sum
	}
	return out
}

// weighted is a value with a count, for quantiles over a mixture.
type weighted struct{ v, n float64 }

// quantiles returns, for each q in qs (ascending, 0 to 1), the value below which that share of the total count lies.
func quantiles(xs []weighted, qs ...float64) []float64 {
	sort.Slice(xs, func(i, j int) bool { return xs[i].v < xs[j].v })
	var total float64
	for _, x := range xs {
		total += x.n
	}
	out := make([]float64, len(qs))
	if total <= 0 {
		return out
	}
	var cum float64
	i := 0
	for _, x := range xs {
		cum += x.n
		for i < len(qs) && cum >= qs[i]*total {
			out[i] = x.v
			i++
		}
	}
	for ; i < len(qs); i++ {
		out[i] = xs[len(xs)-1].v
	}
	return out
}

// lokiChunkBuckets are the upper bounds of the buckets of loki_ingester_chunk_size_bytes: 20 KB doubling ten times, then everything above.
// The histogram is that coarse, so a quantile read off it (histogram_quantile) is interpolated inside a bucket: it says where the chunks
// are to the nearest bucket and no better.
var lokiChunkBuckets = func() []float64 {
	out := make([]float64, 10)
	for i := range out {
		out[i] = 20000 * math.Pow(2, float64(i))
	}
	return out
}()

// histogram returns the share of the count of xs that lies in each bucket: up to bounds[0], up to bounds[1], ..., and above the last.
func histogram(xs []weighted, bounds []float64) []float64 {
	out := make([]float64, len(bounds)+1)
	var total float64
	for _, x := range xs {
		i := sort.SearchFloat64s(bounds, x.v) // the first bound that is at least v
		out[i] += x.n
		total += x.n
	}
	if total > 0 {
		for i := range out {
			out[i] /= total
		}
	}
	return out
}

// pow2ceil is the smallest power of two that is at least x (and at least 1).
func pow2ceil(x float64) float64 {
	if x <= 1 {
		return 1
	}
	return math.Pow(2, math.Ceil(math.Log2(x)))
}
