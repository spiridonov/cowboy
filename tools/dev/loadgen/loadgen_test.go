package loadgen

import (
	"bytes"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

var testNow = time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

// familyStats makes n lines of a family, the way a stream of that family would hold them in a block, and says how big they are and how
// they compress: snappy (what Loki's chunks use by default) and zstd's fastest level (what Cowboy's stores use).
func familyStats(t *testing.T, f Family, blockBytes int) (meanLine, snappyRatio, zstdRatio float64) {
	g := gen{r: newRNG(7 + uint64(f)), ctx: 4242 + uint64(f)}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
	require.NoError(t, err)
	var plain, sn, zs, lines int
	for plain < 8*blockBytes {
		var block []byte
		n := 0
		for len(block) < blockBytes {
			block = g.Line(block, f, testNow.Add(time.Duration(n)*3*time.Millisecond))
			block = append(block, '\n')
			n++
		}
		plain += len(block)
		lines += n
		sn += len(snappy.Encode(nil, block))
		zs += len(enc.EncodeAll(block, nil))
	}
	return float64(plain) / float64(lines), float64(plain) / float64(sn), float64(plain) / float64(zs)
}

func TestFamiliesLookLikeLogs(t *testing.T) {
	names := []string{"logfmt", "json", "nginx", "envoy", "klog", "java", "python", "postgres", "payload"}
	var wLine, wSnappy, wZstd, wSum float64
	for f := Family(0); f < numFamilies; f++ {
		line, sn, zs := familyStats(t, f, 256<<10)
		t.Logf("%-9s mean line %5.0f B   snappy %.1fx   zstd %.1fx", names[f], line, sn, zs)
		require.Greater(t, line, 60.0, names[f])
		require.Greater(t, zs, 2.0, names[f])
		w := float64(familyWeights[f])
		if f == Envoy {
			w = 20 * 100 / 80 // the sidecar's share of the streams (20%), among the others
		}
		wLine += w * line
		wSnappy += w * line / sn // bytes out, weighted by the lines a stream makes (a line of a stream is one of its bytes' share)
		wZstd += w * line / zs
		wSum += w
	}
	t.Logf("a stream of each family in turn: mean line %.0f B, snappy %.1fx, zstd %.1fx", wLine/wSum, wLine/wSnappy, wLine/wZstd)
}

func TestLinesAreDeterministic(t *testing.T) {
	for f := Family(0); f < numFamilies; f++ {
		a := (&gen{r: newRNG(3)}).Line(nil, f, testNow)
		b := (&gen{r: newRNG(3)}).Line(nil, f, testNow)
		require.Equal(t, a, b)
		require.NotEmpty(t, a)
		require.False(t, bytes.ContainsRune(a[:min(len(a), 4)], 0))
	}
}

func TestTenantShares(t *testing.T) {
	cfg := Config{Streams: 2_000_000, TotalMBps: 2000}
	p, err := NewPool(cfg)
	require.NoError(t, err)
	var top1, top10, top100, top1000, bytesAll float64
	var s1, s10, s100, s1000, sAll int
	for _, tn := range p.tenants {
		bytesAll += tn.byteRate
		sAll += tn.streams
		if tn.rank <= 1000 {
			top1000 += tn.byteRate
			s1000 += tn.streams
		}
		if tn.rank <= 100 {
			top100 += tn.byteRate
			s100 += tn.streams
		}
		if tn.rank <= 10 {
			top10 += tn.byteRate
			s10 += tn.streams
		}
		if tn.rank == 1 {
			top1 += tn.byteRate
			s1 += tn.streams
		}
	}
	require.Len(t, p.tenants, 3702)
	require.InDelta(t, 0.198, top1/bytesAll, 0.002)
	require.InDelta(t, 0.741, top10/bytesAll, 0.002)
	require.InDelta(t, 0.978, top100/bytesAll, 0.002)
	require.InDelta(t, 0.9998, top1000/bytesAll, 0.0002)
	require.InDelta(t, 0.128, float64(s1)/float64(sAll), 0.002)
	require.InDelta(t, 0.449, float64(s10)/float64(sAll), 0.003)
	require.InDelta(t, 0.851, float64(s100)/float64(sAll), 0.003)
	require.InDelta(t, 0.985, float64(s1000)/float64(sAll), 0.003)
	require.InDelta(t, 2_000_000, sAll, 4000)
	t.Logf("mean push %.1f KiB; %s", p.MeanRequestBytes/1024, p.Describe())
	// the cell this models gets 30k pushes a second at 1.86 GB/s, 61 KB each with structured metadata: 49 KB of lines
	require.InDelta(t, 49<<10, p.MeanRequestBytes, 25<<10)
}

func TestPodsPartitionTheStreams(t *testing.T) {
	cfg := Config{Streams: 100_000, Tenants: 500, Pods: 7}
	total := 0
	for pod := 0; pod < cfg.Pods; pod++ {
		c := cfg
		c.Pod = pod
		p, err := NewPool(c)
		require.NoError(t, err)
		total += p.OwnedStreams()
	}
	all, err := NewPool(Config{Streams: 100_000, Tenants: 500})
	require.NoError(t, err)
	require.Equal(t, all.OwnedStreams(), total)
}

func TestRequestsHaveTheShapeOfPushes(t *testing.T) {
	p, err := NewPool(Config{Streams: 200_000, Tenants: 3702, TotalMBps: 2000})
	require.NoError(t, err)
	h := p.NewHandle(1)
	var bytesSum, linesSum, streamsSum, bodySum float64
	tenants := map[string]int{}
	n := 4000
	for i := 0; i < n; i++ {
		r := h.Next(testNow)
		require.NotEmpty(t, r.Body)
		require.Positive(t, r.Streams)
		tenants[r.Tenant]++
		bytesSum += float64(r.Bytes)
		linesSum += float64(r.Lines)
		streamsSum += float64(r.Streams)
		bodySum += float64(len(r.Body))
	}
	t.Logf("push: %.1f KiB of lines, %.0f lines (%.0f B each), %.0f streams, %.1f KiB on the wire, %d tenants in %d pushes",
		bytesSum/float64(n)/1024, linesSum/float64(n), bytesSum/linesSum, streamsSum/float64(n), bodySum/float64(n)/1024, len(tenants), n)
	require.InDelta(t, p.MeanRequestBytes, bytesSum/float64(n), p.MeanRequestBytes*0.25)
	require.Greater(t, len(tenants), 200)
}

func TestSeedingVisitsEveryStreamOnce(t *testing.T) {
	p, err := NewPool(Config{Streams: 20_000, Tenants: 300, SeedStreams: 50})
	require.NoError(t, err)
	h := p.NewHandle(1)
	streams, reqs := 0, 0
	for {
		r := h.Seed(testNow)
		if r == nil {
			break
		}
		streams += r.Streams
		reqs++
		require.Equal(t, r.Streams, r.Lines)
	}
	require.Equal(t, p.OwnedStreams(), streams)
	require.Equal(t, p.SeedRequests(), reqs)
}

func TestLabelsChangeWhenAPodIsReplaced(t *testing.T) {
	p, err := NewPool(Config{Streams: 5000, Tenants: 20, LifetimeSec: 3600})
	require.NoError(t, err)
	tn := p.tenants[0]
	changed, n := 0, min(2000, tn.nOwn)
	for j := 0; j < n; j++ {
		a, _ := p.labels(tn, j, 1.7e9)
		b, _ := p.labels(tn, j, 1.7e9+60)
		if a != b {
			changed++
		}
	}
	// a life is 0.5 to 1.5 hours: a minute later a few percent of the streams have a new pod, not none and not most
	require.Greater(t, float64(changed), float64(n)/60*0.4)
	require.Less(t, float64(changed), float64(n)/60*3)
	a, _ := p.labels(tn, 5, 1.7e9)
	require.Contains(t, a, `app="`)
	require.Contains(t, a, `pod="`)
}

// TestBlendedTraffic measures what a cell's lines are made of at the level of a pod: the mean line, and how a thick stream's block of them
// compresses. The numbers of the cell this models: a mean line of 770 B (1.86 GB/s of bytes, 376 MB/s of them structured metadata, in 1.92M lines
// a second), and chunks that compress 3.5x to 5x with snappy.
func TestBlendedTraffic(t *testing.T) {
	p, err := NewPool(Config{Streams: 200_000, Tenants: 3702, TotalMBps: 2000})
	require.NoError(t, err)
	h := p.NewHandle(1)
	var bytesSum, linesSum int
	for i := 0; i < 3000; i++ {
		r := h.Next(testNow)
		bytesSum += r.Bytes
		linesSum += r.Lines
	}
	mean := float64(bytesSum) / float64(linesSum)
	t.Logf("mean line of the blended traffic: %.0f B", mean)
	require.InDelta(t, 770, mean, 120)
}

// BenchmarkNext is what a pod pays to make requests: the b.N-th request, with the bytes of lines it holds, so that MB/s is the generator's
// own rate on one core (the k6 pod's cost besides is its HTTP client).
func BenchmarkNext(b *testing.B) {
	p, err := NewPool(Config{Streams: 100_000, Tenants: 3702, TotalMBps: 2000})
	require.NoError(b, err)
	h := p.NewHandle(1)
	var total int
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r := h.Next(testNow)
		total += r.Bytes
	}
	b.SetBytes(int64(total / max(b.N, 1)))
}
