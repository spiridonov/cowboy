package loadgen

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Config is the shape of the traffic. The defaults are those of the largest production cell the Cowboy design is measured against
// (README.md, "The realistic load"): its tenants, their shares of bytes and of streams, the size of its pushes.
type Config struct {
	Seed    uint64
	Tenants int // how many tenants; the shares below are fitted to 3,702
	Streams int // active streams of all pods together
	Pods    int // how many generators there are, and which one this is: a pod makes the lines of the streams g with g mod Pods == Pod
	Pod     int

	Sigma       float64 // spread of the rates of the streams of a tenant (lognormal): 2 makes the busiest 10% of them 76% of the bytes
	LifetimeSec float64 // mean life of the labels of a stream (a pod of a Kubernetes workload lives about that long)
	Burst       float64 // mean lines a stream gets in one push
	// MetaShare is the share of the streams that carry structured metadata (0: none), which a line of one carries about 230 B of; the cell this
	// models receives 196 B for each line on average (meta.go).
	MetaShare   float64
	TotalMBps   float64 // rate of all pods together: it sizes the pushes of each tenant (a tenant that pushes more pushes bigger requests)
	SeedStreams int     // streams in one request of the seeding pass
	SeedPerSec  float64 // streams a second this pod makes known in the seeding pass (the cluster creates about this times the pods)
}

func (c *Config) defaults() error {
	if c.Tenants == 0 {
		c.Tenants = 3702
	}
	if c.Streams == 0 {
		c.Streams = 2_000_000
	}
	if c.Pods == 0 {
		c.Pods = 1
	}
	if c.Sigma == 0 {
		c.Sigma = 2
	}
	if c.LifetimeSec == 0 {
		c.LifetimeSec = 7200
	}
	if c.Burst == 0 {
		c.Burst = 3
	}
	if c.TotalMBps == 0 {
		c.TotalMBps = 2000
	}
	if c.SeedStreams == 0 {
		c.SeedStreams = 200
	}
	if c.SeedPerSec == 0 {
		c.SeedPerSec = 800
	}
	if c.Pod < 0 || c.Pod >= c.Pods {
		return fmt.Errorf("loadgen: pod %d is not one of %d pods", c.Pod, c.Pods)
	}
	if c.Tenants < 1 || c.Streams < c.Tenants {
		return fmt.Errorf("loadgen: %d streams for %d tenants", c.Streams, c.Tenants)
	}
	return nil
}

// anchor is a point of a cumulative share: the top Rank tenants have Share of the whole.
type anchor struct {
	Rank  float64
	Share float64
}

// The shares of the largest production cell (Grafana Ops, a day's average of loki_distributor_bytes_received_total by tenant, and the
// streams in the ingesters by tenant; 3,702 tenants). The tenants are ranked by bytes, and the streams follow the same order, which is
// how the tail comes out thin: the 3,600 smallest tenants have 2.2% of the bytes and 15% of the streams.
var (
	bytesAnchors   = []anchor{{1, 0.198}, {10, 0.741}, {100, 0.978}, {1000, 0.9998}, {3702, 1}}
	streamsAnchors = []anchor{{1, 0.128}, {10, 0.449}, {100, 0.851}, {1000, 0.985}, {3702, 1}}
)

// cumShare is the share of the top r tenants: linear in the logarithm of the rank between the anchors.
func cumShare(a []anchor, r, tenants float64) float64 {
	if r <= 0 {
		return 0
	}
	if r >= tenants {
		return 1
	}
	if r <= 1 {
		return r * a[0].Share
	}
	prevR, prevS := 1.0, a[0].Share
	for _, p := range a[1:] {
		pr := p.Rank
		if pr > tenants {
			pr = tenants
		}
		ps := p.Share
		if pr >= tenants {
			ps = 1
		}
		if r <= pr {
			f := (math.Log10(r) - math.Log10(prevR)) / (math.Log10(pr) - math.Log10(prevR))
			return prevS + f*(ps-prevS)
		}
		prevR, prevS = pr, ps
	}
	return 1
}

// alias is a table for picking an index with the probabilities of given weights in constant time (Vose).
type alias struct {
	prob  []float32
	other []int32
}

func newAlias(w []float64) alias {
	n := len(w)
	a := alias{prob: make([]float32, n), other: make([]int32, n)}
	if n == 0 {
		return a
	}
	sum := 0.0
	for _, x := range w {
		sum += x
	}
	scaled := make([]float64, n)
	small := make([]int32, 0, n)
	large := make([]int32, 0, n)
	for i, x := range w {
		scaled[i] = x * float64(n) / sum
		if scaled[i] < 1 {
			small = append(small, int32(i))
		} else {
			large = append(large, int32(i))
		}
	}
	for len(small) > 0 && len(large) > 0 {
		s, l := small[len(small)-1], large[len(large)-1]
		small, large = small[:len(small)-1], large[:len(large)-1]
		a.prob[s], a.other[s] = float32(scaled[s]), l
		scaled[l] += scaled[s] - 1
		if scaled[l] < 1 {
			small = append(small, l)
		} else {
			large = append(large, l)
		}
	}
	for _, i := range append(small, large...) {
		a.prob[i], a.other[i] = 1, i
	}
	return a
}

func (a alias) pick(r *rng) int {
	i := r.intn(len(a.prob))
	if float32(r.float()) < a.prob[i] {
		return i
	}
	return int(a.other[i])
}

type labelEntry struct {
	gen    uint32
	labels string
}

// tenant is one tenant, and the part of its streams that this pod makes.
type tenant struct {
	id      string
	rank    int
	seed    uint64
	streams int // all of them, of all pods
	nOwn    int // those of this pod: g = j * pods + pod
	apps    int
	ns      int
	cluster int

	byteRate float64 // bytes a second of the cell
	reqBytes float64 // the mean size of a push of this tenant, in bytes of lines
	reqRate  float64 // pushes a second of the cell

	streamsAlias alias
	cache        []atomic.Pointer[labelEntry]
}

// Pool is the tenants and streams of one pod. It is shared by the virtual users of the pod, and read-only apart from the label cache.
type Pool struct {
	cfg     Config
	tenants []*tenant // those this pod has a stream of
	pick    alias     // over tenants, by pushes a second

	// MeanRequestBytes is the mean size of a push of the cell, bytes of lines: the rate of pushes that gives a rate of bytes.
	MeanRequestBytes float64

	seedMu  sync.Mutex
	seedT   int
	seedJ   int
	seedAll int // streams to seed, of this pod
	seedAt  time.Time
}

// NewPool makes the pool of one pod.
func NewPool(cfg Config) (*Pool, error) {
	if err := cfg.defaults(); err != nil {
		return nil, err
	}
	p := &Pool{cfg: cfg}
	T := float64(cfg.Tenants)
	totalBytes := cfg.TotalMBps * 1e6
	var sumBytes, sumReqs float64
	var weights []float64
	for rank := 1; rank <= cfg.Tenants; rank++ {
		wb := cumShare(bytesAnchors, float64(rank), T) - cumShare(bytesAnchors, float64(rank-1), T)
		ws := cumShare(streamsAnchors, float64(rank), T) - cumShare(streamsAnchors, float64(rank-1), T)
		t := &tenant{id: fmt.Sprintf("t%04d", rank), rank: rank, seed: mix(cfg.Seed, uint64(rank))}
		t.streams = int(math.Round(ws * float64(cfg.Streams)))
		if t.streams < 1 {
			t.streams = 1
		}
		t.byteRate = wb * totalBytes
		// a tenant that sends more sends bigger pushes, not only more of them: 48 KiB at 20 MB/s, 1.5 KiB at the smallest
		t.reqBytes = math.Min(192<<10, math.Max(1536, 48<<10*math.Pow(t.byteRate/20e6, 0.35)))
		t.reqRate = t.byteRate / t.reqBytes
		sumBytes += t.byteRate
		sumReqs += t.reqRate
		if t.streams > cfg.Pod {
			t.nOwn = (t.streams - cfg.Pod + cfg.Pods - 1) / cfg.Pods
		}
		if t.nOwn == 0 {
			continue
		}
		// the apps, namespaces and clusters of a tenant grow with its streams
		t.apps = clampInt(int(2+40*math.Pow(float64(t.streams)/1e5, 0.6)), 1, 600)
		t.ns = clampInt(t.apps/4, 1, 80)
		t.cluster = 1 + int(mix(t.seed, 1)%3)
		if t.streams > 50000 {
			t.cluster = 2 + int(mix(t.seed, 1)%5)
		}
		w := make([]float64, t.nOwn)
		for j := range w {
			g := uint64(j*cfg.Pods + cfg.Pod)
			u1, u2 := unit(t.seed, g*4+1), unit(t.seed, g*4+2)
			z := math.Sqrt(-2*math.Log(math.Max(u1, 1e-12))) * math.Cos(2*math.Pi*u2)
			w[j] = math.Exp(cfg.Sigma * z)
		}
		t.streamsAlias = newAlias(w)
		t.cache = make([]atomic.Pointer[labelEntry], t.nOwn)
		p.tenants = append(p.tenants, t)
		weights = append(weights, t.reqRate)
		p.seedAll += t.nOwn
	}
	p.pick = newAlias(weights)
	p.MeanRequestBytes = sumBytes / sumReqs
	return p, nil
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// OwnedStreams is the number of streams this pod makes lines for, and OwnedTenants the number of tenants they belong to.
func (p *Pool) OwnedStreams() int { return p.seedAll }

// OwnedTenants is the number of tenants this pod has a stream of.
func (p *Pool) OwnedTenants() int { return len(p.tenants) }

// SeedRequests is the number of requests the seeding pass makes: one pass over every stream of the pod, tenant by tenant.
func (p *Pool) SeedRequests() int {
	n := 0
	for _, t := range p.tenants {
		n += (t.nOwn + p.cfg.SeedStreams - 1) / p.cfg.SeedStreams
	}
	return n
}

// TenantStreams lists the tenants whose streams, of all pods, are at least min: the limits of the cluster (the IdService gives a tenant
// of more than PartitionStreams streams more than one partition when its limit says so).
func TenantStreams(cfg Config) (ids []string, streams []int, err error) {
	if err = cfg.defaults(); err != nil {
		return nil, nil, err
	}
	T := float64(cfg.Tenants)
	for rank := 1; rank <= cfg.Tenants; rank++ {
		ws := cumShare(streamsAnchors, float64(rank), T) - cumShare(streamsAnchors, float64(rank-1), T)
		n := int(math.Round(ws * float64(cfg.Streams)))
		ids = append(ids, fmt.Sprintf("t%04d", rank))
		streams = append(streams, max(n, 1))
	}
	return ids, streams, nil
}

const podSuffixAlphabet = "bcdfghjklmnpqrstvwxz2456789"

// gen is the generation of a stream's labels at a time: its pod is replaced after a life of 0.5 to 1.5 times LifetimeSec, with its own
// phase, so that a pool that starts now already has streams of every age and a rate of new ones that does not depend on the start.
func (p *Pool) generation(t *tenant, g uint64, nowSec float64) uint32 {
	life := p.cfg.LifetimeSec * (0.5 + unit(t.seed, g*4+3))
	phase := unit(t.seed, g*4) * life
	return uint32((nowSec + phase) / life)
}

// family is the style of the lines of the stream g of a tenant: the app has one, and one stream in seven is the proxy sidecar's.
func (t *tenant) family(g uint64) (Family, string) {
	h := mix(t.seed, g)
	app := int(h % uint64(t.apps))
	if mix(h, 5)%100 < 20 {
		return Envoy, "istio-proxy"
	}
	sum := 0
	for _, w := range familyWeights {
		sum += w
	}
	x := int(mix(t.seed, uint64(app)+1<<20) % uint64(sum))
	for f, w := range familyWeights {
		if x < w {
			return Family(f), t.appName(app)
		}
		x -= w
	}
	return LogfmtGo, t.appName(app)
}

func (t *tenant) appName(app int) string {
	h := mix(t.seed, uint64(app)+1<<21)
	return words[h%uint64(len(words))] + "-" + words[(h>>20)%uint64(len(words))]
}

func podSuffix(dst []byte, h uint64, n int) []byte {
	for i := 0; i < n; i++ {
		dst = append(dst, podSuffixAlphabet[h%uint64(len(podSuffixAlphabet))])
		h /= uint64(len(podSuffixAlphabet))
		if h == 0 {
			h = mix(h, uint64(i))
		}
	}
	return dst
}

// labels is the label set of the stream j of the pod at the time nowSec, in the form of Loki's native push. It is cached until the
// stream's pod is replaced.
func (p *Pool) labels(t *tenant, j int, nowSec float64) (string, Family) {
	g := uint64(j*p.cfg.Pods + p.cfg.Pod)
	gen := p.generation(t, g, nowSec)
	fam, container := t.family(g)
	if e := t.cache[j].Load(); e != nil && e.gen == gen {
		return e.labels, fam
	}
	h := mix(t.seed, g)
	app := int(h % uint64(t.apps))
	appName := t.appName(app)
	ns := words[mix(t.seed, uint64(app%t.ns)+1<<22)%uint64(len(words))]
	cluster := "prod-" + regions[mix(t.seed, uint64(h%uint64(t.cluster))+1<<23)%uint64(len(regions))] + "-" + strconv.Itoa(int(h%uint64(t.cluster)))
	stream := "stdout"
	if mix(h, 6)%10 == 0 {
		stream = "stderr"
	}
	// the pod: the workload's name, the hash of its replica set (it changes with a release, every few lives of a pod), the pod's own suffix
	var pod []byte
	pod = append(pod, appName...)
	pod = append(pod, '-')
	pod = podSuffix(pod, mix(t.seed, uint64(app)<<20+uint64(gen/4)), 10)
	pod = append(pod, '-')
	pod = podSuffix(pod, mix(h, uint64(gen)+7), 5)
	var b []byte
	b = append(b, `{app="`...)
	b = append(b, appName...)
	b = append(b, `", cluster="`...)
	b = append(b, cluster...)
	b = append(b, `", container="`...)
	b = append(b, container...)
	b = append(b, `", job="`...)
	b = append(b, ns...)
	b = append(b, '/')
	b = append(b, appName...)
	b = append(b, `", namespace="`...)
	b = append(b, ns...)
	b = append(b, `", pod="`...)
	b = append(b, pod...)
	b = append(b, `", stream="`...)
	b = append(b, stream...)
	b = append(b, `"}`...)
	s := string(b)
	t.cache[j].Store(&labelEntry{gen: gen, labels: s})
	return s, fam
}

// Describe is a few lines about the pool, for the log of a run.
func (p *Pool) Describe() string {
	top := make([]string, 0, 3)
	ts := append([]*tenant(nil), p.tenants...)
	sort.Slice(ts, func(i, j int) bool { return ts[i].rank < ts[j].rank })
	for i := 0; i < len(ts) && i < 3; i++ {
		top = append(top, fmt.Sprintf("%s: %d streams, push %.0f KiB", ts[i].id, ts[i].streams, ts[i].reqBytes/1024))
	}
	return fmt.Sprintf("pod %d of %d: %d tenants, %d streams of %d; mean push %.1f KiB; %v", p.cfg.Pod, p.cfg.Pods, len(p.tenants), p.seedAll,
		p.cfg.Streams, p.MeanRequestBytes/1024, top)
}
