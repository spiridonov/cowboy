// Package distributor accepts pushes. It validates them, resolves each stream to its
// IdService ID (from a local cache, or by asking the IdService), buffers the lines into one
// staging object, PUTs it, and registers it with the StagingService in a single write. A
// push is acknowledged when that registration is committed. The Distributor also reports
// when it last saw each stream, coarsely, so the IdService can evict idle ones.
package distributor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/bits"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mrpc "github.com/evrblk/monstera/rpc"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/limits"
	"github.com/spiridonov/cowboy/pkg/objstore"
	"github.com/spiridonov/cowboy/pkg/record"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/staging"
	"github.com/spiridonov/cowboy/pkg/topology"
)

// Errors a caller can map to a status code.
var (
	// ErrBackpressure means the buffer is full; the client should retry later.
	ErrBackpressure = errors.New("distributor: buffer is full")
	// ErrClosed is returned after Close.
	ErrClosed = errors.New("distributor: closed")
)

// LimitError means a tenant exceeded its live-stream limit.
type LimitError struct{ Tenant string }

func (e *LimitError) Error() string {
	return fmt.Sprintf("tenant %q exceeded its live stream limit", e.Tenant)
}

// InvalidError means the push itself is wrong.
type InvalidError struct{ Reason string }

func (e *InvalidError) Error() string { return e.Reason }

// Entry is one line: its time, the line, and its structured metadata, packed (package record).
type Entry = record.Entry

// Stream is the lines of one label set. The labels are either Labels, or Raw, the label string as the client sent it ({app="web", env="prod"}):
// a Raw is read once for each stream the Distributor has not seen, and a stream it has is found by the string itself, with no label parsed,
// sorted or hashed. Raw may be a view of the buffer the push was read into (the Distributor copies it if it keeps it).
type Stream struct {
	Labels  map[string]string
	Raw     string
	Entries []Entry
}

// Config configures a Distributor.
type Config struct {
	ID        string // distinguishes staging objects of different Distributors
	IdService coreapis.IdServiceClientApi
	Staging   coreapis.StagingServiceClientApi
	Bucket    objstore.Bucket

	// A buffer flushes when it holds FlushBytes or is FlushInterval old. The interval is most of the time a push waits, and a push must
	// not take longer to ack than it does today (DESIGN.md 5.1): the default is 250 ms. FlushBytes is 128 MiB by default, which
	// DESIGN.md 8 sizes the cell with: a Distributor takes 200 MB/s there, so the interval ends first (it holds 50 MB), and the size is
	// reached first only above 537 MB/s. A smaller size cuts the buffer sooner than the interval wherever a Distributor takes more than
	// FlushBytes in an interval (33 MB/s at 8 MiB), which makes more objects, more registrations and, for the Ingester shards, more
	// slice reads (DESIGN.md 11.1).
	FlushBytes    int
	FlushInterval time.Duration
	// ObjectsPerFlush is how many objects a cut of the buffer becomes: the streams are divided among them by key range, the top
	// log2(ObjectsPerFlush) bits of the shard key, and they are built, PUT and registered in parallel. Each object is that many times
	// smaller, so it is written faster, and the ack of a push is that much sooner; an Ingester shard reads only the objects that overlap
	// its range, so with at most as many as there are shards the slice GETs do not change (DESIGN.md 5.1). It costs a PUT and a
	// registration for each object. A push is acknowledged when every object that holds a stream of it is registered. A power of two,
	// 1 to 64 (never more than the key buckets, of which there are at least 64), 1 by default.
	ObjectsPerFlush int
	// MaxInFlight is how many cuts of the buffer may be being written (PUT and registered) at once. The buffer is cut every FlushInterval
	// whether or not the cut before it has been acknowledged, so a slow PUT delays the pushes in that cut and no others, until
	// MaxInFlight cuts are slow together; then the buffer fills, as far as MaxBufferBytes, and further pushes are refused. The
	// default is 4.
	MaxInFlight int
	// MaxBufferBytes bounds the unflushed bytes; further pushes get ErrBackpressure. The default is twice FlushBytes and at least
	// 256 MiB: the buffer is cut when it holds FlushBytes or is FlushInterval old, so a Distributor that takes more than FlushBytes in an
	// interval (a gateway at 147 MB/s with a cut every 2 s holds 294 MB, and its pushes arrive in bursts) needs room above it, or it refuses
	// pushes that the next cut would have taken.
	MaxBufferBytes int
	// MaxLineBytes is the longest accepted line.
	MaxLineBytes int
	// MaxMetaBytes is the most structured metadata a line may carry, the names and values together (Loki's default: 64 KiB); MaxMetaPairs is how
	// many pairs (Loki's default: 128). A line that has more is refused with the push.
	MaxMetaBytes, MaxMetaPairs int
	// CacheIdleTTL is how long an idle stream stays in the cache. With TouchGranularity and TouchInterval it must be shorter
	// than the IdService's active window, so a stream the IdService stopped counting is resolved again, and a returning
	// stream passes the limit check (DESIGN.md 5.1); cowboy.Config refuses a setting that is not. The default is 1 h.
	CacheIdleTTL time.Duration
	// TouchInterval is how often the Distributor reports activity: the most a report of a stream can be late after it is
	// due. The default is 1 min.
	TouchInterval time.Duration
	// TouchGranularity is how long a stream the Distributor keeps seeing goes unreported: it is reported at most once per
	// TouchGranularity, so the IdService sees about active streams / TouchGranularity reports per second from each
	// Distributor, however often the stream is pushed. The IdService therefore learns of a stream up to this much late, which
	// is how much sooner than the active window a stream that went quiet stops counting. The default is 30 min.
	TouchGranularity time.Duration
	// Limits are the active-stream limits of the tenants, from which the IdService partitions of a tenant follow (DESIGN.md 5.3): the
	// streams of a push that the cache does not know are grouped by partition, one request for each, and a request names the partition count
	// the Distributor assumes. They must be the same as the IdService cores' limits, which refuse a request that assumes another count.
	Limits limits.Limits
	// IdLayout is the layout of the IdService. The Distributor groups its touches by the shard that holds the partition of each stream, so it
	// needs the ranges of the shards. Nil means the IdService has one shard, which it lists (topology.Sole).
	IdLayout topology.Layout
	// KeyBits is the tenant's slice of the keyspace (32 is the whole keyspace).
	KeyBits int
	// BucketBits is the width of a key bucket in the staging objects this Distributor writes: the top
	// BucketBits bits of the shard key (DESIGN.md 4.4). Zero means sharding.DefaultKeyBucketBits; New
	// refuses a value outside sharding.MinKeyBucketBits to sharding.MaxKeyBucketBits. Every object
	// carries its own bits, so Distributors with different values can write side by side. The StagingService takes at most
	// corepb.MaxObjectBuckets buckets with data in an object (an update is one transaction of the store): an object is a run of the top
	// bits of the key, so it has at most 2^BucketBits/ObjectsPerFlush of them, and a cut with more streams than that, at more than 12 bits
	// to an object, is refused when it is registered.
	BucketBits int

	Now    func() time.Time
	Logger *slog.Logger
}

// DefaultFlushBytes is the default of Config.FlushBytes: the 128 MiB of DESIGN.md 8.
const DefaultFlushBytes = 128 << 20

// DefaultTouchGranularity is the default of Config.TouchGranularity.
const DefaultTouchGranularity = 30 * time.Minute

func (c *Config) defaults() {
	if c.ID == "" {
		c.ID = "d0"
	}
	if c.FlushBytes == 0 {
		c.FlushBytes = DefaultFlushBytes
	}
	if c.FlushInterval == 0 {
		c.FlushInterval = 250 * time.Millisecond
	}
	if c.MaxInFlight == 0 {
		c.MaxInFlight = 4
	}
	if c.ObjectsPerFlush == 0 {
		c.ObjectsPerFlush = 1
	}
	if c.MaxBufferBytes == 0 {
		c.MaxBufferBytes = max(256<<20, 2*c.FlushBytes)
	}
	if c.MaxMetaBytes == 0 {
		c.MaxMetaBytes = 64 << 10
	}
	if c.MaxMetaPairs == 0 {
		c.MaxMetaPairs = 128
	}
	if c.MaxLineBytes == 0 {
		c.MaxLineBytes = 256 << 10
	}
	if c.CacheIdleTTL == 0 {
		c.CacheIdleTTL = time.Hour
	}
	if c.TouchInterval == 0 {
		c.TouchInterval = time.Minute
	}
	if c.TouchGranularity == 0 {
		c.TouchGranularity = DefaultTouchGranularity
	}
	if c.KeyBits == 0 {
		c.KeyBits = 32
	}
	if c.BucketBits == 0 {
		c.BucketBits = sharding.DefaultKeyBucketBits
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

// cacheKey names a stream by its tenant and canonical labels.
type cacheKey struct {
	tenant string
	labels string
}

// cached is what the Distributor remembers about a stream.
type cached struct {
	// canon and hash are the canonical labels of the stream and their hash, which the IdService calls need and a push does not have to work out
	// again when the stream is found by its raw labels.
	canon string
	hash  ids.StreamID
	// dead: the entry was taken out of the cache, so a raw-label entry that still points to it is a miss.
	dead atomic.Bool
	id   ids.StreamID
	// lastUsed is when a push last used the entry; idle entries expire.
	lastUsed int64
	// lastSeen is the push time to report; reported is the last value that was reported.
	lastSeen int64
	reported int64
}

type reqStream struct {
	tenant  string
	labels  string // canonical labels
	raw     string // the labels as the client sent them, if they were Raw and the stream was not in the cache by them
	hash    ids.StreamID
	id      ids.StreamID // set by resolve
	c       *cached      // the cache entry the raw labels found, if any
	entries []staging.Entry
}

type pending struct {
	streams []reqStream
	bytes   int
	done    chan error
}

// Distributor buffers and flushes pushes.
type Distributor struct {
	cfg Config

	cacheMu sync.Mutex
	cache   map[cacheKey]*cached
	// raw finds the cache entry of a stream by the labels as a client sends them, which are nearly always the same string for a stream. Entries
	// are added when a stream is resolved and are dead when their cache entry is; rawMu guards the map, the entries' fields are cacheMu's.
	rawMu sync.RWMutex
	raw   map[cacheKey]*cached
	// flights are the streams a push is finding the ID of, one entry for each: another push that needs the stream waits for it
	// (resolve), instead of asking the IdService again.
	flights map[cacheKey]*flight

	mu     sync.Mutex
	buf    []*pending
	bufLen int
	closed bool
	seq    uint64

	kick chan struct{}
	stop chan struct{}
	wg   sync.WaitGroup
	// inflight holds a token for each object being written; the loop takes one to cut a buffer and the write returns it.
	inflight chan struct{}
}

// maxObjectsPerFlush bounds Config.ObjectsPerFlush: the objects of a cut are tracked in a 64-bit set for each push, and a key bucket
// (at least 64 of them, sharding.MinKeyBucketBits) is never split between objects.
const maxObjectsPerFlush = 64

// New returns a running Distributor, or an error if the configuration is invalid (BucketBits outside
// the range an object may have). Close it to flush and stop.
func New(cfg Config) (*Distributor, error) {
	cfg.defaults()
	if !sharding.ValidKeyBucketBits(cfg.BucketBits) {
		return nil, fmt.Errorf("distributor: BucketBits is %d, want %d to %d (0 for the default %d)",
			cfg.BucketBits, sharding.MinKeyBucketBits, sharding.MaxKeyBucketBits, sharding.DefaultKeyBucketBits)
	}
	if strings.Contains(cfg.ID, "/") {
		return nil, fmt.Errorf("distributor: ID %q has a '/': it is the start of the route in the path of a staging object, which is one element", cfg.ID)
	}
	if k := cfg.ObjectsPerFlush; k < 1 || k > maxObjectsPerFlush || k&(k-1) != 0 {
		return nil, fmt.Errorf("distributor: ObjectsPerFlush is %d, want a power of two from 1 to %d", k, maxObjectsPerFlush)
	}
	if err := cfg.Limits.Validate(); err != nil {
		return nil, fmt.Errorf("distributor: %w", err)
	}
	if cfg.IdLayout == nil && cfg.IdService != nil {
		cfg.IdLayout = topology.Sole(cfg.IdService.ListShards, topology.IdServiceApp)
	}
	d := &Distributor{cfg: cfg, cache: map[cacheKey]*cached{}, raw: map[cacheKey]*cached{}, flights: map[cacheKey]*flight{}, kick: make(chan struct{}, 1), stop: make(chan struct{}),
		inflight: make(chan struct{}, cfg.MaxInFlight)}
	d.wg.Add(1)
	go d.loop()
	return d, nil
}

// Close flushes what is buffered, reports activity one last time and stops the loop.
func (d *Distributor) Close() {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	d.closed = true
	d.mu.Unlock()
	close(d.stop)
	d.wg.Wait()
}

func (d *Distributor) loop() {
	defer d.wg.Done()
	flush := time.NewTicker(d.cfg.FlushInterval)
	defer flush.Stop()
	touch := time.NewTicker(d.cfg.TouchInterval)
	defer touch.Stop()
	for {
		select {
		case <-d.stop:
			d.flushNow()
			d.Touch(context.Background())
			return
		case <-flush.C:
			d.flushNow()
		case <-touch.C:
			d.Touch(context.Background())
			d.expireCache()
		case <-d.kick:
			d.flushNow()
		}
	}
}

func (d *Distributor) expireCache() {
	cutoff := d.cfg.Now().UnixNano() - int64(d.cfg.CacheIdleTTL)
	d.cacheMu.Lock()
	for k, c := range d.cache {
		if c.lastUsed < cutoff {
			c.dead.Store(true)
			delete(d.cache, k)
			cacheRemoved.WithLabelValues("expired").Inc()
		}
	}
	cacheEntries.Set(float64(len(d.cache)))
	d.cacheMu.Unlock()
	// the entries of the raw labels of the streams that were taken out
	d.rawMu.Lock()
	for k, c := range d.raw {
		if c.dead.Load() {
			delete(d.raw, k)
		}
	}
	d.rawMu.Unlock()
}

// CacheLen is the number of streams in the cache, for tests and metrics.
func (d *Distributor) CacheLen() int {
	d.cacheMu.Lock()
	defer d.cacheMu.Unlock()
	return len(d.cache)
}

// Push validates the streams, resolves their IDs, and returns once the lines are in the
// object store and the staging object that holds them is registered.
func (d *Distributor) Push(ctx context.Context, tenant string, streams []Stream) error {
	if tenant == "" {
		return &InvalidError{"tenant is required"}
	}
	if len(tenant) > corepb.MaxTenantLen {
		return &InvalidError{fmt.Sprintf("tenant of %d bytes is longer than the %d byte limit", len(tenant), corepb.MaxTenantLen)}
	}
	p, err := d.prepare(tenant, streams)
	if err != nil {
		return err
	}
	if p == nil {
		return nil // nothing to store
	}
	pushesInFlight.Inc()
	defer pushesInFlight.Dec()
	start := time.Now()
	err = d.resolve(ctx, tenant, p)
	pushStageSeconds.WithLabelValues("resolve").Observe(time.Since(start).Seconds())
	if err != nil {
		return err
	}
	if err := d.enqueue(p); err != nil {
		return err
	}
	queued := time.Now()
	defer func() { pushStageSeconds.WithLabelValues("wait").Observe(time.Since(queued).Seconds()) }()
	select {
	case err := <-p.done:
		return err
	case <-ctx.Done():
		return ctx.Err() // the lines may still be stored; a retry deduplicates
	}
}

func (d *Distributor) prepare(tenant string, streams []Stream) (*pending, error) {
	p := &pending{done: make(chan error, 1)}
	byLabels := map[string]*reqStream{}
	for _, s := range streams {
		if len(s.Labels) == 0 && s.Raw == "" {
			return nil, &InvalidError{"a stream needs at least one label"}
		}
		if len(s.Entries) == 0 {
			continue
		}
		var canon, raw string
		var hash ids.StreamID
		var c *cached
		switch {
		case s.Raw != "":
			if c = d.rawLookup(tenant, s.Raw); c != nil {
				canon, hash = c.canon, c.hash
			} else {
				ls, err := ids.ParseCanonical(s.Raw)
				if err != nil || len(ls) == 0 {
					return nil, &InvalidError{fmt.Sprintf("bad labels %q", abbreviate(s.Raw))}
				}
				sort.Slice(ls, func(i, j int) bool { return ls[i].Name < ls[j].Name })
				for i := 1; i < len(ls); i++ {
					if ls[i].Name == ls[i-1].Name {
						return nil, &InvalidError{fmt.Sprintf("label %q is twice in %s", ls[i].Name, abbreviate(s.Raw))}
					}
				}
				canon = ids.CanonicalFromSorted(ls)
				hash = ids.Hash(canon)
				raw = s.Raw
			}
		default:
			_, canon = ids.Canonical(s.Labels)
			hash = ids.Hash(canon)
		}
		rs := byLabels[canon]
		if rs == nil {
			if len(canon) > corepb.MaxLabelsLen {
				return nil, &InvalidError{fmt.Sprintf("labels of %d bytes exceed the %d byte limit: %s", len(canon), corepb.MaxLabelsLen, abbreviate(canon))}
			}
			rs = &reqStream{tenant: tenant, labels: canon, hash: hash, c: c, raw: raw}
			byLabels[canon] = rs
		}
		for _, e := range s.Entries {
			if len(e.Line) > d.cfg.MaxLineBytes {
				return nil, &InvalidError{fmt.Sprintf("line of %d bytes exceeds the %d byte limit", len(e.Line), d.cfg.MaxLineBytes)}
			}
			if e.Ts < 0 {
				return nil, &InvalidError{"negative timestamp"}
			}
			if len(e.Meta) > d.cfg.MaxMetaBytes+8*d.cfg.MaxMetaPairs {
				return nil, &InvalidError{fmt.Sprintf("structured metadata of %d bytes exceeds the %d byte limit", len(e.Meta), d.cfg.MaxMetaBytes)}
			}
			rs.entries = append(rs.entries, e)
			p.bytes += len(e.Line) + len(e.Meta) + 16
		}
	}
	if len(byLabels) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(byLabels))
	for k := range byLabels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	p.streams = make([]reqStream, 0, len(keys))
	for _, k := range keys {
		p.streams = append(p.streams, *byLabels[k])
	}
	return p, nil
}

// abbreviate cuts a client's text to what an error message should hold.
func abbreviate(s string) string {
	if len(s) > 120 {
		return s[:120] + "..."
	}
	return s
}

// rawLookup finds the cache entry of a stream by its labels as a client sent them, or nil.
func (d *Distributor) rawLookup(tenant, raw string) *cached {
	d.rawMu.RLock()
	c := d.raw[cacheKey{tenant, raw}]
	d.rawMu.RUnlock()
	if c == nil || c.dead.Load() {
		return nil
	}
	return c
}

// resolve gives every stream of the push its IdService ID. The cache answers for streams
// seen recently. For the others it asks the IdService: a read first, which finds the
// streams that exist, then an update for the ones that do not.
func (d *Distributor) resolve(ctx context.Context, tenant string, p *pending) error {
	first := true
	for {
		now := d.cfg.Now().UnixNano()
		var own []int       // the streams this push finds the ID of: nobody is
		var waits []*flight // the streams somebody else is finding the ID of
		hits := 0
		var spellings []spelling
		d.cacheMu.Lock()
		for i := range p.streams {
			rs := &p.streams[i]
			if c := rs.c; c != nil && !c.dead.Load() {
				rs.id = c.id
				c.lastUsed, c.lastSeen = now, now
				hits++
				continue
			}
			rs.c = nil
			key := cacheKey{tenant, rs.labels}
			if c, ok := d.cache[key]; ok {
				rs.id = c.id
				c.lastUsed, c.lastSeen = now, now
				hits++
				if rs.raw != "" { // a spelling of the labels that the cache has not seen: it finds the stream too from now on
					spellings = append(spellings, spelling{rs.raw, c})
					rs.raw = ""
				}
			} else if f, ok := d.flights[key]; ok {
				waits = append(waits, f)
			} else {
				d.flights[key] = &flight{done: make(chan struct{})}
				own = append(own, i)
			}
		}
		d.cacheMu.Unlock()
		if len(spellings) > 0 {
			d.rawMu.Lock()
			for _, sp := range spellings {
				d.raw[cacheKey{tenant, strings.Clone(sp.raw)}] = sp.c
			}
			d.rawMu.Unlock()
		}
		if first {
			streamCache.WithLabelValues("hit").Add(float64(hits))
			streamCache.WithLabelValues("miss").Add(float64(len(p.streams) - hits))
			first = false
		}
		if len(own) == 0 && len(waits) == 0 {
			return nil
		}
		if err := d.resolveOwn(ctx, tenant, p, own); err != nil {
			return err
		}
		for _, f := range waits {
			select {
			case <-f.done:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		// The streams that were waited for are in the cache now, unless the push that was finding them did not: then this one asks.
	}
}

// spelling is the labels of a stream as a client sent them, and the stream's cache entry.
type spelling struct {
	raw string
	c   *cached
}

// flight is a stream that a push is finding the ID of. It ends, whether the ID was found or not, by closing done, and the stream is in the
// cache by then if it was found.
type flight struct {
	done chan struct{}
}

// endFlights ends the flights of the streams idx of a push: they are in the cache, or the push failed to find them, and either way whoever
// waits for them goes on.
func (d *Distributor) endFlights(tenant string, p *pending, idx []int) {
	d.cacheMu.Lock()
	defer d.cacheMu.Unlock()
	for _, i := range idx {
		key := cacheKey{tenant, p.streams[i].labels}
		if f, ok := d.flights[key]; ok {
			delete(d.flights, key)
			close(f.done)
		}
	}
}

// resolveOwn finds the IDs of the streams idx of a push, which no other push is finding, and ends their flights.
func (d *Distributor) resolveOwn(ctx context.Context, tenant string, p *pending, idx []int) error {
	if len(idx) == 0 {
		return nil
	}
	// A request names one partition of the tenant (5.3), so the streams are grouped by the partition of each, which its hash gives:
	// a tenant of one partition, which is nearly every tenant, is one group.
	partitions := d.cfg.Limits.Partitions(tenant)
	groups := map[uint32][]int{}
	var order []uint32
	for _, i := range idx {
		part := sharding.PartitionOf(p.streams[i].hash, partitions)
		if _, ok := groups[part]; !ok {
			order = append(order, part)
		}
		groups[part] = append(groups[part], i)
	}
	var (
		mu    sync.Mutex
		first error
		wg    sync.WaitGroup
	)
	for _, part := range order {
		idx := groups[part]
		for len(idx) > 0 {
			n := batchLen(p, idx)
			wg.Add(1)
			go func(part uint32, idx []int) {
				defer wg.Done()
				defer d.endFlights(tenant, p, idx)
				if err := d.resolveBatch(ctx, tenant, part, partitions, p, idx); err != nil {
					mu.Lock()
					defer mu.Unlock()
					if first == nil {
						first = err
					}
				}
			}(part, idx[:n])
			idx = idx[n:]
		}
	}
	wg.Wait()
	return first
}

// maxBatchLabelBytes bounds the label bytes of one IdService request, so that a batch of long
// label sets stays within an update's size however many streams it has (the core refuses a request over it).
const maxBatchLabelBytes = corepb.MaxResolveLabelBytes

// batchLen is how many of the streams idx lists go into the next request: at most MaxResolveStreams of
// them and at most maxBatchLabelBytes of labels, but always at least one.
func batchLen(p *pending, idx []int) int {
	n, size := 0, 0
	for n < len(idx) && n < corepb.MaxResolveStreams {
		size += len(p.streams[idx[n]].labels) + 16
		if n > 0 && size > maxBatchLabelBytes {
			break
		}
		n++
	}
	return n
}

// resolveBatch resolves one batch of the streams of a push, which are all in one partition of the tenant.
func (d *Distributor) resolveBatch(ctx context.Context, tenant string, partition uint32, partitions int, p *pending, idx []int) error {
	regs := make([]*corepb.StreamReg, len(idx))
	for i, k := range idx {
		regs[i] = &corepb.StreamReg{Labels: p.streams[k].labels}
	}
	callStart := time.Now()
	lk, err := d.cfg.IdService.LookupStreams(ctx, &corepb.LookupStreamsRequest{Tenant: tenant, Streams: regs, Partition: partition, Partitions: uint32(partitions)})
	idServiceSeconds.WithLabelValues("lookup").Observe(time.Since(callStart).Seconds())
	if err != nil {
		return fmt.Errorf("lookup streams: %w", err)
	}
	var toCreate []int // positions in idx
	for i, res := range lk.Results {
		switch res.Status {
		case corepb.StreamStatus_STREAM_STATUS_EXISTS:
			lookupResults.WithLabelValues("exists").Inc()
			// a lookup does not move last_seen, so the first touch will report it
			d.remember(tenant, &p.streams[idx[i]], ids.StreamID(res.Id), false)
		case corepb.StreamStatus_STREAM_STATUS_UNKNOWN:
			lookupResults.WithLabelValues("unknown").Inc()
			toCreate = append(toCreate, i)
		case corepb.StreamStatus_STREAM_STATUS_INVALID:
			return &InvalidError{"invalid labels"}
		default:
			return fmt.Errorf("lookup stream: unexpected status %v", res.Status)
		}
	}
	if len(toCreate) == 0 {
		return nil
	}
	creates := make([]*corepb.StreamReg, len(toCreate))
	for j, i := range toCreate {
		creates[j] = regs[i]
	}
	callStart = time.Now()
	rr, err := d.cfg.IdService.ResolveStreams(ctx, &corepb.ResolveStreamsRequest{Tenant: tenant, Streams: creates, Partition: partition, Partitions: uint32(partitions)})
	idServiceSeconds.WithLabelValues("resolve").Observe(time.Since(callStart).Seconds())
	if err != nil {
		return fmt.Errorf("resolve streams: %w", err)
	}
	for j, res := range rr.Results {
		k := idx[toCreate[j]]
		switch res.Status {
		case corepb.StreamStatus_STREAM_STATUS_CREATED, corepb.StreamStatus_STREAM_STATUS_EXISTS:
			if res.Status == corepb.StreamStatus_STREAM_STATUS_CREATED {
				streamsResolved.WithLabelValues("created").Inc()
			} else {
				streamsResolved.WithLabelValues("exists").Inc()
			}
			d.remember(tenant, &p.streams[k], ids.StreamID(res.Id), true) // resolve marked it seen
		case corepb.StreamStatus_STREAM_STATUS_LIMIT:
			return &LimitError{Tenant: tenant}
		case corepb.StreamStatus_STREAM_STATUS_INVALID:
			return &InvalidError{"invalid labels"}
		default:
			return fmt.Errorf("resolve stream: unexpected status %v", res.Status)
		}
	}
	return nil
}

// remember caches a resolved stream and sets its ID in the request. seen says that the
// IdService already has a fresh last_seen for it.
func (d *Distributor) remember(tenant string, rs *reqStream, id ids.StreamID, seen bool) {
	now := d.cfg.Now().UnixNano()
	rs.id = id
	c := &cached{id: id, lastUsed: now, lastSeen: now, canon: rs.labels, hash: rs.hash}
	if seen {
		c.reported = now
	}
	d.cacheMu.Lock()
	if old := d.cache[cacheKey{tenant, rs.labels}]; old != nil {
		old.dead.Store(true)
	}
	d.cache[cacheKey{tenant, rs.labels}] = c
	cacheEntries.Set(float64(len(d.cache)))
	d.cacheMu.Unlock()
	if rs.raw != "" {
		// the labels as the client sent them find the stream next time; the string is copied, as it may be a view of the push's buffer
		d.rawMu.Lock()
		d.raw[cacheKey{tenant, strings.Clone(rs.raw)}] = c
		d.rawMu.Unlock()
	}
}

// Touch reports the streams that were seen since they were last reported, at most once per
// TouchGranularity each, and forgets the ones the IdService does not know any more. It
// runs every TouchInterval; it is exported for tests and for a final report on shutdown.
func (d *Distributor) Touch(ctx context.Context) {
	gran := int64(d.cfg.TouchGranularity)
	var items []touchItem
	d.cacheMu.Lock()
	for k, c := range d.cache {
		if c.lastSeen-c.reported >= gran || (c.reported == 0 && c.lastSeen > 0) {
			items = append(items, touchItem{k, c, &corepb.TouchedStream{Tenant: k.tenant, Id: uint64(c.id), LastSeen: c.lastSeen}})
		}
	}
	d.cacheMu.Unlock()
	if len(items) == 0 {
		return
	}
	// A touch goes to the shard that holds the stream's partition: the streams are grouped by shard, one batch each (5.3).
	shards, err := d.cfg.IdLayout.Shards()
	if err != nil {
		d.cfg.Logger.Warn("touch streams: the layout of the IdService", "error", err)
		return
	}
	type shardItems struct {
		shard string
		items []touchItem
	}
	var groups []*shardItems
	byShard := map[string]*shardItems{}
	for _, it := range items {
		key := sharding.ByPartition(it.k.tenant, sharding.PartitionOf(it.c.id, d.cfg.Limits.Partitions(it.k.tenant)))
		sh, ok := topology.Find(shards, key)
		if !ok {
			d.cfg.Logger.Warn("touch streams: no shard of the IdService holds a partition", "tenant", it.k.tenant, "key", uint32(key))
			continue
		}
		g := byShard[sh.ID]
		if g == nil {
			g = &shardItems{shard: sh.ID}
			byShard[sh.ID] = g
			groups = append(groups, g)
		}
		g.items = append(g.items, it)
	}
	// A request takes at most corepb.MaxTouchStreams streams (an update of a shard is one transaction of its store), so a shard that holds the
	// partitions of a large tenant is sent many of them: the shards are sent theirs at once, and each shard its requests one after another, so that
	// a thousand streams of a shard are not a thousand proposals at the same time.
	var wg sync.WaitGroup
	for _, g := range groups {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for its := g.items; len(its) > 0 && ctx.Err() == nil; {
				n := min(len(its), corepb.MaxTouchStreams)
				d.touchBatch(ctx, g.shard, its[:n])
				its = its[n:]
			}
		}()
	}
	wg.Wait()
}

// touchItem is a stream to report: its cache entry, and what to say of it.
type touchItem struct {
	k cacheKey
	c *cached
	t *corepb.TouchedStream
}

// touchBatch reports a batch of streams to the IdService shard that holds their partitions, and forgets the ones it does not know.
func (d *Distributor) touchBatch(ctx context.Context, shard string, its []touchItem) {
	req := &corepb.TouchStreamsRequest{Streams: make([]*corepb.TouchedStream, len(its))}
	for i, it := range its {
		req.Streams[i] = it.t
	}
	resp, err := d.cfg.IdService.TouchStreams(ctx, req, shard)
	if err != nil {
		d.cfg.Logger.Warn("touch streams", "error", err, "shard", shard)
		return
	}
	d.cacheMu.Lock()
	defer d.cacheMu.Unlock()
	for i, it := range its {
		if i >= len(resp.Known) {
			break
		}
		if !resp.Known[i] {
			// the IdService forgot it: resolve it again on the next push
			if d.cache[it.k] == it.c {
				it.c.dead.Store(true)
				delete(d.cache, it.k)
				cacheRemoved.WithLabelValues("forgotten").Inc()
				cacheEntries.Set(float64(len(d.cache)))
			}
			continue
		}
		if it.t.LastSeen > it.c.reported {
			it.c.reported = it.t.LastSeen
		}
	}
}

func (d *Distributor) enqueue(p *pending) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return ErrClosed
	}
	if d.bufLen+p.bytes > d.cfg.MaxBufferBytes {
		backpressure.Inc()
		return ErrBackpressure
	}
	d.buf = append(d.buf, p)
	d.bufLen += p.bytes
	bufferBytes.Set(float64(d.bufLen))
	if d.bufLen >= d.cfg.FlushBytes {
		select {
		case d.kick <- struct{}{}:
		default:
		}
	}
	return nil
}

func (d *Distributor) flushNow() {
	d.mu.Lock()
	batch := d.buf
	d.buf, d.bufLen = nil, 0
	bufferBytes.Set(0)
	d.seq++
	seq := d.seq
	d.mu.Unlock()
	if len(batch) == 0 {
		return
	}
	cutBytesTotal := 0
	for _, p := range batch {
		cutBytesTotal += p.bytes
	}
	cutBytes.Observe(float64(cutBytesTotal))
	cutPushes.Observe(float64(len(batch)))
	// The next cut does not wait for this object to be written, only for a free place among MaxInFlight: the loop is the only caller,
	// so it is the loop that waits, and the pushes that come meanwhile wait in the buffer. Close waits for every object (d.wg).
	d.inflight <- struct{}{}
	cutsInFlight.Set(float64(len(d.inflight)))
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		defer func() { <-d.inflight; cutsInFlight.Set(float64(len(d.inflight))) }()
		d.flush(batch, seq)
	}()
}

// flush divides a cut of the buffer into ObjectsPerFlush objects by key range, builds and PUTs them in parallel, registers the ones that
// were PUT with one RegisterObjects, and acknowledges each push when every object that holds a stream of it is registered. The objects of
// a cut have one route in their paths (staging/<route>/<n>.cpb), so the call goes to one StagingService shard and is applied as one
// (DESIGN.md 5.4 and 5.1). Everything a cut needs is one write to the StagingService, whatever the number of Ingester shards or of objects.
// A push that has a stream in an object that could not be PUT fails, and the client retries it: the lines that did reach an object are
// written again, and the duplicates are dropped when they are read (DESIGN.md 5.1). If the registration fails, every push of the cut
// fails and the objects, which nobody knows, are deleted.
func (d *Distributor) flush(batch []*pending, seq uint64) {
	cutStart := time.Now()
	defer func() { cutSeconds.WithLabelValues("total").Observe(time.Since(cutStart).Seconds()) }()
	k := d.cfg.ObjectsPerFlush
	shift := uint(32 - bits.TrailingZeros(uint(k))) // an object is a run of the top bits of the key
	builders := make([]*staging.Builder, k)
	holds := make([]uint64, len(batch)) // for each push, the objects that have a stream of it
	for i, p := range batch {
		for _, rs := range p.streams {
			key := sharding.ByStream(rs.tenant, rs.id, d.cfg.KeyBits)
			j := 0
			if k > 1 {
				j = int(uint32(key) >> shift)
			}
			if builders[j] == nil {
				builders[j] = staging.NewBuilder(d.cfg.BucketBits)
			}
			builders[j].Add(rs.tenant, rs.id, key, rs.entries)
			holds[i] |= 1 << j
		}
	}
	cutSeconds.WithLabelValues("build").Observe(time.Since(cutStart).Seconds())
	route := fmt.Sprintf("%s-%d-%d", d.cfg.ID, d.cfg.Now().UnixNano(), seq) // the cut's: its objects are on one shard
	puts := make([]putResult, k)
	var wg sync.WaitGroup
	for j, b := range builders {
		if b == nil {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			puts[j] = d.putObject(b, fmt.Sprintf("staging/%s/%d.cpb", route, j))
		}()
	}
	wg.Wait()

	var regs []*corepb.ObjectRegistration
	for _, r := range puts {
		if r.reg != nil {
			regs = append(regs, r.reg)
		}
	}
	var regErr error
	if len(regs) > 0 {
		registerStart := time.Now()
		regErr = d.registerObjects(regs)
		cutSeconds.WithLabelValues("register").Observe(time.Since(registerStart).Seconds())
	}
	for i, p := range batch {
		var err error
		for j := 0; j < k && err == nil; j++ {
			if holds[i]&(1<<j) != 0 {
				err = puts[j].err
				if err == nil {
					err = regErr
				}
			}
		}
		p.done <- err
	}
}

// putResult is what putObject made of one object: its registration if it was PUT, or why not.
type putResult struct {
	reg *corepb.ObjectRegistration
	err error
}

// putObject builds one staging object and PUTs it, once.
func (d *Distributor) putObject(b *staging.Builder, path string) putResult {
	start := time.Now()
	obj, err := b.Finish()
	cutSeconds.WithLabelValues("encode").Observe(time.Since(start).Seconds())
	if err != nil {
		return putResult{err: err}
	}
	start = time.Now()
	err = retry(func() error { return d.cfg.Bucket.Put(context.Background(), path, obj.Data) })
	cutSeconds.WithLabelValues("put").Observe(time.Since(start).Seconds())
	if err != nil {
		return putResult{err: fmt.Errorf("writing staging object: %w", err)}
	}
	return putResult{reg: &corepb.ObjectRegistration{Path: path, Size: int64(len(obj.Data)), Buckets: obj.BucketRanges(), Bits: uint32(obj.Bits)}}
}

// registerObjects registers the objects of a cut, which have one route, with one call. If it fails nobody knows the objects, so nothing
// will ever delete them: they are deleted now, best effort.
func (d *Distributor) registerObjects(regs []*corepb.ObjectRegistration) error {
	ctx := context.Background()
	req := &corepb.RegisterObjectsRequest{Objects: regs}
	err := retry(func() error {
		_, e := d.cfg.Staging.RegisterObjects(ctx, req)
		var ae *mrpc.Error
		if errors.As(e, &ae) {
			return permanent{e} // the core rejected it: retrying cannot help
		}
		return e
	})
	if err != nil {
		for _, r := range regs {
			_ = d.cfg.Bucket.Delete(ctx, r.Path)
		}
		return fmt.Errorf("registering staging objects: %w", err)
	}
	return nil
}

type permanent struct{ error }

func (p permanent) Unwrap() error { return p.error }

// retry runs f up to three times with a short backoff, unless the error is permanent.
func retry(f func() error) error {
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		if err = f(); err == nil {
			return nil
		}
		var pe permanent
		if errors.As(err, &pe) {
			return pe.error
		}
		time.Sleep(time.Duration(attempt+1) * 20 * time.Millisecond)
	}
	return err
}
