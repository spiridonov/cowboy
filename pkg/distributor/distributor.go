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
	"time"

	mrpc "github.com/evrblk/monstera/rpc"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/limits"
	"github.com/spiridonov/cowboy/pkg/objstore"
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

// Entry is one line.
type Entry struct {
	Ts   int64 // Unix nanoseconds
	Line string
}

// Stream is the lines of one label set.
type Stream struct {
	Labels  map[string]string
	Entries []Entry
}

// Config configures a Distributor.
type Config struct {
	ID        string // distinguishes staging objects of different Distributors
	IdService coreapis.IdServiceClientApi
	Staging   coreapis.StagingServiceClientApi
	Bucket    objstore.Bucket

	// A buffer flushes when it holds FlushBytes or is FlushInterval old. The interval is most of the time a push waits, and a push must
	// not take longer to ack than it does today (DESIGN.md D33): the default is 250 ms.
	FlushBytes    int
	FlushInterval time.Duration
	// ObjectsPerFlush is how many objects a cut of the buffer becomes: the streams are divided among them by key range, the top
	// log2(ObjectsPerFlush) bits of the shard key, and they are built, PUT and registered in parallel. Each object is that many times
	// smaller, so it is written faster, and the ack of a push is that much sooner; an Ingester shard reads only the objects that overlap
	// its range, so with at most as many as there are shards the slice GETs do not change (DESIGN.md D34). It costs a PUT and a
	// registration for each object. A push is acknowledged when every object that holds a stream of it is registered. A power of two,
	// 1 to 64 (never more than the key buckets, of which there are at least 64), 1 by default.
	ObjectsPerFlush int
	// MaxInFlight is how many cuts of the buffer may be being written (PUT and registered) at once. The buffer is cut every FlushInterval
	// whether or not the cut before it has been acknowledged, so a slow PUT delays the pushes in that cut and no others, until
	// MaxInFlight cuts are slow together; then the buffer fills, as far as MaxBufferBytes, and further pushes are refused. The
	// default is 4.
	MaxInFlight int
	// MaxBufferBytes bounds the unflushed bytes; further pushes get ErrBackpressure.
	MaxBufferBytes int
	// MaxLineBytes is the longest accepted line.
	MaxLineBytes int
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
	// carries its own bits, so Distributors with different values can write side by side.
	BucketBits int

	Now    func() time.Time
	Logger *slog.Logger
}

// DefaultTouchGranularity is the default of Config.TouchGranularity.
const DefaultTouchGranularity = 30 * time.Minute

func (c *Config) defaults() {
	if c.ID == "" {
		c.ID = "d0"
	}
	if c.FlushBytes == 0 {
		c.FlushBytes = 8 << 20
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
		c.MaxBufferBytes = 256 << 20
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
	id ids.StreamID
	// lastUsed is when a push last used the entry; idle entries expire.
	lastUsed int64
	// lastSeen is the push time to report; reported is the last value that was reported.
	lastSeen int64
	reported int64
}

type reqStream struct {
	tenant  string
	labels  string // canonical labels
	hash    ids.StreamID
	id      ids.StreamID // set by resolve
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
	d := &Distributor{cfg: cfg, cache: map[cacheKey]*cached{}, kick: make(chan struct{}, 1), stop: make(chan struct{}),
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
			delete(d.cache, k)
		}
	}
	d.cacheMu.Unlock()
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
	p, err := d.prepare(tenant, streams)
	if err != nil {
		return err
	}
	if p == nil {
		return nil // nothing to store
	}
	if err := d.resolve(ctx, tenant, p); err != nil {
		return err
	}
	if err := d.enqueue(p); err != nil {
		return err
	}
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
		if len(s.Labels) == 0 {
			return nil, &InvalidError{"a stream needs at least one label"}
		}
		if len(s.Entries) == 0 {
			continue
		}
		_, canon := ids.Canonical(s.Labels)
		rs := byLabels[canon]
		if rs == nil {
			hash := ids.Hash(canon)
			rs = &reqStream{tenant: tenant, labels: canon, hash: hash}
			byLabels[canon] = rs
		}
		for _, e := range s.Entries {
			if len(e.Line) > d.cfg.MaxLineBytes {
				return nil, &InvalidError{fmt.Sprintf("line of %d bytes exceeds the %d byte limit", len(e.Line), d.cfg.MaxLineBytes)}
			}
			if e.Ts < 0 {
				return nil, &InvalidError{"negative timestamp"}
			}
			rs.entries = append(rs.entries, staging.Entry{Ts: e.Ts, Line: e.Line})
			p.bytes += len(e.Line) + 16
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
	for _, k := range keys {
		p.streams = append(p.streams, *byLabels[k])
	}
	return p, nil
}

// resolve gives every stream of the push its IdService ID. The cache answers for streams
// seen recently. For the others it asks the IdService: a read first, which finds the
// streams that exist, then an update for the ones that do not.
func (d *Distributor) resolve(ctx context.Context, tenant string, p *pending) error {
	now := d.cfg.Now().UnixNano()
	var miss []int
	d.cacheMu.Lock()
	for i := range p.streams {
		rs := &p.streams[i]
		if c, ok := d.cache[cacheKey{tenant, rs.labels}]; ok {
			rs.id = c.id
			c.lastUsed, c.lastSeen = now, now
		} else {
			miss = append(miss, i)
		}
	}
	d.cacheMu.Unlock()
	if len(miss) == 0 {
		return nil
	}
	// A request names one partition of the tenant (5.3), so the misses are grouped by the partition of each stream, which its hash gives:
	// a tenant of one partition, which is nearly every tenant, is one group.
	partitions := d.cfg.Limits.Partitions(tenant)
	groups := map[uint32][]int{}
	var order []uint32
	for _, i := range miss {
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
// label sets stays within an update's size however many streams it has.
const maxBatchLabelBytes = 512 << 10

// batchLen is how many of the streams idx lists go into the next request: at most MaxBatch of
// them and at most maxBatchLabelBytes of labels, but always at least one.
func batchLen(p *pending, idx []int) int {
	n, size := 0, 0
	for n < len(idx) && n < corepb.MaxBatch {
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
	lk, err := d.cfg.IdService.LookupStreams(ctx, &corepb.LookupStreamsRequest{Tenant: tenant, Streams: regs, Partition: partition, Partitions: uint32(partitions)})
	if err != nil {
		return fmt.Errorf("lookup streams: %w", err)
	}
	var toCreate []int // positions in idx
	for i, res := range lk.Results {
		switch res.Status {
		case corepb.StreamStatus_STREAM_STATUS_EXISTS:
			// a lookup does not move last_seen, so the first touch will report it
			d.remember(tenant, &p.streams[idx[i]], ids.StreamID(res.Id), false)
		case corepb.StreamStatus_STREAM_STATUS_UNKNOWN:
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
	rr, err := d.cfg.IdService.ResolveStreams(ctx, &corepb.ResolveStreamsRequest{Tenant: tenant, Streams: creates, Partition: partition, Partitions: uint32(partitions)})
	if err != nil {
		return fmt.Errorf("resolve streams: %w", err)
	}
	for j, res := range rr.Results {
		k := idx[toCreate[j]]
		switch res.Status {
		case corepb.StreamStatus_STREAM_STATUS_CREATED, corepb.StreamStatus_STREAM_STATUS_EXISTS:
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
	c := &cached{id: id, lastUsed: now, lastSeen: now}
	if seen {
		c.reported = now
	}
	d.cacheMu.Lock()
	d.cache[cacheKey{tenant, rs.labels}] = c
	d.cacheMu.Unlock()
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
	var wg sync.WaitGroup
	for _, g := range groups {
		for its := g.items; len(its) > 0; {
			n := min(len(its), corepb.MaxBatch)
			wg.Add(1)
			go d.touchBatch(ctx, &wg, g.shard, its[:n])
			its = its[n:]
		}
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
func (d *Distributor) touchBatch(ctx context.Context, wg *sync.WaitGroup, shard string, its []touchItem) {
	defer wg.Done()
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
				delete(d.cache, it.k)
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
		return ErrBackpressure
	}
	d.buf = append(d.buf, p)
	d.bufLen += p.bytes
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
	d.seq++
	seq := d.seq
	d.mu.Unlock()
	if len(batch) == 0 {
		return
	}
	// The next cut does not wait for this object to be written, only for a free place among MaxInFlight: the loop is the only caller,
	// so it is the loop that waits, and the pushes that come meanwhile wait in the buffer. Close waits for every object (d.wg).
	d.inflight <- struct{}{}
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		defer func() { <-d.inflight }()
		d.flush(batch, seq)
	}()
}

// flush divides a cut of the buffer into ObjectsPerFlush objects by key range, builds and PUTs them in parallel, registers the ones that
// were PUT with one RegisterObjects, and acknowledges each push when every object that holds a stream of it is registered. The objects of
// a cut have one route in their paths (staging/<route>/<n>.cpb), so the call goes to one StagingService shard and is applied as one
// (DESIGN.md D30, D34). Everything a cut needs is one write to the StagingService, whatever the number of Ingester shards or of objects.
// A push that has a stream in an object that could not be PUT fails, and the client retries it: the lines that did reach an object are
// written again, and the duplicates are dropped when they are read (DESIGN.md D22). If the registration fails, every push of the cut
// fails and the objects, which nobody knows, are deleted.
func (d *Distributor) flush(batch []*pending, seq uint64) {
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
		regErr = d.registerObjects(regs)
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
	obj, err := b.Finish()
	if err != nil {
		return putResult{err: err}
	}
	if err := retry(func() error { return d.cfg.Bucket.Put(context.Background(), path, obj.Data) }); err != nil {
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
