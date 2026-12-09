package workers

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"sort"
	"strconv"
	"time"

	"github.com/cespare/xxhash/v2"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/localstore"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// Stream shards (DESIGN.md 5.9). A stream that is faster than StreamShardRate is flushed as several streams, each with the labels of the stream
// and one more, __stream_shard__, whose value is the number of the shard. They are ordinary streams with IDs of their own for the Indexer,
// which is what Loki's query frontend shards a query by, so the chunks of a hot stream are read by as many shards of a query as there are
// shards of the stream. The lines stay one stream in the Ingesters, and in the answer of a query.
//
// A run is the unit: a run is a chunk, and the whole run goes to one shard, so the chunks of a stream are as big and as many as without
// sharding, and no two of them overlap in time, shards included. Which shard a run goes to is a function of the stream and the number of the first
// slice of the run, so every replica that cuts the run puts it in the same one; how many shards there are is a row of the core (SetStreamShards).

// StreamShardConfig says when a stream is split. A zero Rate turns sharding off.
type StreamShardConfig struct {
	// Rate is the most bytes of lines a second that a shard of a stream should have: the stream is split into ceil(rate / Rate) shards.
	Rate int64
	// Bucket is the length of the stretches that the rate is measured in (the bytes that the slices adopted in a stretch brought), and Window
	// the number of the last buckets whose average is the rate. LowerAfter is the number of the last buckets that must all have a rate that
	// needs fewer shards before a stream is given fewer.
	Bucket     time.Duration
	Window     int
	LowerAfter int
	// Max is the most shards a stream has.
	Max int
}

func (c *StreamShardConfig) defaults() {
	if c.Bucket <= 0 {
		c.Bucket = time.Minute
	}
	if c.Window <= 0 {
		c.Window = 5
	}
	if c.LowerAfter <= 0 {
		c.LowerAfter = 60
	}
	if c.Max <= 0 {
		c.Max = 64
	}
	c.Max = min(c.Max, corepb.MaxStreamShards)
}

// shardsFor is the number of shards a stream should have, given the shards it has (1 if none) and the bytes it received in the last buckets, the
// newest last: one number for each bucket, the last of them the bucket before the one being filled.
//
// It goes up at once to what the average rate of the last Window buckets needs, or, if the newest bucket alone needs more than twice what the
// stream has, to what that bucket needs: a burst is not waited out. It goes down only when every one of the last LowerAfter buckets needs
// fewer shards than the stream has, and then to what the busiest of them needs: a stream that is split is not made one again by a pause.
func shardsFor(have int, history []int64, c StreamShardConfig) int {
	if c.Rate <= 0 {
		return 1
	}
	have = max(have, 1)
	secs := c.Bucket.Seconds()
	need := func(bytes int64) int {
		return max(int(math.Ceil(float64(bytes)/secs/float64(c.Rate))), 1)
	}
	at := func(i int) int64 { // the bucket i from the end of the history, 0 if it is before its start
		if i >= len(history) {
			return 0
		}
		return history[len(history)-1-i]
	}
	var sum int64
	for i := 0; i < c.Window; i++ {
		sum += at(i)
	}
	want := need(sum / int64(c.Window))
	if last := need(at(0)); last > 2*have {
		want = max(want, last)
	}
	if want > have {
		return min(want, c.Max)
	}
	var peak int64
	for i := 0; i < c.LowerAfter; i++ {
		peak = max(peak, at(i))
	}
	if low := need(peak); low < have {
		return min(low, c.Max)
	}
	return min(have, c.Max)
}

// shardRow is the shard count of a stream as the core holds it: how many, and from which slice.
type shardRow struct {
	count uint32
	since uint64
}

// shardOfRun is the shard that a run goes to, of count: a function of the stream and of the number of the first slice of the run, so a replica
// that cuts the run puts it where another did, and the runs of a stream are spread over its shards by a hash.
func shardOfRun(k localstore.Key, first uint64, count uint32) uint32 {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], uint64(k.ID))
	binary.BigEndian.PutUint64(b[8:], first)
	return uint32(xxhash.Sum64(b[:]) % uint64(count))
}

// shardLabels is the canonical labels of shard i of a stream: its labels and __stream_shard__.
func shardLabels(parsed []ids.Label, i uint32) string {
	ls := make([]ids.Label, 0, len(parsed)+1)
	for _, l := range parsed {
		if l.Name != ids.StreamShardLabel {
			ls = append(ls, l)
		}
	}
	ls = append(ls, ids.Label{Name: ids.StreamShardLabel, Value: strconv.FormatUint(uint64(i), 10)})
	sort.Slice(ls, func(a, b int) bool { return ls[a].Name < ls[b].Name })
	return ids.CanonicalFromSorted(ls)
}

// subKey names a shard of a stream.
type subKey struct {
	tenant string
	id     ids.StreamID
	index  uint32
}

// subStream is the ID of a shard, and when the IdService last said so.
type subStream struct {
	id uint64
	at time.Time
	ok bool // false: the IdService would not make it (a collision), and the run is not split
}

// subStreamTTL is how long the worker goes by the ID it has for a shard before it asks the IdService again, which also keeps the row of the
// shard seen, so that it is not evicted while the stream is flushed.
const subStreamTTL = time.Hour

// subStreamID returns the ID of shard i of a stream, from the cache or from the IdService, which stores it as a stream that is not counted
// against the tenant's limit (ResolveStreams with Derived). ok is false for a shard that the IdService cannot give an ID (the hash is taken by
// other labels, all eight slots of the chain), and the run is then flushed whole.
func (w *IngesterWorker) subStreamID(ctx context.Context, k localstore.Key, i uint32, labels string) (id uint64, ok bool, err error) {
	sk := subKey{k.Tenant, k.ID, i}
	w.mu.RLock()
	s, found := w.subIDs[sk]
	w.mu.RUnlock()
	if found && time.Since(s.at) < subStreamTTL {
		return s.id, s.ok, nil
	}
	partitions := w.cfg.Limits.Partitions(k.Tenant)
	part := sharding.PartitionOf(ids.Hash(labels), partitions)
	r, err := w.cfg.IdService.ResolveStreams(ctx, &corepb.ResolveStreamsRequest{
		Tenant: k.Tenant, Streams: []*corepb.StreamReg{{Labels: labels}}, Partition: part, Partitions: uint32(partitions), Derived: true,
	})
	if err != nil {
		return 0, false, fmt.Errorf("resolve shard %d of stream %d: %w", i, k.ID, err)
	}
	if len(r.Results) != 1 {
		return 0, false, fmt.Errorf("resolve shard %d of stream %d: %d results", i, k.ID, len(r.Results))
	}
	switch res := r.Results[0]; res.Status {
	case corepb.StreamStatus_STREAM_STATUS_CREATED, corepb.StreamStatus_STREAM_STATUS_EXISTS:
		s = subStream{id: res.Id, at: time.Now(), ok: true}
	case corepb.StreamStatus_STREAM_STATUS_COLLISION:
		w.cfg.Logger.Warn("a shard of a stream cannot have an ID: its run is flushed whole", "tenant", k.Tenant, "stream", k.ID, "shard", i)
		s = subStream{at: time.Now()}
	default:
		return 0, false, fmt.Errorf("resolve shard %d of stream %d: %v", i, k.ID, res.Status)
	}
	w.mu.Lock()
	if len(w.subIDs) >= maxSubStreams {
		w.subIDs = nil
	}
	if w.subIDs == nil {
		w.subIDs = map[subKey]subStream{}
	}
	w.subIDs[sk] = s
	w.mu.Unlock()
	return s.id, s.ok, nil
}

// maxSubStreams bounds what the worker remembers of the IDs of shards: past it the memory is dropped, and the IDs are asked for again.
const maxSubStreams = 1_000_000

// shardOf is the shard count a run is cut into, from what the core says of its stream: 1 for a stream that is not split and for a run that
// started before the split.
func (w *IngesterWorker) shardCountOf(r localstore.Run) uint32 {
	w.mu.RLock()
	row, ok := w.shardRows[r.Key]
	w.mu.RUnlock()
	if !ok || row.count < 2 || r.First < row.since {
		return 1
	}
	return row.count
}

// rememberShards keeps what the core said of the shards of the streams it was asked about, and forgets a stream it says is not split.
func (w *IngesterWorker) rememberShards(keys []localstore.Key, counts []uint32, since []uint64) {
	if len(counts) != len(keys) || len(since) != len(keys) {
		return // an answer of a core that does not say (older than this design)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for i, k := range keys {
		if counts[i] < 2 {
			delete(w.shardRows, k)
			continue
		}
		if w.shardRows == nil {
			w.shardRows = map[localstore.Key]shardRow{}
		}
		w.shardRows[k] = shardRow{counts[i], since[i]}
	}
}

// ShardOnce is a look at the rates of the streams of the shard, which the worker that leads it makes every bucket (DESIGN.md 5.9): for each stream
// that has been fast, the number of shards it should have; the ones that are not what the core holds are sent to it (SetStreamShards). The rates
// are measured by every replica, from the lines it downloads, by the time the core adopted them, so a leader that has just come has the last
// buckets of every stream already.
func (w *IngesterWorker) ShardOnce(ctx context.Context) error {
	c := w.cfg.StreamShards
	if c.Rate <= 0 {
		return nil
	}
	st, err := w.localStore()
	if err != nil {
		return err
	}
	w.mu.RLock()
	clock := w.clock
	known := make(map[localstore.Key]shardRow, len(w.shardRows))
	for k, v := range w.shardRows {
		known[k] = v
	}
	w.mu.RUnlock()
	if clock == 0 {
		return nil // the clock of the core is not known yet
	}
	width := int64(c.Bucket)
	now := clock / width // the bucket that is being filled, which is not over
	keep := max(c.Window, c.LowerAfter)
	// a stream is judged on a history of the buckets it was fast in, 0 for the others
	seen := map[localstore.Key]struct{}{}
	var changes []*corepb.StreamShardCount
	judge := func(k localstore.Key, samples []localstore.Sample, filling localstore.Sample) {
		seen[k] = struct{}{}
		hist := make([]int64, keep)
		fill := func(sm localstore.Sample) {
			if age := now - 1 - sm.Bucket; age >= 0 && age < int64(keep) {
				hist[int64(keep)-1-age] = sm.Bytes
			}
		}
		for _, sm := range samples {
			fill(sm)
		}
		if filling.Bucket < now && filling.Bytes >= w.rateFloor() {
			fill(filling) // a bucket that is over, of a stream that has had no line since
		}
		have := int(known[k].count)
		want := shardsFor(have, hist, c)
		// not lowered until this worker has watched for as long as lowering looks back: before that the history it has is not all of it
		if want < max(have, 1) && now-w.watchedFrom(now) < int64(c.LowerAfter) {
			return
		}
		if want != max(have, 1) {
			changes = append(changes, &corepb.StreamShardCount{Tenant: k.Tenant, Id: uint64(k.ID), Count: uint32(want)})
		}
	}
	st.HotStreams(now-int64(keep), judge)
	// a stream the core holds a count for that has not been fast at all for a while is not in the store's list: it is judged on no bytes
	for k := range known {
		if _, ok := seen[k]; !ok {
			judge(k, nil, localstore.Sample{})
		}
	}
	for len(changes) > 0 {
		n := min(len(changes), corepb.MaxSetStreamShards)
		if _, err := w.core().SetStreamShards(ctx, &corepb.SetStreamShardsRequest{Streams: changes[:n]}, w.cfg.Shard.ID); err != nil {
			return fmt.Errorf("set stream shards: %w", err)
		}
		changes = changes[n:]
	}
	return nil
}

// rateBucket is the length of the buckets the local store measures the rates of the streams in: none if streams are not split.
func (w *IngesterWorker) rateBucket() time.Duration {
	if w.cfg.StreamShards.Rate <= 0 {
		return 0
	}
	return w.cfg.StreamShards.Bucket
}

// rateFloor is the bytes in a bucket under which the store does not remember it: a quarter of what a shard has in one.
func (w *IngesterWorker) rateFloor() int64 {
	c := w.cfg.StreamShards
	return max(int64(float64(c.Rate)*c.Bucket.Seconds()/4), 1)
}

// watchedFrom is the bucket in which this worker first looked at the rates, or now the first time it is asked.
func (w *IngesterWorker) watchedFrom(now int64) int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.watchStart == 0 {
		w.watchStart = now
	}
	return w.watchStart
}

// splitRun cuts the chunks of a run into the shard it belongs to: the labels and the ID of that shard, and ok false if the run is flushed
// whole (the stream is not split at that run, or the shard cannot have an ID).
func (w *IngesterWorker) splitRun(ctx context.Context, r localstore.Run, pl parsedLabels) (id uint64, labels string, ok bool, err error) {
	count := w.shardCountOf(r)
	if count < 2 {
		return 0, "", false, nil
	}
	i := shardOfRun(r.Key, r.First, count)
	labels = shardLabels(pl.parsed, i)
	id, ok, err = w.subStreamID(ctx, r.Key, i, labels)
	if err != nil || !ok {
		return 0, "", false, err
	}
	return id, labels, true, nil
}
