package workers

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/evrblk/monstera"
	mrpc "github.com/evrblk/monstera/rpc"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/limits"
	"github.com/spiridonov/cowboy/pkg/localstore"
	"github.com/spiridonov/cowboy/pkg/match"
	"github.com/spiridonov/cowboy/pkg/objstore"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/staging"
	"github.com/spiridonov/cowboy/pkg/topology"
)

// IngesterWorkerConfig configures the worker of one Ingester shard.
type IngesterWorkerConfig struct {
	Shard    topology.Shard
	Ingester coreapis.IngesterClientApi
	Indexer  coreapis.IndexerClientApi
	// IndexerLayout lists the Indexer shards, ordered by key range: a flush registers the chunks of all the units that have one in a few
	// requests, one for each shard that holds some of the units (AddUnits). Nil means the Indexer has one shard, which its client lists
	// (topology.Sole).
	IndexerLayout topology.Layout
	// Staging is the StagingService client. Its methods but RegisterObject take the ID of the shard to call. Nil means the
	// worker neither polls nor reports.
	Staging coreapis.StagingServiceClientApi
	// StagingLayout lists the StagingService shards, ordered by key range (DESIGN.md 5.4). The worker asks it every time it polls,
	// reports or collects, so a split or a merge of the StagingService is seen at the next call. It is required when Staging is
	// set; without it the poll and the reports fail.
	StagingLayout topology.Layout
	IdService     coreapis.IdServiceClientApi
	// Limits are the tenants' active-stream limits, from which the IdService partition of a stream follows: the worker asks for the labels of
	// the streams of a partition in one request (DESIGN.md 5.3). They must be the same as the IdService cores' limits.
	Limits limits.Limits
	Bucket objstore.Bucket
	// KeyBits is the tenant's slice of the keyspace (32 is the whole keyspace).
	KeyBits int

	// Dir is where the worker keeps the lines it has downloaded, one file per tenant and stream (DESIGN.md, 5.5). The
	// worker owns the directory: it clears it when it starts and removes it when it stops. Empty means a temporary
	// directory.
	Dir string
	// CompactFiles is how many stream files one sync visits when it removes the data of slices that are gone.
	CompactFiles int
	// DownloadConcurrency is how many slices a sync fetches at once (DESIGN.md 5.5): the range GET, the decoding, the labels and the
	// progress of the streams that are new. The lines are appended to the local store one slice after another, in the order of the
	// slices, so what is limited is the memory of the slices that were fetched and are not appended yet. One would make the
	// replica's rate the rate of one GET at a time.
	DownloadConcurrency int
	// AppendConcurrency is how many streams of a slice are appended to the local store at once. The streams of a slice are in files of
	// their own, and the slices are appended one after another, so the order of the records of each stream does not change. One
	// appends them one after another.
	AppendConcurrency int

	// LocalRetain is how long a slice's data stays queryable after the core stops listing it, and how long the lines of a flushed
	// run stay on disk, which covers a lagging reader of the Indexer. It is measured on the clock of the core.
	LocalRetain time.Duration
	// The lines of a stream are cut into runs, and a run is flushed as chunks (DESIGN.md, 5.5, DESIGN.md 5.7). A run starts at the first moment
	// its stream is seen, the time the core adopted the slice of the stream's first line that is not flushed, and ends FlushMaxAge
	// later, or at the end of the FlushWindow that moment is in, or when the chunk made of it is ChunkTargetBytes big (compressed, as
	// measured by the local store from the lines themselves), whichever comes first. FlushWindow is the length of the Indexer's
	// window (ids.WindowSize, the default; tests use small ones), so a chunk never spans two windows, and FlushMaxAge need not
	// divide it. The cut depends on the slices, the clock of the core and the progress of the stream that the core holds, and nothing
	// else, so every replica makes the same runs and the same chunks. All replicas of a shard must have the same ChunkTargetBytes,
	// FlushMaxAge and FlushWindow: with different ones they cut different runs. A flush cycle takes at most FlushBatch runs at a time.
	ChunkTargetBytes int64
	// SealBytes is how many bytes of records may wait in memory before the sync writes them to a segment (0: 32 MiB). A download seals as
	// it goes, so what a replica holds in memory is about this much, however many slices it has to read to catch up. It is no part of what
	// a run is: replicas may differ in it.
	SealBytes int64
	// FollowerMergeLevels is how many levels of segments a replica merges while it is not the leader: 0, the default, none (only the leader merges); 1 joins
	// the segments of level 0, so that the leader it becomes is handed one segment of level 1 for each MergeFanIn of level 0, not a segment for each seal of
	// a window, at the price of a read and a write of every byte on every replica for each level (a third as much again as the volume takes without it,
	// measured: DESIGN.md 8). The leader merges every level. Not part of what a run is: replicas may differ in it.
	FollowerMergeLevels int
	FlushMaxAge         time.Duration
	FlushWindow         time.Duration
	FlushBatch          int
	// StreamShards says when a stream is split into shards (DESIGN.md 5.9); a zero Rate, the default, never splits one.
	StreamShards StreamShardConfig
	// FlushConcurrency is how many runs of a flush batch are read from the local store, cut into chunks and handed to the uploader at once
	// (0: 8). A run costs a few milliseconds of reads from the disk, which a busy volume makes ten, and a shard that does them one after
	// another has no more than a few dozen runs a second to give: at 2M streams and a flush age of 10 minutes a shard has 52 runs a second to
	// flush, and a shard that is behind after a change of leader needs several times that to catch up.
	FlushConcurrency int

	// How often the loops run. Time decides nothing in them: what is flushed, and when a run is closed, comes from the core.
	SyncInterval time.Duration
	// PollTimeout bounds each ListPending call of a poll (0: 2 s), and so what a StagingService shard that is electing, or does not answer, holds
	// the poll up for: the objects of the shards that do answer are adopted without it, and the next poll asks it again.
	PollTimeout    time.Duration
	FlushInterval  time.Duration
	TickInterval   time.Duration
	GCInterval     time.Duration
	ReportInterval time.Duration

	Logger *slog.Logger
}

func (c *IngesterWorkerConfig) defaults() {
	if c.LocalRetain == 0 {
		c.LocalRetain = 10 * time.Minute
	}
	if c.ChunkTargetBytes == 0 {
		c.ChunkTargetBytes = chunk.TargetBytes
	}
	if c.FlushMaxAge == 0 {
		c.FlushMaxAge = 2 * time.Hour
	}
	if c.FlushWindow == 0 {
		c.FlushWindow = ids.WindowSize
	}
	if c.FlushBatch == 0 {
		// A batch is registered and its progress recorded at its end, and a leader's term is short (46 s at the median in a cluster that
		// stalls): a batch of 5,000 runs at 14 ms each took longer than that, and the next leader did it all again. At 1,000 runs the
		// batch of a shard that is at pace is the 260 runs that come in a flush interval, and one that is behind records its progress every few seconds.
		c.FlushBatch = 1000
	}
	if c.FlushConcurrency <= 0 {
		c.FlushConcurrency = 8
	}
	c.StreamShards.defaults()
	if c.CompactFiles == 0 {
		c.CompactFiles = 1000
	}
	if c.DownloadConcurrency <= 0 {
		c.DownloadConcurrency = 16
	}
	if c.AppendConcurrency <= 0 {
		c.AppendConcurrency = min(8, runtime.GOMAXPROCS(0))
	}
	if c.SyncInterval == 0 {
		c.SyncInterval = 250 * time.Millisecond
	}
	if c.PollTimeout == 0 {
		c.PollTimeout = 2 * time.Second
	}
	if c.FlushInterval == 0 {
		c.FlushInterval = 5 * time.Second
	}
	if c.TickInterval == 0 {
		c.TickInterval = time.Second
	}
	if c.GCInterval == 0 {
		c.GCInterval = 10 * time.Second
	}
	if c.ReportInterval == 0 {
		c.ReportInterval = 2 * time.Second
	}
	if c.KeyBits == 0 {
		c.KeyBits = 32
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

type localSlice struct {
	// gone says that the core stopped listing the slice, and goneAt is the clock of the core at that sync
	gone   bool
	goneAt int64
}

// sliceMeta is what the worker keeps of a slice the core lists: its number, the time it was adopted, on the core's clock, and the
// object path, which the poll skips while the slice is not finalized.
type sliceMeta struct {
	seq       uint64
	adoptedAt int64
	path      string
}

// (see shards.go for the types of the state that follows)
type labelKey struct {
	tenant string
	id     ids.StreamID
}

type parsedLabels struct {
	canon  string
	parsed []ids.Label
}

// StreamResult is what a recent read returns for one stream.
type StreamResult struct {
	Labels  string
	ID      ids.StreamID
	Entries []chunk.Entry
}

// IngesterWorker runs next to one Ingester core. Its state is derived from the core and the
// object store, so it can always be rebuilt; it changes the core only by sending
// updates.
type IngesterWorker struct {
	cfg IngesterWorkerConfig

	syncMu  sync.Mutex // serializes SyncOnce
	flushMu sync.Mutex // serializes FlushOnce and Resume

	mu     sync.RWMutex
	slices map[uint64]*localSlice // the slices whose lines are on disk and count
	labels map[labelKey]parsedLabels
	// the streams that the core says are split into shards, the IDs of their shards, and the bucket this worker first looked at the rates in (shards.go), under mu
	shardRows  map[localstore.Key]shardRow
	subIDs     map[subKey]subStream
	watchStart int64

	// the lines of the slices, on disk; opened on first use
	storeOnce sync.Once
	store     *localstore.Store
	storeErr  error
	// what the syncs know of the core, under mu: the slices that are not finalized, in ascending order, how many of them from the
	// start this replica holds, and the clock of the core as of the last read. A sync asks the core only for the slices after the
	// last one it has listed, and for the finalized prefix, which takes slices off the front (DESIGN.md 5.5). listed is never
	// written in place, so a reader that has taken it can go on reading it after the lock is let go.
	listed []sliceMeta
	nHeld  int
	clock  int64
	// the object paths of the slices in listed, which the core has for sure; the poll does not send them again. Under mu
	listedPaths map[string]struct{}
	// what only a sync touches, under syncMu: the highest slice number the core has listed, which is where the next listing starts;
	// the finalized prefix the core last reported; the slice up to which the store has been told that slices are finalized; the
	// slices listed that this replica does not hold, in the order they are downloaded in; the held slices that went finalized, in the
	// order they did; and whether the next sync must go over every held slice, after a listing that was not believed.
	maxSeen, prefix, forgotten uint64
	todo                       []*corepb.SliceInfo
	goneQueue                  []uint64
	rescan                     bool
	// the highest slice already reported to the core as flushed, under flushMu
	finalized uint64

	cancel context.CancelFunc // Start's RunReplica
	wg     sync.WaitGroup

	// The worker lives as long as its replica, and its parts come and go: the replica's part (RunReplica) runs on every replica while
	// the shard is active, and the leader's (RunLeader) only while the replica leads. life ends when the worker stops, which ends every
	// RunReplica and RunLeader; runWG waits for them; stopped, under lifeMu, keeps one that comes late from starting; following and
	// leading count the ones that are running; reader is where the replica's part reads the core of its own replica, and leader where
	// the leader's part sends its updates for the shard, if they were given a place other than the client.
	life       context.Context
	lifeCancel context.CancelFunc
	lifeMu     sync.Mutex
	stopped    bool
	runWG      sync.WaitGroup
	following  atomic.Int32
	leading    atomic.Int32
	reader     atomic.Pointer[readerCore]
	leader     atomic.Pointer[leaderCore]
	// closed ends when the loops have ended and the local store, if it was opened, is closed: what Stop waits for, for a while
	closed    chan struct{}
	closeOnce sync.Once
	// trustPuts: the flushes since this worker became the leader have all succeeded, so what a flush puts is not in the bucket already and
	// is not looked for (uploader.check). It is false at the start, and after a flush that failed.
	trustPuts atomic.Bool
	// indexed is the streams that the Indexer is known to have in each unit, as far as this worker has told it: a stream of it need not be defined
	// again with its chunks (the flush holds flushMu when it uses it).
	indexed     map[unit]map[uint64]struct{}
	indexedSize int
	opened      atomic.Bool

	// how many recent reads this replica has answered
	recentReads atomic.Int64

	// what the metrics show (metrics.go): when the current leader worker started (Unix nanoseconds, 0 if none has) and when each of its loops
	// did its first work, the objects it adopted, the runs it flushed and the time of the flushes that flushed any
	leaderStart, firstPoll, firstTick, firstFlush atomic.Int64
	adopted, runsFlushed, flushNanos              atomic.Int64
}

// leaderCore is the Ingester API of the shard's own core that the leader's parts use.
type leaderCore struct{ coreapis.IngesterClientApi }

// NewIngesterWorker returns a worker with no local data. Call SyncOnce or Start.
func NewIngesterWorker(cfg IngesterWorkerConfig) *IngesterWorker {
	cfg.defaults()
	w := &IngesterWorker{cfg: cfg, slices: map[uint64]*localSlice{}, labels: map[labelKey]parsedLabels{}, listedPaths: map[string]struct{}{}}
	w.life, w.lifeCancel = context.WithCancel(context.Background())
	w.closed = make(chan struct{})
	track(w)
	return w
}

// localStore opens the store of lines on first use. The directory is cleared: the store is rebuilt from the slices the core
// lists, not recovered.
func (w *IngesterWorker) localStore() (*localstore.Store, error) {
	w.storeOnce.Do(func() {
		dir := w.cfg.Dir
		if dir == "" {
			var err error
			if dir, err = os.MkdirTemp("", "cowboy-ingester-"); err != nil {
				w.storeErr = err
				return
			}
		}
		w.store, w.storeErr = localstore.Open(dir, localstore.Params{MaxAge: w.cfg.FlushMaxAge, Window: w.cfg.FlushWindow, TargetBytes: w.cfg.ChunkTargetBytes, SealBytes: w.cfg.SealBytes, RateBucket: w.rateBucket(), RateFloor: w.rateFloor(), RateKeep: max(w.cfg.StreamShards.Window, w.cfg.StreamShards.LowerAfter) + 1})
		w.opened.Store(true)
	})
	return w.store, w.storeErr
}

// ShardID is the shard this worker serves.
func (w *IngesterWorker) ShardID() string { return w.cfg.Shard.ID }

// Start runs the replica's part, RunReplica, in the background until Stop, with the client for its reads: for a process that does not
// have Monstera run it (tests and tools).
func (w *IngesterWorker) Start(ctx context.Context) {
	ctx, w.cancel = context.WithCancel(ctx)
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		_ = w.RunReplica(ctx, nil)
	}()
}

// RunReplica runs the replica's part of the worker until ctx is done: the sync, which lists the slices of the core and downloads the ones
// this replica does not have (DESIGN.md 5.5). Monstera calls it on every replica of the shard, the leader and the followers, once the
// replica has caught up with what the shard has committed, and stops it when the shard stops being active, the replica is removed or the
// node stops (a replica worker, DESIGN.md 9.2). It only reads: the core it follows, which is core, the replica's own, read in the process and so as
// current as the replica is, nil meaning the IngesterWorkerConfig's client, which reads the leader; the IdService for labels; the object
// store. The leader's parts are RunLeader's. RunReplica returns when ctx is done or the worker stops, once its loop has ended.
func (w *IngesterWorker) RunReplica(ctx context.Context, core coreapis.IngesterClientApi) error {
	ctx, release, ok := w.begin(ctx)
	if !ok {
		return nil
	}
	defer release()
	if core != nil {
		rc := &readerCore{core}
		w.reader.Store(rc)
		defer w.reader.CompareAndSwap(rc, nil)
	}
	w.following.Add(1)
	defer w.following.Add(-1)

	var wg sync.WaitGroup
	w.loop(ctx, &wg, w.cfg.SyncInterval, "sync", w.SyncSlicesOnce)
	w.loop(ctx, &wg, mergeInterval, "merge", w.MergeOnce)
	<-ctx.Done()
	if !waitFor(&wg, leaderStopGrace) {
		w.cfg.Logger.Warn("the replica's loop did not end in time: a call of its does not return", "shard", w.cfg.Shard.ID, "grace", leaderStopGrace)
	}
	return nil
}

// mergeInterval is how often the replica looks for segments of its local store to join.
const mergeInterval = time.Second

// followerMergeLevels is the number of levels a replica that is not the leader merges.
func (w *IngesterWorker) followerMergeLevels() int { return max(0, w.cfg.FollowerMergeLevels) }

// maxMergesPerLook bounds the merges one look does, so that a store that has fallen behind catches up without holding the others.
const maxMergesPerLook = 4

// MergeOnce joins segments of the local store that are due to be (a few at most), which keeps the number of places a stream's records are
// in low, for the flush, which reads a run from them. Only the leader flushes, so only the leader merges every level; a follower merges the
// first FollowerMergeLevels (none, by default), so that the leader it may become starts with the segments of the lowest level joined and not
// with one for each seal of the window (a minute or two of dearer flushing at 20 minutes of window, measured: DESIGN.md 8). Each level that a
// follower merges is a read and a write of every byte on every replica, not on one.
func (w *IngesterWorker) MergeOnce(ctx context.Context) error {
	levels := w.followerMergeLevels()
	if w.Leading() {
		levels = int(^uint(0) >> 1) // every level
	}
	if levels <= 0 {
		return nil
	}
	st, err := w.localStore()
	if err != nil {
		return err
	}
	for i := 0; i < maxMergesPerLook && ctx.Err() == nil; i++ {
		did, err := st.MergeBelow(levels)
		if err != nil {
			return fmt.Errorf("merge local store: %w", err)
		}
		if !did {
			break
		}
	}
	return nil
}

// begin starts a run of one of the worker's parts: it says no if the worker has stopped, and otherwise gives a context that ends when ctx
// does or the worker stops, and the function that ends the run.
func (w *IngesterWorker) begin(ctx context.Context) (context.Context, func(), bool) {
	w.lifeMu.Lock()
	if w.stopped {
		w.lifeMu.Unlock()
		return nil, nil, false
	}
	w.runWG.Add(1)
	w.lifeMu.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(w.life, cancel)
	return ctx, func() { stop(); cancel(); w.runWG.Done() }, true
}

// Following says whether a RunReplica is running: this replica is following the core and downloading its slices.
func (w *IngesterWorker) Following() bool { return w.following.Load() > 0 }

// ReadsOwnCore says whether the replica's part reads the core of its own replica, in the process, and not the leader's through the
// client: it does when Monstera runs it (RunReplica was given the core).
func (w *IngesterWorker) ReadsOwnCore() bool { return w.reader.Load() != nil }

// reads is where the replica's part reads the core of its shard: its own replica while RunReplica has one, else the client.
func (w *IngesterWorker) reads() coreapis.IngesterClientApi {
	if rc := w.reader.Load(); rc != nil {
		return rc.IngesterClientApi
	}
	return w.cfg.Ingester
}

// loop runs f every interval until ctx is done, as part of wg.
func (w *IngesterWorker) loop(ctx context.Context, wg *sync.WaitGroup, every time.Duration, name string, f func(context.Context) error) {
	w.run(ctx, wg, every, name, false, f)
}

// loopNow is loop that runs f once at once, and then every interval: the leader's loops start so, so that a new leader does not wait the
// interval of each (5 s for the flush) before it does anything.
func (w *IngesterWorker) loopNow(ctx context.Context, wg *sync.WaitGroup, every time.Duration, name string, f func(context.Context) error) {
	w.run(ctx, wg, every, name, true, f)
}

func (w *IngesterWorker) run(ctx context.Context, wg *sync.WaitGroup, every time.Duration, name string, now bool, f func(context.Context) error) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		t := time.NewTicker(every)
		defer t.Stop()
		tick := func() {
			// a leader that has just lost its place is told so by its updates before its context is cancelled: that is a stop
			// signal, not a failure
			if err := f(ctx); err != nil && ctx.Err() == nil && !errors.Is(err, monstera.ErrWorkerHalted) && !errors.Is(err, monstera.ErrNotLeader) {
				w.cfg.Logger.Warn("worker loop failed", "shard", w.cfg.Shard.ID, "loop", name, "error", err)
			}
		}
		if now && ctx.Err() == nil {
			tick()
		}
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				tick()
			}
		}
	}()
}

// RunLeader runs the shard leader's parts of the worker until ctx is done: the poll that adopts the staging objects, the tick that
// moves the clock of the core, the flush, the GC and the reports (DESIGN.md 5.5). Monstera calls it on the replica that leads the
// shard, for as long as it leads (a shard worker, DESIGN.md 9.2), and ctx is cancelled when it stops. The replica's own loop, the download of the
// slices, runs on every replica and is RunReplica's. The parts are idempotent or conditional, because the leader that was and the leader
// that is can run for a moment together. core is where they send their updates for the shard, the shard's own core; nil means the
// IngesterWorkerConfig's client. RunLeader returns when ctx is done or the worker stops, once its loops have ended.
func (w *IngesterWorker) RunLeader(ctx context.Context, core coreapis.IngesterClientApi) error {
	ctx, release, ok := w.begin(ctx)
	if !ok {
		return nil
	}
	defer release()
	if core != nil {
		lc := &leaderCore{core}
		w.leader.Store(lc)
		defer w.leader.CompareAndSwap(lc, nil)
	}
	w.leading.Add(1)
	defer w.leading.Add(-1)
	w.trustPuts.Store(false) // the leader before this one may have put chunks that it did not get to register

	// what the first work of each loop was, and when: how long a change of leader stops what the leader does (metrics.go)
	began := time.Now()
	w.firstPoll.Store(0)
	w.firstTick.Store(0)
	w.firstFlush.Store(0)
	w.leaderStart.Store(began.UnixNano())
	w.cfg.Logger.Info("leader worker started", "shard", w.cfg.Shard.ID)
	first := func(at *atomic.Int64, what string) {
		if at.CompareAndSwap(0, time.Now().UnixNano()) {
			w.cfg.Logger.Info("leader worker: first "+what+" since it started", "shard", w.cfg.Shard.ID, "after", time.Since(began).Round(time.Millisecond))
		}
	}

	var wg sync.WaitGroup
	w.loopNow(ctx, &wg, w.cfg.SyncInterval, "poll", func(ctx context.Context) error {
		err := w.PollOnce(ctx)
		if err == nil {
			first(&w.firstPoll, "poll")
		}
		return err
	})
	w.loopNow(ctx, &wg, w.cfg.TickInterval, "tick", func(ctx context.Context) error {
		err := w.TickOnce(ctx)
		if err == nil {
			first(&w.firstTick, "tick")
		}
		return err
	})
	w.loopNow(ctx, &wg, w.cfg.FlushInterval, "flush", func(ctx context.Context) error {
		cycle := time.Now()
		n, err := w.FlushOnce(ctx)
		if n > 0 {
			w.runsFlushed.Add(int64(n))
			w.flushNanos.Add(int64(time.Since(cycle)))
		}
		if err == nil {
			first(&w.firstFlush, "flush")
		}
		return err
	})
	if w.cfg.StreamShards.Rate > 0 {
		w.loop(ctx, &wg, w.cfg.StreamShards.Bucket, "shards", w.ShardOnce)
	}
	w.loop(ctx, &wg, w.cfg.GCInterval, "gc", w.GCOnce)
	w.loop(ctx, &wg, w.cfg.ReportInterval, "report", w.ReportSlicesOnce)
	<-ctx.Done()
	if !waitFor(&wg, leaderStopGrace) {
		w.cfg.Logger.Warn("the leader's loops did not end in time: a call of theirs does not return", "shard", w.cfg.Shard.ID, "grace", leaderStopGrace)
	}
	return nil
}

// leaderStopGrace is how long RunLeader waits for its loops to end once its context is done. A loop is in a call to the cluster,
// and a call to a node that is stopping can wait for the stop to end, which waits for the leader's worker: the grace lets the
// worker end, which is what Monstera asks of it, and the call ends when the node has stopped. stopGrace is the same for Stop.
var (
	leaderStopGrace = 3 * time.Second
	stopGrace       = 5 * time.Second
)

// waitFor waits for wg for at most d, and says whether it finished.
func waitFor(wg *sync.WaitGroup, d time.Duration) bool {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(d):
		return false
	}
}

// RecentReads is how many recent reads this replica has been asked for: the reads a Querier sent it, which with a zone (DESIGN.md 9.1) are
// the replicas of the Querier's own zone.
func (w *IngesterWorker) RecentReads() int64 { return w.recentReads.Load() }

// Leading says whether a RunLeader is running: this replica is doing the leader's work now.
func (w *IngesterWorker) Leading() bool { return w.leading.Load() > 0 }

// core is where the leader's parts send their updates for the shard: the shard's own core while RunLeader has one, else the client.
func (w *IngesterWorker) core() coreapis.IngesterClientApi {
	if lc := w.leader.Load(); lc != nil {
		return lc.IngesterClientApi
	}
	return w.cfg.Ingester
}

// Close stops the worker; it is what the core calls when its replica goes away.
func (w *IngesterWorker) Close() { w.Stop() }

// Stop ends every RunReplica and RunLeader, waits for them, and closes the local store. A loop that is in a call that does
// not return, which the node that is stopping can cause (see leaderStopGrace), does not hold Stop up for more than stopGrace: the
// store is closed when the loop ends.
func (w *IngesterWorker) Stop() {
	w.lifeMu.Lock()
	w.stopped = true
	w.lifeMu.Unlock()
	w.lifeCancel()
	if w.cancel != nil {
		w.cancel()
	}
	go func() {
		w.wg.Wait()
		w.runWG.Wait()
		w.closeOnce.Do(func() {
			// A loop that was given up on and returns later must not open the store of a worker that has stopped, and nothing would
			// close it: taking the once here either waits for an open that is in progress, or ends the opens for good.
			w.storeOnce.Do(func() { w.storeErr = errWorkerStopped })
			if w.opened.Load() && w.store != nil {
				_ = w.store.Close()
			}
			untrack(w)
			close(w.closed)
		})
	}()
	select {
	case <-w.closed:
	case <-time.After(stopGrace):
		w.cfg.Logger.Warn("the worker's loops did not end in time: a call of theirs does not return; the local store closes when they do", "shard", w.cfg.Shard.ID, "grace", stopGrace)
	}
}

// ---------------------------------------------------------------- sync

// pollPage is how many objects one ListPending returns.
const pollPage = 200

// errWorkerStopped is what the local store of a worker that has stopped says to a loop that outlived the stop.
var errWorkerStopped = errors.New("ingester worker: stopped")

// errNoStagingLayout is what a worker that has a StagingService client and no layout of the service says.
var errNoStagingLayout = errors.New("ingester worker: StagingLayout is required when Staging is set")

// stagingShards lists the StagingService shards, ordered by key range.
func (w *IngesterWorker) stagingShards() ([]topology.Shard, error) {
	if w.cfg.StagingLayout == nil {
		return nil, errNoStagingLayout
	}
	shards, err := w.cfg.StagingLayout.Shards()
	if err != nil {
		return nil, fmt.Errorf("list staging shards: %w", err)
	}
	if len(shards) == 0 {
		return nil, errors.New("the staging layout lists no shards")
	}
	return shards, nil
}

// PollOnce adopts the staging objects that have data in this shard's range and that nobody has adopted yet (DESIGN.md 5.4). It
// is the shard leader's job (RunLeader). Adoption is a set: it asks every StagingService shard for the unadopted objects of the
// range (all the shards at once, page by page), drops the objects it listed twice (an object can show on two shards around a split) and the ones the core
// is known to have, and sends the rest to the core in order of (registered_at, path), so that the numbers the core gives do not
// depend on the order the shards answered in. The core adopts a path once, so two pollers that overlap or a poll that repeats
// adopt nothing twice, and an object that is not adopted stays listed until the shard's `adopted` mark reaches the StagingService.
// A StagingService shard that fails does not stop the others: what was listed is adopted and the errors are joined.
func (w *IngesterWorker) PollOnce(ctx context.Context) error {
	if w.cfg.Staging == nil {
		return nil
	}
	shards, err := w.stagingShards()
	if err != nil {
		return err
	}
	// every StagingService shard is asked at once, each call bounded by PollTimeout, and the answers are used in the order of the shards, so
	// that one that is electing a leader (a call that waits for it, seconds) holds up its own objects and not the others'
	type listing struct {
		slices []*corepb.StagedSlice
		err    error
	}
	answers := make([]listing, len(shards))
	var wg sync.WaitGroup
	for i, sh := range shards {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(ctx, w.cfg.PollTimeout)
			defer cancel()
			answers[i].slices, answers[i].err = w.listPending(cctx, sh.ID)
		}()
	}
	wg.Wait()
	var errs []error
	seen := map[string]struct{}{}
	var fresh []*corepb.StagedSlice
	for i, sh := range shards {
		if err := answers[i].err; err != nil {
			errs = append(errs, fmt.Errorf("staging shard %s: %w", sh.ID, err))
		}
		for _, s := range answers[i].slices {
			if w.pathListed(s.Path) {
				continue
			}
			if _, ok := seen[s.Path]; ok {
				continue
			}
			seen[s.Path] = struct{}{}
			fresh = append(fresh, s)
		}
	}
	slices.SortFunc(fresh, func(a, b *corepb.StagedSlice) int {
		return cmp.Or(cmp.Compare(a.RegisteredAt, b.RegisteredAt), cmp.Compare(a.Path, b.Path))
	})
	for len(fresh) > 0 {
		n := min(len(fresh), corepb.MaxAdoptSlices)
		if _, err := w.core().AdoptSlices(ctx, &corepb.AdoptSlicesRequest{Slices: fresh[:n]}, w.cfg.Shard.ID); err != nil {
			errs = append(errs, fmt.Errorf("adopt slices: %w", err))
			break
		}
		w.adopted.Add(int64(n))
		fresh = fresh[n:]
	}
	return errors.Join(errs...)
}

// pathListed says whether the core is known to have the slice of this object: it is one of the slices the syncs have listed that
// are not finalized.
func (w *IngesterWorker) pathListed(path string) bool {
	w.mu.RLock()
	_, ok := w.listedPaths[path]
	w.mu.RUnlock()
	return ok
}

// listPending reads every page of the unadopted objects of this shard's range from one StagingService shard. On an error it
// returns the slices it has read so far.
func (w *IngesterWorker) listPending(ctx context.Context, stagingShard string) ([]*corepb.StagedSlice, error) {
	var out []*corepb.StagedSlice
	var after []byte
	for {
		lr, err := w.cfg.Staging.ListPending(ctx, &corepb.ListPendingRequest{
			KeyLo: uint32(w.cfg.Shard.Lower), KeyHi: uint32(w.cfg.Shard.Upper), After: after, Limit: pollPage,
		}, stagingShard)
		if err != nil {
			return out, fmt.Errorf("list pending objects: %w", err)
		}
		out = append(out, lr.Slices...)
		if len(lr.Next) == 0 {
			return out, nil
		}
		after = lr.Next
	}
}

// TickOnce sends the core a Tick, which moves its clock to the time of the request. The core's clock is the only time the worker
// goes by, and it moves with every update, but a shard that gets no slices needs this to move at all. It is the leader's job
// (RunLeader).
func (w *IngesterWorker) TickOnce(ctx context.Context) error {
	_, err := w.core().Tick(ctx, &corepb.TickRequest{}, w.cfg.Shard.ID)
	return err
}

// SyncOnce makes the local store match the core: it adopts new staging objects, downloads slices it does not have, forgets
// the runs of slices that are finalized, and drops slices the core no longer lists, after the retain period. All its decisions
// follow the core's clock.
//
// A poll that fails, because a StagingService shard cannot be reached, does not stop the rest: a shard that is missed only delays
// the objects it lists (DESIGN.md 5.4), while what the core has already adopted must go on being downloaded, flushed and reported,
// and the clock must go on being read. The sync carries on and returns the error of the poll, joined with any error of its own.
func (w *IngesterWorker) SyncOnce(ctx context.Context) error {
	w.syncMu.Lock()
	defer w.syncMu.Unlock()

	pollErr := w.PollOnce(ctx)
	return errors.Join(pollErr, w.syncSlices(ctx))
}

// SyncSlicesOnce is the part of SyncOnce that every replica runs: it follows the core without polling the StagingService, which
// is the leader's (RunLeader).
func (w *IngesterWorker) SyncSlicesOnce(ctx context.Context) error {
	w.syncMu.Lock()
	defer w.syncMu.Unlock()
	return w.syncSlices(ctx)
}

// listPage is how many slices one ListSlices asks for.
var listPage = 1000

// syncSlices is the part of SyncOnce that follows the core: it lists the slices that are new, downloads the ones it does not have,
// forgets the runs of the finalized and compacts the store. w.syncMu is held.
//
// The core numbers the slices in the order it adopts them and finalizes them from the front, so the slices that are not finalized are
// the ones above the finalized prefix, and a worker that has listed the slices up to a number needs only the ones after it, and the
// prefix, to have them all (ListSlices). What it keeps between syncs is the list of the slices that are not finalized: new ones go on
// the end, and the ones the prefix has reached come off the front. A listing is applied whole or not at all. The clock and the prefix
// only go forward here, so an answer from a replica that is behind, which a deposed leader can give for a moment, changes nothing.
func (w *IngesterWorker) syncSlices(ctx context.Context) error {
	var fresh []*corepb.SliceInfo
	var clock int64
	var prefix uint64
	after, first := w.maxSeen, true
	for {
		r, err := w.reads().ListSlices(ctx, &corepb.ListSlicesRequest{AfterSeq: after, Limit: int32(listPage)}, w.cfg.Shard.ID)
		if err != nil {
			return err
		}
		if first {
			// the clock of the first page: every slice adopted before it is on a page that is read after it, or was listed before,
			// and a slice adopted from then on has a time at or past it
			clock, first = r.Clock, false
		}
		prefix = max(prefix, r.Finalized)
		for _, s := range r.Slices {
			if s.Seq <= after || s.Seq <= r.Finalized {
				// the core lists slices in ascending order, after the one asked for and above its prefix: what this list says does
				// not fit what the worker knows. List everything again, from the start, at the next sync.
				w.forgetListing()
				return fmt.Errorf("list slices: slice %d after %d, with %d finalized", s.Seq, after, r.Finalized)
			}
			fresh = append(fresh, s)
			after = s.Seq
		}
		if len(r.Slices) < listPage {
			break
		}
	}

	st, err := w.localStore()
	if err != nil {
		return err
	}
	retain := int64(w.cfg.LocalRetain)
	w.mu.Lock()
	w.clock = max(w.clock, clock)
	clock = w.clock
	w.prefix = max(w.prefix, prefix)
	for _, s := range fresh {
		w.listed = append(w.listed, sliceMeta{s.Seq, s.AdoptedAt, s.ObjectPath})
		w.listedPaths[s.ObjectPath] = struct{}{}
		w.maxSeen = s.Seq
	}
	// the slices the prefix has reached are finalized: they are not listed any more, and the ones this replica holds are gone, which
	// is to say that they stop counting after the retain period
	n := 0
	for n < len(w.listed) && w.listed[n].seq <= w.prefix {
		m := w.listed[n]
		delete(w.listedPaths, m.path)
		w.markGone(m.seq, clock)
		n++
	}
	w.listed = w.listed[n:]
	w.nHeld = max(0, w.nHeld-n)
	if w.rescan {
		// the listing was started again: a held slice that is finalized and was never listed on the way is found by looking at all
		for seq := range w.slices {
			if seq <= w.prefix {
				w.markGone(seq, clock)
			}
		}
		w.rescan = false
	}
	for len(w.goneQueue) > 0 {
		seq := w.goneQueue[0]
		if ls, ok := w.slices[seq]; ok {
			if clock-ls.goneAt < retain {
				break
			}
			delete(w.slices, seq)
		}
		w.goneQueue = w.goneQueue[1:]
	}
	// the slices to download: the ones listed that are not held, and not finalized by now
	for len(w.todo) > 0 && w.todo[0].Seq <= w.prefix {
		w.todo = w.todo[1:]
	}
	for _, s := range fresh {
		if _, held := w.slices[s.Seq]; !held && s.Seq > w.prefix {
			w.todo = append(w.todo, s)
		}
	}
	w.extendHeld()
	through := w.prefix
	w.mu.Unlock()

	// Everything up to the prefix is finalized, and so flushed, by this replica or by another: a run that ends there is done.
	if through > w.forgotten {
		st.Forget(through, clock)
		w.forgotten = through
	}

	if err := w.downloadTodo(ctx, st); err != nil {
		return err
	}
	// what waits in memory goes to a segment when it has waited long enough: one write for all the streams (localstore, segment.go)
	if _, err := st.SealDue(); err != nil {
		return fmt.Errorf("seal local store: %w", err)
	}
	if _, _, err := st.Compact(clock, retain, w.cfg.CompactFiles); err != nil {
		return fmt.Errorf("compact local store: %w", err)
	}
	return nil
}

// markGone says that a held slice is finalized as of this clock. w.mu is held for writing.
func (w *IngesterWorker) markGone(seq uint64, clock int64) {
	if ls, ok := w.slices[seq]; ok && !ls.gone {
		ls.gone, ls.goneAt = true, clock
		w.goneQueue = append(w.goneQueue, seq)
	}
}

// forgetListing drops what the syncs know of the core's slices, so that the next one lists them all again. The slices that are held
// stay held: they are not downloaded twice.
func (w *IngesterWorker) forgetListing() {
	w.mu.Lock()
	w.listed, w.listedPaths, w.nHeld = nil, map[string]struct{}{}, 0
	w.mu.Unlock()
	w.maxSeen, w.prefix, w.todo, w.rescan = 0, 0, nil, true
}

// extendHeld counts the held slices at the start of the listed ones on from where the count was: the slices are downloaded in
// order, so the ones that are held are a run from the start. w.mu is held for writing.
func (w *IngesterWorker) extendHeld() {
	for w.nHeld < len(w.listed) && w.slices[w.listed[w.nHeld].seq] != nil {
		w.nHeld++
	}
}

// recountHeld counts the slices at the start of the listed ones that this replica holds. w.mu is held for writing.
func (w *IngesterWorker) recountHeld() {
	n := 0
	for n < len(w.listed) && w.slices[w.listed[n].seq] != nil {
		n++
	}
	w.nHeld = n
}

// counts says whether the lines of a slice are served from the local store.
func (w *IngesterWorker) counts(seq uint64) bool {
	w.mu.RLock()
	_, ok := w.slices[seq]
	w.mu.RUnlock()
	return ok
}

// reportBatch is how many owed reports one page of ReportSlicesOnce reads from the core, and so the most marks one ReportSlices
// carries.
const reportBatch = 5000

// maxReportPages is how many pages of the core's outbox one ReportSlicesOnce reads, so one call is bounded (at most 100,000
// reports) when many are owed or when a StagingService shard fails and its reports stay behind. The next call starts again from the
// front of the outbox, which holds what was left.
const maxReportPages = 20

// rangeMismatch says whether err is a StagingService shard saying that a path of a ReportSlices is not in its range: the layout
// of the caller is old.
func rangeMismatch(err error) bool {
	var ae *mrpc.Error
	if !errors.As(err, &ae) || ae.Code != mrpc.InvalidRequest {
		return false
	}
	for _, c := range ae.Context {
		if c.Key == "reason" && c.Value == "range_mismatch" {
			return true
		}
	}
	return false
}

// shardReport is the marks of one page of reports that one StagingService shard owns, and the numbers of the reports they come from.
type shardReport struct {
	items []reportItem
}

// reportItem is a mark and the report it comes from.
type reportItem struct {
	id      uint64
	mark    *corepb.SliceMark
	flushed bool
}

// requests cuts the marks into ReportSlices requests that the StagingService takes: at most MaxReportObjects objects and MaxReportMarks marks
// each (an update is one transaction of the store, and a report of an object that completes deletes a row for each block of the key space of
// it). The marks come in the order they came, and the numbers of the reports of a request are the ones it carries; a request has a new
// object only while it has room for one, so the marks of an object are together unless the marks of a request run out.
func (sr *shardReport) requests() []shardRequest {
	var out []shardRequest
	cur := shardRequest{req: &corepb.ReportSlicesRequest{}}
	paths := map[string]struct{}{}
	marks := 0
	for _, it := range sr.items {
		_, known := paths[it.mark.Path]
		if marks == corepb.MaxReportMarks || (!known && len(paths) == corepb.MaxReportObjects) {
			out = append(out, cur)
			cur = shardRequest{req: &corepb.ReportSlicesRequest{}}
			clear(paths)
			marks = 0
		}
		paths[it.mark.Path] = struct{}{}
		marks++
		if it.flushed {
			cur.req.Flushed = append(cur.req.Flushed, it.mark)
		} else {
			cur.req.Adopted = append(cur.req.Adopted, it.mark)
		}
		cur.ids = append(cur.ids, it.id)
	}
	if marks > 0 {
		out = append(out, cur)
	}
	return out
}

// shardRequest is a ReportSlices request and the numbers of the reports it carries.
type shardRequest struct {
	req *corepb.ReportSlicesRequest
	ids []uint64
}

// ReportSlicesOnce delivers the marks the core owes the StagingService, both kinds: `adopted` for each slice the core adopted and
// `flushed` for each it finalized (DESIGN.md 5.4, 5.5). It reads the owed reports page by page, at most reportBatch reports a page
// and at most maxReportPages pages a call. A mark is narrowed to this shard's range: a slice can be wider than the shard after a
// split, and a shard only speaks for its own part. A report whose range does not meet the shard's has nothing to say and is
// acknowledged without being sent. The rest of a page are grouped by the StagingService shard that owns the path (sharding.ByObject,
// in the layout as it is now, asked again for every page) and each shard gets one ReportSlices for the page.
//
// The core keeps a mark until it is acknowledged here, and only the marks of the shards that took them are acknowledged, page by
// page, so a failure or a restart in between only repeats a mark (marks are idempotent). A shard that fails does not stop the
// others, nor the next pages. A shard that answers range_mismatch says that the layout is old: nothing of it is acknowledged, and
// the next page, or the next call, asks the layout again. A report that was left owed stays in the outbox, but the call does not
// read its page again: the next page starts after the last report of the one before (ListReports after_id), so the reports of a
// failing shard cannot hold up those of the others. The next call starts from the front of the outbox and meets them again. The
// errors of the call are joined and returned at the end; a failure to read or to acknowledge the outbox ends the call at once.
func (w *IngesterWorker) ReportSlicesOnce(ctx context.Context) error {
	if w.cfg.Staging == nil {
		return nil
	}
	if w.cfg.StagingLayout == nil {
		return errNoStagingLayout
	}
	var errs []error
	after := uint64(0)
	for page := 0; page < maxReportPages; page++ {
		lr, err := w.core().ListReports(ctx, &corepb.ListReportsRequest{Limit: reportBatch, AfterId: after}, w.cfg.Shard.ID)
		if err != nil {
			return errors.Join(append(errs, err)...)
		}
		if len(lr.Reports) == 0 {
			break
		}
		after = lr.Reports[len(lr.Reports)-1].Id
		shards, err := w.stagingShards()
		if err != nil {
			return errors.Join(append(errs, err)...)
		}
		acked, delivery := w.deliver(ctx, shards, lr.Reports)
		errs = append(errs, delivery...)
		for rest := acked; len(rest) > 0; {
			n := min(len(rest), corepb.MaxAckReports)
			if _, err := w.core().AckReports(ctx, &corepb.AckReportsRequest{Ids: rest[:n]}, w.cfg.Shard.ID); err != nil {
				return errors.Join(append(errs, fmt.Errorf("acknowledge reports: %w", err))...)
			}
			rest = rest[n:]
		}
		if len(lr.Reports) < reportBatch || ctx.Err() != nil {
			break
		}
	}
	return errors.Join(errs...)
}

// deliver sends the marks of the reports to the StagingService shards that own them, one ReportSlices for each shard, in the
// order of the layout. It returns the numbers of the reports that are done, which are the ones that need no mark and the ones whose
// shard took them, in ascending order, and one error for each thing that went wrong. A report that is not in the numbers is still
// owed.
func (w *IngesterWorker) deliver(ctx context.Context, shards []topology.Shard, reports []*corepb.Report) (acked []uint64, errs []error) {
	byShard := map[string]*shardReport{}
	for _, r := range reports {
		// A slice can be wider than the shard after a split: the shard only speaks for its own part.
		lo, hi := max(r.KeyLo, uint32(w.cfg.Shard.Lower)), min(r.KeyHi, uint32(w.cfg.Shard.Upper))
		if lo > hi {
			acked = append(acked, r.Id)
			continue
		}
		owner, ok := topology.Find(shards, sharding.ByObject(r.Path))
		if !ok {
			errs = append(errs, fmt.Errorf("no staging shard owns %s", r.Path))
			continue
		}
		mark := &corepb.SliceMark{Path: r.Path, KeyLo: lo, KeyHi: hi}
		sr := byShard[owner.ID]
		if sr == nil {
			sr = &shardReport{}
			byShard[owner.ID] = sr
		}
		switch r.Kind {
		case corepb.ReportKind_REPORT_KIND_ADOPTED, corepb.ReportKind_REPORT_KIND_FLUSHED:
			sr.items = append(sr.items, reportItem{id: r.Id, mark: mark, flushed: r.Kind == corepb.ReportKind_REPORT_KIND_FLUSHED})
		default:
			errs = append(errs, fmt.Errorf("report %d of %s has the unknown kind %v", r.Id, r.Path, r.Kind))
			continue
		}
	}
	for _, sh := range shards {
		sr := byShard[sh.ID]
		if sr == nil {
			continue
		}
		for _, rq := range sr.requests() {
			if _, err := w.cfg.Staging.ReportSlices(ctx, rq.req, sh.ID); err != nil {
				if rangeMismatch(err) {
					err = fmt.Errorf("the staging layout is old: %w", err)
				}
				errs = append(errs, fmt.Errorf("report slices to staging shard %s: %w", sh.ID, err))
				continue
			}
			acked = append(acked, rq.ids...)
		}
	}
	slices.Sort(acked)
	return acked, errs
}

// fetched is a slice that has been read from the object store and made ready to append: cut to this shard's streams, with their labels
// known and, for the streams that the store had no entry for when it was read, the progress the core holds.
type fetched struct {
	info   *corepb.SliceInfo
	recs   []fetchedRecord
	floors map[localstore.Key]uint64
}

// fetchedRecord is the lines of one stream in one slice, as the staging object has them: a record (package record), a stretch of the bytes
// of the slice, which no line has been read out of.
type fetchedRecord struct {
	key localstore.Key
	rec []byte
}

// downloadTodo downloads the slices of w.todo, in order. Up to DownloadConcurrency slices are fetched at once (fetch), which is where
// the time goes: the range GET waits for the object store, and the rest of a fetch is the decoding and a call or two for labels and
// progress. The lines are appended to the store, and the slice counted held, one slice after another in the order of the slices (apply),
// because the store takes the records of a stream in that order and the slices a replica holds must be a run from the start of the list.
// A slice that fails stops the appending there: the ones before it are held, it and the ones after it stay in w.todo and are tried again
// at the next sync, in order, and what was fetched of them is dropped. When it returns no fetch is running. w.syncMu is held.
func (w *IngesterWorker) downloadTodo(ctx context.Context, st *localstore.Store) error {
	todo := w.todo
	if len(todo) == 0 {
		return nil
	}
	type result struct {
		f   *fetched
		err error
	}
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	results := make([]chan result, len(todo))
	for i := range results {
		results[i] = make(chan result, 1)
	}
	// a slot is taken when a fetch starts and given back when its slice is appended, so the slices that are fetched and wait for
	// their turn are counted too
	slots := make(chan struct{}, max(1, w.cfg.DownloadConcurrency))
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i, info := range todo {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				f, err := w.fetch(ctx, st, info)
				results[i] <- result{f, err}
			}()
		}
	}()
	for i, info := range todo {
		var r result
		select {
		case r = <-results[i]:
		case <-ctx.Done():
			return ctx.Err()
		}
		if r.err != nil {
			return fmt.Errorf("slice %d: %w", info.Seq, r.err)
		}
		ls, err := w.apply(ctx, st, r.f)
		if err != nil {
			return fmt.Errorf("slice %d: %w", info.Seq, err)
		}
		w.mu.Lock()
		w.slices[info.Seq] = ls
		w.extendHeld()
		w.mu.Unlock()
		w.todo = w.todo[1:]
		<-slots
		// what waits in memory goes to a segment when it is SealBytes, as the download goes: a replica that has minutes of slices to read (a restart)
		// must not hold them all until the end
		if _, err := st.SealDue(); err != nil {
			return fmt.Errorf("seal local store: %w", err)
		}
	}
	return nil
}

// fetch reads one slice's byte range and cuts it into the records of the streams. A slice covers a whole range of buckets, which after a split
// can be wider than this shard: the lines of streams outside the shard belong to a sibling and are dropped here. It does not change the store,
// so any number of slices can be fetched at once, in any order. The lines are not read: each stream's record, which the Distributor made, is
// kept as it is. The streams that the store has no entry for are looked up with the progress the core holds for them, which has to be read
// after the listing that named the slice (it is, the fetch runs in the sync that listed it or a later one) and before the first line of the
// stream is appended. The number is a place a stream may start at, and an older one than the apply would read only makes a replica cut runs
// that were flushed already (apply, and DESIGN.md 5.5).
func (w *IngesterWorker) fetch(ctx context.Context, st *localstore.Store, info *corepb.SliceInfo) (*fetched, error) {
	raw, err := w.cfg.Bucket.GetRange(ctx, info.ObjectPath, info.Offset, info.Length)
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) != info.Length {
		return nil, fmt.Errorf("short read of %s: %d of %d bytes", info.ObjectPath, len(raw), info.Length)
	}
	f := &fetched{info: info}
	if err := staging.Walk(raw, func(tenant string, id ids.StreamID, rec []byte) error {
		if w.cfg.Shard.Contains(sharding.ByStream(tenant, id, w.cfg.KeyBits)) {
			f.recs = append(f.recs, fetchedRecord{localstore.Key{Tenant: tenant, ID: id}, rec})
		}
		return nil
	}); err != nil {
		return nil, err
	}
	keys := make([]localstore.Key, len(f.recs))
	for i, r := range f.recs {
		keys[i] = r.key
	}
	if err := w.resolveLabels(ctx, keys); err != nil {
		return nil, err
	}
	var unseen []localstore.Key
	for _, k := range keys {
		if !st.Has(k) {
			unseen = append(unseen, k)
		}
	}
	if len(unseen) > 0 {
		floors, err := w.streamFloors(ctx, unseen)
		if err != nil {
			return nil, err
		}
		f.floors = make(map[localstore.Key]uint64, len(unseen))
		for i, k := range unseen {
			f.floors[k] = floors[i]
		}
	}
	return f, nil
}

// apply writes the lines of a fetched slice to the store. A stream that the store has no entry for starts at the progress the core
// holds for it, and not at its first line in the slices this replica lists, which may be the middle of a run that was flushed
// already: the progress that fetch read is used, and read now for a stream that had an entry then and has none now (it was forgotten).
// A failure leaves records of a slice that is not in the map: they do not count, and Compact removes them; the next sync does the
// slice again. Slices must be applied in the order of their numbers.
func (w *IngesterWorker) apply(ctx context.Context, st *localstore.Store, f *fetched) (*localSlice, error) {
	var missing []localstore.Key
	for _, r := range f.recs {
		if st.Has(r.key) {
			continue
		}
		if floor, ok := f.floors[r.key]; ok {
			st.Seed(r.key, floor)
		} else {
			missing = append(missing, r.key)
		}
	}
	if len(missing) > 0 {
		floors, err := w.streamFloors(ctx, missing)
		if err != nil {
			return nil, err
		}
		for i, k := range missing {
			st.Seed(k, floors[i])
		}
	}
	// A line is as old as its slice is: the core says when the slice was adopted, the same on every replica, and that time cuts the
	// stream's runs. The time this replica downloaded it would cut different runs on every replica.
	if err := w.appendAll(st, f); err != nil {
		return nil, err
	}
	return &localSlice{}, nil
}

// appendAll appends the lines of a slice to the streams' files, up to AppendConcurrency streams at once. A stream is in the slice once,
// and the slices are appended one after another, so each file gets its records in the order of the slices whatever the order the
// streams are done in. When one fails the others that are running finish and no more are started; the records that were appended stay,
// and the next sync does the slice again (a record that is in the store is not appended twice).
func (w *IngesterWorker) appendAll(st *localstore.Store, f *fetched) error {
	n := min(w.cfg.AppendConcurrency, len(f.recs))
	if n <= 1 {
		for _, r := range f.recs {
			if err := st.AppendRecord(r.key, f.info.Seq, f.info.AdoptedAt, r.rec); err != nil {
				return err
			}
		}
		return nil
	}
	var next atomic.Int64
	var failed atomic.Bool
	errs := make([]error, n)
	var wg sync.WaitGroup
	for g := 0; g < n; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !failed.Load() {
				i := int(next.Add(1)) - 1
				if i >= len(f.recs) {
					return
				}
				r := f.recs[i]
				if err := st.AppendRecord(r.key, f.info.Seq, f.info.AdoptedAt, r.rec); err != nil {
					errs[g] = err
					failed.Store(true)
					return
				}
			}
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// streamFloors reads from the core how far each stream is flushed, in batches of at most MaxBatch streams, and returns the answers in the
// order of keys. It is a read of the leader of the shard, so it is not older than the slices this replica has listed. The numbers are
// the places where the store may start the stream, see floorOf.
func (w *IngesterWorker) streamFloors(ctx context.Context, keys []localstore.Key) ([]uint64, error) {
	out := make([]uint64, 0, len(keys))
	for lo := 0; lo < len(keys); lo += corepb.MaxBatch {
		part := keys[lo:min(lo+corepb.MaxBatch, len(keys))]
		req := &corepb.GetStreamProgressRequest{Streams: make([]*corepb.TenantStream, len(part))}
		for i, k := range part {
			req.Streams[i] = &corepb.TenantStream{Tenant: k.Tenant, Id: uint64(k.ID)}
		}
		resp, err := w.reads().GetStreamProgress(ctx, req, w.cfg.Shard.ID)
		if err != nil {
			return nil, fmt.Errorf("get stream progress: %w", err)
		}
		if len(resp.Through) != len(part) {
			return nil, fmt.Errorf("get stream progress: %d numbers for %d streams", len(resp.Through), len(part))
		}
		for _, through := range resp.Through {
			out = append(out, floorOf(through, resp.Finalized))
		}
		w.rememberShards(part, resp.Shards, resp.ShardsSince)
	}
	return out, nil
}

// floorOf is where a stream starts, from what the core says of it: the number of the last slice of its last flushed run (through, 0
// if it has no row), and the finalized prefix as of the same read (finalized), everything in which is flushed. The core deletes the
// row of a stream when the prefix reaches it, so between a replica's listing of the slices and its read of the progress the leader can
// finalize slices that hold the stream's records and the row goes: through is then 0, and a run started at the first record the
// replica lists would begin in the middle of one that was flushed. The records at or below either number are flushed. It is the one
// place the two meet; the seed and the check before a flush both use it.
func floorOf(through, finalized uint64) uint64 { return max(through, finalized) }

// resolveLabels fetches the labels of streams the cache does not know yet from the IdService.
func (w *IngesterWorker) resolveLabels(ctx context.Context, data []localstore.Key) error {
	need := map[string][]uint64{}
	w.mu.RLock()
	for _, sd := range data {
		if _, ok := w.labels[labelKey{sd.Tenant, sd.ID}]; !ok {
			need[sd.Tenant] = append(need[sd.Tenant], uint64(sd.ID))
		}
	}
	w.mu.RUnlock()
	if len(need) == 0 {
		return nil
	}
	tenants := make([]string, 0, len(need))
	for t := range need {
		tenants = append(tenants, t)
	}
	sort.Strings(tenants)
	for _, tenant := range tenants {
		// a request names one partition of the tenant, so the streams are grouped by it (a tenant of one partition is one group)
		partitions := w.cfg.Limits.Partitions(tenant)
		groups := map[uint32][]uint64{}
		var order []uint32
		for _, id := range dedupU64(need[tenant]) {
			part := sharding.PartitionOf(ids.StreamID(id), partitions)
			if _, ok := groups[part]; !ok {
				order = append(order, part)
			}
			groups[part] = append(groups[part], id)
		}
		for _, part := range order {
			idl := groups[part]
			for len(idl) > 0 {
				n := min(len(idl), corepb.MaxBatch)
				refs := make([]*corepb.StreamRef, n)
				for i, id := range idl[:n] {
					refs[i] = &corepb.StreamRef{Id: id}
				}
				r, err := w.cfg.IdService.GetStreams(ctx, &corepb.GetStreamsRequest{Tenant: tenant, Streams: refs, Partition: part, Partitions: uint32(partitions)})
				if err != nil {
					return fmt.Errorf("get streams: %w", err)
				}
				w.mu.Lock()
				for i, l := range r.Labels {
					if l == "" {
						w.mu.Unlock()
						return fmt.Errorf("stream %d of tenant %q is not registered", idl[i], tenant)
					}
					ps, err := ids.ParseCanonical(l)
					if err != nil {
						w.mu.Unlock()
						return err
					}
					w.labels[labelKey{tenant, ids.StreamID(idl[i])}] = parsedLabels{canon: l, parsed: ps}
				}
				w.mu.Unlock()
				idl = idl[n:]
			}
		}
	}
	return nil
}

func dedupU64(in []uint64) []uint64 {
	sort.Slice(in, func(i, j int) bool { return in[i] < in[j] })
	out := in[:0]
	for i, v := range in {
		if i == 0 || v != in[i-1] {
			out = append(out, v)
		}
	}
	return out
}

// ---------------------------------------------------------------- recent reads

// defaultRecentBytes is the size of a page of a recent read when the request names none.
const defaultRecentBytes = 4 << 20

// recentCursor is where a page of a recent read ended: the first stream, and in it the first timestamp, that the next page
// starts with.
type recentCursor struct {
	id ids.StreamID
	ts int64
}

func (c recentCursor) encode() []byte {
	b := make([]byte, 16)
	binary.BigEndian.PutUint64(b, uint64(c.id))
	binary.BigEndian.PutUint64(b[8:], uint64(c.ts))
	return b
}

func decodeRecentCursor(b []byte) (recentCursor, error) {
	if len(b) != 16 {
		return recentCursor{}, fmt.Errorf("bad recent cursor of %d bytes", len(b))
	}
	return recentCursor{ids.StreamID(binary.BigEndian.Uint64(b)), int64(binary.BigEndian.Uint64(b[8:]))}, nil
}

// QueryRecent returns one page of the local lines of the tenant's streams that match, with start <= ts < end, streams in
// ascending order of ID and entries in order of time. A page ends at the size the request asks for (or 4 MiB) and never in the
// middle of a timestamp, and the cursor of the response says where the next page starts. Data that has been flushed but not yet
// purged is still returned: callers merge and deduplicate with what the Indexer finds.
//
// It reads only what the worker already holds and never calls the StagingService or the core, so a read costs the same however
// busy the write path is. A pushed line shows up after the next SyncOnce of the sync loop (SyncInterval plus the download);
// there is no read-your-writes guarantee. This is what the core's QueryRecent read method calls, on any replica.
func (w *IngesterWorker) QueryRecent(ctx context.Context, req *corepb.QueryRecentRequest) (*corepb.QueryRecentResponse, error) {
	w.recentReads.Add(1)
	set, err := match.Compile(req.Matchers)
	if err != nil {
		return nil, err
	}
	st, err := w.localStore()
	if err != nil {
		return nil, err
	}
	budget := int(req.MaxBytes)
	if budget <= 0 {
		budget = defaultRecentBytes
	}
	var cur recentCursor
	if len(req.Cursor) > 0 {
		if cur, err = decodeRecentCursor(req.Cursor); err != nil {
			return nil, err
		}
	}
	resp := &corepb.QueryRecentResponse{}
	used := 0
	for _, id := range st.Streams(req.Tenant) {
		if len(req.Cursor) > 0 && id < cur.id {
			continue
		}
		if (req.MinId != 0 || req.MaxId != 0) && (uint64(id) < req.MinId || uint64(id) > req.MaxId) {
			continue // not in the range of IDs that is asked for (a shard of the query)
		}
		w.mu.RLock()
		pl, have := w.labels[labelKey{req.Tenant, id}]
		w.mu.RUnlock()
		if !have || !set.Matches(pl.parsed) {
			continue
		}
		if used >= budget {
			resp.NextCursor = recentCursor{id: id, ts: req.StartNs}.encode()
			return resp, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		start := req.StartNs
		if len(req.Cursor) > 0 && id == cur.id {
			start = max(start, cur.ts)
		}
		es, err := st.Read(localstore.Key{Tenant: req.Tenant, ID: id}, w.counts, start, req.EndNs)
		if err != nil {
			return nil, fmt.Errorf("local store: %w", err)
		}
		if len(es) == 0 {
			continue
		}
		es = chunk.SortDedup(es)
		rs := &corepb.RecentStream{Id: uint64(id), Labels: pl.canon}
		for i, e := range es {
			size := len(e.Line) + len(e.Meta) + 16
			// cut the page before an entry that does not fit, but never inside a timestamp and never before the first entry
			if used > 0 && used+size > budget && (i == 0 || e.Ts != es[i-1].Ts) {
				if i > 0 {
					resp.Streams = append(resp.Streams, rs)
				}
				resp.NextCursor = recentCursor{id: id, ts: e.Ts}.encode()
				return resp, nil
			}
			rs.Entries = append(rs.Entries, &corepb.RecentEntry{Ts: e.Ts, Line: e.Line, Meta: []byte(e.Meta)})
			used += size
		}
		resp.Streams = append(resp.Streams, rs)
	}
	return resp, nil
}

// Query returns every local line that QueryRecent would, in all its pages, with the streams ordered by their labels. It is
// for callers that hold the worker itself.
func (w *IngesterWorker) Query(ctx context.Context, tenant string, ms []*corepb.Matcher, startNs, endNs int64) ([]StreamResult, error) {
	byID := map[ids.StreamID]*StreamResult{}
	var order []ids.StreamID
	req := &corepb.QueryRecentRequest{Tenant: tenant, Matchers: ms, StartNs: startNs, EndNs: endNs}
	for {
		resp, err := w.QueryRecent(ctx, req)
		if err != nil {
			return nil, err
		}
		for _, rs := range resp.Streams {
			r := byID[ids.StreamID(rs.Id)]
			if r == nil {
				r = &StreamResult{Labels: rs.Labels, ID: ids.StreamID(rs.Id)}
				byID[r.ID] = r
				order = append(order, r.ID)
			}
			for _, e := range rs.Entries {
				r.Entries = append(r.Entries, chunk.Entry{Ts: e.Ts, Line: e.Line, Meta: string(e.Meta)})
			}
		}
		if len(resp.NextCursor) == 0 {
			break
		}
		req.Cursor = resp.NextCursor
	}
	out := make([]StreamResult, 0, len(order))
	for _, id := range order {
		out = append(out, *byID[id])
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Labels < out[j].Labels })
	return out, nil
}

// LocalSlices reports how many slices are held locally, for tests and metrics.
func (w *IngesterWorker) LocalSlices() int {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return len(w.slices)
}

// ---------------------------------------------------------------- flush

// FlushOnce closes the runs that are over on the core's clock, flushes the runs that are closed, and then tells the core how far the
// slices are flushed. A run is the lines of one stream that the local store has cut by the rules of the replicated state (the
// localstore package), so it is cut the same on every replica and into the same chunks. A batch of closed runs is flushed like this:
// the progress of its streams is read from the core, and the runs that another replica or an earlier leader flushed already are
// dropped; the lines of the others are cut into chunks, the chunks are uploaded and the Indexer is told about them; the core is told
// the progress of the streams (AdvanceStreams); and only then does the worker count the runs as flushed. A failure leaves the runs
// as they were, and the next call does the work again: chunk keys come from content, an object that is up is not put again, and
// AddChunks and AdvanceStreams are idempotent, so doing it twice changes nothing, and neither does a second replica doing it. It
// returns how many runs it flushed.
func (w *IngesterWorker) FlushOnce(ctx context.Context) (int, error) {
	w.flushMu.Lock()
	defer w.flushMu.Unlock()
	st, err := w.localStore()
	if err != nil {
		return 0, err
	}
	w.mu.RLock()
	clock, listed, nHeld := w.clock, w.listed, w.nHeld
	w.mu.RUnlock()
	st.CloseExpired(clock, func(end int64) bool {
		// the slices adopted before the end of the run are all there is of it, because the clock is past it, and this replica must
		// hold all of them: they are the first nHeld of the listed ones if the first slice adopted at or after the end is past them
		i := sort.Search(len(listed), func(i int) bool { return listed[i].adoptedAt >= end })
		return i <= nHeld
	})
	n := 0
	var first error
	for {
		k, more, err := w.flushBatch(ctx, st, clock)
		n += k
		if err != nil {
			first = err
			break
		}
		if !more {
			break
		}
	}
	if err := w.finalizeThrough(ctx, st); err != nil && first == nil {
		first = err
	}
	return n, first
}

// flushBatch flushes the first FlushBatch of the runs that are closed, in order of (tenant, stream, first slice), and says whether
// there may be more. The order matters: the batch holds a prefix of the closed runs of each stream, so the progress that is recorded
// for a stream is the end of a run that every run of the stream before it is flushed (or flushed by someone else) up to, never a
// place beyond a run that is not.
func (w *IngesterWorker) flushBatch(ctx context.Context, st *localstore.Store, clock int64) (n int, more bool, err error) {
	runs := st.Closed(w.cfg.FlushBatch)
	if len(runs) == 0 {
		return 0, false, nil
	}
	more = len(runs) >= w.cfg.FlushBatch
	// The streams of the batch, with the progress that the core holds for them: the runs of a stream that end at or before it were
	// flushed, by an earlier leader or by another replica, and the store drops them.
	var keys []localstore.Key
	read := map[localstore.Key]struct{}{}
	for _, r := range runs {
		if _, ok := read[r.Key]; !ok {
			read[r.Key] = struct{}{}
			keys = append(keys, r.Key)
		}
	}
	floors, err := w.streamFloors(ctx, keys)
	if err != nil {
		return 0, false, err
	}
	for i, k := range keys {
		st.Advance(k, floors[i], clock)
	}
	// What is left of the batch: the runs that are closed still, of the streams whose progress was read. The next runs, past the
	// batch, are taken by the next call, with their own progress: dropping runs makes room for runs of streams not read yet, and
	// those must not be flushed on a number that is older than the flush.
	left := st.Closed(w.cfg.FlushBatch)
	for i, r := range left {
		if _, ok := read[r.Key]; !ok {
			left = left[:i]
			break
		}
	}
	n, err = w.flushRuns(ctx, st, left, clock)
	return n, more && err == nil, err
}

// Unflushed says whether the local store holds a run that is not flushed yet, open or closed.
func (w *IngesterWorker) Unflushed() bool {
	st, err := w.localStore()
	return err == nil && st.Unflushed()
}

// putConcurrency bounds the chunk uploads of one flush.
const putConcurrency = 16

// chunkLimitFactor times ChunkTargetBytes is the size at which a flush cuts a run into several chunks. A run is cut to the size of one
// chunk before it gets there (the local store measures it), so this only applies to a run that one record overshot by far.
const chunkLimitFactor = 4

// uploader puts objects with a bounded number of requests at a time. The flush builds a chunk, hands it over and goes on, so
// memory holds one stream and the uploads in flight, not the whole flush. The first failure stops everything.
type uploader struct {
	// check: look for a chunk in the bucket before it is put, and do not put one that is there. A chunk is named by its content, so a chunk that is
	// there is the one to put; that is what a replica that flushes what another did, or the same one after a failure, finds. The look is a
	// request for every chunk, of which there are thousands a second, so it is made only when what a flush does may have been done already:
	// by a flush that failed, or by a leader that came before this one.
	check  bool
	bucket objstore.Bucket
	ctx    context.Context
	cancel context.CancelFunc
	sem    chan struct{}
	wg     sync.WaitGroup
	mu     sync.Mutex
	first  error // the first failure of an upload, under mu
}

func newUploader(ctx context.Context, bucket objstore.Bucket, check bool) *uploader {
	ctx, cancel := context.WithCancel(ctx)
	return &uploader{check: check, bucket: bucket, ctx: ctx, cancel: cancel, sem: make(chan struct{}, putConcurrency)}
}

// put starts uploading an object, waiting for a free slot first. It returns the first failure so far, if any. It may be called from several
// goroutines at once (the runs of a flush are cut together); wait must come after the last of them has returned.
func (u *uploader) put(key string, data []byte) error {
	select {
	case u.sem <- struct{}{}:
	case <-u.ctx.Done():
		return u.err()
	}
	u.wg.Add(1)
	go func() {
		defer u.wg.Done()
		defer func() { <-u.sem }()
		if u.check {
			if n, err := u.bucket.Size(u.ctx, key); err == nil && n == int64(len(data)) {
				return
			}
		}
		if err := u.bucket.Put(u.ctx, key, data); err != nil {
			u.mu.Lock()
			if u.first == nil {
				u.first = fmt.Errorf("put %s: %w", key, err)
			}
			u.mu.Unlock()
			u.cancel()
		}
	}()
	return nil
}

// err is the first failure of an upload so far, or the context's error if it ended.
func (u *uploader) err() error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.first != nil {
		return u.first
	}
	return u.ctx.Err()
}

// wait returns when every upload has finished, with the first failure, if any.
func (u *uploader) wait() error {
	u.wg.Wait()
	defer u.cancel()
	return u.err()
}

// unit is a (tenant, window): where the Indexer keeps the chunks.
type unit struct {
	tenant string
	window int64
}

// flushedStream is the chunks of one stream in one unit.
type flushedStream struct {
	id     uint64
	labels string
	chunks []*corepb.ChunkRef
}

// flushRuns flushes the given runs. It reads the lines of each run from the disk, cuts them into chunks (one window at a time, because
// a chunk never crosses a window) and starts the uploads, FlushConcurrency runs at once: the reads of a run are many small ones, and a
// shard that took its runs one at a time was limited by the latency of its volume to a rate barely above the one it has to keep. The
// chunks of a run are a function of its lines only, so the order in which runs are done changes nothing: what is registered and recorded is
// put together in the order Closed gave the runs. When every chunk is up
// it tells the Indexer, and when the Indexer knows them it tells the core how far each stream is flushed (AdvanceStreams), and only
// when the core has it does it count the runs as flushed: a slice can be finalized once its runs are counted, and a replica that
// starts after that must find the progress of every run that reaches into the slices it lists. A failure at any step counts nothing.
// clock is the core's clock as this flush saw it.
func (w *IngesterWorker) flushRuns(ctx context.Context, st *localstore.Store, runs []localstore.Run, clock int64) (int, error) {
	up := newUploader(ctx, w.cfg.Bucket, !w.trustPuts.Load())
	fail := func(err error) (int, error) {
		w.trustPuts.Store(false) // what this flush put may be in the bucket when the next one comes
		_ = up.wait()            // chunks that are up and registered nowhere are orphans, and a repeated flush writes them again
		return 0, err
	}
	made := make([][]unitStream, len(runs))
	if err := forEachConcurrently(ctx, len(runs), w.cfg.FlushConcurrency, func(i int) (err error) {
		made[i], err = w.cutRun(ctx, st, up, runs[i])
		return err
	}); err != nil {
		return fail(err)
	}
	units := map[unit][]flushedStream{}
	for _, m := range made {
		for _, us := range m {
			units[us.unit] = append(units[us.unit], us.stream)
		}
	}
	done := runs // every run of the batch: one with no line is flushed like any other, its progress is recorded, and only then is it counted
	if err := up.wait(); err != nil {
		w.trustPuts.Store(false)
		return 0, err
	}
	if err := w.register(ctx, units); err != nil {
		w.trustPuts.Store(false)
		return 0, err
	}
	if err := w.recordProgress(ctx, done); err != nil {
		w.trustPuts.Store(false)
		return 0, err
	}
	for _, r := range done {
		st.MarkFlushed(r, clock)
	}
	if len(done) > 0 {
		w.trustPuts.Store(true)
	}
	return len(done), nil
}

// unitStream is the chunks of one stream in one unit, as a run made them.
type unitStream struct {
	unit   unit
	stream flushedStream
}

// cutRun reads the lines of a run, cuts them into chunks and starts their uploads. It returns the chunks by unit, in the order of their
// windows, and nothing for a run that has no line. It may be called for several runs at once.
func (w *IngesterWorker) cutRun(ctx context.Context, st *localstore.Store, up *uploader, r localstore.Run) ([]unitStream, error) {
	es, err := st.ReadRun(r)
	if err != nil {
		return nil, fmt.Errorf("local store: %w", err)
	}
	if len(es) == 0 {
		return nil, nil
	}
	w.mu.RLock()
	pl, ok := w.labels[labelKey{r.Key.Tenant, r.Key.ID}]
	w.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("labels of stream %d are not resolved", r.Key.ID)
	}
	// the lines are in one window, nearly always (a run never holds the records of two): then they need no sorting into windows
	lo, hi := es[0].Ts, es[0].Ts
	for _, e := range es {
		lo, hi = min(lo, e.Ts), max(hi, e.Ts)
	}
	byWindow := map[int64][]chunk.Entry{}
	if wlo := ids.WindowOfNanos(lo); wlo == ids.WindowOfNanos(hi) {
		byWindow[wlo] = es
	} else {
		for _, e := range es {
			win := ids.WindowOfNanos(e.Ts)
			byWindow[win] = append(byWindow[win], e)
		}
	}
	windows := make([]int64, 0, len(byWindow))
	for win := range byWindow {
		windows = append(windows, win)
	}
	sort.Slice(windows, func(i, j int) bool { return windows[i] < windows[j] })
	var out []unitStream
	for _, win := range windows {
		cs, err := chunk.Build(byWindow[win], int(chunkLimitFactor*w.cfg.ChunkTargetBytes))
		if err != nil {
			return nil, err
		}
		fs := flushedStream{id: uint64(r.Key.ID), labels: pl.canon}
		if sid, slabels, ok, err := w.splitRun(ctx, r, pl); err != nil {
			return nil, err
		} else if ok {
			fs.id, fs.labels = sid, slabels // the run is a chunk of one shard of the stream: a stream of its own (shards.go)
		}
		for i := range cs {
			ref := cs[i].Ref()
			fs.chunks = append(fs.chunks, ref)
			if err := up.put(chunk.Key(r.Key.Tenant, ids.StreamID(fs.id), ref), cs[i].Data); err != nil {
				return nil, err
			}
		}
		out = append(out, unitStream{unit{r.Key.Tenant, win}, fs})
	}
	return out, nil
}

// forEachConcurrently calls f(0) .. f(n-1), at most concurrency of them at once, and returns the first error, after which it starts no
// more (the ones running finish). It returns ctx's error if the context ended before every call was made.
func forEachConcurrently(ctx context.Context, n, concurrency int, f func(i int) error) error {
	var (
		next  atomic.Int64
		wg    sync.WaitGroup
		once  sync.Once
		first error
		stop  = make(chan struct{})
	)
	for g := 0; g < min(n, max(1, concurrency)); g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				if err := f(i); err != nil {
					once.Do(func() { first = err; close(stop) })
					return
				}
			}
		}()
	}
	wg.Wait()
	if first != nil {
		return first
	}
	return ctx.Err()
}

// recordProgress tells the core how far the streams of the runs are flushed: for each stream the last slice of the last of its runs,
// in requests of at most MaxBatch streams. The runs of a stream are the first closed runs of it, in order, or runs that some replica
// has flushed before them, so its last run ends a place where every record before it is flushed. If a request fails the error is
// returned, and the caller counts nothing as flushed: the requests that went through are idempotent, and the next flush reads them
// back as the progress of the streams and drops those runs.
func (w *IngesterWorker) recordProgress(ctx context.Context, done []localstore.Run) error {
	var streams []*corepb.StreamThrough
	at := map[localstore.Key]int{}
	for _, r := range done {
		i, ok := at[r.Key]
		if !ok {
			i = len(streams)
			at[r.Key] = i
			streams = append(streams, &corepb.StreamThrough{Tenant: r.Key.Tenant, Id: uint64(r.Key.ID)})
		}
		streams[i].Through = max(streams[i].Through, r.Last)
	}
	for len(streams) > 0 {
		n := min(len(streams), corepb.MaxAdvanceStreams)
		if _, err := w.core().AdvanceStreams(ctx, &corepb.AdvanceStreamsRequest{Streams: streams[:n]}, w.cfg.Shard.ID); err != nil {
			return fmt.Errorf("advance streams: %w", err)
		}
		streams = streams[n:]
	}
	return nil
}

// indexerShards lists the Indexer shards.
func (w *IngesterWorker) indexerShards() ([]topology.Shard, error) {
	layout := w.cfg.IndexerLayout
	if layout == nil {
		layout = topology.Sole(w.cfg.Indexer.ListShards, topology.IndexerApp)
	}
	shards, err := layout.Shards()
	if err != nil {
		return nil, fmt.Errorf("list indexer shards: %w", err)
	}
	if len(shards) == 0 {
		return nil, errors.New("the indexer layout lists no shards")
	}
	return shards, nil
}

// maxIndexedStreams bounds what the worker remembers of the streams it has told the Indexer about: past it the memory is dropped, and the
// streams are defined again with their next chunks, which the Indexer takes as it takes them the first time.
const maxIndexedStreams = 4_000_000

// addUnits sends a request to the Indexer. The Indexer adds up what an update writes before it writes it (corepb.Budget), because the bitmaps of the
// postings that new streams are added to are as large as the unit makes them, and a request that is more than a transaction of the store takes is
// answered with the reason too_big, changing nothing: addUnits sends it in two parts, and each of them in two if it is too big too.
func (w *IngesterWorker) addUnits(ctx context.Context, req *corepb.AddUnitsRequest, shard string) error {
	_, err := w.cfg.Indexer.AddUnits(ctx, req, shard)
	var appErr *mrpc.Error
	if err == nil || !errors.As(err, &appErr) || errorContext(appErr, "reason") != corepb.ReasonTooBig {
		return err
	}
	a, b, ok := splitUnits(req)
	if !ok {
		return fmt.Errorf("one stream or one chunk of a unit is more than an update of the Indexer takes: %w", err)
	}
	if err := w.addUnits(ctx, a, shard); err != nil {
		return err
	}
	return w.addUnits(ctx, b, shard)
}

// splitUnits cuts a request in two parts that, sent in order, do what it does: the units in halves, and a single unit batch into its streams and
// its chunks, or the streams or the chunks of it in halves. It says false for a request that has one stream or one chunk in it and cannot be cut.
func splitUnits(req *corepb.AddUnitsRequest) (a, b *corepb.AddUnitsRequest, ok bool) {
	if n := len(req.Units); n > 1 {
		return &corepb.AddUnitsRequest{Units: req.Units[:n/2]}, &corepb.AddUnitsRequest{Units: req.Units[n/2:]}, true
	}
	if len(req.Units) == 0 {
		return nil, nil, false
	}
	u := req.Units[0]
	one := func(streams []*corepb.StreamDef, chunks []*corepb.StreamChunks) *corepb.AddUnitsRequest {
		return &corepb.AddUnitsRequest{Units: []*corepb.UnitBatch{{Unit: u.Unit, Streams: streams, Chunks: chunks}}}
	}
	switch {
	case len(u.Streams) > 0 && len(u.Chunks) > 0:
		return one(u.Streams, nil), one(nil, u.Chunks), true
	case len(u.Streams) > 1:
		h := len(u.Streams) / 2
		return one(u.Streams[:h], nil), one(u.Streams[h:], nil), true
	case len(u.Chunks) > 1:
		h := len(u.Chunks) / 2
		return one(nil, u.Chunks[:h]), one(nil, u.Chunks[h:]), true
	case len(u.Chunks) == 1 && len(u.Chunks[0].Chunks) > 1:
		c := u.Chunks[0]
		h := len(c.Chunks) / 2
		return one(nil, []*corepb.StreamChunks{{Id: c.Id, Chunks: c.Chunks[:h]}}), one(nil, []*corepb.StreamChunks{{Id: c.Id, Chunks: c.Chunks[h:]}}), true
	}
	return nil, nil, false
}

// maxUnitsRequestBytes bounds a request to the Indexer, which is one update of one shard (about 1 MiB at the most).
const maxUnitsRequestBytes = 512 << 10

// register tells the Indexer about the chunks that are in the object store, and the streams they belong to that the Indexer may not know: one
// AddUnits for every Indexer shard that holds a unit of the flush (or several, if they would be too large), not a request or two for each unit.
// A stream that this worker has told the Indexer about is not defined again. Every step is idempotent. If the Indexer says a stream is unknown
// (it was told once, and has lost it) the memory is dropped and the flush goes through again with every stream defined.
func (w *IngesterWorker) register(ctx context.Context, units map[unit][]flushedStream) error {
	err := w.registerOnce(ctx, units)
	var appErr *mrpc.Error
	if errors.As(err, &appErr) && errorContext(appErr, "reason") == "unknown_stream" {
		w.indexed, w.indexedSize = nil, 0
		err = w.registerOnce(ctx, units)
	}
	return err
}

// errorContext is the value an application error carries under a key.
func errorContext(e *mrpc.Error, key string) string {
	for _, c := range e.Context {
		if c.Key == key {
			return c.Value
		}
	}
	return ""
}

func (w *IngesterWorker) registerOnce(ctx context.Context, units map[unit][]flushedStream) error {
	shards, err := w.indexerShards()
	if err != nil {
		return err
	}
	order := make([]unit, 0, len(units))
	for u := range units {
		order = append(order, u)
	}
	sort.Slice(order, func(i, j int) bool {
		if order[i].tenant != order[j].tenant {
			return order[i].tenant < order[j].tenant
		}
		return order[i].window < order[j].window
	})

	// A request is one update of a shard: it holds at most MaxUnitItems streams and chunks and about maxUnitsRequestBytes. The units of a shard go
	// into it until it is full; a unit that is too big for what is left goes on in the next one (the core takes a unit twice, in order).
	type pending struct {
		req   *corepb.AddUnitsRequest
		bytes int
		items int
		cur   *corepb.UnitBatch // the batch of the unit being added, in req
		curU  unit
		told  map[unit][]uint64 // the streams that this request defines
	}
	byShard := map[string]*pending{}
	var shardOrder []string
	newPending := func() *pending { return &pending{req: &corepb.AddUnitsRequest{}, told: map[unit][]uint64{}} }
	send := func(shard string, p *pending) error {
		if len(p.req.Units) == 0 {
			return nil
		}
		if err := w.addUnits(ctx, p.req, shard); err != nil {
			return err
		}
		for u, ids64 := range p.told {
			m := w.indexed[u]
			if m == nil {
				if w.indexed == nil {
					w.indexed = map[unit]map[uint64]struct{}{}
				}
				m = map[uint64]struct{}{}
				w.indexed[u] = m
			}
			for _, id := range ids64 {
				if _, ok := m[id]; !ok {
					m[id] = struct{}{}
					w.indexedSize++
				}
			}
		}
		return nil
	}
	// room makes a place in the shard's request for a part of a unit that has items and size, sending the request first if it is full
	room := func(shard string, u unit, key uint32, items, size int) (*pending, error) {
		p := byShard[shard]
		if p == nil {
			p = newPending()
			byShard[shard] = p
			shardOrder = append(shardOrder, shard)
		}
		if p.items > 0 && (p.items+items > corepb.MaxUnitItems || p.bytes+size > maxUnitsRequestBytes) {
			if err := send(shard, p); err != nil {
				return nil, err
			}
			p = newPending()
			byShard[shard] = p
		}
		if p.cur == nil || p.curU != u {
			p.cur = &corepb.UnitBatch{Unit: &corepb.UnitRef{Tenant: u.tenant, Window: u.window, Bucket: 0, Key: key}}
			p.curU = u
			p.req.Units = append(p.req.Units, p.cur)
			p.bytes += len(u.tenant) + 48
		}
		p.items += items
		p.bytes += size
		return p, nil
	}
	for _, u := range order {
		key := sharding.ByUnit(u.tenant, u.window, 0)
		sh, ok := topology.Find(shards, key)
		if !ok {
			return fmt.Errorf("no shard of the Indexer holds the unit of %q, window %d", u.tenant, u.window)
		}
		known := w.indexed[u]
		seen := map[uint64]bool{}
		for _, fs := range units[u] {
			if _, ok := known[fs.id]; !ok && !seen[fs.id] {
				seen[fs.id] = true
				p, err := room(sh.ID, u, uint32(key), 1, len(fs.labels)+16)
				if err != nil {
					return err
				}
				p.cur.Streams = append(p.cur.Streams, &corepb.StreamDef{Id: fs.id, Labels: fs.labels})
				p.told[u] = append(p.told[u], fs.id)
			}
			// at most half of MaxUnitItems chunks of a stream in a request: a stream's chunks go in several requests if it has more
			for rest := fs.chunks; len(rest) > 0; {
				n := min(len(rest), corepb.MaxUnitItems/2)
				p, err := room(sh.ID, u, uint32(key), n, 24+40*n)
				if err != nil {
					return err
				}
				p.cur.Chunks = append(p.cur.Chunks, &corepb.StreamChunks{Id: fs.id, Chunks: rest[:n]})
				rest = rest[n:]
			}
		}
	}
	for _, id := range shardOrder {
		if err := send(id, byShard[id]); err != nil {
			return err
		}
	}
	if w.indexedSize > maxIndexedStreams {
		w.indexed, w.indexedSize = nil, 0
	}
	return nil
}

// finalizeStep is how many slices one FinalizeThrough call finalizes: the most the core finalizes in a call (an update is one transaction
// of the store), so a large backlog is a number of calls and each of them finalizes all the slices it names.
const finalizeStep = corepb.MaxFinalized

// finalizeThrough tells the core how far the slices are flushed: every slice up to the highest sequence number such that all
// the slices up to it are downloaded by this replica, and no stream has a line from them that was not flushed (a run that is open or
// closed and not flushed has one). A slice therefore waits for the stream that has held lines of it the longest, and the core, which
// holds no stream, needs one number. The runs that are counted as flushed have their progress in the core already (flushRuns), so
// a replica that starts from the slices left finds where each stream stands.
func (w *IngesterWorker) finalizeThrough(ctx context.Context, st *localstore.Store) error {
	// The prefix of the listed slices that this replica holds. A slice enters the held ones after all its lines are in the store,
	// and the sync runs at the same time as this, so the held slices have to be read before the store: whatever the store says
	// next about runs that are not flushed includes the runs of every slice in the prefix. The other way round, a slice that was
	// downloaded in between would look like one with nothing unflushed, and it would be finalized with its lines not flushed. (The
	// download seeds a stream and appends its lines before the slice is counted held, so the runs of the held slices are in the store.)
	w.mu.RLock()
	held := make([]uint64, w.nHeld)
	for i := range held {
		held[i] = w.listed[i].seq
	}
	w.mu.RUnlock()
	// ... and below the first record of the oldest run that is not flushed
	var limit uint64
	if len(held) > 0 {
		limit = st.FinalizableThrough(held[len(held)-1])
	}
	var due []uint64
	for _, seq := range held {
		if seq > limit {
			break
		}
		if seq > w.finalized {
			due = append(due, seq)
		}
	}
	deleted := int32(0)
	for len(due) > 0 {
		step := min(len(due), finalizeStep)
		reach := due[step-1]
		r, err := w.core().FinalizeThrough(ctx, &corepb.FinalizeThroughRequest{Seq: reach}, w.cfg.Shard.ID)
		if err != nil {
			return fmt.Errorf("finalize slices: %w", err)
		}
		w.finalized = reach
		due = due[step:]
		deleted = r.RowsDeleted
	}
	// A call deletes at most MaxRowsDeleted of the progress rows that the prefix has reached, a transaction of the store being what it is:
	// a shard that was behind has more rows than that when it catches up, and the same seq deletes the next ones.
	for deleted >= corepb.MaxRowsDeleted {
		r, err := w.core().FinalizeThrough(ctx, &corepb.FinalizeThroughRequest{Seq: w.finalized}, w.cfg.Shard.ID)
		if err != nil {
			return fmt.Errorf("delete the progress rows of the finalized slices: %w", err)
		}
		deleted = r.RowsDeleted
	}
	return nil
}

// GCOnce asks the core to purge the finalized slices that are older than the retain period. A call purges at most MaxPurged (a transaction
// of the store takes no more), so it asks again while the answer is that many: a shard that was behind has a flush's worth to purge.
func (w *IngesterWorker) GCOnce(ctx context.Context) error {
	for {
		r, err := w.core().RunGC(ctx, &corepb.RunGCRequest{RetainNanos: int64(w.cfg.LocalRetain)}, w.cfg.Shard.ID)
		if err != nil {
			return err
		}
		if r.PurgedSlices < corepb.MaxPurged {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}
