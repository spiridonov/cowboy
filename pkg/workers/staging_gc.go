package workers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/objstore"
	"github.com/spiridonov/cowboy/pkg/topology"
)

// StagingGCConfig configures the staging object collector.
type StagingGCConfig struct {
	Staging coreapis.StagingServiceClientApi
	// StagingLayout lists the StagingService shards (DESIGN.md 5.4). The collector asks it at the start of every pass and visits
	// every shard. It is required.
	StagingLayout topology.Layout
	Bucket        objstore.Bucket

	Interval time.Duration
	// PageSize is how many objects one request lists, and one DropObjects drops.
	PageSize int
	// DeleteBatch is how many objects one request to the object store deletes, when the bucket can delete in batches
	// (objstore.BatchDeleter, like S3's DeleteObjects); a page is cut into requests of this many, which go out together, so the
	// default of 100 makes ten requests of a page of 1000. It is at most objstore.MaxDeleteBatch. A bucket that cannot is asked for one
	// object at a time.
	DeleteBatch int
	// Concurrency is how many requests to the object store the collector has in flight at once, all shards together: a request is a
	// batch, or one object for a bucket that cannot batch. The default is 16.
	Concurrency int

	Now    func() time.Time
	Logger *slog.Logger
}

// defaultDeleteBatch is the default of StagingGCConfig.DeleteBatch.
const defaultDeleteBatch = 100

func (c *StagingGCConfig) defaults() {
	if c.Interval == 0 {
		c.Interval = 5 * time.Second
	}
	if c.PageSize <= 0 {
		c.PageSize = 1000
	}
	c.PageSize = min(c.PageSize, corepb.MaxDropObjects) // one DropObjects is one update of the shard
	if c.DeleteBatch <= 0 {
		c.DeleteBatch = defaultDeleteBatch
	}
	c.DeleteBatch = min(c.DeleteBatch, objstore.MaxDeleteBatch)
	if c.Concurrency <= 0 {
		c.Concurrency = 16
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

// StagingGC deletes the staging objects that the StagingService says are completely flushed.
// The StagingService decides that on its own, from the marks the Ingester shards report: it
// does not need to know how many Ingester shards there are, and neither does the collector.
// The collector is the stateless worker of DESIGN.md 5.10: for each StagingService shard of
// the layout it lists the deletable objects, deletes them from the object store, and only then
// drops the records from that shard, so a crash in between leaves a record of an object that is
// gone, which the next pass deletes again (deleting a missing object is not an error).
//
// The deletes are what takes the time, so they run in parallel: the shards are collected at once, and the page of a shard is cut into
// batches (DeleteBatch objects to a request, when the bucket can) that go out together; Concurrency bounds the requests in flight,
// all shards together. A request is the unit of parallelism, so a page that is one request has one in flight on its shard; the default
// batch cuts a page into ten. A shard lists its next page after it has dropped the last.
type StagingGC struct {
	cfg StagingGCConfig
	// batcher is the bucket as a BatchDeleter, or nil if it cannot delete in batches.
	batcher objstore.BatchDeleter
	// sem holds a slot for each request in flight to the object store.
	sem chan struct{}

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewStagingGC returns a collector. Call GCOnce or Start.
func NewStagingGC(cfg StagingGCConfig) *StagingGC {
	cfg.defaults()
	g := &StagingGC{cfg: cfg, sem: make(chan struct{}, cfg.Concurrency)}
	g.batcher, _ = cfg.Bucket.(objstore.BatchDeleter)
	return g
}

// GCOnce runs one pass over the deletable objects of every StagingService shard of the layout, the shards at once. It
// returns how many objects it deleted and dropped. An object that cannot be deleted stays
// registered and is tried again by the next pass; it does not hold up the others. A shard that
// fails does not stop the others either: the errors of the pass (for each shard, in the order of the layout, the first
// failed delete, or the failed call that ended the shard) are joined and returned after it.
func (g *StagingGC) GCOnce(ctx context.Context) (int, error) {
	if g.cfg.StagingLayout == nil {
		return 0, errors.New("staging gc: StagingLayout is required")
	}
	shards, err := g.cfg.StagingLayout.Shards()
	if err != nil {
		return 0, fmt.Errorf("list staging shards: %w", err)
	}
	if len(shards) == 0 {
		return 0, errors.New("staging gc: the staging layout lists no shards")
	}
	type result struct {
		n   int
		err error
	}
	results := make([]result, len(shards))
	var wg sync.WaitGroup
	for i, sh := range shards {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i].n, results[i].err = g.gcShard(ctx, sh.ID)
		}()
	}
	wg.Wait()
	deleted := 0
	var errs []error
	for i, r := range results {
		deleted += r.n
		if r.err != nil {
			errs = append(errs, fmt.Errorf("staging shard %s: %w", shards[i].ID, r.err))
		}
	}
	return deleted, errors.Join(errs...)
}

// gcShard collects the deletable objects of one StagingService shard, page by page. It returns how many it dropped, and the first
// object (in the order of paths) that could not be deleted, after the pass, or the call that failed.
func (g *StagingGC) gcShard(ctx context.Context, shardID string) (int, error) {
	deleted := 0
	var first error
	after := ""
	for {
		lr, err := g.cfg.Staging.ListDeletableObjects(ctx, &corepb.ListDeletableObjectsRequest{After: after, Limit: int32(g.cfg.PageSize)}, shardID)
		if err != nil {
			return deleted, err
		}
		errs := g.deleteAll(ctx, lr.Paths)
		var done []string
		for i, path := range lr.Paths {
			after = path
			if errs[i] != nil {
				if first == nil {
					first = fmt.Errorf("delete %s: %w", path, errs[i])
				}
				continue
			}
			done = append(done, path)
		}
		if len(done) > 0 {
			dr, err := g.cfg.Staging.DropObjects(ctx, &corepb.DropObjectsRequest{Paths: done}, shardID)
			if err != nil {
				return deleted, err
			}
			deleted += int(dr.Dropped)
		}
		if len(lr.Paths) < g.cfg.PageSize {
			return deleted, first
		}
	}
}

// deleteAll deletes the objects at the paths from the object store and says, for each, why it could not: the requests, batches of
// DeleteBatch paths or single objects, go out together, as many at a time as the collector has slots for, and it returns when all
// are answered.
func (g *StagingGC) deleteAll(ctx context.Context, paths []string) []error {
	errs := make([]error, len(paths))
	step := 1
	if g.batcher != nil {
		step = g.cfg.DeleteBatch
	}
	var wg sync.WaitGroup
	defer wg.Wait()
	for lo := 0; lo < len(paths); lo += step {
		hi := min(lo+step, len(paths))
		select {
		case g.sem <- struct{}{}:
		case <-ctx.Done():
			for i := lo; i < len(paths); i++ {
				errs[i] = ctx.Err()
			}
			return errs
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-g.sem }()
			g.request(ctx, paths[lo:hi], errs[lo:hi])
		}()
	}
	return errs
}

// request is one request to the object store: a DeleteMany of the paths, or the Delete of the one path of a bucket that cannot batch.
// It leaves in errs, which is as long as paths, the reason each could not be deleted.
func (g *StagingGC) request(ctx context.Context, paths []string, errs []error) {
	if g.batcher == nil {
		errs[0] = g.cfg.Bucket.Delete(ctx, paths[0])
		return
	}
	got := g.batcher.DeleteMany(ctx, paths)
	if len(got) != len(paths) {
		err := fmt.Errorf("the bucket answered %d of the %d keys of a batch delete", len(got), len(paths))
		for i := range errs {
			errs[i] = err
		}
		return
	}
	copy(errs, got)
}

// Start runs GCOnce every Interval until Stop.
func (g *StagingGC) Start(ctx context.Context) {
	ctx, g.cancel = context.WithCancel(ctx)
	g.wg.Add(1)
	go func() {
		defer g.wg.Done()
		t := time.NewTicker(g.cfg.Interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if _, err := g.GCOnce(ctx); err != nil && ctx.Err() == nil {
					g.cfg.Logger.Warn("staging gc failed", "error", err)
				}
			}
		}
	}()
}

// Stop stops the loop and waits for it.
func (g *StagingGC) Stop() {
	if g.cancel != nil {
		g.cancel()
	}
	g.wg.Wait()
}
