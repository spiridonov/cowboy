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
	"github.com/spiridonov/cowboy/pkg/topology"
)

// IdServiceGCConfig configures the stream evictor.
type IdServiceGCConfig struct {
	IdService coreapis.IdServiceClientApi
	// IdLayout lists the shards of the IdService, which the evictor walks: an eviction works over every partition of the shard it is
	// addressed to (DESIGN.md 5.3). Nil means the IdService has one shard, which it lists (topology.Sole).
	IdLayout topology.Layout

	// ActiveAfter is how long a stream may go unseen and still count against its tenant's
	// stream limit. After that the stream is demoted: it stays stored, with its ID and labels,
	// and counts again when it comes back and the tenant has room. Zero means 2 hours.
	ActiveAfter time.Duration
	// EvictAfter is how long a stream may go unseen before it is dropped and its ID forgotten.
	// It must exceed the longest time data can sit unflushed plus the Distributor's touch
	// granularity, because a flush needs the labels of every stream in it (DESIGN.md
	// 5.3). Zero means 2 days.
	EvictAfter time.Duration
	Interval   time.Duration
	// PageSize is how many streams one call may evict, and demote: at most corepb.MaxEvictLimit, which a call of the core cannot do more than (an
	// update is one transaction of the store). The evictor asks again while the core says there is more.
	PageSize int

	Logger *slog.Logger
}

func (c *IdServiceGCConfig) defaults() {
	if c.ActiveAfter == 0 {
		c.ActiveAfter = 2 * time.Hour
	}
	if c.EvictAfter == 0 {
		c.EvictAfter = 48 * time.Hour
	}
	if c.Interval == 0 {
		c.Interval = time.Minute
	}
	if c.PageSize <= 0 || c.PageSize > corepb.MaxEvictLimit {
		c.PageSize = corepb.MaxEvictLimit
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

// IdServiceGC keeps the IdService's streams in two states over time: it demotes streams that
// were not seen for ActiveAfter (they stop counting against the tenant's limit) and evicts
// streams that were not seen for EvictAfter (their ID and labels are forgotten).
type IdServiceGC struct {
	cfg IdServiceGCConfig

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewIdServiceGC returns an evictor. Call GCOnce or Start.
func NewIdServiceGC(cfg IdServiceGCConfig) *IdServiceGC {
	cfg.defaults()
	if cfg.IdLayout == nil && cfg.IdService != nil {
		cfg.IdLayout = topology.Sole(cfg.IdService.ListShards, topology.IdServiceApp)
	}
	return &IdServiceGC{cfg: cfg}
}

// GCOnce demotes and evicts what is due and returns how many streams it evicted.
func (g *IdServiceGC) GCOnce(ctx context.Context) (int, error) {
	evicted, _, err := g.GCOnceStats(ctx)
	return evicted, err
}

// GCOnceStats is GCOnce that also says how many streams it demoted. It collects every shard of the IdService, the shards at once, and joins
// the errors of the ones that failed in the order of the layout: a shard that cannot be reached does not hold up the others.
func (g *IdServiceGC) GCOnceStats(ctx context.Context) (evicted, demoted int, err error) {
	shards, err := g.cfg.IdLayout.Shards()
	if err != nil {
		return 0, 0, fmt.Errorf("id service layout: %w", err)
	}
	type result struct {
		evicted, demoted int
		err              error
	}
	results := make([]result, len(shards))
	var wg sync.WaitGroup
	for i, sh := range shards {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i].evicted, results[i].demoted, results[i].err = g.gcShard(ctx, sh.ID)
		}()
	}
	wg.Wait()
	var errs []error
	for i, r := range results {
		evicted += r.evicted
		demoted += r.demoted
		if r.err != nil {
			errs = append(errs, fmt.Errorf("id service shard %s: %w", shards[i].ID, r.err))
		}
	}
	return evicted, demoted, errors.Join(errs...)
}

// gcShard evicts and demotes on one shard until it has nothing more that is due.
func (g *IdServiceGC) gcShard(ctx context.Context, shardID string) (evicted, demoted int, err error) {
	for ctx.Err() == nil {
		r, err := g.cfg.IdService.EvictStreams(ctx, &corepb.EvictStreamsRequest{
			EvictAfterNanos: int64(g.cfg.EvictAfter), ActiveAfterNanos: int64(g.cfg.ActiveAfter), Limit: int32(g.cfg.PageSize),
		}, shardID)
		if err != nil {
			return evicted, demoted, fmt.Errorf("evict: %w", err)
		}
		evicted += int(r.Evicted)
		demoted += int(r.Demoted)
		if !r.More {
			return evicted, demoted, nil
		}
	}
	return evicted, demoted, ctx.Err()
}

// Start runs GCOnce every Interval until Stop.
func (g *IdServiceGC) Start(ctx context.Context) {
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
					g.cfg.Logger.Warn("id service gc failed", "error", err)
				}
			}
		}
	}()
}

// Stop stops the loop and waits for it.
func (g *IdServiceGC) Stop() {
	if g.cancel != nil {
		g.cancel()
	}
	g.wg.Wait()
}
