package lokiquery

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/topology"
	"github.com/spiridonov/cowboy/pkg/workers"
)

// RecentSource is a source of the lines that are not in chunks yet: the Ingesters.
type RecentSource interface {
	// Query returns the lines of the streams that match, in [startNs, endNs), every page of every shard. A stream is asked for only if its ID is in
	// [minID, maxID]; both zero means every stream.
	Query(ctx context.Context, tenant string, ms []*corepb.Matcher, startNs, endNs int64, minID, maxID uint64) ([]workers.StreamResult, error)
}

// ingesterRecent reads the unflushed lines from the Ingesters. Every replica of a shard keeps its own copy of the lines the shard
// downloaded, so a recent read goes to one replica of each shard, whichever the Monstera client picks (a follower included), and
// asks it for pages until it has them all (DESIGN.md, 5.5). A replica answers with what it has: the replicas are eventually
// consistent. The shards are those the client lists, as the GC workers do.
type ingesterRecent struct {
	ing    coreapis.IngesterClientApi
	layout topology.Layout
}

// NewRecent returns the recent-read source that asks every Ingester shard of the layout.
func NewRecent(ing coreapis.IngesterClientApi, layout topology.Layout) RecentSource {
	return &ingesterRecent{ing: ing, layout: layout}
}

// Query asks every shard, in parallel, for the lines that match. A shard that cannot answer fails the read: a result that is
// silently missing a shard's recent lines would look complete.
func (r *ingesterRecent) Query(ctx context.Context, tenant string, ms []*corepb.Matcher, startNs, endNs int64, minID, maxID uint64) ([]workers.StreamResult, error) {
	shards, err := r.layout.Shards()
	if err != nil {
		return nil, fmt.Errorf("ingester layout: %w", err)
	}
	results := make([][]workers.StreamResult, len(shards))
	errs := make([]error, len(shards))
	var wg sync.WaitGroup
	for i, sh := range shards {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = r.queryShard(ctx, sh.ID, tenant, ms, startNs, endNs, minID, maxID)
		}()
	}
	wg.Wait()
	var out []workers.StreamResult
	for i, sh := range shards {
		if errs[i] != nil {
			return nil, fmt.Errorf("ingester shard %s: %w", sh.ID, errs[i])
		}
		out = append(out, results[i]...)
	}
	return out, nil
}

// queryShard reads every page of one shard and joins the pages of a stream.
func (r *ingesterRecent) queryShard(ctx context.Context, shardID, tenant string, ms []*corepb.Matcher, startNs, endNs int64, minID, maxID uint64) ([]workers.StreamResult, error) {
	byID := map[uint64]*workers.StreamResult{}
	var order []uint64
	req := &corepb.QueryRecentRequest{Tenant: tenant, Matchers: ms, StartNs: startNs, EndNs: endNs, MinId: minID, MaxId: maxID}
	for {
		resp, err := r.ing.QueryRecent(ctx, req, shardID)
		if err != nil {
			return nil, err
		}
		for _, rs := range resp.Streams {
			sr := byID[rs.Id]
			if sr == nil {
				sr = &workers.StreamResult{Labels: rs.Labels, ID: ids.StreamID(rs.Id)}
				byID[rs.Id] = sr
				order = append(order, rs.Id)
			}
			for _, e := range rs.Entries {
				sr.Entries = append(sr.Entries, chunk.Entry{Ts: e.Ts, Line: e.Line, Meta: string(e.Meta)})
			}
		}
		if len(resp.NextCursor) == 0 {
			break
		}
		req.Cursor = resp.NextCursor
	}
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })
	out := make([]workers.StreamResult, len(order))
	for i, id := range order {
		out[i] = *byID[id]
	}
	return out, nil
}
