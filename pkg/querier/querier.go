// Package querier answers log queries. It reads the ingesters first and the
// Indexer second. That order is what makes a concurrent flush safe: the Indexer
// registers a flush's chunks before the ingester may drop its slices, so data missing
// from the first read is already registered by the time the second one runs. Data in
// both is removed when the results are merged.
package querier

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/objstore"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// Config configures a Querier.
type Config struct {
	// Recent is the source of unflushed data: the Ingesters (NewRecent).
	Recent  Recent
	Indexer coreapis.IndexerClientApi
	Bucket  objstore.Bucket
	// MaxWindows bounds the time range of a query, in 12 h windows.
	MaxWindows int
	// Concurrency bounds parallel chunk reads.
	Concurrency int
}

// Querier runs queries.
type Querier struct{ cfg Config }

// New returns a Querier.
func New(cfg Config) *Querier {
	if cfg.MaxWindows == 0 {
		cfg.MaxWindows = 400
	}
	if cfg.Concurrency == 0 {
		cfg.Concurrency = 8
	}
	return &Querier{cfg: cfg}
}

// Query is a log query over [Start, End) in Unix nanoseconds.
type Query struct {
	Tenant   string
	Matchers []*corepb.Matcher
	Filters  []LineFilter
	Start    int64
	End      int64
	Limit    int
	Backward bool // newest first
}

// Stream is the result for one label set.
type Stream struct {
	Labels  string
	Entries []chunk.Entry
}

// Select runs the query.
func (q *Querier) Select(ctx context.Context, qu Query) ([]Stream, error) {
	if qu.Tenant == "" {
		return nil, fmt.Errorf("tenant is required")
	}
	if qu.End <= qu.Start {
		return nil, fmt.Errorf("end must be after start")
	}
	if qu.Limit <= 0 {
		qu.Limit = 100
	}
	firstWin, lastWin := ids.WindowOfNanos(qu.Start), ids.WindowOfNanos(qu.End-1)
	if lastWin-firstWin+1 > int64(q.cfg.MaxWindows) {
		return nil, fmt.Errorf("query covers %d windows of %v; the limit is %d", lastWin-firstWin+1, ids.WindowSize, q.cfg.MaxWindows)
	}

	acc := map[string][]chunk.Entry{}

	// 1. ingesters first
	res, err := q.cfg.Recent.Query(ctx, qu.Tenant, qu.Matchers, qu.Start, qu.End)
	if err != nil {
		return nil, fmt.Errorf("recent data: %w", err)
	}
	for _, s := range res {
		acc[s.Labels] = append(acc[s.Labels], s.Entries...)
	}

	// 2. then the Indexer and the chunks it names
	for w := firstWin; w <= lastWin; w++ {
		unit := &corepb.UnitRef{Tenant: qu.Tenant, Window: w, Bucket: 0, Key: uint32(sharding.ByUnit(qu.Tenant, w, 0))}
		var cursor []byte
		for {
			// the Indexer's range is closed on both ends and ours is open at the end
			sr, err := q.cfg.Indexer.SelectChunks(ctx, &corepb.SelectChunksRequest{Unit: unit, Matchers: qu.Matchers, StartNs: qu.Start, EndNs: qu.End - 1, Cursor: cursor})
			if err != nil {
				return nil, fmt.Errorf("index window %d: %w", w, err)
			}
			if err := q.readChunks(ctx, qu, sr.Streams, acc); err != nil {
				return nil, err
			}
			if len(sr.NextCursor) == 0 {
				break
			}
			cursor = sr.NextCursor
		}
	}

	return finish(acc, qu), nil
}

// readChunks reads the chunks the Indexer named, a few at a time, and adds their lines to the result of their stream.
// A chunk that does not match its reference (size or checksum) fails the query: it is not silently skipped.
func (q *Querier) readChunks(ctx context.Context, qu Query, streams []*corepb.SelectedStream, acc map[string][]chunk.Entry) error {
	type task struct {
		labels string
		id     ids.StreamID
		ref    *corepb.ChunkRef
	}
	var tasks []task
	for _, st := range streams {
		for _, ref := range st.Chunks {
			tasks = append(tasks, task{st.Labels, ids.StreamID(st.Id), ref})
		}
	}
	if len(tasks) == 0 {
		return nil
	}
	parts := make([][]chunk.Entry, len(tasks))
	errs := make([]error, len(tasks))
	sem := make(chan struct{}, q.cfg.Concurrency)
	var wg sync.WaitGroup
	for i, t := range tasks {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, t task) {
			defer wg.Done()
			defer func() { <-sem }()
			key := chunk.Key(qu.Tenant, t.id, t.ref)
			data, err := q.cfg.Bucket.Get(ctx, key)
			if err != nil {
				errs[i] = fmt.Errorf("chunk %s: %w", key, err)
				return
			}
			if err := chunk.Verify(data, t.ref); err != nil {
				errs[i] = fmt.Errorf("chunk %s: %w", key, err)
				return
			}
			if parts[i], err = chunk.Read(ctx, data, qu.Start, qu.End); err != nil {
				errs[i] = fmt.Errorf("chunk %s: %w", key, err)
			}
		}(i, t)
	}
	wg.Wait()
	for i, t := range tasks {
		if errs[i] != nil {
			return errs[i]
		}
		acc[t.labels] = append(acc[t.labels], parts[i]...)
	}
	return nil
}

// finish deduplicates, filters, orders and limits.
func finish(acc map[string][]chunk.Entry, qu Query) []Stream {
	type row struct {
		labels string
		e      chunk.Entry
	}
	var rows []row
	for labels, es := range acc {
		for _, e := range chunk.SortDedup(es) {
			keep := true
			for _, f := range qu.Filters {
				if !f.Keep(e.Line, e.Meta) {
					keep = false
					break
				}
			}
			if keep {
				rows = append(rows, row{labels, e})
			}
		}
	}
	sort.SliceStable(rows, func(i, j int) bool {
		if rows[i].e.Ts != rows[j].e.Ts {
			if qu.Backward {
				return rows[i].e.Ts > rows[j].e.Ts
			}
			return rows[i].e.Ts < rows[j].e.Ts
		}
		return rows[i].labels < rows[j].labels
	})
	if len(rows) > qu.Limit {
		rows = rows[:qu.Limit]
	}
	pos := map[string]int{} // labels -> index in out; indexes stay valid when out grows
	var out []Stream
	for _, r := range rows {
		i, ok := pos[r.labels]
		if !ok {
			i = len(out)
			pos[r.labels] = i
			out = append(out, Stream{Labels: r.labels})
		}
		out[i].Entries = append(out[i].Entries, r.e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Labels < out[j].Labels })
	return out
}
