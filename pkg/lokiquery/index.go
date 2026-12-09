package lokiquery

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"golang.org/x/sync/errgroup"

	"github.com/grafana/loki/v3/pkg/logproto"
	"github.com/grafana/loki/v3/pkg/logql"
	"github.com/grafana/loki/v3/pkg/logql/syntax"
	"github.com/grafana/loki/v3/pkg/querier/astmapper"
	lokichunk "github.com/grafana/loki/v3/pkg/storage/chunk"
	"github.com/grafana/loki/v3/pkg/storage/stores/index/stats"
	lokisharding "github.com/grafana/loki/v3/pkg/storage/stores/shipper/indexshipper/tsdb/sharding"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// ErrNotSupported is what a request for something the Indexer cannot answer yet returns.
var ErrNotSupported = errors.New("lokiquery: not supported")

// windowParallelism is how many windows of 12 hours one query asks the Indexer about at once.
const windowParallelism = 4

// indexReader is Loki's index.Reader over the Cowboy Indexer: the chunk references of a query, the series, the label names and values, and
// the statistics that decide how a query is sharded. It is what Loki's TSDB index client is for Loki.
//
// A reference is made of what the Indexer holds for a chunk (DESIGN.md 5.6): the stream's ID is the fingerprint, which is what Loki's
// shards (ranges of fingerprints) are made of, and the time range is in milliseconds, which is all Loki's references carry (chunk.Millis).
type indexReader struct {
	idx    coreapis.IndexerClientApi
	labels *labelCache
}

// selected is a stream that has chunks in a range, with the chunks.
type selected struct {
	id     uint64
	lbs    labels.Labels
	chunks []*corepb.ChunkRef
}

// protoMatchers makes the Indexer's matchers of Loki's, and takes out of them what is not a matcher of a stream: the metric name that Loki's
// store adds to every query, the "match everything" matcher that Loki's index client adds when there is none, and the shard, which is a range of
// stream IDs that the reader applies itself.
func protoMatchers(ms []*labels.Matcher) ([]*corepb.Matcher, *logql.Shard, error) {
	var out []*corepb.Matcher
	var shard *logql.Shard
	for _, m := range ms {
		switch {
		case m.Name == model.MetricNameLabel, m.Name == "":
			continue
		case m.Name == astmapper.ShardLabel && m.Type == labels.MatchEqual:
			s, _, err := logql.ParseShard(m.Value)
			if err != nil {
				return nil, nil, err
			}
			shard = &s
			continue
		}
		var t corepb.MatchType
		switch m.Type {
		case labels.MatchEqual:
			t = corepb.MatchType_MATCH_TYPE_EQUAL
		case labels.MatchNotEqual:
			t = corepb.MatchType_MATCH_TYPE_NOT_EQUAL
		case labels.MatchRegexp:
			t = corepb.MatchType_MATCH_TYPE_REGEXP
		case labels.MatchNotRegexp:
			t = corepb.MatchType_MATCH_TYPE_NOT_REGEXP
		default:
			return nil, nil, fmt.Errorf("lokiquery: matcher type %v", m.Type)
		}
		out = append(out, &corepb.Matcher{Name: m.Name, Type: t, Value: m.Value})
	}
	if len(out) == 0 {
		// The Indexer wants a matcher: this one is what every stream has, a label it does not have (the same as the matcher of nothing that Loki's
		// own index client sends for a request that selects every series).
		out = append(out, &corepb.Matcher{Name: "__cowboy_all__", Type: corepb.MatchType_MATCH_TYPE_NOT_EQUAL, Value: "-"})
	}
	return out, shard, nil
}

// streams asks the Indexer for the streams that match and have chunks in [from, through] (both in milliseconds, both included), in the shard if
// there is one, with their chunks. The windows of the range are asked at once.
func (r *indexReader) streams(ctx context.Context, tenant string, from, through model.Time, ms []*labels.Matcher) ([]selected, error) {
	pms, shard, err := protoMatchers(ms)
	if err != nil {
		return nil, err
	}
	fromNs, throughNs := int64(from)*1e6, int64(through)*1e6
	minID, maxID := shardBounds(shard)
	first, last := ids.WindowOfNanos(fromNs), ids.WindowOfNanos(throughNs)
	if last < first {
		return nil, nil
	}
	parts := make([][]*corepb.SelectedStream, last-first+1)
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(windowParallelism)
	for w := first; w <= last; w++ {
		g.Go(func() error {
			unit := &corepb.UnitRef{Tenant: tenant, Window: w, Bucket: 0, Key: uint32(sharding.ByUnit(tenant, w, 0))}
			var cursor []byte
			for {
				sr, err := r.idx.SelectChunks(gctx, &corepb.SelectChunksRequest{Unit: unit, Matchers: pms, StartNs: fromNs, EndNs: throughNs, Cursor: cursor, MinId: minID, MaxId: maxID})
				if err != nil {
					return fmt.Errorf("index window %d: %w", w, err)
				}
				parts[w-first] = append(parts[w-first], sr.Streams...)
				if len(sr.NextCursor) == 0 {
					return nil
				}
				cursor = sr.NextCursor
			}
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	// a stream has its chunks in every window it lives in: the streams of the windows are joined by ID
	var out []selected
	at := map[uint64]int{}
	for _, part := range parts {
		for _, s := range part {
			if shard != nil && !shard.Match(model.Fingerprint(s.Id)) {
				continue
			}
			i, ok := at[s.Id]
			if !ok {
				lbs, ok := r.labels.get(tenant, s.Id)
				if !ok {
					var err error
					if lbs, err = syntax.ParseLabels(s.Labels); err != nil {
						return nil, fmt.Errorf("lokiquery: labels of stream %d: %w", s.Id, err)
					}
					// A shard of a hot stream (DESIGN.md 5.9) is a stream of its own for the Indexer, and for Loki's shards of a query, which are
					// ranges of IDs; for everything that reads its lines it is the stream, which has no label of the shard: the lines of the
					// stream that the Ingesters still hold have none, and the same lines in a chunk must be in the same stream, or a merge would
					// not know them for the same.
					lbs = withoutShardLabel(lbs)
					r.labels.put(tenant, s.Id, lbs)
				}
				i = len(out)
				at[s.Id] = i
				out = append(out, selected{id: s.Id, lbs: lbs})
			}
			out[i].chunks = append(out[i].chunks, s.Chunks...)
		}
	}
	slices.SortFunc(out, func(a, b selected) int { return labels.Compare(a.lbs, b.lbs) })
	return out, nil
}

// shardBounds is the range of stream IDs of a shard of Loki's query frontend, as the Indexer and the Ingesters take it: both zero for no shard.
// Loki's shards are ranges of fingerprints, which for Cowboy are stream IDs, hashes of the labels, so the ranges hold about the same number of
// streams.
func shardBounds(shard *logql.Shard) (minID, maxID uint64) {
	if shard == nil {
		return 0, 0
	}
	lo, hi := shard.GetFromThrough()
	return uint64(lo), uint64(hi)
}

func (r *indexReader) GetChunkRefs(ctx context.Context, userID string, from, through model.Time, predicate lokichunk.Predicate) ([]logproto.ChunkRef, error) {
	ss, err := r.streams(ctx, userID, from, through, predicate.Matchers)
	if err != nil {
		return nil, err
	}
	var refs []logproto.ChunkRef
	for _, s := range ss {
		for _, c := range s.chunks {
			fromMs, throughMs := chunk.Millis(c.From, c.Through)
			refs = append(refs, logproto.ChunkRef{Fingerprint: s.id, UserID: userID, From: model.Time(fromMs), Through: model.Time(throughMs), Checksum: c.Checksum})
		}
	}
	return refs, nil
}

// withoutShardLabel is the labels of the stream that a shard of a hot stream is a part of.
func withoutShardLabel(l labels.Labels) labels.Labels {
	if !l.Has(ids.StreamShardLabel) {
		return l
	}
	return labels.NewBuilder(l).Del(ids.StreamShardLabel).Labels()
}

func (r *indexReader) GetSeries(ctx context.Context, userID string, from, through model.Time, matchers ...*labels.Matcher) ([]labels.Labels, error) {
	ss, err := r.streams(ctx, userID, from, through, matchers)
	if err != nil {
		return nil, err
	}
	// the shards of a stream are one series
	out := make([]labels.Labels, 0, len(ss))
	for i, s := range ss {
		if i > 0 && labels.Equal(s.lbs, ss[i-1].lbs) {
			continue // the streams are in order of their labels
		}
		out = append(out, s.lbs)
	}
	return out, nil
}

func (r *indexReader) LabelNamesForMetricName(ctx context.Context, userID string, from, through model.Time, _ string, matchers ...*labels.Matcher) ([]string, error) {
	series, err := r.GetSeries(ctx, userID, from, through, matchers...)
	if err != nil {
		return nil, err
	}
	seen := map[string]struct{}{}
	for _, s := range series {
		s.Range(func(l labels.Label) { seen[l.Name] = struct{}{} })
	}
	return sortedKeys(seen), nil
}

func (r *indexReader) LabelValuesForMetricName(ctx context.Context, userID string, from, through model.Time, _ string, labelName string, matchers ...*labels.Matcher) ([]string, error) {
	series, err := r.GetSeries(ctx, userID, from, through, matchers...)
	if err != nil {
		return nil, err
	}
	seen := map[string]struct{}{}
	for _, s := range series {
		if v := s.Get(labelName); v != "" {
			seen[v] = struct{}{}
		}
	}
	return sortedKeys(seen), nil
}

func sortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// bytesPerStoredByte is how many bytes of lines a byte of a chunk object stands for, until the Indexer holds the size of the lines (a chunk of
// logs compresses by 3 to 5 with Snappy).
const bytesPerStoredByte = 4

// Stats counts what a query would read: the streams, the chunks, their entries and their bytes. A chunk that is only partly in the range counts
// for the part of its time that is, as Loki's TSDB index does, so that the sizes of the two halves of a range add up to that of the whole.
func (r *indexReader) Stats(ctx context.Context, userID string, from, through model.Time, matchers ...*labels.Matcher) (*stats.Stats, error) {
	ss, err := r.streams(ctx, userID, from, through, matchers)
	if err != nil {
		return nil, err
	}
	st := &stats.Stats{Streams: uint64(len(ss))}
	fromNs, throughNs := int64(from)*1e6, int64(through)*1e6
	for _, s := range ss {
		for _, c := range s.chunks {
			st.Chunks++
			share := 1.0
			if span := c.Through - c.From; span > 0 {
				lo, hi := max(c.From, fromNs), min(c.Through, throughNs)
				share = math.Max(0, math.Min(1, float64(hi-lo)/float64(span)))
			}
			st.Entries += uint64(float64(c.Entries) * share)
			st.Bytes += uint64(float64(c.Size) * bytesPerStoredByte * share)
		}
	}
	return st, nil
}

func (r *indexReader) Volume(context.Context, string, model.Time, model.Time, int32, []string, string, ...*labels.Matcher) (*logproto.VolumeResponse, error) {
	return nil, fmt.Errorf("%w: volume", ErrNotSupported)
}

// GetShards cuts the space of stream IDs into equal ranges, as many as it takes to have about targetBytesPerShard in each: the IDs are hashes,
// so the ranges hold about the same number of streams.
func (r *indexReader) GetShards(ctx context.Context, userID string, from, through model.Time, targetBytesPerShard uint64, predicate lokichunk.Predicate) (*logproto.ShardsResponse, error) {
	st, err := r.Stats(ctx, userID, from, through, predicate.Matchers...)
	if err != nil {
		return nil, err
	}
	n := 1
	if targetBytesPerShard > 0 {
		n = int(min((st.Bytes+targetBytesPerShard-1)/targetBytesPerShard, 1<<16))
	}
	return &logproto.ShardsResponse{Shards: lokisharding.LinearShards(max(n, 1), st.Bytes)}, nil
}

func (r *indexReader) HasForSeries(_, _ model.Time) (lokisharding.ForSeries, bool) { return nil, false }

func (r *indexReader) HasChunkSizingInfo(_, _ model.Time) bool { return false }

func (r *indexReader) GetChunkRefsWithSizingInfo(context.Context, string, model.Time, model.Time, lokichunk.Predicate) ([]logproto.ChunkRefWithSizingInfo, error) {
	return nil, fmt.Errorf("%w: chunk sizing info", ErrNotSupported)
}

// SetChunkFilterer is not used: it is for a store that has chunk filters (bloom filters).
func (r *indexReader) SetChunkFilterer(lokichunk.RequestChunkFilterer) {}
