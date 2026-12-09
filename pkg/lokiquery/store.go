package lokiquery

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/tenant"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"

	"github.com/grafana/loki/v3/pkg/chunkenc"
	"github.com/grafana/loki/v3/pkg/iter"
	"github.com/grafana/loki/v3/pkg/logproto"
	"github.com/grafana/loki/v3/pkg/logql"
	"github.com/grafana/loki/v3/pkg/logql/syntax"
	"github.com/grafana/loki/v3/pkg/storage"
	"github.com/grafana/loki/v3/pkg/storage/chunk/cache"
	"github.com/grafana/loki/v3/pkg/storage/chunk/client/local"
	"github.com/grafana/loki/v3/pkg/storage/chunk/fetcher"
	"github.com/grafana/loki/v3/pkg/storage/config"
	"github.com/grafana/loki/v3/pkg/storage/stores"
	"github.com/grafana/loki/v3/pkg/storage/stores/shipper/indexshipper"
	"github.com/grafana/loki/v3/pkg/util/deletion"
	"github.com/grafana/loki/v3/pkg/validation"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/objstore"
)

// StoreConfig is what the store needs besides its sources.
type StoreConfig struct {
	// MaxChunkBatchSize is how many chunks Loki's batch iterators open at once (Loki's -store.max-chunk-batch-size).
	MaxChunkBatchSize int `yaml:"max_chunk_batch_size"`
	// MaxParallelGetChunk is how many chunk objects one fetch reads at once.
	MaxParallelGetChunk int `yaml:"max_parallel_get_chunk"`
	// LabelCacheStreams is how many streams' labels the store remembers.
	LabelCacheStreams int `yaml:"label_cache_streams"`
}

func (c *StoreConfig) defaults() {
	if c.MaxChunkBatchSize == 0 {
		c.MaxChunkBatchSize = 50
	}
	if c.MaxParallelGetChunk == 0 {
		c.MaxParallelGetChunk = 150
	}
	if c.LabelCacheStreams == 0 {
		c.LabelCacheStreams = 2_000_000
	}
}

// Store is Loki's store, the one Loki's querier reads, over Cowboy: the chunks are those of the bucket, found by the Indexer, read and
// batched by Loki's own code (storage.LokiStore), and the lines that are not in chunks yet are those of the Ingesters, merged in as the querier
// merges the lines of Loki's ingesters with the store's (the Ingesters are read first and the Indexer second, DESIGN.md 2.3).
type Store struct {
	*storage.LokiStore
	recent RecentSource
	labels *labelCache
}

// NewStore builds the store. limits are Loki's (the query length and the series a tenant may read).
func NewStore(cfg StoreConfig, bucket objstore.Bucket, idx coreapis.IndexerClientApi, recent RecentSource, limits *validation.Overrides, logger log.Logger) (*Store, error) {
	cfg.defaults()
	// Loki's store insists on a schema, and builds an index store of the kind the schema names: a TSDB one, that it opens in a directory of
	// its own. The one this process needs is Cowboy's, which replaces it below; the other stays idle and empty, read-only.
	dir, err := os.MkdirTemp("", "cowboy-lokistore-")
	if err != nil {
		return nil, err
	}
	period := config.PeriodConfig{
		From:       config.DayTime{Time: model.Earliest},
		IndexType:  "tsdb",
		ObjectType: "filesystem",
		Schema:     "v13",
		IndexTables: config.IndexPeriodicTableConfig{
			PathPrefix:          "index/",
			PeriodicTableConfig: config.PeriodicTableConfig{Prefix: "index_", Period: 24 * time.Hour},
		},
	}
	schema := config.SchemaConfig{Configs: []config.PeriodConfig{period}}
	// the version is memoized on first use, which is a write: do it before the queries run in parallel
	if _, err := schema.Configs[0].VersionAsInt(); err != nil {
		return nil, err
	}
	scfg := storage.Config{
		MaxChunkBatchSize:   cfg.MaxChunkBatchSize,
		MaxParallelGetChunk: cfg.MaxParallelGetChunk,
		FSConfig:            local.FSConfig{Directory: filepath.Join(dir, "chunks")},
		TSDBShipperConfig: indexshipper.Config{
			ActiveIndexDirectory: filepath.Join(dir, "index"),
			CacheLocation:        filepath.Join(dir, "cache"),
			Mode:                 indexshipper.ModeReadOnly,
			ResyncInterval:       time.Hour,
			CacheTTL:             time.Hour,
			IndexReaderMode:      indexshipper.DefaultIndexReaderMode,
		},
	}
	scfg.TSDBShipperConfig.IndexGatewayClientConfig.Disabled = true
	ls, err := storage.NewStore(scfg, config.ChunkStoreConfig{}, schema, limits, storage.ClientMetrics{}, prometheus.NewRegistry(), logger, "loki")
	if err != nil {
		return nil, err
	}

	labelsCache := newLabelCache(cfg.LabelCacheStreams)
	cc := &chunkClient{bucket: bucket, labels: labelsCache, parallel: cfg.MaxParallelGetChunk}
	// With cacheStubs the fetcher does not encode what it fetched to write it back to a cache: there is none, and encoding a chunk sets the
	// checksum of its reference to that of the encoding, which is not the one of the object, so the reference would no longer be the one asked for.
	f, err := fetcher.New(cache.NewNoopCache(), cache.NewNoopCache(), true, schema, cc, 0, 0)
	if err != nil {
		return nil, err
	}
	composite := stores.NewCompositeStore(limits)
	composite.AddStore(model.Earliest, f, &indexReader{idx: idx, labels: labelsCache}, nil, f.Stop)
	ls.Store.Stop()
	ls.Store = composite
	return &Store{LokiStore: ls, recent: recent, labels: labelsCache}, nil
}

// shardOf is the shard of a request, the first of its shards: a request that has more is a mistake that Loki's store does not check either.
func shardOf(shards []string) (*logql.Shard, error) {
	if len(shards) == 0 {
		return nil, nil
	}
	parsed, _, err := logql.ParseShards(shards)
	if err != nil {
		return nil, err
	}
	return &parsed[0], nil
}

// recentStream is a stream of the Ingesters that a request selects: its labels and its lines as a chunk in memory.
type recentStream struct {
	lbs labels.Labels
	mem *chunkenc.MemChunk
}

// readRecent asks the Ingesters for the streams a request selects, in the shard of the request.
func (s *Store) readRecent(ctx context.Context, req logql.QueryParams) ([]recentStream, error) {
	userID, err := tenant.TenantID(ctx)
	if err != nil {
		return nil, err
	}
	expr, err := req.LogSelector()
	if err != nil {
		return nil, err
	}
	shard, err := shardOf(req.GetShards())
	if err != nil {
		return nil, err
	}
	pms, _, err := protoMatchers(expr.Matchers())
	if err != nil {
		return nil, err
	}
	minID, maxID := shardBounds(shard)
	res, err := s.recent.Query(ctx, userID, pms, req.GetStart().UnixNano(), req.GetEnd().UnixNano(), minID, maxID)
	if err != nil {
		return nil, fmt.Errorf("recent data: %w", err)
	}
	var out []recentStream
	for _, r := range res {
		if shard != nil && !shard.Match(model.Fingerprint(r.ID)) {
			continue
		}
		lbs, ok := s.labels.get(userID, uint64(r.ID))
		if !ok {
			if lbs, err = syntax.ParseLabels(r.Labels); err != nil {
				return nil, fmt.Errorf("lokiquery: labels of stream %d: %w", r.ID, err)
			}
			s.labels.put(userID, uint64(r.ID), lbs)
		}
		mem, err := chunk.Mem(r.Entries)
		if err != nil {
			return nil, err
		}
		out = append(out, recentStream{lbs: lbs, mem: mem})
	}
	return out, nil
}

// recentLogs is the iterator of the Ingesters' lines of a log request, through the request's pipeline.
func (s *Store) recentLogs(ctx context.Context, req logql.SelectLogParams) (iter.EntryIterator, error) {
	streams, err := s.readRecent(ctx, req)
	if err != nil {
		return nil, err
	}
	if len(streams) == 0 {
		return iter.NoopEntryIterator, nil
	}
	expr, err := req.LogSelector()
	if err != nil {
		return nil, err
	}
	pipeline, err := expr.Pipeline()
	if err != nil {
		return nil, err
	}
	pipeline, err = deletion.SetupPipeline(req, pipeline)
	if err != nil {
		return nil, err
	}
	its := make([]iter.EntryIterator, 0, len(streams))
	for _, st := range streams {
		it, err := st.mem.Iterator(ctx, req.Start, req.End, req.Direction, pipeline.ForStream(st.lbs))
		if err != nil {
			for _, o := range its {
				_ = o.Close()
			}
			return nil, err
		}
		its = append(its, it)
	}
	return iter.NewMergeEntryIterator(ctx, its, req.Direction), nil
}

// recentSamples is the iterator of the Ingesters' lines of a sample request, through the request's extractor.
func (s *Store) recentSamples(ctx context.Context, req logql.SelectSampleParams) (iter.SampleIterator, error) {
	streams, err := s.readRecent(ctx, req)
	if err != nil {
		return nil, err
	}
	if len(streams) == 0 {
		return iter.NoopSampleIterator, nil
	}
	expr, err := req.Expr()
	if err != nil {
		return nil, err
	}
	extractor, err := expr.Extractor()
	if err != nil {
		return nil, err
	}
	if extractor == nil {
		return iter.NoopSampleIterator, nil
	}
	extractor, err = deletion.SetupExtractor(req, extractor)
	if err != nil {
		return nil, err
	}
	its := make([]iter.SampleIterator, 0, len(streams))
	for _, st := range streams {
		its = append(its, st.mem.SampleIterator(ctx, req.Start, req.End, extractor.ForStream(st.lbs)))
	}
	if req.Order == logproto.SAMPLE_ORDER_BY_STREAM {
		return iter.NewStreamFirstMergeSampleIterator(ctx, its), nil
	}
	return iter.NewTimestampFirstMergeSampleIterator(ctx, its), nil
}

// SelectLogs merges the lines of the Ingesters with the store's. The Ingesters are read first: a line that a flush moves while the query runs
// is in the chunks the Indexer names by the time it is asked, or is still in the Ingesters (DESIGN.md 2.3).
func (s *Store) SelectLogs(ctx context.Context, req logql.SelectLogParams) (iter.EntryIterator, error) {
	recent, err := s.recentLogs(ctx, req)
	if err != nil {
		return nil, err
	}
	stored, err := s.LokiStore.SelectLogs(ctx, req)
	if err != nil {
		_ = recent.Close()
		return nil, err
	}
	return iter.NewMergeEntryIterator(ctx, []iter.EntryIterator{recent, stored}, req.Direction), nil
}

// SelectSamples merges the samples of the Ingesters' lines with the store's, in the order the request asks for.
func (s *Store) SelectSamples(ctx context.Context, req logql.SelectSampleParams) (iter.SampleIterator, error) {
	recent, err := s.recentSamples(ctx, req)
	if err != nil {
		return nil, err
	}
	stored, err := s.LokiStore.SelectSamples(ctx, req)
	if err != nil {
		_ = recent.Close()
		return nil, err
	}
	if req.Order == logproto.SAMPLE_ORDER_BY_STREAM {
		return iter.NewStreamFirstMergeSampleIterator(ctx, []iter.SampleIterator{recent, stored}), nil
	}
	return iter.NewTimestampFirstMergeSampleIterator(ctx, []iter.SampleIterator{recent, stored}), nil
}
