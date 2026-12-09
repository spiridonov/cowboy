package lokiquery

import (
	"context"
	"testing"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"

	"github.com/grafana/loki/v3/pkg/logproto"
	lokichunk "github.com/grafana/loki/v3/pkg/storage/chunk"
	"github.com/grafana/loki/v3/pkg/storage/chunk/cache"
	"github.com/grafana/loki/v3/pkg/storage/chunk/fetcher"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/objstore"
)

// Loki's fetcher gives the chunk client the references it has and puts what the client returns back under the same references, so a chunk that
// comes back must carry the reference it was asked for, and its lines must be those of the object.
func TestChunkClientReturnsTheChunksItWasAskedFor(t *testing.T) {
	ctx := context.Background()
	bucket := objstore.NewMemory()
	built, err := chunk.Build([]chunk.Entry{{Ts: 1_700_000_000_123_456_789, Line: "hello"}, {Ts: 1_700_000_001_000_000_000, Line: "world"}}, chunk.TargetBytes)
	require.NoError(t, err)
	require.Len(t, built, 1)
	ref := built[0].Ref()
	const tenant, id = "t", 77
	require.NoError(t, bucket.Put(ctx, chunk.Key(tenant, id, ref), built[0].Data))

	lc := newLabelCache(10)
	lc.put(tenant, id, labels.FromStrings("app", "web"))
	cc := &chunkClient{bucket: bucket, labels: lc, parallel: 4}
	schema, err := schemaConfig()
	require.NoError(t, err)
	f, err := fetcher.New(cache.NewNoopCache(), cache.NewNoopCache(), true, schema, cc, 0, 0)
	require.NoError(t, err)

	fromMs, throughMs := chunk.Millis(ref.From, ref.Through)
	want := lokichunk.Chunk{ChunkRef: logproto.ChunkRef{Fingerprint: id, UserID: tenant, From: model.Time(fromMs), Through: model.Time(throughMs), Checksum: ref.Checksum}}
	got, err := f.FetchChunks(ctx, []lokichunk.Chunk{want})
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, want.ChunkRef, got[0].ChunkRef)
	require.Equal(t, schema.ExternalKey(want.ChunkRef), schema.ExternalKey(got[0].ChunkRef))
	require.Equal(t, "web", got[0].Metric.Get("app"))
	require.Equal(t, "logs", got[0].Metric.Get(model.MetricNameLabel))
	require.EqualValues(t, 2, got[0].Data.Entries())

	_ = ids.StreamID(0)
}
