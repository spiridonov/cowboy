package lokiquery

import (
	"context"
	"testing"

	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"

	lokichunk "github.com/grafana/loki/v3/pkg/storage/chunk"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

// fakeIndexer answers SelectChunks with the streams it was given.
type fakeIndexer struct {
	coreapis.IndexerClientApi
	streams []*corepb.SelectedStream
	asked   []*corepb.SelectChunksRequest
}

func (f *fakeIndexer) SelectChunks(_ context.Context, req *corepb.SelectChunksRequest, _ ...mrpc.CallOption) (*corepb.SelectChunksResponse, error) {
	f.asked = append(f.asked, req)
	return &corepb.SelectChunksResponse{Streams: f.streams}, nil
}

func ref(from, through int64, sum uint32) []*corepb.ChunkRef {
	return []*corepb.ChunkRef{{From: from * 1e6, Through: through * 1e6, Entries: 10, Size: 100, Checksum: sum}}
}

// A shard of a hot stream is a stream of its own for the Indexer, and for Loki the stream: the references are those of every shard, each
// with the ID of its own (the fingerprint, which is what a shard of a query is a range of), and the labels, the series and the label names are
// the stream's.
func TestTheShardsOfAHotStreamAreOneStreamToLoki(t *testing.T) {
	f := &fakeIndexer{streams: []*corepb.SelectedStream{
		{Id: 11, Labels: `{__stream_shard__="0", app="web"}`, Chunks: ref(1000, 2000, 1)},
		{Id: 22, Labels: `{__stream_shard__="1", app="web"}`, Chunks: ref(2001, 3000, 2)},
		{Id: 33, Labels: `{app="web"}`, Chunks: ref(0, 999, 3)},
		{Id: 44, Labels: `{app="db"}`, Chunks: ref(0, 999, 4)},
	}}
	cache := newLabelCache(100)
	r := &indexReader{idx: f, labels: cache}
	ctx := context.Background()
	m := labels.MustNewMatcher(labels.MatchRegexp, "app", ".+")

	refs, err := r.GetChunkRefs(ctx, "t", 0, 10_000, lokichunk.NewPredicate([]*labels.Matcher{m}, nil))
	require.NoError(t, err)
	var fps []uint64
	for _, rf := range refs {
		fps = append(fps, rf.Fingerprint)
	}
	require.ElementsMatch(t, []uint64{11, 22, 33, 44}, fps, "a chunk of every shard, each under the ID of its shard")

	for _, id := range []uint64{11, 22, 33} {
		l, ok := cache.get("t", id)
		require.True(t, ok)
		require.Equal(t, `{app="web"}`, l.String(), "the labels a chunk of the shard is read with are the stream's")
	}

	series, err := r.GetSeries(ctx, "t", 0, 10_000, m)
	require.NoError(t, err)
	var got []string
	for _, s := range series {
		got = append(got, s.String())
	}
	require.Equal(t, []string{`{app="db"}`, `{app="web"}`}, got, "three streams of the Indexer are one series")

	names, err := r.LabelNamesForMetricName(ctx, "t", 0, 10_000, "", m)
	require.NoError(t, err)
	require.Equal(t, []string{"app"}, names, "the label of the shard is nobody's to see")
	values, err := r.LabelValuesForMetricName(ctx, "t", 0, 10_000, "", "app", m)
	require.NoError(t, err)
	require.Equal(t, []string{"db", "web"}, values)

}
