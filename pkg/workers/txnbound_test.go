package workers

import (
	"context"
	"fmt"
	"testing"

	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

// An update of a core is one transaction of the store, and the requests of the workers are cut to what an update takes (corepb's bounds).

func TestReportSlicesRequestsAreCutToWhatTheStagingServiceTakes(t *testing.T) {
	// 5,000 reports, as many as a page of the outbox, of 400 objects: far more than a request takes of objects, and a few of the objects have many marks
	sr := &shardReport{}
	for i := 0; i < reportBatch; i++ {
		path := fmt.Sprintf("staging/r/%d.cpb", i%400)
		if i >= 4900 {
			path = "staging/r/many.cpb" // 100 marks of one object, at the end
		}
		sr.items = append(sr.items, reportItem{id: uint64(i + 2), mark: &corepb.SliceMark{Path: path, KeyLo: uint32(i), KeyHi: uint32(i)}, flushed: i%2 == 1})
	}
	reqs := sr.requests()
	require.Greater(t, len(reqs), reportBatch/corepb.MaxReportMarks)

	var ids []uint64
	for _, rq := range reqs {
		require.NoError(t, rq.req.Validate(), "a request that the StagingService takes")
		require.Len(t, rq.ids, len(rq.req.Adopted)+len(rq.req.Flushed), "the numbers of the reports are the ones of its marks")
		ids = append(ids, rq.ids...)
	}
	want := make([]uint64, reportBatch)
	for i := range want {
		want[i] = uint64(i + 2)
	}
	require.Equal(t, want, ids, "every report is in one request, in the order they came")

	require.Empty(t, (&shardReport{}).requests())
}

// A request that has more objects than the limit is the one case that cuts between the marks of an object only when the marks are too many.
func TestReportSlicesRequestsKeepTheMarksOfAnObjectTogether(t *testing.T) {
	sr := &shardReport{}
	for i := 0; i < 3*corepb.MaxReportObjects; i++ {
		for k := 0; k < 3; k++ {
			sr.items = append(sr.items, reportItem{id: uint64(len(sr.items) + 2), mark: &corepb.SliceMark{Path: fmt.Sprintf("staging/r/%d.cpb", i), KeyHi: uint32(k)}})
		}
	}
	reqs := sr.requests()
	require.Len(t, reqs, 3)
	seen := map[string]int{}
	for n, rq := range reqs {
		paths := map[string]struct{}{}
		for _, m := range rq.req.Adopted {
			paths[m.Path] = struct{}{}
			require.NotContains(t, seen, m.Path, "an object in another request")
		}
		require.Len(t, paths, corepb.MaxReportObjects, "request %d", n)
		for p := range paths {
			seen[p] = n
		}
	}
}

// tooBigIndexer refuses a request with more than most items (streams and chunks) as too big, as the Indexer does, and keeps the ones it takes.
type tooBigIndexer struct {
	coreapis.IndexerClientApi
	most  int
	taken []*corepb.AddUnitsRequest
	calls int
}

func itemsOf(req *corepb.AddUnitsRequest) int {
	n := 0
	for _, u := range req.Units {
		n += len(u.Streams)
		for _, c := range u.Chunks {
			n += len(c.Chunks)
		}
	}
	return n
}

func (f *tooBigIndexer) AddUnits(ctx context.Context, req *corepb.AddUnitsRequest, shardID string, opts ...mrpc.CallOption) (*corepb.AddUnitsResponse, error) {
	f.calls++
	if itemsOf(req) > f.most {
		return nil, mrpc.NewErrorWithContext(mrpc.InvalidRequest, "too big", map[string]string{"reason": corepb.ReasonTooBig})
	}
	f.taken = append(f.taken, req)
	return &corepb.AddUnitsResponse{}, nil
}

func chunkLists(n, perStream int) []*corepb.StreamChunks {
	var out []*corepb.StreamChunks
	for i := 0; i < n; i++ {
		var cs []*corepb.ChunkRef
		for k := 0; k < perStream; k++ {
			cs = append(cs, &corepb.ChunkRef{From: int64(k), Through: int64(k) + 1, Entries: 1, Size: 1, Checksum: uint32(i)})
		}
		out = append(out, &corepb.StreamChunks{Id: uint64(i + 1), Chunks: cs})
	}
	return out
}

func streamDefs(from, n int) []*corepb.StreamDef {
	var out []*corepb.StreamDef
	for i := 0; i < n; i++ {
		out = append(out, &corepb.StreamDef{Id: uint64(from + i + 1), Labels: `{a="b"}`})
	}
	return out
}

// A request that the Indexer says is too big is sent in two parts, each of them in two if it is too big too, until the Indexer takes the pieces: what
// it took is what the request had, in the order the request had it.
func TestAnAddUnitsThatIsTooBigIsSentInParts(t *testing.T) {
	unit := func(tenant string) *corepb.UnitRef { return &corepb.UnitRef{Tenant: tenant, Window: 1} }
	for name, req := range map[string]*corepb.AddUnitsRequest{
		"many units": {Units: []*corepb.UnitBatch{
			{Unit: unit("a"), Streams: streamDefs(0, 30), Chunks: chunkLists(5, 4)},
			{Unit: unit("b"), Streams: streamDefs(100, 40)},
			{Unit: unit("c"), Chunks: chunkLists(3, 20)},
		}},
		"one unit with streams and chunks": {Units: []*corepb.UnitBatch{{Unit: unit("a"), Streams: streamDefs(0, 90), Chunks: chunkLists(10, 7)}}},
		"one stream with many chunks":      {Units: []*corepb.UnitBatch{{Unit: unit("a"), Chunks: chunkLists(1, 95)}}},
	} {
		t.Run(name, func(t *testing.T) {
			f := &tooBigIndexer{most: 12}
			w := &IngesterWorker{cfg: IngesterWorkerConfig{Indexer: f}}
			require.NoError(t, w.addUnits(context.Background(), req, "s"))
			require.Greater(t, f.calls, 3, "the request was cut")

			// every stream and every chunk is in a request that was taken, once, in order
			var streams []uint64
			var chunks []string
			for _, r := range f.taken {
				require.LessOrEqual(t, itemsOf(r), f.most)
				for _, u := range r.Units {
					for _, s := range u.Streams {
						streams = append(streams, s.Id)
					}
					for _, c := range u.Chunks {
						for _, ch := range c.Chunks {
							chunks = append(chunks, fmt.Sprintf("%s/%d/%d/%d", u.Unit.Tenant, c.Id, ch.From, ch.Checksum))
						}
					}
				}
			}
			var wantStreams []uint64
			var wantChunks []string
			for _, u := range req.Units {
				for _, s := range u.Streams {
					wantStreams = append(wantStreams, s.Id)
				}
				for _, c := range u.Chunks {
					for _, ch := range c.Chunks {
						wantChunks = append(wantChunks, fmt.Sprintf("%s/%d/%d/%d", u.Unit.Tenant, c.Id, ch.From, ch.Checksum))
					}
				}
			}
			require.Equal(t, wantStreams, streams)
			require.Equal(t, wantChunks, chunks)
		})
	}

	t.Run("one stream that is too big alone is an error and not a loop", func(t *testing.T) {
		f := &tooBigIndexer{most: 0}
		w := &IngesterWorker{cfg: IngesterWorkerConfig{Indexer: f}}
		err := w.addUnits(context.Background(), &corepb.AddUnitsRequest{Units: []*corepb.UnitBatch{{Unit: unit("a"), Streams: streamDefs(0, 1)}}}, "s")
		require.Error(t, err)
		require.Equal(t, 1, f.calls)
	})
	t.Run("another error is returned as it is", func(t *testing.T) {
		w := &IngesterWorker{cfg: IngesterWorkerConfig{Indexer: &failingIndexer{}}}
		require.ErrorContains(t, w.addUnits(context.Background(), &corepb.AddUnitsRequest{Units: []*corepb.UnitBatch{{Unit: unit("a"), Streams: streamDefs(0, 4)}}}, "s"), "down")
	})
}

type failingIndexer struct{ coreapis.IndexerClientApi }

func (failingIndexer) AddUnits(context.Context, *corepb.AddUnitsRequest, string, ...mrpc.CallOption) (*corepb.AddUnitsResponse, error) {
	return nil, fmt.Errorf("down")
}

func TestTheCollectorsPagesAreCutToWhatAnUpdateTakes(t *testing.T) {
	var s StagingGCConfig
	s.PageSize = 1 << 20
	s.defaults()
	require.Equal(t, corepb.MaxDropObjects, s.PageSize)
	s = StagingGCConfig{}
	s.defaults()
	require.Equal(t, 1000, s.PageSize)

	var g IdServiceGCConfig
	g.PageSize = 5000
	g.defaults()
	require.Equal(t, corepb.MaxEvictLimit, g.PageSize)
	g = IdServiceGCConfig{}
	g.defaults()
	require.Equal(t, corepb.MaxEvictLimit, g.PageSize)
}
