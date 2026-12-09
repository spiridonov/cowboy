package lokiquery

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	mrpc "github.com/evrblk/monstera/rpc"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/topology"
)

// fakeIngester answers QueryRecent per shard from a script of pages.
type fakeIngester struct {
	coreapis.IngesterClientApi
	mu    sync.Mutex
	pages map[string][]*corepb.QueryRecentResponse // by shard ID, in order
	errs  map[string]error
	calls map[string][]*corepb.QueryRecentRequest
}

func (f *fakeIngester) QueryRecent(_ context.Context, req *corepb.QueryRecentRequest, shardID string, _ ...mrpc.CallOption) (*corepb.QueryRecentResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.calls == nil {
		f.calls = map[string][]*corepb.QueryRecentRequest{}
	}
	cp := &corepb.QueryRecentRequest{Tenant: req.Tenant, Matchers: req.Matchers, StartNs: req.StartNs, EndNs: req.EndNs, Cursor: req.Cursor, MaxBytes: req.MaxBytes, MinId: req.MinId, MaxId: req.MaxId}
	f.calls[shardID] = append(f.calls[shardID], cp)
	if err := f.errs[shardID]; err != nil {
		return nil, err
	}
	n := len(f.calls[shardID]) - 1
	return f.pages[shardID][n], nil
}

func rs(id uint64, labels string, tss ...int64) *corepb.RecentStream {
	s := &corepb.RecentStream{Id: id, Labels: labels}
	for _, ts := range tss {
		s.Entries = append(s.Entries, &corepb.RecentEntry{Ts: ts, Line: labels})
	}
	return s
}

var layout3 = topology.Static{{ID: "s1", Lower: 0, Upper: 9}, {ID: "s2", Lower: 10, Upper: 19}, {ID: "s3", Lower: 20, Upper: 29}}

func TestRecentAsksEveryShardAndJoinsThePages(t *testing.T) {
	f := &fakeIngester{pages: map[string][]*corepb.QueryRecentResponse{
		"s1": {{Streams: []*corepb.RecentStream{rs(1, `{a="1"}`, 1, 2)}, NextCursor: []byte{1}}, {Streams: []*corepb.RecentStream{rs(1, `{a="1"}`, 3), rs(5, `{a="5"}`, 1)}}},
		"s2": {{}},
		"s3": {{Streams: []*corepb.RecentStream{rs(9, `{a="9"}`, 4)}}},
	}}
	ms := []*corepb.Matcher{{Name: "a", Type: corepb.MatchType_MATCH_TYPE_REGEXP, Value: ".+"}}
	res, err := NewRecent(f, layout3).Query(context.Background(), "t", ms, 10, 20, 100, 200)
	require.NoError(t, err)

	byLabels := map[string]int{}
	for _, s := range res {
		byLabels[s.Labels] += len(s.Entries)
	}
	require.Equal(t, map[string]int{`{a="1"}`: 3, `{a="5"}`: 1, `{a="9"}`: 1}, byLabels, "a stream's lines from two pages are one result")
	var ones int
	for _, s := range res {
		if s.Labels == `{a="1"}` {
			ones++
			require.Equal(t, int64(1), s.Entries[0].Ts)
			require.Equal(t, int64(3), s.Entries[2].Ts)
		}
	}
	require.Equal(t, 1, ones)

	require.Len(t, f.calls["s1"], 2, "the first shard was asked for a second page")
	require.Empty(t, f.calls["s1"][0].Cursor)
	require.Equal(t, []byte{1}, f.calls["s1"][1].Cursor, "with the cursor it gave")
	require.Len(t, f.calls["s2"], 1)
	require.Len(t, f.calls["s3"], 1)
	for _, calls := range f.calls {
		for _, c := range calls {
			require.Equal(t, "t", c.Tenant)
			require.EqualValues(t, 10, c.StartNs)
			require.EqualValues(t, 20, c.EndNs)
			require.Equal(t, ms, c.Matchers)
			require.EqualValues(t, 100, c.MinId, "every shard is asked for the range of IDs of the query's shard")
			require.EqualValues(t, 200, c.MaxId)
		}
	}
}

// A result that is silently missing a shard would look complete, so a shard that fails fails the read.
func TestRecentFailsIfAShardFails(t *testing.T) {
	f := &fakeIngester{
		pages: map[string][]*corepb.QueryRecentResponse{"s1": {{}}, "s3": {{}}},
		errs:  map[string]error{"s2": errors.New("no replica")},
	}
	_, err := NewRecent(f, layout3).Query(context.Background(), "t", nil, 0, 1, 0, 0)
	require.ErrorContains(t, err, "s2")
	require.ErrorContains(t, err, "no replica")
}

type brokenLayout struct{}

func (brokenLayout) Shards() ([]topology.Shard, error) { return nil, errors.New("no cluster config") }

func TestRecentFailsIfTheLayoutIsUnknown(t *testing.T) {
	_, err := NewRecent(&fakeIngester{}, brokenLayout{}).Query(context.Background(), "t", nil, 0, 1, 0, 0)
	require.ErrorContains(t, err, "no cluster config")
}
