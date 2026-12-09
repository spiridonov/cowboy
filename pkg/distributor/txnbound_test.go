package distributor

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
)

// An update of a core is one transaction of the store, and the requests of a Distributor are cut to what an update takes (corepb's bounds). The IdService
// of the fixture is the real core behind the validating wrapper, which refuses a request over a bound.

// A push of more new streams than one ResolveStreams takes is resolved in several requests, each of at most MaxResolveStreams.
func TestAPushOfMoreStreamsThanAResolveTakesIsResolvedInSeveralRequests(t *testing.T) {
	f := newFixture(t, nil)
	n := 2*corepb.MaxResolveStreams + 5
	streams := make([]Stream, n)
	for i := range streams {
		streams[i] = Stream{Labels: lbl(i), Entries: []Entry{{Ts: 1, Line: "a"}}}
	}
	require.NoError(t, f.d.Push(context.Background(), "t", streams))
	require.GreaterOrEqual(t, int(f.ids.resolves.Load()), 3)
	require.Equal(t, n, f.d.CacheLen(), "every stream has its id")
}

// The streams that are due to be reported to a shard are reported in requests of at most MaxTouchStreams.
func TestTouchReportsManyStreamsInRequestsOfWhatATouchTakes(t *testing.T) {
	f := newFixture(t, func(c *Config) {
		c.TouchInterval = time.Hour
		c.TouchGranularity = 5 * time.Minute
	})
	ctx := context.Background()
	n := 2*corepb.MaxTouchStreams + 10 // one tenant of one partition, so one shard
	streams := make([]Stream, n)
	for i := range streams {
		streams[i] = Stream{Labels: lbl(i), Entries: []Entry{{Ts: 1, Line: "a"}}}
	}
	require.NoError(t, f.d.Push(ctx, "t", streams))
	f.now.Add(int64(6 * time.Minute))
	require.NoError(t, f.d.Push(ctx, "t", streams))
	f.d.Touch(ctx)
	require.EqualValues(t, n, f.ids.touched.Load(), "every stream was reported")
	require.EqualValues(t, 3, f.ids.touches.Load(), "in three requests")
}

func TestAPushOfATenantOrLabelsTheCoresCannotStoreIsInvalid(t *testing.T) {
	f := newFixture(t, nil)
	ctx := context.Background()
	var inv *InvalidError

	err := f.d.Push(ctx, strings.Repeat("t", corepb.MaxTenantLen+1), one(lbl(1), 1, "a"))
	require.ErrorAs(t, err, &inv, "a tenant that is too long")
	require.NoError(t, f.d.Push(ctx, strings.Repeat("t", corepb.MaxTenantLen), one(lbl(1), 1, "a")))

	long := map[string]string{"app": strings.Repeat("x", corepb.MaxLabelsLen)}
	err = f.d.Push(ctx, "t", one(long, 1, "a"))
	require.ErrorAs(t, err, &inv, "labels that are too long")
	require.Contains(t, fmt.Sprint(err), "limit")
	near := map[string]string{"app": strings.Repeat("x", corepb.MaxLabelsLen-len(`{app=""}`))}
	require.NoError(t, f.d.Push(ctx, "t", one(near, 1, "a")))
}
