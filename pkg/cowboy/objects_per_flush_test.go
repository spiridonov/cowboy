package cowboy

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
)

// A Distributor that cuts each buffer into several objects by key range (DESIGN.md 5.1) writes objects that cover a part of the key
// space. The StagingService needs nothing new for them: an object's needed keys are its non-empty buckets, a shard lists the objects
// that have keys in its range, and an object completes when the flushed marks cover the keys it has. What these tests check is that,
// with the whole system around it: every line is queryable once, a shard reads only the objects that overlap its range, so with at most
// as many objects as shards the reads of a cut do not grow, and every object completes and is collected.
func runObjectsPerFlush(t *testing.T, mk maker, objects, ingesterShards int) {
	h := mk(t, func(c *Config) {
		c.IngesterShards = ingesterShards
		c.StagingShards = 2
		c.Distributor.ObjectsPerFlush = objects
	})
	ctx := context.Background()
	shards, err := h.sys.Layout.Shards()
	require.NoError(t, err)
	require.Len(t, shards, ingesterShards)

	// each push is a cut of its own, with enough streams for every key range to have some
	ds := dataset{tenant: "t", tag: "k", pushes: 6, streams: 48}
	h.pushAll(ds)
	registered := h.stagedPaths()
	require.Greater(t, len(registered), ds.pushes, "a cut is more than one object")
	require.LessOrEqual(t, len(registered), ds.pushes*objects, "and no more than %d", objects)

	want := ds.expected()
	require.Equal(t, want, h.query(ds.tenant, `{app=~"k-.+"}`))
	require.ElementsMatch(t, registered, h.adoptedPaths(), "every object was adopted by the shards that overlap it")

	// the Ingester shards that read an object are the ones its key range overlaps: S/K of them when it is a K-th of the keys
	readers := map[string]int{}
	for _, sh := range shards {
		r, err := h.sys.Ingester.ListSlices(ctx, &corepb.ListSlicesRequest{Limit: 10000}, sh.ID)
		require.NoError(t, err)
		for _, s := range r.Slices {
			readers[s.ObjectPath]++
		}
	}
	require.Len(t, readers, len(registered))
	limit := max(1, ingesterShards/objects)
	for path, n := range readers {
		require.LessOrEqual(t, n, limit, "%s is read by the shards of its range only", path)
	}
	total := 0
	for _, n := range readers {
		total += n
	}
	if objects <= ingesterShards {
		// the reads of a cut are the same however it is cut: a shard reads one object where it read one, whole, before
		require.LessOrEqual(t, total, ds.pushes*ingesterShards, "no more slices than a cut in one object has")
	}
	for _, sh := range h.shardList() {
		require.Empty(t, h.pendingOn(sh.ID), "the adopted marks reached shard %s", sh.ID)
	}

	h.flush()
	h.report()
	n, err := h.sys.StagingGC.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, len(registered), n, "every object completed, though none holds the whole key range, and was collected")
	h.requireNoStagingLeaks()
	require.Equal(t, want, h.query(ds.tenant, `{app=~"k-.+"}`), "the data is still there, from the chunks")

	// the paths of one cut differ by the number of the object, and the objects of a cut are on the StagingService shard of their own paths
	cuts := map[string]int{}
	for _, p := range registered {
		cuts[p[:strings.LastIndex(p, "-")]]++
	}
	require.Len(t, cuts, ds.pushes, "%v", registered)
}

func TestObjectsPerFlush(t *testing.T) {
	for _, c := range []struct{ objects, shards int }{{2, 4}, {4, 8}, {8, 8}, {16, 8}} {
		t.Run(fmt.Sprintf("objects=%d,shards=%d", c.objects, c.shards), func(t *testing.T) {
			runObjectsPerFlush(t, newHarness, c.objects, c.shards)
		})
	}
}

func TestClusteredObjectsPerFlush(t *testing.T) {
	for _, c := range []struct{ objects, shards int }{{4, 8}, {16, 8}} {
		t.Run(fmt.Sprintf("objects=%d,shards=%d", c.objects, c.shards), func(t *testing.T) {
			runObjectsPerFlush(t, newClusteredHarness, c.objects, c.shards)
		})
	}
}
