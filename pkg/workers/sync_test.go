package workers

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/staging"
)

// A StagingService shard that cannot be reached only delays the objects it lists (DESIGN.md 5.4). What the core has adopted already
// goes on being downloaded, flushed, finalized and reported while the poll fails, the sync says so with an error every time, and once
// the shard is back the rest is adopted and nothing is lost.
func TestAStagingShardThatStaysDownDoesNotStopTheSyncOfTheOthers(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	ctx := context.Background()
	w := r.workers[0]
	var down atomic.Bool
	down.Store(true)
	w.cfg.Staging = &stagingSpy{StagingServiceClientApi: r.stg, failListPending: func(shard string, _ *corepb.ListPendingRequest) error {
		if down.Load() && shard == r.stagingShards[0].ID {
			return errors.New("injected ListPending failure")
		}
		return nil
	}}
	// an object of a different stream and a different line each, three on each StagingService shard
	want, wantUp := map[string][]string{}, map[string][]string{}
	var onUp []string
	for shard := 0; shard < 2; shard++ {
		for k := 0; k < 3; k++ {
			l := map[string]string{"app": fmt.Sprintf("shard%d-%d", shard, k)}
			line := fmt.Sprintf("line of %d %d", shard, k)
			r.pushOn(shard, item{"t", l, []staging.Entry{se(int64(shard*10+k), line)}})
			want[canonOf(l)] = []string{fmt.Sprintf("%d:%s", ts(int64(shard*10+k)), line)}
			if shard == 1 {
				onUp = append(onUp, r.lastPath)
				wantUp[canonOf(l)] = want[canonOf(l)]
			}
		}
	}
	mustFail := func() {
		t.Helper()
		err := w.SyncOnce(ctx)
		require.Error(t, err, "the poll failed, and the sync says so")
		require.ErrorContains(t, err, r.stagingShards[0].ID)
	}

	// what the other shard listed is adopted, and downloaded, though the poll failed
	mustFail()
	var adopted []string
	for _, s := range r.slicesOf(r.shards[0]) {
		adopted = append(adopted, s.ObjectPath)
	}
	require.ElementsMatch(t, onUp, adopted)
	require.Equal(t, 3, w.LocalSlices(), "and downloaded")
	require.Len(t, r.recent("t", anyApp, 0, 1<<62), 3)
	require.Len(t, r.pending(r.stagingShards[0], 0, math.MaxUint32), 3, "the objects of the shard that is down are still there to adopt")

	// the clock is read, and the runs are flushed, finalized and reported, round after round
	r.tick(r.span())
	mustFail()
	require.EqualValues(t, r.now(), workerClock(w), "the clock of the core is read while the poll fails")
	n, err := w.FlushOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, n, "the three streams that were adopted")
	require.Empty(t, r.slicesOf(r.shards[0]), "finalized")
	mustFail()
	require.NoError(t, w.ReportSlicesOnce(ctx))
	require.Empty(t, r.owed(r.shards[0]))
	require.Len(t, r.deletableOn(r.stagingShards[1]), 3, "the objects of the shard that answered are complete")
	require.Empty(t, r.deletableOn(r.stagingShards[0]))
	require.Equal(t, wantUp, lineSet(r.stored("t", anyApp, 0, 1<<62)), "and their lines are in the Indexer")
	collected, err := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: r.bucket}).GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, collected)

	// the shard is back: the rest is adopted, flushed and collected, and nothing was lost
	down.Store(false)
	require.NoError(t, w.SyncOnce(ctx))
	sl := r.slicesOf(r.shards[0])
	require.Len(t, sl, 3)
	for i, s := range sl {
		require.EqualValues(t, 4+i, s.Seq, "numbered after the others, without gaps")
	}
	require.Len(t, r.recent("t", anyApp, 0, 1<<62), 6, "the new slices are downloaded, with the retained ones")
	r.tick(r.span())
	require.NoError(t, w.SyncOnce(ctx))
	n, err = w.FlushOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.NoError(t, w.ReportSlicesOnce(ctx))
	require.Empty(t, r.owed(r.shards[0]))
	collected, err = NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: r.bucket}).GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, collected)
	require.Equal(t, want, lineSet(r.stored("t", anyApp, 0, 1<<62)), "every line of every object, once")
	keys, err := r.bucket.List(ctx, "staging/")
	require.NoError(t, err)
	require.Empty(t, keys)
}

// The error of the poll is not all that the sync says: an error of its own is returned with it, and neither hides the other.
func TestASyncThatFailsToPollAndToDownloadSaysBoth(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	w := r.workers[0]
	w.cfg.Staging = &stagingSpy{StagingServiceClientApi: r.stg, failListPending: func(shard string, _ *corepb.ListPendingRequest) error {
		if shard == r.stagingShards[0].ID {
			return errors.New("injected ListPending failure")
		}
		return nil
	}}
	r.pushOn(1, fiveStreams()[0])
	w.cfg.Bucket = &failGetBucket{Bucket: r.bucket, fail: func(key string) bool { return key == r.lastPath }}

	err := w.SyncOnce(context.Background())
	require.ErrorContains(t, err, "injected ListPending failure")
	require.ErrorContains(t, err, "injected GetRange failure")
	require.Len(t, r.slicesOf(r.shards[0]), 1, "the object of the shard that answered is adopted all the same")
}
