package workers

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/objstore"
)

// pathFailBucket fails the Delete of some paths while they are in fail, and counts the attempts at each.
type pathFailBucket struct {
	objstore.Bucket
	mu       sync.Mutex
	fail     map[string]bool
	attempts map[string]int
}

func (b *pathFailBucket) Delete(ctx context.Context, key string) error {
	b.mu.Lock()
	if b.attempts == nil {
		b.attempts = map[string]int{}
	}
	b.attempts[key]++
	fail := b.fail[key]
	b.mu.Unlock()
	if fail {
		return errors.New("injected Delete failure")
	}
	return b.Bucket.Delete(ctx, key)
}

// completed pushes n objects on each StagingService shard of the rig, and completes them: every shard has flushed and reported.
func (r *rig) completed(n int) map[string][]string {
	r.t.Helper()
	onShard := r.pushOnEveryShard(n)
	r.settle()
	r.reportAll()
	require.Equal(r.t, n*len(r.stagingShards), r.deletable())
	return onShard
}

// The collector visits every StagingService shard of the layout: it lists the objects that are complete on the shard, deletes each
// from the object store, and drops them on the shard that listed them, and on no other.
func TestStagingGCFansOutOverTheStagingShards(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 4}, nil)
	ctx := context.Background()
	onShard := r.completed(3)
	spy := &stagingSpy{StagingServiceClientApi: r.stg}
	gc := NewStagingGC(StagingGCConfig{Staging: spy, StagingLayout: r.stagingLayout, Bucket: r.bucket})

	n, err := gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 12, n)

	asked := map[string]bool{}
	for _, c := range spy.listDeletable {
		asked[c.shard] = true
	}
	require.Len(t, asked, 4, "every shard was asked")
	dropped := map[string][]string{}
	for _, c := range spy.drops {
		dropped[c.shard] = append(dropped[c.shard], c.req.Paths...)
	}
	require.Len(t, dropped, 4)
	for _, sh := range r.stagingShards {
		require.ElementsMatch(t, onShard[sh.ID], dropped[sh.ID], "the objects of %s are dropped on %s", sh.ID, sh.ID)
		for _, p := range dropped[sh.ID] {
			require.True(t, ownedBy(r.stagingShards, sh.ID, p))
		}
	}
	require.Zero(t, r.deletable())
	keys, err := r.bucket.List(ctx, "staging/")
	require.NoError(t, err)
	require.Empty(t, keys, "and they are gone from the bucket")
}

// A shard that has more complete objects than a page is read in pages, each after the last path of the one before, and each page is
// dropped on its own.
func TestStagingGCPagesThroughAShard(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		r.pushOn(0, fiveStreams()[i])
	}
	r.settle()
	r.reportAll()
	all := r.deletableOn(r.stagingShards[0])
	require.Len(t, all, 5)
	spy := &stagingSpy{StagingServiceClientApi: r.stg}
	gc := NewStagingGC(StagingGCConfig{Staging: spy, StagingLayout: r.stagingLayout, Bucket: r.bucket, PageSize: 2})

	n, err := gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 5, n)
	var first []deletableCall
	for _, c := range spy.listDeletable {
		if c.shard == r.stagingShards[0].ID {
			first = append(first, c)
		}
	}
	require.Len(t, first, 3)
	for _, c := range first {
		require.EqualValues(t, 2, c.req.Limit)
	}
	require.Equal(t, "", first[0].req.After)
	require.Equal(t, all[1], first[1].req.After)
	require.Equal(t, all[3], first[2].req.After)
	var drops [][]string
	for _, c := range spy.drops {
		drops = append(drops, c.req.Paths)
	}
	require.Equal(t, [][]string{all[:2], all[2:4], all[4:]}, drops)
}

// An object that cannot be deleted stays on the list and is not dropped, is tried once in a pass, and holds up neither the others on
// its shard, nor the next page, nor the other shards.
func TestAnObjectThatCannotBeDeletedHoldsUpNothing(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	ctx := context.Background()
	onShard := r.completed(3)
	sorted := r.deletableOn(r.stagingShards[0])
	stuck := sorted[1] // in the first page of two, and not its last
	bucket := &pathFailBucket{Bucket: r.bucket, fail: map[string]bool{stuck: true}}
	spy := &stagingSpy{StagingServiceClientApi: r.stg}
	gc := NewStagingGC(StagingGCConfig{Staging: spy, StagingLayout: r.stagingLayout, Bucket: bucket, PageSize: 2})
	require.ElementsMatch(t, onShard[r.stagingShards[0].ID], sorted)

	n, err := gc.GCOnce(ctx)
	require.Error(t, err)
	require.ErrorContains(t, err, stuck)
	require.Equal(t, 5, n, "the others, on both shards")
	require.Equal(t, []string{stuck}, r.deletableOn(r.stagingShards[0]), "it is still listed")
	require.Empty(t, r.deletableOn(r.stagingShards[1]))
	keys, err := r.bucket.List(ctx, "staging/")
	require.NoError(t, err)
	require.Equal(t, []string{stuck}, keys, "and still in the bucket")
	for _, c := range spy.drops {
		require.NotContains(t, c.req.Paths, stuck, "never dropped")
	}
	require.Equal(t, 1, bucket.attempts[stuck], "tried once in a pass, and the pass went on after it")

	bucket.fail = nil
	n, err = gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Zero(t, r.deletable())
}

// A shard that cannot be listed does not stop the collection of the others, and the error says which shard it is. What is left is
// collected by the next pass.
func TestAFailedStagingShardDoesNotStopTheCollectionOfTheOthers(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	ctx := context.Background()
	r.completed(3)
	var down atomic.Bool
	down.Store(true)
	spy := &stagingSpy{StagingServiceClientApi: r.stg, failListDeletable: func(shard string, _ *corepb.ListDeletableObjectsRequest) error {
		if down.Load() && shard == r.stagingShards[0].ID {
			return errors.New("injected ListDeletableObjects failure")
		}
		return nil
	}}
	gc := NewStagingGC(StagingGCConfig{Staging: spy, StagingLayout: r.stagingLayout, Bucket: r.bucket})

	n, err := gc.GCOnce(ctx)
	require.Error(t, err)
	require.ErrorContains(t, err, r.stagingShards[0].ID)
	require.Equal(t, 3, n, "the other shard's objects")
	require.Len(t, r.deletableOn(r.stagingShards[0]), 3)
	require.Empty(t, r.deletableOn(r.stagingShards[1]))

	down.Store(false)
	n, err = gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.Zero(t, r.deletable())
}

// A shard that cannot drop leaves its records, whose objects are deleted already: the next pass deletes them again, which is not an
// error, and drops them. The other shards are not held up, and the dropped count is of what was dropped.
func TestAShardThatCannotDropIsCollectedByTheNextPass(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	ctx := context.Background()
	r.completed(2)
	var down atomic.Bool
	down.Store(true)
	spy := &stagingSpy{StagingServiceClientApi: r.stg, failDrop: func(shard string, _ *corepb.DropObjectsRequest) error {
		if down.Load() && shard == r.stagingShards[1].ID {
			return errors.New("injected DropObjects failure")
		}
		return nil
	}}
	gc := NewStagingGC(StagingGCConfig{Staging: spy, StagingLayout: r.stagingLayout, Bucket: r.bucket})

	n, err := gc.GCOnce(ctx)
	require.ErrorContains(t, err, r.stagingShards[1].ID)
	require.Equal(t, 2, n, "only what was dropped is counted")
	require.Len(t, r.deletableOn(r.stagingShards[1]), 2, "the records stay")
	require.Empty(t, r.deletableOn(r.stagingShards[0]))
	keys, _ := r.bucket.List(ctx, "staging/")
	require.Empty(t, keys, "though the objects are deleted")

	down.Store(false)
	n, err = gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.Zero(t, r.deletable())
}

// What a pass counts is what the StagingService says it dropped, not what the collector asked it to drop: a path that is no longer
// deletable there is left alone and is not counted.
func TestStagingGCCountsWhatTheServiceDropped(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	r.completed(2)
	spy := &stagingSpy{StagingServiceClientApi: r.stg, dropReply: func(string, *corepb.DropObjectsRequest) *corepb.DropObjectsResponse {
		return &corepb.DropObjectsResponse{Dropped: 1}
	}}
	n, err := NewStagingGC(StagingGCConfig{Staging: spy, StagingLayout: r.stagingLayout, Bucket: r.bucket}).GCOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 2, n, "one for each shard, as the service said")
}
