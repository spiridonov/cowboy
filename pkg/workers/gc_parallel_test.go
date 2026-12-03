package workers

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/objstore"
)

// inflight counts the calls that are inside a bucket at once, and the most there were.
type inflight struct{ cur, max atomic.Int32 }

func (f *inflight) enter() {
	n := f.cur.Add(1)
	for {
		m := f.max.Load()
		if n <= m || f.max.CompareAndSwap(m, n) {
			return
		}
	}
}

func (f *inflight) leave() { f.cur.Add(-1) }

// batchBucket is a bucket that can delete in batches, and keeps what it was asked. A hook, if set, answers a DeleteMany in place of
// the bucket; it may return a list of the wrong length.
type batchBucket struct {
	objstore.Bucket
	inflight

	mu      sync.Mutex
	singles []string
	batches [][]string
	hook    func(ctx context.Context, keys []string) []error
}

func (b *batchBucket) Delete(ctx context.Context, key string) error {
	b.mu.Lock()
	b.singles = append(b.singles, key)
	b.mu.Unlock()
	return b.Bucket.Delete(ctx, key)
}

func (b *batchBucket) DeleteMany(ctx context.Context, keys []string) []error {
	b.enter()
	defer b.leave()
	b.mu.Lock()
	b.batches = append(b.batches, append([]string(nil), keys...))
	b.mu.Unlock()
	if b.hook != nil {
		return b.hook(ctx, keys)
	}
	return b.deleteEach(ctx, keys)
}

// deleteEach deletes the keys from the bucket behind, and answers as a bucket that has done them.
func (b *batchBucket) deleteEach(ctx context.Context, keys []string) []error {
	errs := make([]error, len(keys))
	for i, k := range keys {
		errs[i] = b.Bucket.Delete(ctx, k)
	}
	return errs
}

// slowBucket cannot delete in batches, and holds each Delete until release is closed or the call is cancelled.
type slowBucket struct {
	objstore.Bucket
	inflight
	release chan struct{}
}

func (b *slowBucket) Delete(ctx context.Context, key string) error {
	b.enter()
	defer b.leave()
	select {
	case <-b.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	return b.Bucket.Delete(ctx, key)
}

func TestStagingGCConfigDefaults(t *testing.T) {
	for _, tc := range []struct{ batch, concurrency, wantBatch, wantConcurrency int }{
		{0, 0, 100, 16},
		{-3, -1, 100, 16},
		{7, 2, 7, 2},
		{objstore.MaxDeleteBatch, 1, objstore.MaxDeleteBatch, 1},
		{5000, 4, objstore.MaxDeleteBatch, 4},
	} {
		g := NewStagingGC(StagingGCConfig{DeleteBatch: tc.batch, Concurrency: tc.concurrency})
		require.Equal(t, tc.wantBatch, g.cfg.DeleteBatch, "batch %d", tc.batch)
		require.Equal(t, tc.wantConcurrency, g.cfg.Concurrency, "concurrency %d", tc.concurrency)
		require.Equal(t, tc.wantConcurrency, cap(g.sem))
	}
}

// A bucket that deletes in batches is asked for a page at a time, cut into requests of DeleteBatch objects, and never for one object.
func TestStagingGCDeletesInBatches(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	ctx := context.Background()
	r.completed(3)
	var want [][]string
	for _, sh := range r.stagingShards {
		all := r.deletableOn(sh)
		require.Len(t, all, 3)
		want = append(want, all[:2], all[2:])
	}
	bucket := &batchBucket{Bucket: r.bucket}
	gc := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: bucket, DeleteBatch: 2})

	n, err := gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 6, n)
	require.Empty(t, bucket.singles, "a bucket that batches is not asked for one object")
	require.ElementsMatch(t, want, bucket.batches, "each shard's page in requests of two, in the order of the paths")
	require.Zero(t, r.deletable())
	keys, err := r.bucket.List(ctx, "staging/")
	require.NoError(t, err)
	require.Empty(t, keys)
}

// A page that is smaller than a batch is one request.
func TestStagingGCDeletesAPageSmallerThanABatchInOneRequest(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	r.completed(4)
	bucket := &batchBucket{Bucket: r.bucket}
	n, err := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: bucket}).GCOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 8, n)
	sizes := []int{}
	for _, b := range bucket.batches {
		sizes = append(sizes, len(b))
	}
	require.Equal(t, []int{4, 4}, sizes)
}

// A bucket that cannot delete in batches is asked for one object at a time, each in a request of its own.
func TestStagingGCDeletesOneObjectAtATimeFromABucketThatCannotBatch(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	ctx := context.Background()
	r.completed(3)
	_, batches := r.bucket.(objstore.BatchDeleter)
	require.True(t, batches, "the bucket behind can")
	bucket := &pathFailBucket{Bucket: r.bucket} // embeds the interface, so DeleteMany is not among its methods
	_, batches = objstore.Bucket(bucket).(objstore.BatchDeleter)
	require.False(t, batches)

	n, err := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: bucket}).GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 6, n)
	require.Len(t, bucket.attempts, 6)
	for p, a := range bucket.attempts {
		require.Equal(t, 1, a, p)
	}
	require.Zero(t, r.deletable())
}

// The StagingService shards are collected at once: a delete on each is in flight together, and neither waits for the other.
func TestStagingGCCollectsTheShardsAtOnce(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	r.completed(3)
	var arrived atomic.Int32
	both := make(chan struct{})
	bucket := &batchBucket{Bucket: r.bucket}
	bucket.hook = func(ctx context.Context, keys []string) []error {
		if arrived.Add(1) == 2 {
			close(both)
		}
		select {
		case <-both:
			return bucket.deleteEach(ctx, keys)
		case <-time.After(10 * time.Second):
			errs := make([]error, len(keys))
			for i := range errs {
				errs[i] = errors.New("the other shard was never collected at the same time")
			}
			return errs
		}
	}

	n, err := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: bucket}).GCOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 6, n)
	require.EqualValues(t, 2, bucket.max.Load())
}

// The requests in flight are at most Concurrency, all shards together, and that many are there when there is work for them.
func TestStagingGCHasAtMostConcurrencyRequestsInFlight(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	r.completed(6) // 12 objects, a request each
	bucket := &slowBucket{Bucket: r.bucket, release: make(chan struct{})}
	gc := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: bucket, Concurrency: 4})

	type answer struct {
		n   int
		err error
	}
	done := make(chan answer, 1)
	go func() {
		n, err := gc.GCOnce(context.Background())
		done <- answer{n, err}
	}()
	require.Eventually(t, func() bool { return bucket.cur.Load() == 4 }, 10*time.Second, time.Millisecond, "four requests are in flight together")
	require.Never(t, func() bool { return bucket.max.Load() > 4 }, 200*time.Millisecond, time.Millisecond, "and never five")
	close(bucket.release)

	a := <-done
	require.NoError(t, a.err)
	require.Equal(t, 12, a.n)
	require.EqualValues(t, 4, bucket.max.Load())
	require.Zero(t, r.deletable())
}

// One object of a batch that the bucket cannot delete stays registered and in the bucket, is asked for once in a pass, and holds up
// neither the rest of its batch, nor the other batches, nor the other shard; the next pass collects it.
func TestAnObjectThatFailsInABatchHoldsUpNothing(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	ctx := context.Background()
	r.completed(3)
	all := r.deletableOn(r.stagingShards[0])
	stuck := all[1] // in the first batch of two, and not its last
	var failing atomic.Bool
	failing.Store(true)
	bucket := &batchBucket{Bucket: r.bucket}
	bucket.hook = func(ctx context.Context, keys []string) []error {
		errs := bucket.deleteEach(ctx, keys)
		for i, k := range keys {
			if k == stuck && failing.Load() {
				// the bucket says no, though it has not deleted it either
				errs[i] = errors.New("injected failure of one key of a batch")
				_ = r.bucket.Put(ctx, k, []byte("still here"))
			}
		}
		return errs
	}
	gc := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: bucket, DeleteBatch: 2})

	n, err := gc.GCOnce(ctx)
	require.Error(t, err)
	require.ErrorContains(t, err, "delete "+stuck)
	require.Equal(t, 5, n, "the others, on both shards")
	require.Equal(t, []string{stuck}, r.deletableOn(r.stagingShards[0]), "it is still listed")
	require.Empty(t, r.deletableOn(r.stagingShards[1]))
	keys, err := r.bucket.List(ctx, "staging/")
	require.NoError(t, err)
	require.Equal(t, []string{stuck}, keys)

	failing.Store(false)
	n, err = gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Zero(t, r.deletable())
}

// A request that fails as a whole leaves all its objects registered, and the error is of the first of them in the order of the paths.
// The shard's other requests, and the other shard, are collected, and the next pass does the rest.
func TestARequestThatFailsAsAWholeLeavesItsObjects(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	ctx := context.Background()
	r.completed(4)
	all := r.deletableOn(r.stagingShards[0])
	var down atomic.Bool
	down.Store(true)
	bucket := &batchBucket{Bucket: r.bucket}
	bucket.hook = func(ctx context.Context, keys []string) []error {
		if down.Load() && keys[0] == all[0] {
			errs := make([]error, len(keys))
			for i := range errs {
				errs[i] = errors.New("injected failure of a whole request")
			}
			return errs
		}
		return bucket.deleteEach(ctx, keys)
	}
	gc := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: bucket, DeleteBatch: 2})

	n, err := gc.GCOnce(ctx)
	require.ErrorContains(t, err, "delete "+all[0], "the first object of the request that failed")
	require.NotContains(t, err.Error(), all[1], "and only the first")
	require.Equal(t, 6, n, "the shard's second request, and the other shard")
	require.Equal(t, all[:2], r.deletableOn(r.stagingShards[0]))
	require.Empty(t, r.deletableOn(r.stagingShards[1]))

	down.Store(false)
	n, err = gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.Zero(t, r.deletable())
}

// A bucket that answers for fewer keys than it was asked about is not believed: nothing of the request is dropped.
func TestAnAnswerOfTheWrongLengthDropsNothing(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	ctx := context.Background()
	r.completed(2)
	var short atomic.Bool
	short.Store(true)
	bucket := &batchBucket{Bucket: r.bucket}
	bucket.hook = func(ctx context.Context, keys []string) []error {
		if short.Load() {
			return bucket.deleteEach(ctx, keys)[:1]
		}
		return bucket.deleteEach(ctx, keys)
	}
	gc := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: bucket})

	n, err := gc.GCOnce(ctx)
	require.ErrorContains(t, err, "answered 1 of the 2 keys")
	require.Zero(t, n)
	require.Equal(t, 4, r.deletable())

	short.Store(false)
	n, err = gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 4, n)
	require.Zero(t, r.deletable())
}

// The errors of a pass come in the order of the layout, whichever shard finishes first.
func TestStagingGCErrorsComeInTheOrderOfTheShards(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	r.completed(2)
	bucket := &batchBucket{Bucket: r.bucket}
	bucket.hook = func(ctx context.Context, keys []string) []error {
		if ownedBy(r.stagingShards, r.stagingShards[0].ID, keys[0]) {
			time.Sleep(50 * time.Millisecond) // the first shard is the last to finish
		}
		errs := make([]error, len(keys))
		for i := range errs {
			errs[i] = errors.New("injected")
		}
		return errs
	}
	_, err := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: bucket}).GCOnce(context.Background())
	require.Error(t, err)
	msg := err.Error()
	i0, i1 := strings.Index(msg, "staging shard "+r.stagingShards[0].ID), strings.Index(msg, "staging shard "+r.stagingShards[1].ID)
	require.GreaterOrEqual(t, i0, 0)
	require.Greater(t, i1, i0)
}

// A pass that is cancelled while its requests are held up, or while it waits for a slot for the next one, returns, and what was not
// deleted stays registered.
func TestStagingGCStopsWhenItsContextIsCancelled(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 1, staging: 2}, nil)
	r.completed(4)
	bucket := &slowBucket{Bucket: r.bucket, release: make(chan struct{})} // never released
	gc := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: bucket, Concurrency: 1})

	ctx, cancel := context.WithCancel(context.Background())
	type answer struct {
		n   int
		err error
	}
	done := make(chan answer, 1)
	go func() {
		n, err := gc.GCOnce(ctx)
		done <- answer{n, err}
	}()
	require.Eventually(t, func() bool { return bucket.cur.Load() == 1 }, 10*time.Second, time.Millisecond)
	cancel()
	select {
	case a := <-done:
		require.Error(t, a.err)
		require.ErrorIs(t, a.err, context.Canceled)
		require.Zero(t, a.n)
	case <-time.After(10 * time.Second):
		t.Fatal("the pass did not return after its context was cancelled")
	}
	require.Equal(t, 8, r.deletable(), "nothing was dropped")
	require.Zero(t, bucket.cur.Load(), "and nothing is still in the bucket")
	keys, err := r.bucket.List(context.Background(), "staging/")
	require.NoError(t, err)
	require.Len(t, keys, 8)
}
