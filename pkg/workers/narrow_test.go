package workers

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/objstore"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/staging"
)

// rangeSpy records the range reads of a bucket.
type rangeSpy struct {
	objstore.Bucket
	mu   sync.Mutex
	gets []rangeGet
}

type rangeGet struct {
	key         string
	off, length int64
}

func (b *rangeSpy) GetRange(ctx context.Context, key string, off, length int64) ([]byte, error) {
	b.mu.Lock()
	b.gets = append(b.gets, rangeGet{key, off, length})
	b.mu.Unlock()
	return b.Bucket.GetRange(ctx, key, off, length)
}

// A shard that is narrower than the key bucket of an object holds a part of the bucket. Here the objects have 6 bits, so a bucket is
// 2^26 keys, and the Ingester has 4096 shards of 2^20: 64 shards share each bucket. Each of them adopts the slice of the object, which is
// the whole bucket and so wider than its range, downloads the whole frame, keeps the streams of its own range, and marks its own range
// only. The object is complete only when all 64 have flushed, including those that had nothing to flush: the keys of the whole
// bucket are needed, because the StagingService does not know which shards hold which streams.
func TestShardsNarrowerThanABucketAdoptTheWholeBucketAndMarkOnlyTheirOwnRange(t *testing.T) {
	const bucket, perBucket = 5, 64
	rec := &rangeSpy{}
	spy := &stagingSpy{}
	var workers []int
	for i := bucket * perBucket; i < (bucket+1)*perBucket; i++ {
		workers = append(workers, i)
	}
	r := newRigWith(t, rigOpts{ingesters: 4096, staging: 2, bits: 6, workers: workers}, func(c *IngesterWorkerConfig) {
		if rec.Bucket == nil {
			rec.Bucket, spy.StagingServiceClientApi = c.Bucket, c.Staging
		}
		c.Bucket, c.Staging = rec, spy
	})
	ctx := context.Background()
	bucketLo, bucketHi := sharding.BucketKeys(bucket, 6)
	require.EqualValues(t, r.shards[bucket*perBucket].Lower, bucketLo)
	require.EqualValues(t, r.shards[(bucket+1)*perBucket-1].Upper, bucketHi)

	// streams in three of the narrow shards, two of them in the same shard
	a, b, c := bucket*perBucket+3, bucket*perBucket+40, bucket*perBucket+63
	inA := labelsIn(t, uint32(r.shards[a].Lower), uint32(r.shards[a].Upper), 2, "a")
	inB := labelsIn(t, uint32(r.shards[b].Lower), uint32(r.shards[b].Upper), 1, "b")
	inC := labelsIn(t, uint32(r.shards[c].Lower), uint32(r.shards[c].Upper), 1, "c")
	r.push(
		item{"t", inA[0], []staging.Entry{se(0, "a0")}}, item{"t", inA[1], []staging.Entry{se(1, "a1")}},
		item{"t", inB[0], []staging.Entry{se(2, "b0")}}, item{"t", inC[0], []staging.Entry{se(3, "c0")}},
	)
	frame := r.lastObj.Groups
	require.Len(t, frame, 1, "one bucket has data")
	require.EqualValues(t, bucket, frame[0].Bucket)
	require.Equal(t, 6, r.lastObj.Bits)

	r.syncAll()
	require.Len(t, r.workers, perBucket)
	for _, w := range r.workers {
		sl := r.slicesOf(w.cfg.Shard)
		require.Len(t, sl, 1, "every shard of the bucket adopts the object, whether it has streams in it or not: %s", w.cfg.Shard.ID)
		require.EqualValues(t, bucketLo, sl[0].KeyLo, "the slice is the whole bucket, wider than the shard")
		require.EqualValues(t, bucketHi, sl[0].KeyHi)
		require.EqualValues(t, frame[0].Offset, sl[0].Offset)
		require.EqualValues(t, frame[0].Length, sl[0].Length)
	}
	require.Len(t, rec.gets, perBucket, "one read for each shard")
	for _, g := range rec.gets {
		require.Equal(t, rangeGet{r.lastPath, frame[0].Offset, frame[0].Length}, g, "the whole frame")
	}

	// each keeps the streams of its range, and nothing else
	streams := func(idx int) int {
		st, err := r.workers[idx-bucket*perBucket].localStore()
		require.NoError(t, err)
		return st.Stats().Streams
	}
	for i := bucket * perBucket; i < (bucket+1)*perBucket; i++ {
		want := map[int]int{a: 2, b: 1, c: 1}[i]
		require.Equal(t, want, streams(i), "streams of shard %d on disk", i)
	}
	got := r.workers[a-bucket*perBucket].mustQuery(t)
	require.Len(t, got, 2)
	require.Len(t, r.workers[b-bucket*perBucket].mustQuery(t), 1)
	require.Empty(t, r.workers[0].mustQuery(t))

	// the adopted marks cover the bucket exactly, 64 ranges of 2^20 keys: not one key more
	require.NotZero(t, len(spy.takeListPending()))
	r.reportAll()
	seen := map[[2]uint32]bool{}
	for _, call := range spy.takeReports() {
		require.Empty(t, call.req.Flushed)
		for _, m := range call.req.Adopted {
			require.Equal(t, r.lastPath, m.Path)
			require.EqualValues(t, 1<<20-1, m.KeyHi-m.KeyLo, "the shard's own range, not the bucket's")
			seen[[2]uint32{m.KeyLo, m.KeyHi}] = true
		}
	}
	require.Len(t, seen, perBucket)
	for _, w := range r.workers {
		require.True(t, seen[[2]uint32{uint32(w.cfg.Shard.Lower), uint32(w.cfg.Shard.Upper)}])
	}
	for _, sh := range r.stagingShards {
		require.Empty(t, r.pending(sh, bucketLo, bucketHi), "adopted by every shard of the bucket: nothing is left to list")
	}
	require.Zero(t, r.deletable(), "adopted is not flushed")

	// the runs are over; the shards flush one at a time, the one with nothing to flush last of all, and the object completes with it
	r.tick(r.span())
	r.syncAll()
	last := r.workers[0]
	require.Zero(t, streams(bucket*perBucket))
	flushed := 0
	for _, w := range r.workers[1:] {
		n, err := w.FlushOnce(ctx)
		require.NoError(t, err)
		flushed += n
		require.NoError(t, w.ReportSlicesOnce(ctx))
		require.Zero(t, r.deletable(), "63 of the 64 shards are not enough")
	}
	require.Equal(t, 4, flushed, "the four streams, each flushed by the shard that holds it")
	n, err := last.FlushOnce(ctx)
	require.NoError(t, err)
	require.Zero(t, n, "this shard has nothing to flush")
	require.Zero(t, r.deletable(), "and its mark is not sent yet")
	require.NoError(t, last.ReportSlicesOnce(ctx))
	require.Equal(t, 1, r.deletable(), "the last shard's flushed mark completes the object, though it had no data")
	for _, call := range spy.takeReports() {
		require.Empty(t, call.req.Adopted, "adopted already")
		for _, m := range call.req.Flushed {
			require.EqualValues(t, 1<<20-1, m.KeyHi-m.KeyLo, "the shard's own range")
		}
	}

	gc := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: r.bucket})
	collected, err := gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, collected)
	require.Equal(t, map[string][]string{
		canonOf(inA[0]): {fmt.Sprintf("%d:a0", ts(0))}, canonOf(inA[1]): {fmt.Sprintf("%d:a1", ts(1))},
		canonOf(inB[0]): {fmt.Sprintf("%d:b0", ts(2))}, canonOf(inC[0]): {fmt.Sprintf("%d:c0", ts(3))},
	}, lineSet(r.stored("t", anyApp, 0, 1<<62)), "every line is in the Indexer once")
}

// mustQuery is the recent read of every stream of tenant "t".
func (w *IngesterWorker) mustQuery(t *testing.T) []StreamResult {
	t.Helper()
	res, err := w.Query(context.Background(), "t", anyApp, 0, 1<<62)
	require.NoError(t, err)
	return res
}

// canonOf is the canonical form of a label set, which is what a stream is called in the results.
func canonOf(labels map[string]string) string {
	return fmt.Sprintf(`{app="%s"}`, labels["app"])
}

// Objects written with different key bucket bits are adopted and completed side by side: a bucket is a prefix of the key, so the
// marks of a shard are key ranges that fit every one of them, whatever the bits. Here the Ingester has 128 shards of 2^25 keys, so a
// bucket of 6 bits (2^26) holds two shards, and the buckets of 8, 10 and 16 bits are inside a shard.
func TestObjectsOfDifferentBitsCompleteInOneRun(t *testing.T) {
	r := newRigWith(t, rigOpts{ingesters: 128, staging: 2}, nil)
	ctx := context.Background()
	want := map[string][]string{}
	bitsOf := map[string]int{}
	for i, bits := range []int{6, 8, 10, 16} {
		var its []item
		for k := 0; k < 5; k++ {
			l := map[string]string{"app": fmt.Sprintf("s%d", k)}
			line := fmt.Sprintf("bits %d stream %d", bits, k)
			its = append(its, item{"t", l, []staging.Entry{se(int64(i*10+k), line)}})
			want[canonOf(l)] = append(want[canonOf(l)], fmt.Sprintf("%d:%s", ts(int64(i*10+k)), line))
		}
		r.pushBits(bits, its...)
		bitsOf[r.lastPath] = bits
		require.Equal(t, bits, r.lastObj.Bits)
	}
	for k := range want {
		sort.Strings(want[k])
	}

	r.syncAll()
	narrower, aligned := 0, 0
	for _, w := range r.workers {
		for _, s := range r.slicesOf(w.cfg.Shard) {
			if s.KeyLo < uint32(w.cfg.Shard.Lower) || s.KeyHi > uint32(w.cfg.Shard.Upper) {
				narrower++
				require.Equal(t, 6, bitsOf[s.ObjectPath], "only a 6-bit bucket is wider than a shard here")
			} else {
				aligned++
				require.EqualValues(t, w.cfg.Shard.Lower, s.KeyLo)
				require.EqualValues(t, w.cfg.Shard.Upper, s.KeyHi)
			}
		}
	}
	require.NotZero(t, narrower, "the test needs a slice wider than its shard")
	require.NotZero(t, aligned)

	r.reportAll()
	require.Equal(t, 4, r.registered())
	r.settle()
	r.reportAll()
	require.Equal(t, 4, r.deletable(), "all four objects complete, whatever their bits")
	n, err := NewStagingGC(StagingGCConfig{Staging: r.stg, StagingLayout: r.stagingLayout, Bucket: r.bucket}).GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 4, n)
	for _, w := range r.workers {
		require.Empty(t, r.owed(w.cfg.Shard))
	}
	require.Equal(t, want, lineSet(r.stored("t", anyApp, 0, 1<<62)), "every line of every object, once")
}
