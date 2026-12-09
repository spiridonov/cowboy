package workers

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/staging"
)

// A flush reads, cuts and uploads the runs of a batch FlushConcurrency at a time, and what comes of it does not depend on the number:
// the chunks, the registration, the progress and the finalized slices are the same.
func TestAFlushMakesTheSameChunksWhateverItsConcurrency(t *testing.T) {
	var its []item
	for i := 0; i < 60; i++ {
		var es []staging.Entry
		for j := 0; j < 5; j++ {
			es = append(es, se(int64(i*10+j), fmt.Sprintf("stream %d line %d", i, j)))
		}
		its = append(its, item{fmt.Sprintf("t%d", i%3), map[string]string{"app": fmt.Sprintf("s%d", i)}, es})
	}
	flush := func(concurrency int) map[string][]string {
		r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.FlushConcurrency = concurrency; c.FlushBatch = 25 })
		w := r.workers[0]
		r.push(its...)
		r.syncAll()
		r.tick(r.span())
		r.syncAll()
		n, err := w.FlushOnce(context.Background())
		require.NoError(t, err)
		require.Equal(t, 60, n)
		require.False(t, w.Unflushed())
		require.Empty(t, r.slicesOf(r.shards[0]), "the slice is finalized")
		return r.chunkLines()
	}
	one, many := flush(1), flush(8)
	require.Len(t, one, 60)
	require.Equal(t, one, many)
}

// A run that cannot be read fails the whole flush, whatever the others do: nothing is counted as flushed, and the next flush makes the same
// chunks again.
func TestAFlushThatFailsOnOneRunCountsNothingAsFlushed(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.FlushConcurrency = 8 })
	w := r.workers[0]
	var its []item
	for i := 0; i < 40; i++ {
		its = append(its, item{"t", map[string]string{"app": fmt.Sprintf("s%d", i)}, []staging.Entry{se(int64(i), "line")}})
	}
	r.push(its...)
	r.syncAll()
	r.tick(r.span())
	r.syncAll()

	// the labels of one stream are gone, as if the replica had not resolved them: its run fails to be cut
	w.mu.Lock()
	var gone labelKey
	for k := range w.labels {
		gone = k
		break
	}
	saved := w.labels[gone]
	delete(w.labels, gone)
	w.mu.Unlock()

	n, err := w.FlushOnce(context.Background())
	require.Error(t, err)
	require.Zero(t, n, "nothing is counted")
	require.True(t, w.Unflushed())
	require.NotEmpty(t, r.slicesOf(r.shards[0]), "and no slice is finalized")

	w.mu.Lock()
	w.labels[gone] = saved
	w.mu.Unlock()
	n, err = w.FlushOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 40, n)
	require.Empty(t, r.slicesOf(r.shards[0]))
}

func TestForEachConcurrently(t *testing.T) {
	t.Run("every index once, with at most the concurrency at a time", func(t *testing.T) {
		var seen [100]atomic.Int32
		var running, most atomic.Int32
		require.NoError(t, forEachConcurrently(context.Background(), 100, 6, func(i int) error {
			c := running.Add(1)
			for {
				m := most.Load()
				if c <= m || most.CompareAndSwap(m, c) {
					break
				}
			}
			time.Sleep(time.Millisecond)
			seen[i].Add(1)
			running.Add(-1)
			return nil
		}))
		for i := range seen {
			require.EqualValues(t, 1, seen[i].Load(), "index %d", i)
		}
		require.LessOrEqual(t, most.Load(), int32(6))
		require.Greater(t, most.Load(), int32(1), "and they do run together")
	})
	t.Run("the first error stops the rest from starting", func(t *testing.T) {
		var calls atomic.Int32
		boom := errors.New("boom")
		err := forEachConcurrently(context.Background(), 1000, 4, func(i int) error {
			calls.Add(1)
			if i == 3 {
				return boom
			}
			time.Sleep(time.Millisecond)
			return nil
		})
		require.ErrorIs(t, err, boom)
		require.Less(t, calls.Load(), int32(100))
	})
	t.Run("a context that has ended is an error, and nothing is started", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		var calls atomic.Int32
		err := forEachConcurrently(ctx, 10, 4, func(int) error { calls.Add(1); return nil })
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, calls.Load())
	})
	t.Run("nothing to do is not an error", func(t *testing.T) {
		require.NoError(t, forEachConcurrently(context.Background(), 0, 4, func(int) error { return errors.New("never") }))
	})
}

// Uploads that fail while many runs are being cut at once: the flush ends with an error, counts nothing, and the next one does it again.
func TestAFlushWhoseUploadsFailWhileManyRunsAreCutCountsNothing(t *testing.T) {
	var puts atomic.Int32
	var fail atomic.Bool
	fail.Store(true)
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.FlushConcurrency = 8 })
	w := r.workers[0]
	w.cfg.Bucket = &hookBucket{Bucket: r.bucket, beforePut: func(k string) error {
		if fail.Load() && strings.HasPrefix(k, "chunks/") && puts.Add(1)%7 == 0 {
			return errors.New("injected put failure")
		}
		return nil
	}}
	var its []item
	for i := 0; i < 100; i++ {
		its = append(its, item{"t", map[string]string{"app": fmt.Sprintf("s%d", i)}, []staging.Entry{se(int64(i), "line")}})
	}
	r.push(its...)
	r.syncAll()
	r.tick(r.span())
	r.syncAll()

	n, err := w.FlushOnce(context.Background())
	require.Error(t, err)
	require.Zero(t, n)
	require.True(t, w.Unflushed())
	require.NotEmpty(t, r.slicesOf(r.shards[0]))

	fail.Store(false)
	n, err = w.FlushOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 100, n)
	require.Empty(t, r.slicesOf(r.shards[0]))
}
