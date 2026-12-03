package workers

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/objstore"
	"github.com/spiridonov/cowboy/pkg/staging"
)

// laggingBucket answers a range GET after a delay that depends on the object, and counts how many are waiting at once.
type laggingBucket struct {
	objstore.Bucket
	delay func(key string) time.Duration

	mu       sync.Mutex
	inFlight int
	maxSeen  int
	failKey  string // a key that fails while failing is set
	failing  bool
}

func (b *laggingBucket) GetRange(ctx context.Context, key string, off, length int64) ([]byte, error) {
	b.mu.Lock()
	b.inFlight++
	b.maxSeen = max(b.maxSeen, b.inFlight)
	failing := b.failing && key == b.failKey
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.inFlight--
		b.mu.Unlock()
	}()
	if b.delay != nil {
		select {
		case <-time.After(b.delay(key)):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if failing {
		return nil, fmt.Errorf("the object store does not answer for %s", key)
	}
	return b.Bucket.GetRange(ctx, key, off, length)
}

func (b *laggingBucket) stats() (inFlight, maxSeen int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.inFlight, b.maxSeen
}

// pushSameStream makes n staging objects that each hold a line of the same stream, in order of time.
func pushSameStream(r *rig, n int) {
	labels := map[string]string{"app": "one"}
	for i := 0; i < n; i++ {
		r.push(item{"t", labels, []staging.Entry{se(int64(i), fmt.Sprintf("line %03d", i))}})
	}
}

// linesOf is what a recent read finds of the stream "one", in order.
func linesOf(t *testing.T, w *IngesterWorker, r *rig) []string {
	t.Helper()
	res := r.recent("t", nil, 0, ts(1000000))
	var out []string
	for _, es := range res {
		for _, e := range es {
			out = append(out, e.Line)
		}
	}
	return out
}

// A sync fetches up to DownloadConcurrency slices at once, and no more.
func TestSlicesAreFetchedAtOnceUpToTheLimit(t *testing.T) {
	for _, limit := range []int{1, 4, 16} {
		t.Run(fmt.Sprint("limit ", limit), func(t *testing.T) {
			r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.DownloadConcurrency = limit })
			w := r.workers[0]
			ctx := context.Background()
			pushSameStream(r, 40)
			require.NoError(t, w.PollOnce(ctx))
			b := &laggingBucket{Bucket: r.bucket, delay: func(string) time.Duration { return 10 * time.Millisecond }}
			w.cfg.Bucket = b
			t0 := time.Now()
			require.NoError(t, w.SyncSlicesOnce(ctx))
			took := time.Since(t0)
			inFlight, maxSeen := b.stats()
			require.Zero(t, inFlight, "no fetch is left running when the sync returns")
			require.Equal(t, limit, maxSeen, "as many at once as the limit allows, and not more")
			require.Equal(t, 40, w.nHeld)
			require.Len(t, linesOf(t, w, r), 40, "every line is stored")
			if limit == 16 {
				require.Less(t, took, 40*10*time.Millisecond/3, "the waits overlap: 40 slices of 10 ms are a good deal faster than one after another")
			}
		})
	}
}

func TestTheDefaultNumberOfFetchesAtOnceIsSixteen(t *testing.T) {
	r := newRig(t, 1, nil)
	require.Equal(t, 16, r.workers[0].cfg.DownloadConcurrency)
}

// Slices that come back in any order are appended in the order of their numbers: the store takes the records of a stream in that order
// and drops one that is out of it without a word, so a line that is missing is the sign.
func TestSlicesThatComeBackOutOfOrderAreAppendedInOrder(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.DownloadConcurrency = 8 })
	w := r.workers[0]
	ctx := context.Background()
	pushSameStream(r, 24)
	require.NoError(t, w.PollOnce(ctx))
	slot := map[string]int{}
	for i, p := range r.paths {
		slot[p] = i
	}
	// the first slices are the slowest, so the last of a window answer first
	w.cfg.Bucket = &laggingBucket{Bucket: r.bucket, delay: func(key string) time.Duration {
		return time.Duration(24-slot[key]) * 2 * time.Millisecond
	}}
	require.NoError(t, w.SyncSlicesOnce(ctx))
	got := linesOf(t, w, r)
	require.Len(t, got, 24)
	for i, l := range got {
		require.Equal(t, fmt.Sprintf("line %03d", i), l)
	}
	require.Equal(t, 24, w.nHeld)
	requireViewIsTheCores(t, r, w, time.Hour)
}

// A slice that cannot be fetched stops the appending at that slice: the ones before it are held and stored, it and the ones after it
// are tried again at the next sync, in order, and nothing is left running.
func TestAFailedFetchStopsTheAppendingThereAndTheNextSyncDoesTheRest(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.DownloadConcurrency = 4 })
	w := r.workers[0]
	ctx := context.Background()
	pushSameStream(r, 10)
	require.NoError(t, w.PollOnce(ctx))
	b := &laggingBucket{Bucket: r.bucket, failKey: r.paths[4], failing: true, delay: func(string) time.Duration { return 3 * time.Millisecond }}
	w.cfg.Bucket = b

	require.Error(t, w.SyncSlicesOnce(ctx))
	inFlight, _ := b.stats()
	require.Zero(t, inFlight, "the fetches that were started have ended")
	require.Equal(t, 4, w.nHeld, "slices 1 to 4 are appended and held")
	require.Len(t, w.todo, 6, "the fifth and the ones after it wait")
	require.EqualValues(t, 5, w.todo[0].Seq)
	require.Equal(t, []string{"line 000", "line 001", "line 002", "line 003"}, linesOf(t, w, r))

	b.mu.Lock()
	b.failing = false
	b.mu.Unlock()
	require.NoError(t, w.SyncSlicesOnce(ctx))
	require.Equal(t, 10, w.nHeld)
	require.Empty(t, w.todo)
	got := linesOf(t, w, r)
	require.Len(t, got, 10)
	for i, l := range got {
		require.Equal(t, fmt.Sprintf("line %03d", i), l)
	}
	requireViewIsTheCores(t, r, w, time.Hour)
}

// A sync whose context ends returns, with no fetch left behind.
func TestASyncThatIsCancelledLeavesNoFetchBehind(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.DownloadConcurrency = 8 })
	w := r.workers[0]
	pushSameStream(r, 20)
	require.NoError(t, w.PollOnce(context.Background()))
	b := &laggingBucket{Bucket: r.bucket, delay: func(string) time.Duration { return time.Second }}
	w.cfg.Bucket = b
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.SyncSlicesOnce(ctx) }()
	require.Eventually(t, func() bool { in, _ := b.stats(); return in == 8 }, 5*time.Second, time.Millisecond)
	cancel()
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the sync did not return when its context ended")
	}
	inFlight, _ := b.stats()
	require.Zero(t, inFlight)
	require.Equal(t, 0, w.nHeld)
	require.Len(t, w.todo, 20, "nothing is lost: the next sync does them")
}

// pushManyStreams makes n staging objects that each hold a line of each of the given number of streams.
func pushManyStreams(r *rig, objects, streams int) {
	for o := 0; o < objects; o++ {
		var items []item
		for s := 0; s < streams; s++ {
			items = append(items, item{"t", map[string]string{"app": fmt.Sprintf("s%02d", s)}, []staging.Entry{se(int64(o), fmt.Sprintf("s%02d object %02d", s, o))}})
		}
		r.push(items...)
	}
}

// The streams of a slice are appended at once, up to AppendConcurrency, and the store ends up the same whatever the number: the same
// lines in each stream, in the order of the slices, and the same view of the core.
func TestTheStreamsOfASliceAreStoredTheSameWhateverTheAppendConcurrency(t *testing.T) {
	var want map[string][]string
	for _, conc := range []int{1, 2, 8, 64} {
		t.Run(fmt.Sprint("append concurrency ", conc), func(t *testing.T) {
			r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.AppendConcurrency = conc })
			w := r.workers[0]
			ctx := context.Background()
			pushManyStreams(r, 12, 30)
			require.NoError(t, w.PollOnce(ctx))
			require.NoError(t, w.SyncSlicesOnce(ctx))
			require.Equal(t, 12, w.nHeld)
			got := map[string][]string{}
			for labels, es := range r.recent("t", nil, 0, ts(1000)) {
				for _, e := range es {
					got[labels] = append(got[labels], e.Line)
				}
			}
			require.Len(t, got, 30)
			for labels, lines := range got {
				require.Len(t, lines, 12, labels)
				for o, l := range lines {
					require.Contains(t, l, fmt.Sprintf("object %02d", o), "%s: the lines are in the order of the slices", labels)
				}
			}
			if want == nil {
				want = got
			}
			require.Equal(t, want, got)
			requireViewIsTheCores(t, r, w, time.Hour)
		})
	}
}

func TestTheDefaultNumberOfAppendsAtOnce(t *testing.T) {
	r := newRig(t, 1, nil)
	n := r.workers[0].cfg.AppendConcurrency
	require.GreaterOrEqual(t, n, 1)
	require.LessOrEqual(t, n, 8)
}

// A slice of which some streams cannot be appended is not held, and the records that were appended stay: the next sync appends the
// others and no stream has a record twice.
func TestASliceThatIsPartlyAppendedIsFinishedByTheNextSync(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can write to a file whatever its mode")
	}
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.AppendConcurrency = 8 })
	w := r.workers[0]
	ctx := context.Background()
	pushManyStreams(r, 1, 20)
	require.NoError(t, w.PollOnce(ctx))
	require.NoError(t, w.SyncSlicesOnce(ctx))
	require.Equal(t, 1, w.nHeld)

	// the second slice: half of the files cannot be written
	r.push(manyStreamsItem(1, 20)...)
	require.NoError(t, w.PollOnce(ctx))
	var files []string
	require.NoError(t, filepath.WalkDir(mustStore(t, w).Dir(), func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			files = append(files, p)
		}
		return err
	}))
	sort.Strings(files)
	require.Len(t, files, 20)
	for _, f := range files[:10] {
		require.NoError(t, os.Chmod(f, 0o400))
	}
	require.Error(t, w.SyncSlicesOnce(ctx))
	require.Equal(t, 1, w.nHeld, "the second slice is not held")
	require.Len(t, w.todo, 1)

	for _, f := range files[:10] {
		require.NoError(t, os.Chmod(f, 0o600))
	}
	require.NoError(t, w.SyncSlicesOnce(ctx))
	require.Equal(t, 2, w.nHeld)
	for labels, es := range r.recent("t", nil, 0, ts(1000)) {
		require.Len(t, es, 2, "%s has each of its two lines once", labels)
		require.Contains(t, es[0].Line, "object 00")
		require.Contains(t, es[1].Line, "object 01")
	}
	requireViewIsTheCores(t, r, w, time.Hour)
}

func manyStreamsItem(o, streams int) []item {
	var items []item
	for s := 0; s < streams; s++ {
		items = append(items, item{"t", map[string]string{"app": fmt.Sprintf("s%02d", s)}, []staging.Entry{se(int64(o), fmt.Sprintf("s%02d object %02d", s, o))}})
	}
	return items
}
