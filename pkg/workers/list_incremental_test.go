package workers

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/objstore"
)

// listSpy is an Ingester client that records the ListSlices calls, and can answer one of them with something else.
type listSpy struct {
	coreapis.IngesterClientApi

	mu     sync.Mutex
	afters []uint64 // AfterSeq of each call
	slices int      // slices the core returned, in all
	// answer, if set, is asked before the core is: it can return a response of its own (handled) for a call
	answer func(req *corepb.ListSlicesRequest) (resp *corepb.ListSlicesResponse, handled bool)
}

func (s *listSpy) ListSlices(ctx context.Context, req *corepb.ListSlicesRequest, shardID string, opts ...mrpc.CallOption) (*corepb.ListSlicesResponse, error) {
	s.mu.Lock()
	s.afters = append(s.afters, req.AfterSeq)
	answer := s.answer
	s.mu.Unlock()
	if answer != nil {
		if r, ok := answer(req); ok {
			return r, nil
		}
	}
	r, err := s.IngesterClientApi.ListSlices(ctx, req, shardID, opts...)
	if err == nil {
		s.mu.Lock()
		s.slices += len(r.Slices)
		s.mu.Unlock()
	}
	return r, err
}

func (s *listSpy) calls() []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]uint64(nil), s.afters...)
}

func withListPage(t *testing.T, n int) {
	t.Helper()
	old := listPage
	listPage = n
	t.Cleanup(func() { listPage = old })
}

// truth is what the core says, read in full: the slices that are not finalized, the clock and the finalized prefix.
func truth(t *testing.T, r *rig) (slices []*corepb.SliceInfo, clock int64, prefix uint64) {
	t.Helper()
	var after uint64
	for {
		l, err := r.ing.ListSlices(context.Background(), &corepb.ListSlicesRequest{AfterSeq: after, Limit: 1000}, r.shards[0].ID)
		require.NoError(t, err)
		if after == 0 {
			clock = l.Clock
		}
		prefix = max(prefix, l.Finalized)
		slices = append(slices, l.Slices...)
		if len(l.Slices) < 1000 {
			return slices, clock, prefix
		}
		after = l.Slices[len(l.Slices)-1].Seq
	}
}

// requireViewIsTheCores checks what the worker knows of the core's slices against the core, after a sync with nothing else going on.
func requireViewIsTheCores(t *testing.T, r *rig, w *IngesterWorker, retain time.Duration) {
	t.Helper()
	slices, clock, prefix := truth(t, r)
	w.mu.RLock()
	defer w.mu.RUnlock()
	require.Len(t, w.listed, len(slices), "the slices that are not finalized")
	paths := map[string]struct{}{}
	inCore := map[uint64]bool{}
	for i, s := range slices {
		require.Equal(t, sliceMeta{s.Seq, s.AdoptedAt, s.ObjectPath}, w.listed[i], "slice %d of the list", i)
		paths[s.ObjectPath] = struct{}{}
		inCore[s.Seq] = true
		ls := w.slices[s.Seq]
		require.NotNil(t, ls, "slice %d is downloaded", s.Seq)
		require.False(t, ls.gone, "and counts")
	}
	require.Equal(t, paths, w.listedPaths, "the objects the core has for sure")
	require.Equal(t, len(w.listed), w.nHeld, "every listed slice is held")
	for seq, ls := range w.slices {
		if inCore[seq] {
			continue
		}
		require.True(t, ls.gone, "slice %d is held and not listed: it is finalized", seq)
		require.Less(t, clock-ls.goneAt, int64(retain), "and is not kept past the retain period")
	}
	require.Equal(t, prefix, w.prefix)
	require.Equal(t, clock, w.clock)
	require.Equal(t, prefix, w.forgotten, "the store was told that everything up to the prefix is finalized")
	require.Empty(t, w.todo)
	if n := len(slices); n > 0 {
		require.Equal(t, slices[n-1].Seq, w.maxSeen)
		require.Equal(t, slices[0].Seq-1, prefix, "the prefix is the number before the first slice that is listed")
	}
}

func finalizeCore(t *testing.T, r *rig, seq uint64) {
	t.Helper()
	_, err := r.ing.FinalizeThrough(context.Background(), &corepb.FinalizeThroughRequest{Seq: seq}, r.shards[0].ID)
	require.NoError(t, err)
}

func gcCore(t *testing.T, r *rig) {
	t.Helper()
	_, err := r.ing.RunGC(context.Background(), &corepb.RunGCRequest{}, r.shards[0].ID)
	require.NoError(t, err)
}

// The sync asks the core for the slices after the last one it has listed, and only gets those: what the core holds that is not
// finalized is not read again.
func TestASyncListsOnlyTheSlicesAfterTheLastOneItHas(t *testing.T) {
	r := newRig(t, 1, nil)
	w := r.workers[0]
	spy := &listSpy{IngesterClientApi: r.ing}
	w.cfg.Ingester = spy
	ctx := context.Background()
	streams := fiveStreams()
	for i := 0; i < 3; i++ {
		r.push(streams[i])
	}
	require.NoError(t, w.PollOnce(ctx))
	require.NoError(t, w.SyncSlicesOnce(ctx))
	require.Equal(t, []uint64{0}, spy.calls())
	require.Equal(t, 3, spy.slices)

	for i := 3; i < 5; i++ {
		r.push(streams[i])
	}
	require.NoError(t, w.PollOnce(ctx))
	require.NoError(t, w.SyncSlicesOnce(ctx))
	require.Equal(t, []uint64{0, 3}, spy.calls(), "from the last slice it has")
	require.Equal(t, 5, spy.slices, "and the core returned only the two new ones")

	require.NoError(t, w.SyncSlicesOnce(ctx))
	require.Equal(t, []uint64{0, 3, 5}, spy.calls())
	require.Equal(t, 5, spy.slices, "nothing new, nothing returned")

	finalizeCore(t, r, 3)
	require.NoError(t, w.SyncSlicesOnce(ctx))
	require.Equal(t, []uint64{0, 3, 5, 5}, spy.calls())
	require.Equal(t, 5, spy.slices, "the finalized slices are not read: the prefix says so")
	require.Equal(t, []uint64{4, 5}, seqsOf(w.listed))
	require.Len(t, w.listedPaths, 2)
	require.Equal(t, 2, w.nHeld)
	for _, seq := range []uint64{1, 2, 3} {
		require.True(t, w.slices[seq].gone, "slice %d is held and finalized", seq)
	}
	require.EqualValues(t, 3, w.forgotten)
	requireViewIsTheCores(t, r, w, time.Hour)
}

func seqsOf(m []sliceMeta) []uint64 {
	var out []uint64
	for _, x := range m {
		out = append(out, x.seq)
	}
	return out
}

// Whatever the core does, adopts, finalizes, purges and moves its clock, in any order and as many times between two syncs, the view
// of the worker after a sync is the core's: the same slices, the same paths, the same prefix and clock, the slices it holds counted
// until they are finalized and a retain period has passed, and every listed slice downloaded. With pages of three slices.
func TestTheWorkersViewAfterASyncIsTheCoresWhateverTheCoreDid(t *testing.T) {
	withListPage(t, 3)
	for seed := int64(1); seed <= 25; seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			const retain = 5 * time.Second
			r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.LocalRetain = retain })
			w := r.workers[0]
			ctx := context.Background()
			rng := rand.New(rand.NewSource(seed))
			streams := fiveStreams()
			var last uint64
			for step := 0; step < 80; step++ {
				for ops := 1 + rng.Intn(3); ops > 0; ops-- {
					switch rng.Intn(6) {
					case 0, 1:
						for n := 1 + rng.Intn(4); n > 0; n-- {
							r.push(streams[rng.Intn(len(streams))])
						}
						require.NoError(t, w.PollOnce(ctx))
						p, err := r.ing.GetProgress(ctx, &corepb.GetProgressRequest{}, r.shards[0].ID)
						require.NoError(t, err)
						last = p.LastSeq
					case 2, 3:
						finalizeCore(t, r, uint64(1+rng.Intn(int(last)+2))) // a seq of 0 is refused, and one past the last finalizes all
					case 4:
						gcCore(t, r)
					default:
						r.tick(time.Duration(rng.Intn(4)) * time.Second)
					}
				}
				require.NoError(t, w.SyncSlicesOnce(ctx), "step %d", step)
				requireViewIsTheCores(t, r, w, retain)
			}
			// time passes: what is finalized and held is let go
			r.tick(2 * retain)
			require.NoError(t, w.SyncSlicesOnce(ctx))
			requireViewIsTheCores(t, r, w, retain)
			for seq, ls := range w.slices {
				require.False(t, ls.gone, "slice %d is held, finalized and past the retain period", seq)
			}
		})
	}
}

// A worker that starts later, or starts over, lists everything once and ends with the same view as one that has followed the core.
func TestAWorkerThatStartsLaterHasTheSameView(t *testing.T) {
	r := newRig(t, 1, nil)
	w := r.workers[0]
	ctx := context.Background()
	streams := fiveStreams()
	for i := 0; i < 5; i++ {
		r.push(streams[i])
		require.NoError(t, w.PollOnce(ctx))
		require.NoError(t, w.SyncSlicesOnce(ctx))
	}
	finalizeCore(t, r, 2)
	require.NoError(t, w.SyncSlicesOnce(ctx))

	cfg := w.cfg
	cfg.Dir = t.TempDir()
	late := NewIngesterWorker(cfg)
	t.Cleanup(late.Stop)
	spy := &listSpy{IngesterClientApi: r.ing}
	late.cfg.Ingester = spy
	require.NoError(t, late.SyncSlicesOnce(ctx))
	require.Equal(t, []uint64{0}, spy.calls())
	require.Equal(t, 3, spy.slices, "the slices that are not finalized")
	requireViewIsTheCores(t, r, late, time.Hour)
	require.Equal(t, w.listed, late.listed)
	require.Equal(t, w.prefix, late.prefix)
}

// A slice that cannot be downloaded is tried again at the next sync, and the slices after it wait for it, so that the lines of a
// stream go into the store in the order of the slices.
func TestASliceThatFailsToDownloadIsTriedAgainBeforeTheOnesAfterIt(t *testing.T) {
	r := newRig(t, 1, nil)
	w := r.workers[0]
	ctx := context.Background()
	streams := fiveStreams()
	r.push(streams[0])
	bad := r.lastPath
	r.push(streams[1])
	r.push(streams[2])
	require.NoError(t, w.PollOnce(ctx))
	fb := &failingBucket{Bucket: r.bucket, fail: map[string]bool{bad: true}}
	w.cfg.Bucket = fb

	require.Error(t, w.SyncSlicesOnce(ctx))
	require.Equal(t, 0, w.nHeld, "nothing is held: the slice that failed is the first")
	require.Len(t, w.listed, 3, "but all three are listed")
	require.Len(t, w.todo, 3)

	// the object store answers again
	fb.mu.Lock()
	fb.fail = map[string]bool{}
	fb.mu.Unlock()
	spy := &listSpy{IngesterClientApi: r.ing}
	w.cfg.Ingester = spy
	fetchedBefore := len(fb.order())
	require.NoError(t, w.SyncSlicesOnce(ctx))
	require.Equal(t, []uint64{3}, spy.calls(), "it asks for the slices after the three it has listed")
	require.Equal(t, 3, w.nHeld)
	require.Empty(t, w.todo)
	requireViewIsTheCores(t, r, w, time.Hour)
	require.ElementsMatch(t, []string{r.paths[0], r.paths[1], r.paths[2]}, fb.order()[fetchedBefore:], "all three were fetched again: what the first sync fetched of the slices after the one that failed was dropped")
}

// A slice that is finalized before this replica got to it is not downloaded.
func TestASliceThatIsFinalizedBeforeItIsDownloadedIsNotDownloaded(t *testing.T) {
	r := newRig(t, 1, nil)
	w := r.workers[0]
	ctx := context.Background()
	streams := fiveStreams()
	for i := 0; i < 3; i++ {
		r.push(streams[i])
	}
	require.NoError(t, w.PollOnce(ctx))
	fb := &failingBucket{Bucket: r.bucket, fail: map[string]bool{r.paths[0]: true}}
	w.cfg.Bucket = fb
	require.Error(t, w.SyncSlicesOnce(ctx))
	require.Len(t, w.todo, 3)

	fb.mu.Lock()
	fb.got = nil
	fb.mu.Unlock()
	finalizeCore(t, r, 2) // another replica flushed the first two
	require.NoError(t, w.SyncSlicesOnce(ctx))
	require.Equal(t, []string{r.paths[2]}, fb.order(), "only the third was downloaded")
	require.Equal(t, []uint64{3}, seqsOf(w.listed))
	require.Equal(t, 1, w.nHeld)
	require.EqualValues(t, 2, w.forgotten)
}

type failingBucket struct {
	objstore.Bucket
	mu   sync.Mutex
	fail map[string]bool
	got  []string
}

func (b *failingBucket) GetRange(ctx context.Context, key string, off, length int64) ([]byte, error) {
	b.mu.Lock()
	failing := b.fail[key]
	b.mu.Unlock()
	if failing {
		return nil, fmt.Errorf("the object store does not answer for %s", key)
	}
	data, err := b.Bucket.GetRange(ctx, key, off, length)
	if err == nil {
		b.mu.Lock()
		b.got = append(b.got, key)
		b.mu.Unlock()
	}
	return data, err
}

func (b *failingBucket) order() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.got...)
}

// An answer from a replica that is behind, which a leader that was deposed gives for a moment, moves nothing back: the clock, the
// prefix and the slices that are listed stay as they were.
func TestAnAnswerFromAReplicaThatIsBehindChangesNothing(t *testing.T) {
	r := newRig(t, 1, nil)
	w := r.workers[0]
	ctx := context.Background()
	streams := fiveStreams()
	r.push(streams[0])
	r.push(streams[1])
	require.NoError(t, w.PollOnce(ctx))
	old, err := r.ing.ListSlices(ctx, &corepb.ListSlicesRequest{}, r.shards[0].ID) // what a replica that stops there says from now on
	require.NoError(t, err)
	require.Len(t, old.Slices, 2)

	r.push(streams[2])
	require.NoError(t, w.PollOnce(ctx))
	finalizeCore(t, r, 1)
	r.tick(3 * time.Second)
	require.NoError(t, w.SyncSlicesOnce(ctx))
	requireViewIsTheCores(t, r, w, time.Hour)
	listed, clock, prefix := append([]sliceMeta(nil), w.listed...), w.clock, w.prefix
	require.Greater(t, clock, old.Clock)
	require.Greater(t, prefix, old.Finalized)

	w.cfg.Ingester = &listSpy{IngesterClientApi: r.ing, answer: func(req *corepb.ListSlicesRequest) (*corepb.ListSlicesResponse, bool) {
		// it has nothing after the slice the worker asks for, because it has not seen them
		return &corepb.ListSlicesResponse{Clock: old.Clock, Finalized: old.Finalized}, true
	}}
	require.NoError(t, w.SyncSlicesOnce(ctx))
	require.Equal(t, listed, w.listed)
	require.Equal(t, clock, w.clock, "the clock does not go back")
	require.Equal(t, prefix, w.prefix, "nor the prefix")
	require.Equal(t, 2, w.nHeld)
}

// A listing that does not fit what the worker knows is not believed: the worker starts again from the first slice at the next sync, and
// the slices it holds are not downloaded again.
func TestAListingThatDoesNotFitIsNotBelievedAndTheNextOneStartsOver(t *testing.T) {
	r := newRig(t, 1, nil)
	w := r.workers[0]
	ctx := context.Background()
	streams := fiveStreams()
	for i := 0; i < 3; i++ {
		r.push(streams[i])
	}
	require.NoError(t, w.PollOnce(ctx))
	require.NoError(t, w.SyncSlicesOnce(ctx))
	held := map[uint64]*localSlice{}
	for seq, ls := range w.slices {
		held[seq] = ls
	}
	finalizeCore(t, r, 1)

	for name, bad := range map[string]*corepb.ListSlicesResponse{
		"a slice that is not after the one asked for": {Slices: []*corepb.SliceInfo{{Seq: 2, ObjectPath: "x"}}, Clock: 1},
		"a slice the same answer says is finalized":   {Slices: []*corepb.SliceInfo{{Seq: 9, ObjectPath: "x"}}, Clock: 1, Finalized: 9},
	} {
		t.Run(name, func(t *testing.T) {
			spy := &listSpy{IngesterClientApi: r.ing}
			once := true
			spy.answer = func(*corepb.ListSlicesRequest) (*corepb.ListSlicesResponse, bool) {
				if once {
					once = false
					return bad, true
				}
				return nil, false
			}
			w.cfg.Ingester = spy
			require.Error(t, w.SyncSlicesOnce(ctx))
			require.Empty(t, w.listed, "what it believed is dropped")
			require.Empty(t, w.listedPaths)

			require.NoError(t, w.SyncSlicesOnce(ctx))
			require.Equal(t, []uint64{3, 0}, spy.calls(), "the one that was not believed asked after slice 3, and the next one starts from the first slice")
			requireViewIsTheCores(t, r, w, time.Hour)
			for seq, ls := range held {
				require.Same(t, ls, w.slices[seq], "slice %d is not downloaded again", seq)
			}
			require.True(t, w.slices[1].gone, "and a held slice that is finalized is found to be")
		})
	}
}

// Following the core with no change costs the core one call that returns nothing, whatever the number of slices that are not finalized.
func TestASyncWithNothingNewReadsNothing(t *testing.T) {
	r := newRig(t, 1, nil)
	w := r.workers[0]
	spy := &listSpy{IngesterClientApi: r.ing}
	w.cfg.Ingester = spy
	ctx := context.Background()
	streams := fiveStreams()
	for i := 0; i < 5; i++ {
		r.push(streams[i])
	}
	require.NoError(t, w.PollOnce(ctx))
	require.NoError(t, w.SyncSlicesOnce(ctx))
	read := spy.slices
	for i := 0; i < 20; i++ {
		require.NoError(t, w.SyncSlicesOnce(ctx))
	}
	require.Equal(t, read, spy.slices)
	require.Len(t, spy.calls(), 21, "one call each")
}
