package workers

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

// tally counts the calls a worker makes to the core of its shard that only the shard leader makes.
type tally struct {
	coreapis.IngesterClientApi

	mu sync.Mutex
	n  map[string]int
}

func newTally(inner coreapis.IngesterClientApi) *tally {
	return &tally{IngesterClientApi: inner, n: map[string]int{}}
}

func (t *tally) hit(name string) {
	t.mu.Lock()
	t.n[name]++
	t.mu.Unlock()
}

// calls is how many times the method was called.
func (t *tally) calls(name string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.n[name]
}

// leaderCalls is how many calls of the leader's methods there have been.
func (t *tally) leaderCalls() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := 0
	for _, name := range []string{"AdoptSlices", "Tick", "ListReports", "AckReports", "AdvanceStreams", "FinalizeThrough", "RunGC"} {
		n += t.n[name]
	}
	return n
}

func (t *tally) AdoptSlices(ctx context.Context, req *corepb.AdoptSlicesRequest, shardID string, opts ...mrpc.CallOption) (*corepb.AdoptSlicesResponse, error) {
	t.hit("AdoptSlices")
	return t.IngesterClientApi.AdoptSlices(ctx, req, shardID, opts...)
}

func (t *tally) Tick(ctx context.Context, req *corepb.TickRequest, shardID string, opts ...mrpc.CallOption) (*corepb.TickResponse, error) {
	t.hit("Tick")
	return t.IngesterClientApi.Tick(ctx, req, shardID, opts...)
}

func (t *tally) ListReports(ctx context.Context, req *corepb.ListReportsRequest, shardID string, opts ...mrpc.CallOption) (*corepb.ListReportsResponse, error) {
	t.hit("ListReports")
	return t.IngesterClientApi.ListReports(ctx, req, shardID, opts...)
}

func (t *tally) AckReports(ctx context.Context, req *corepb.AckReportsRequest, shardID string, opts ...mrpc.CallOption) (*corepb.AckReportsResponse, error) {
	t.hit("AckReports")
	return t.IngesterClientApi.AckReports(ctx, req, shardID, opts...)
}

func (t *tally) AdvanceStreams(ctx context.Context, req *corepb.AdvanceStreamsRequest, shardID string, opts ...mrpc.CallOption) (*corepb.AdvanceStreamsResponse, error) {
	t.hit("AdvanceStreams")
	return t.IngesterClientApi.AdvanceStreams(ctx, req, shardID, opts...)
}

func (t *tally) FinalizeThrough(ctx context.Context, req *corepb.FinalizeThroughRequest, shardID string, opts ...mrpc.CallOption) (*corepb.FinalizeThroughResponse, error) {
	t.hit("FinalizeThrough")
	return t.IngesterClientApi.FinalizeThrough(ctx, req, shardID, opts...)
}

func (t *tally) RunGC(ctx context.Context, req *corepb.RunGCRequest, shardID string, opts ...mrpc.CallOption) (*corepb.RunGCResponse, error) {
	t.hit("RunGC")
	return t.IngesterClientApi.RunGC(ctx, req, shardID, opts...)
}

func (t *tally) ListSlices(ctx context.Context, req *corepb.ListSlicesRequest, shardID string, opts ...mrpc.CallOption) (*corepb.ListSlicesResponse, error) {
	t.hit("ListSlices")
	return t.IngesterClientApi.ListSlices(ctx, req, shardID, opts...)
}

func (t *tally) GetStreamProgress(ctx context.Context, req *corepb.GetStreamProgressRequest, shardID string, opts ...mrpc.CallOption) (*corepb.GetStreamProgressResponse, error) {
	t.hit("GetStreamProgress")
	return t.IngesterClientApi.GetStreamProgress(ctx, req, shardID, opts...)
}

// fast makes the loops of a worker run every few milliseconds.
func fast(c *IngesterWorkerConfig) {
	c.SyncInterval, c.TickInterval, c.FlushInterval, c.GCInterval, c.ReportInterval = 5*time.Millisecond, 5*time.Millisecond, 5*time.Millisecond, 5*time.Millisecond, 5*time.Millisecond
}

// A replica that is not the leader follows the core and holds the lines, and does none of the leader's work: it does not poll the
// StagingService, tick, flush, finalize, report or purge (DESIGN.md 5.5). Start is the replica's part.
func TestTheReplicaLoopDoesNoneOfTheLeadersWork(t *testing.T) {
	r := newRig(t, 1, fast)
	w := r.workers[0]
	core := newTally(r.ing)
	w.cfg.Ingester = core
	r.push(fiveStreams()[:3]...)
	require.NoError(t, w.PollOnce(context.Background())) // what the leader did: adopt the object
	before := core.leaderCalls()
	require.Positive(t, before)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w.Start(ctx)
	defer w.Stop()
	require.Eventually(t, func() bool { return w.LocalSlices() == 1 }, 5*time.Second, 5*time.Millisecond, "the replica downloads the slice")
	require.Positive(t, core.calls("ListSlices"), "it follows the core")

	r.clock.Store(r.now() + int64(2*r.span())) // time has passed, and a leader would tick the core and flush now
	require.Never(t, func() bool { return core.leaderCalls() > before }, 200*time.Millisecond, 10*time.Millisecond,
		"no leader's call: no adopt, tick, report, finalize, advance or purge")
	require.True(t, w.Unflushed(), "and the lines are still unflushed on this replica")
	require.False(t, w.Leading())
}

// RunLeader is the leader's part: it polls and adopts, ticks, flushes, finalizes and reports, until its context ends, and then
// nothing more is done. The replica's loop runs next to it.
func TestRunLeaderDoesTheLeadersWorkUntilItsContextEnds(t *testing.T) {
	r := newRig(t, 1, fast)
	w := r.workers[0]
	core := newTally(r.ing)
	w.cfg.Ingester = core
	r.push(fiveStreams()[:3]...)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w.Start(ctx)
	defer w.Stop()
	require.Never(t, func() bool { return core.calls("AdoptSlices") > 0 }, 100*time.Millisecond, 10*time.Millisecond, "nothing is adopted before a leader runs")

	leaderCtx, stopLeading := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.RunLeader(leaderCtx, nil) }()
	require.Eventually(t, w.Leading, 5*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool { return len(r.slicesOf(r.shards[0])) == 1 }, 5*time.Second, 5*time.Millisecond, "the poll adopted the object")

	r.clock.Store(r.now() + int64(2*r.span())) // the clock moves with the next Tick, and the runs are over
	require.Eventually(t, r.settled, 10*time.Second, 5*time.Millisecond, "flushed, and the slice finalized")
	for _, name := range []string{"Tick", "AdvanceStreams", "FinalizeThrough", "ListReports", "AckReports", "RunGC"} {
		require.Positive(t, core.calls(name), name)
	}

	stopLeading()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("RunLeader did not return when its context ended")
	}
	require.False(t, w.Leading())
	after := core.leaderCalls()
	require.Never(t, func() bool { return core.leaderCalls() > after }, 100*time.Millisecond, 10*time.Millisecond, "a replica that stopped leading does no more of the leader's work")
	require.Positive(t, core.calls("ListSlices"), "while it goes on following the core")
	require.NoError(t, w.SyncSlicesOnce(context.Background()), "the store is still open")
}

// The leader's calls go to the core RunLeader is given, the shard's own, and the replica's reads of the core go to the client.
func TestRunLeaderSendsItsUpdatesToTheCoreItIsGiven(t *testing.T) {
	r := newRig(t, 1, fast)
	w := r.workers[0]
	client, own := newTally(r.ing), newTally(r.ing)
	w.cfg.Ingester = client
	r.push(fiveStreams()[:3]...)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w.Start(ctx)
	defer w.Stop()
	go func() { _ = w.RunLeader(ctx, own) }()
	require.Eventually(t, func() bool { return len(r.slicesOf(r.shards[0])) == 1 }, 5*time.Second, 5*time.Millisecond)
	r.clock.Store(r.now() + int64(2*r.span()))
	require.Eventually(t, r.settled, 10*time.Second, 5*time.Millisecond)

	require.Zero(t, client.leaderCalls(), "the client is not used for the leader's calls")
	require.Positive(t, own.calls("AdoptSlices"))
	require.Positive(t, own.calls("FinalizeThrough"))
	require.Zero(t, own.calls("ListSlices"), "and the replica's loop reads the core through the client")
	require.Positive(t, client.calls("ListSlices"))
}

// A worker that stops ends the leader's part with it and waits for it, and a leader's part that comes after the stop does not start.
func TestStoppingTheWorkerEndsRunLeader(t *testing.T) {
	r := newRig(t, 1, fast)
	w := r.workers[0]
	done := make(chan error, 1)
	go func() { done <- w.RunLeader(context.Background(), nil) }()
	require.Eventually(t, w.Leading, 5*time.Second, 5*time.Millisecond)

	w.Stop()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("RunLeader outlived the worker")
	}
	require.False(t, w.Leading())

	require.NoError(t, w.RunLeader(context.Background(), nil), "returns at once")
	require.False(t, w.Leading())
}

// fakes of the worker env of Monstera: they record what the leader sends through it
type fakeUpdater struct {
	coreapis.CowboyIngesterUpdaterApi
	mu    sync.Mutex
	calls []string
}

func (f *fakeUpdater) hit(name string) {
	f.mu.Lock()
	f.calls = append(f.calls, name)
	f.mu.Unlock()
}

func (f *fakeUpdater) AdoptSlices(context.Context, *corepb.AdoptSlicesRequest, ...mrpc.CallOption) (*corepb.AdoptSlicesResponse, error) {
	f.hit("AdoptSlices")
	return &corepb.AdoptSlicesResponse{}, nil
}

func (f *fakeUpdater) RunGC(context.Context, *corepb.RunGCRequest, ...mrpc.CallOption) (*corepb.RunGCResponse, error) {
	f.hit("RunGC")
	return &corepb.RunGCResponse{}, nil
}

func (f *fakeUpdater) AckReports(context.Context, *corepb.AckReportsRequest, ...mrpc.CallOption) (*corepb.AckReportsResponse, error) {
	f.hit("AckReports")
	return &corepb.AckReportsResponse{}, nil
}

func (f *fakeUpdater) FinalizeThrough(context.Context, *corepb.FinalizeThroughRequest, ...mrpc.CallOption) (*corepb.FinalizeThroughResponse, error) {
	f.hit("FinalizeThrough")
	return &corepb.FinalizeThroughResponse{}, nil
}

func (f *fakeUpdater) Tick(context.Context, *corepb.TickRequest, ...mrpc.CallOption) (*corepb.TickResponse, error) {
	f.hit("Tick")
	return &corepb.TickResponse{}, nil
}

func (f *fakeUpdater) AdvanceStreams(context.Context, *corepb.AdvanceStreamsRequest, ...mrpc.CallOption) (*corepb.AdvanceStreamsResponse, error) {
	f.hit("AdvanceStreams")
	return &corepb.AdvanceStreamsResponse{}, nil
}

type fakeReader struct {
	coreapis.CowboyIngesterReaderApi
	hits int
}

func (f *fakeReader) ListReports(context.Context, *corepb.ListReportsRequest) (*corepb.ListReportsResponse, error) {
	f.hits++
	return &corepb.ListReportsResponse{}, nil
}

// ShardCore sends the calls for the shard of the worker through the env, which proposes them through the shard's own Raft group
// under the term of the worker, and every other call, and every method the leader does not use, through the client.
func TestShardCoreSendsTheShardsOwnCallsThroughTheEnv(t *testing.T) {
	ctx := context.Background()
	upd, rd := &fakeUpdater{}, &fakeReader{}
	env := &coreapis.CowboyIngesterWorkerEnv{Shard: &cluster.Shard{Id: "s1"}, Updater: upd, Reader: rd}
	client := newTally(nil)
	c := ShardCore(clientFake{tally: client}, env)

	_, err := c.AdoptSlices(ctx, &corepb.AdoptSlicesRequest{}, "s1")
	require.NoError(t, err)
	_, err = c.RunGC(ctx, &corepb.RunGCRequest{}, "s1")
	require.NoError(t, err)
	_, err = c.AckReports(ctx, &corepb.AckReportsRequest{}, "s1")
	require.NoError(t, err)
	_, err = c.FinalizeThrough(ctx, &corepb.FinalizeThroughRequest{}, "s1")
	require.NoError(t, err)
	_, err = c.Tick(ctx, &corepb.TickRequest{}, "s1")
	require.NoError(t, err)
	_, err = c.AdvanceStreams(ctx, &corepb.AdvanceStreamsRequest{}, "s1")
	require.NoError(t, err)
	_, err = c.ListReports(ctx, &corepb.ListReportsRequest{}, "s1")
	require.NoError(t, err)
	require.Equal(t, []string{"AdoptSlices", "RunGC", "AckReports", "FinalizeThrough", "Tick", "AdvanceStreams"}, upd.calls)
	require.Equal(t, 1, rd.hits)
	require.Zero(t, client.leaderCalls())

	// another shard is not the worker's to write
	_, err = c.AdoptSlices(ctx, &corepb.AdoptSlicesRequest{}, "s2")
	require.NoError(t, err)
	_, err = c.Tick(ctx, &corepb.TickRequest{}, "s2")
	require.NoError(t, err)
	_, err = c.ListReports(ctx, &corepb.ListReportsRequest{}, "s2")
	require.NoError(t, err)
	require.Equal(t, 1, client.calls("AdoptSlices"))
	require.Equal(t, 1, client.calls("Tick"))
	require.Equal(t, 1, client.calls("ListReports"))
	require.Len(t, upd.calls, 6, "the env was not used for them")
	require.Equal(t, 1, rd.hits)

	// and what the leader does not use is the client's
	_, err = c.ListSlices(ctx, &corepb.ListSlicesRequest{}, "s1")
	require.NoError(t, err)
	require.Equal(t, 1, client.calls("ListSlices"))
}

// clientFake is a client that answers every call it is asked about with an empty response, and counts it.
type clientFake struct{ *tally }

func (c clientFake) AdoptSlices(ctx context.Context, req *corepb.AdoptSlicesRequest, _ string, _ ...mrpc.CallOption) (*corepb.AdoptSlicesResponse, error) {
	c.hit("AdoptSlices")
	return &corepb.AdoptSlicesResponse{}, nil
}

func (c clientFake) Tick(ctx context.Context, req *corepb.TickRequest, _ string, _ ...mrpc.CallOption) (*corepb.TickResponse, error) {
	c.hit("Tick")
	return &corepb.TickResponse{}, nil
}

func (c clientFake) ListReports(ctx context.Context, req *corepb.ListReportsRequest, _ string, _ ...mrpc.CallOption) (*corepb.ListReportsResponse, error) {
	c.hit("ListReports")
	return &corepb.ListReportsResponse{}, nil
}

func (c clientFake) ListSlices(ctx context.Context, req *corepb.ListSlicesRequest, _ string, _ ...mrpc.CallOption) (*corepb.ListSlicesResponse, error) {
	c.hit("ListSlices")
	return &corepb.ListSlicesResponse{}, nil
}

// blocking is an Ingester client that holds a call until the test lets it go, whatever the context says: a call to a node that is
// stopping does that.
type blocking struct {
	*tally
	method  string
	entered chan struct{}
	release chan struct{}
}

func (b *blocking) hold() {
	select {
	case b.entered <- struct{}{}:
	default:
	}
	<-b.release
}

func (b *blocking) ListSlices(ctx context.Context, req *corepb.ListSlicesRequest, shardID string, opts ...mrpc.CallOption) (*corepb.ListSlicesResponse, error) {
	if b.method == "ListSlices" {
		b.hold()
	}
	return b.tally.ListSlices(ctx, req, shardID, opts...)
}

func (b *blocking) Tick(ctx context.Context, req *corepb.TickRequest, shardID string, opts ...mrpc.CallOption) (*corepb.TickResponse, error) {
	if b.method == "Tick" {
		b.hold()
	}
	return b.tally.Tick(ctx, req, shardID, opts...)
}

func shortGraces(t *testing.T) {
	t.Helper()
	l, s := leaderStopGrace, stopGrace
	leaderStopGrace, stopGrace = 100*time.Millisecond, 100*time.Millisecond
	t.Cleanup(func() { leaderStopGrace, stopGrace = l, s })
}

// A call that does not return holds the leader's part up for the grace and no longer: Monstera asks a worker to end when the shard
// stops being led, and a node that is stopping can hold the calls of its workers until the stop is over.
func TestRunLeaderEndsAfterTheGraceWhateverACallDoes(t *testing.T) {
	shortGraces(t)
	r := newRig(t, 1, fast)
	w := r.workers[0]
	b := &blocking{tally: newTally(r.ing), method: "Tick", entered: make(chan struct{}, 1), release: make(chan struct{})}
	w.cfg.Ingester = b

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.RunLeader(ctx, nil) }()
	select {
	case <-b.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the tick loop never made its call")
	}
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("RunLeader waited for a call that does not return")
	}
	require.False(t, w.Leading())
	finish(t, w, b.release)
}

// And so does Stop: a worker that cannot be stopped in time is not waited for, and its store closes when its loop ends.
func TestStopDoesNotWaitForeverForALoopInACallThatDoesNotReturn(t *testing.T) {
	shortGraces(t)
	r := newRig(t, 1, fast)
	w := r.workers[0]
	b := &blocking{tally: newTally(r.ing), method: "ListSlices", entered: make(chan struct{}, 1), release: make(chan struct{})}
	w.cfg.Ingester = b
	w.Start(context.Background())
	select {
	case <-b.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the sync loop never made its call")
	}

	stopped := make(chan struct{})
	go func() { w.Stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop waited for a call that does not return")
	}
	close(b.release) // the call returns, and the loop, whose context is done, ends
	select {
	case <-w.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the worker never finished stopping")
	}
}

// RunReplica is the replica's part: it follows the core it is given, and does none of the leader's work. The slices and the progress of
// the streams are read from that core and not from the client, and when its context ends it stops and leaves the store open.
func TestRunReplicaFollowsTheCoreItIsGiven(t *testing.T) {
	r := newRig(t, 1, fast)
	w := r.workers[0]
	client, own := newTally(r.ing), newTally(r.ing)
	w.cfg.Ingester = client
	r.push(fiveStreams()[:3]...)
	require.NoError(t, w.PollOnce(context.Background())) // what the leader did
	before := client.leaderCalls()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.RunReplica(ctx, own) }()
	require.Eventually(t, w.Following, 5*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool { return w.LocalSlices() == 1 }, 5*time.Second, 5*time.Millisecond, "the replica downloads the slice")
	require.Positive(t, own.calls("ListSlices"), "it reads the core it was given")
	require.Positive(t, own.calls("GetStreamProgress"), "and the progress of the streams that are new to it")
	require.Zero(t, client.calls("ListSlices"), "not the client's")
	require.Zero(t, client.calls("GetStreamProgress"))
	require.False(t, w.Leading(), "and it is not the leader")
	r.clock.Store(r.now() + int64(2*r.span()))
	require.Never(t, func() bool { return own.leaderCalls() > 0 || client.leaderCalls() > before }, 150*time.Millisecond, 10*time.Millisecond,
		"none of the leader's work")

	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("RunReplica did not return when its context ended")
	}
	require.False(t, w.Following())
	require.NoError(t, w.SyncSlicesOnce(context.Background()), "the store is still open")
}

// The replica's part and the leader's run next to each other on the replica that leads, each with its own place to read and write.
func TestTheReplicaPartAndTheLeaderPartRunTogether(t *testing.T) {
	r := newRig(t, 1, fast)
	w := r.workers[0]
	ownReads, ownWrites := newTally(r.ing), newTally(r.ing)
	r.push(fiveStreams()[:3]...)
	ctx, cancel := context.WithCancel(context.Background())
	var parts sync.WaitGroup
	// both parts end before the test does: the rig closes the cores' store when the test is over, and a part that is still in a call then
	// reads from a closed database
	defer func() { cancel(); parts.Wait() }()
	parts.Add(2)
	go func() { defer parts.Done(); _ = w.RunReplica(ctx, ownReads) }()
	go func() { defer parts.Done(); _ = w.RunLeader(ctx, ownWrites) }()
	require.Eventually(t, func() bool { return w.Following() && w.Leading() }, 5*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool { return len(r.slicesOf(r.shards[0])) == 1 }, 5*time.Second, 5*time.Millisecond, "the leader adopted the object")
	require.Eventually(t, func() bool { return w.LocalSlices() == 1 }, 5*time.Second, 5*time.Millisecond, "and the replica downloaded it")
	r.clock.Store(r.now() + int64(2*r.span()))
	require.Eventually(t, r.settled, 10*time.Second, 5*time.Millisecond)
	require.Positive(t, ownReads.calls("ListSlices"))
	require.Zero(t, ownReads.leaderCalls(), "the reader is never asked for an update")
	require.Positive(t, ownWrites.calls("FinalizeThrough"))
	require.Zero(t, ownWrites.calls("ListSlices"), "and the writer is not asked to read")
}

// Stopping the worker ends RunReplica as well, and one that comes after the stop does not start.
func TestStoppingTheWorkerEndsRunReplica(t *testing.T) {
	r := newRig(t, 1, fast)
	w := r.workers[0]
	done := make(chan error, 1)
	go func() { done <- w.RunReplica(context.Background(), nil) }()
	require.Eventually(t, w.Following, 5*time.Second, 5*time.Millisecond)
	w.Stop()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("RunReplica outlived the worker")
	}
	require.False(t, w.Following())
	require.NoError(t, w.RunReplica(context.Background(), nil), "returns at once")
	require.False(t, w.Following())
}

// A read that does not return holds the replica's part up for the grace and no longer.
func TestRunReplicaEndsAfterTheGraceWhateverACallDoes(t *testing.T) {
	shortGraces(t)
	r := newRig(t, 1, fast)
	w := r.workers[0]
	b := &blocking{tally: newTally(r.ing), method: "ListSlices", entered: make(chan struct{}, 1), release: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.RunReplica(ctx, b) }()
	select {
	case <-b.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the sync loop never read")
	}
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("RunReplica waited for a read that does not return")
	}
	require.False(t, w.Following())
	finish(t, w, b.release)
}

// finish lets a call that did not return go, and waits until the worker has ended and closed its local store, so that nothing of it
// is writing when the test's directory is removed.
func finish(t *testing.T, w *IngesterWorker, release chan struct{}) {
	t.Helper()
	close(release)
	w.Stop()
	select {
	case <-w.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the worker never finished stopping")
	}
}

type fakeEnvReader struct {
	coreapis.CowboyIngesterReaderApi
	slices, progress, streams int
}

func (f *fakeEnvReader) ListSlices(context.Context, *corepb.ListSlicesRequest) (*corepb.ListSlicesResponse, error) {
	f.slices++
	return &corepb.ListSlicesResponse{}, nil
}

func (f *fakeEnvReader) GetProgress(context.Context, *corepb.GetProgressRequest) (*corepb.GetProgressResponse, error) {
	f.progress++
	return &corepb.GetProgressResponse{}, nil
}

func (f *fakeEnvReader) GetStreamProgress(context.Context, *corepb.GetStreamProgressRequest) (*corepb.GetStreamProgressResponse, error) {
	f.streams++
	return &corepb.GetStreamProgressResponse{}, nil
}

// ShardReader reads the shard of the worker from the core next to it, and everything else, and every other shard, from the client.
func TestShardReaderReadsTheShardsOwnCoreAndNothingElseFromIt(t *testing.T) {
	ctx := context.Background()
	rd := &fakeEnvReader{}
	env := &coreapis.CowboyIngesterWorkerEnv{Shard: &cluster.Shard{Id: "s1"}, Reader: rd}
	client := newTally(nil)
	c := ShardReader(clientFake{tally: client}, env)

	_, err := c.ListSlices(ctx, &corepb.ListSlicesRequest{}, "s1")
	require.NoError(t, err)
	_, err = c.GetProgress(ctx, &corepb.GetProgressRequest{}, "s1")
	require.NoError(t, err)
	_, err = c.GetStreamProgress(ctx, &corepb.GetStreamProgressRequest{}, "s1")
	require.NoError(t, err)
	require.Equal(t, [3]int{1, 1, 1}, [3]int{rd.slices, rd.progress, rd.streams})
	require.Zero(t, client.calls("ListSlices"))

	_, err = c.ListSlices(ctx, &corepb.ListSlicesRequest{}, "s2")
	require.NoError(t, err)
	require.Equal(t, 1, client.calls("ListSlices"), "another shard is the client's")
	require.Equal(t, 1, rd.slices)
}
