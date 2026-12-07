package workers

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// gathered reads one series of the registry: the value of the metric with the labels, and whether there is one.
func gathered(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) (float64, bool) {
	t.Helper()
	fams, err := reg.Gather()
	require.NoError(t, err)
	for _, f := range fams {
		if f.GetName() != name {
			continue
		}
	metrics:
		for _, m := range f.GetMetric() {
			have := map[string]string{}
			for _, l := range m.GetLabel() {
				have[l.GetName()] = l.GetValue()
			}
			for k, v := range labels {
				if have[k] != v {
					continue metrics
				}
			}
			if m.GetGauge() != nil {
				return m.GetGauge().GetValue(), true
			}
			return m.GetCounter().GetValue(), true
		}
	}
	return 0, false
}

// The metrics follow a change of leader: before a worker leads nothing of the leader's is set, and once it does the start and the first work of
// each loop are stamped, the objects it adopted and the runs it flushed are counted, and the store's segments and the reads of runs are shown.
func TestMetricsShowTheLeaderPhasesTheSegmentsAndTheReadsOfRuns(t *testing.T) {
	r := newRig(t, 1, fast)
	w := r.workers[0]
	reg := prometheus.NewRegistry()
	reg.MustRegister(collector{only: []*IngesterWorker{w}})
	shard := map[string]string{"shard": w.cfg.Shard.ID}
	with := func(k, v string) map[string]string { return map[string]string{"shard": w.cfg.Shard.ID, k: v} }
	val := func(name string, labels map[string]string) float64 {
		v, ok := gathered(t, reg, name, labels)
		require.True(t, ok, "no series %s %v", name, labels)
		return v
	}

	require.Zero(t, val("cowboy_ingester_leading", shard))
	require.Zero(t, val("cowboy_ingester_following", shard))
	require.Zero(t, val("cowboy_ingester_leader_phase_timestamp_seconds", with("phase", "start")))
	_, ok := gathered(t, reg, "cowboy_localstore_segments", with("level", "0"))
	require.False(t, ok, "the store is not opened yet, and nothing is said of it")

	r.push(fiveStreams()[:3]...)
	ownReads, ownWrites := newTally(r.ing), newTally(r.ing)
	ctx, cancel := context.WithCancel(context.Background())
	var parts sync.WaitGroup
	defer func() { cancel(); parts.Wait() }()
	parts.Add(2)
	go func() { defer parts.Done(); _ = w.RunReplica(ctx, ownReads) }()
	go func() { defer parts.Done(); _ = w.RunLeader(ctx, ownWrites) }()

	require.Eventually(t, func() bool {
		v, _ := gathered(t, reg, "cowboy_ingester_leading", shard)
		f, _ := gathered(t, reg, "cowboy_ingester_following", shard)
		return v == 1 && f == 1
	}, 5*time.Second, 5*time.Millisecond)
	start := val("cowboy_ingester_leader_phase_timestamp_seconds", with("phase", "start"))
	require.InDelta(t, float64(time.Now().Unix()), start, 10)

	require.Eventually(t, func() bool { return val("cowboy_ingester_adopted_objects_total", shard) == 1 }, 5*time.Second, 5*time.Millisecond, "the object it adopted")
	require.Eventually(t, func() bool {
		return val("cowboy_ingester_leader_phase_timestamp_seconds", with("phase", "first_poll")) >= start &&
			val("cowboy_ingester_leader_phase_timestamp_seconds", with("phase", "first_tick")) >= start
	}, 5*time.Second, 5*time.Millisecond, "the first poll and the first tick are stamped")
	require.Eventually(t, func() bool { return val("cowboy_ingester_slices", with("state", "held")) == 1 }, 5*time.Second, 5*time.Millisecond)
	require.Equal(t, float64(1), val("cowboy_ingester_slices", with("state", "listed")))
	require.GreaterOrEqual(t, val("cowboy_ingester_oldest_slice_age_seconds", shard), float64(0))

	r.clock.Store(r.now() + int64(2*r.span()))
	require.Eventually(t, r.settled, 10*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool { return val("cowboy_ingester_runs_flushed_total", shard) >= 3 }, 5*time.Second, 5*time.Millisecond, "a run for each of the three streams")
	require.Positive(t, val("cowboy_ingester_flush_seconds_total", shard))
	require.GreaterOrEqual(t, val("cowboy_ingester_leader_phase_timestamp_seconds", with("phase", "first_flush")), start)
	runs := val("cowboy_localstore_read_runs_total", shard)
	require.GreaterOrEqual(t, runs, float64(3), "the flush read each run")
	require.GreaterOrEqual(t, val("cowboy_localstore_read_run_blocks_total", shard), float64(0))
	segs := 0.0
	for _, l := range []string{"0", "1", "2"} {
		segs += val("cowboy_localstore_segments", with("level", l))
		require.GreaterOrEqual(t, val("cowboy_localstore_segments_bytes", with("level", l)), float64(0))
	}
	require.Positive(t, segs+val("cowboy_localstore_waiting_bytes", shard), "the records are in a segment or wait for the next seal")

	cancel()
	parts.Wait()
	require.Zero(t, val("cowboy_ingester_leading", shard), "and it says so when it stops leading")
	require.Positive(t, val("cowboy_ingester_leader_phase_timestamp_seconds", with("phase", "start")), "the stamps stay until the next leader worker starts")
}

// A worker is read by the metrics from the moment it exists until it has stopped. (The test reads the set of workers and not the registry,
// because the many workers of this package's other tests share the one shard, and a registry refuses two series of one.)
func TestMetricsEndWithTheWorker(t *testing.T) {
	r := newRig(t, 1, fast)
	w := r.workers[0]
	in := func() bool {
		live.mu.Lock()
		defer live.mu.Unlock()
		_, ok := live.ws[w]
		return ok
	}
	require.True(t, in(), "a worker is counted from the moment it exists")
	w.Stop()
	require.False(t, in(), "and not once it has stopped")
}

// A replica that has many slices to download seals as it goes: what waits in memory is bounded by SealBytes, not by how far behind the replica
// is. (It once sealed after the whole download, so a replica that restarted and had five minutes of slices to read held all of them in memory,
// and was killed for it, over and over, while it caught up.)
func TestADownloadSealsAsItGoesNotAtTheEnd(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) {
		fast(c)
		c.SealBytes = 1 // a seal as soon as anything waits
	})
	w := r.workers[0]
	const slices = 4
	for range slices {
		r.push(fiveStreams()[:3]...)
	}
	require.NoError(t, w.PollOnce(context.Background()))
	require.NoError(t, w.SyncSlicesOnce(context.Background()), "one sync downloads them all")
	require.Equal(t, slices, w.LocalSlices())
	st, err := w.localStore()
	require.NoError(t, err)
	sh := st.Shape()
	require.GreaterOrEqual(t, sh.Segments[0], slices, "a segment for each slice, written while the download went on")
	require.Zero(t, sh.Waiting, "and nothing waits")
}

// A replica that is not the leader merges nothing by default, and with FollowerMergeLevels 1 the segments of level 0 and no others, so that the
// leader it becomes is handed few segments; the leader merges every level.
func TestAFollowerMergesTheLowestLevelAndTheLeaderTheRest(t *testing.T) {
	const fanIn = 8 // localstore's default
	run := func(t *testing.T, followerLevels int) (*rig, *IngesterWorker) {
		r := newRig(t, 1, func(c *IngesterWorkerConfig) {
			fast(c)
			c.SealBytes = 1 // a segment for each slice
			c.FollowerMergeLevels = followerLevels
		})
		w := r.workers[0]
		for range fanIn * fanIn {
			r.push(fiveStreams()[:3]...)
		}
		require.NoError(t, w.PollOnce(context.Background()))
		require.NoError(t, w.SyncSlicesOnce(context.Background()))
		st, err := w.localStore()
		require.NoError(t, err)
		require.Equal(t, fanIn*fanIn, st.Shape().Segments[0], "a segment of level 0 for each slice")
		return r, w
	}
	merge := func(t *testing.T, w *IngesterWorker) {
		st, err := w.localStore()
		require.NoError(t, err)
		for i := 0; i < 100; i++ {
			before := st.Shape()
			require.NoError(t, w.MergeOnce(context.Background()))
			after := st.Shape()
			if fmt.Sprint(before.Segments) == fmt.Sprint(after.Segments) {
				return
			}
		}
		t.Fatal("the merges did not end")
	}

	t.Run("with FollowerMergeLevels 1 a follower merges level 0 into level 1, and the leader the rest", func(t *testing.T) {
		_, w := run(t, 1)
		merge(t, w)
		st, _ := w.localStore()
		require.Equal(t, []int{0, fanIn, 0}, st.Shape().Segments, "level 1 holds what level 0 did, in fanIn segments, and nothing is on level 2")
		w.leading.Add(1) // it is the leader now
		merge(t, w)
		require.Equal(t, []int{0, 0, 1}, st.Shape().Segments)
	})
	t.Run("by default a follower merges nothing", func(t *testing.T) {
		_, w := run(t, 0)
		merge(t, w)
		st, _ := w.localStore()
		require.Equal(t, []int{fanIn * fanIn, 0, 0}, st.Shape().Segments)
		w.leading.Add(1)
		merge(t, w)
		require.Equal(t, []int{0, 0, 1}, st.Shape().Segments)
	})
}
