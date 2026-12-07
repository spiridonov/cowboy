package workers

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// The metrics of the Ingester workers, which show what a change of leader costs a shard: when the new leader's loops started and when each did
// its first work (the phases), what the replica holds that the leader has yet to flush (the slices, and the age of the oldest), how many
// segments the local store has at each level and what the reads of runs cost (a run in many blocks is read with a read for each; a merge
// brings it to few). They are read when they are scraped, from the workers that are alive, so a worker does nothing for them while it works.
//
// A shard has one worker on each replica, so a node has many: every series has the shard.

var (
	descLeading = prometheus.NewDesc("cowboy_ingester_leading", "1 while this replica runs the leader's part of the shard's worker (poll, tick, flush, GC, reports).", []string{"shard"}, nil)
	descFollow  = prometheus.NewDesc("cowboy_ingester_following", "1 while this replica runs the replica's part of the shard's worker (download, seal).", []string{"shard"}, nil)
	descPhase   = prometheus.NewDesc("cowboy_ingester_leader_phase_timestamp_seconds",
		"Unix time at which the current leader worker of the shard did something for the first time: start, first_poll, first_tick, first_flush (each 0 until it happens; all reset when a leader worker starts).",
		[]string{"shard", "phase"}, nil)
	descSlices = prometheus.NewDesc("cowboy_ingester_slices", "Slices the core lists that are not finalized, by state: listed (all of them) and held (downloaded by this replica).", []string{"shard", "state"}, nil)
	descOldest = prometheus.NewDesc("cowboy_ingester_oldest_slice_age_seconds", "Age, by the wall clock, of the oldest slice that is not finalized: how long a staging object has been held.", []string{"shard"}, nil)
	descAdopt  = prometheus.NewDesc("cowboy_ingester_adopted_objects_total", "Staging objects this worker has adopted as the leader.", []string{"shard"}, nil)
	descRuns   = prometheus.NewDesc("cowboy_ingester_runs_flushed_total", "Runs this worker has flushed to chunks as the leader.", []string{"shard"}, nil)
	descFlush  = prometheus.NewDesc("cowboy_ingester_flush_seconds_total", "Time of the flush cycles of this worker that flushed something.", []string{"shard"}, nil)

	descSegments  = prometheus.NewDesc("cowboy_localstore_segments", "Segment files of the shard's local store on this replica, by level.", []string{"shard", "level"}, nil)
	descSegBytes  = prometheus.NewDesc("cowboy_localstore_segments_bytes", "Bytes of the segment files of the shard's local store on this replica, by level.", []string{"shard", "level"}, nil)
	descWaiting   = prometheus.NewDesc("cowboy_localstore_waiting_bytes", "Bytes of records that wait in memory for the next seal.", []string{"shard"}, nil)
	descReadRuns  = prometheus.NewDesc("cowboy_localstore_read_runs_total", "Runs read from the local store (by the flush).", []string{"shard"}, nil)
	descReadBlock = prometheus.NewDesc("cowboy_localstore_read_run_blocks_total", "Blocks of segments read for those runs, one read each: over runs it is how many places a run's records were in.", []string{"shard"}, nil)
	descReadSecs  = prometheus.NewDesc("cowboy_localstore_read_run_seconds_total", "Time spent reading the blocks of runs from disk.", []string{"shard"}, nil)
)

// live is the workers that exist: a worker is in it from its creation until it has stopped.
var live = struct {
	mu sync.Mutex
	ws map[*IngesterWorker]struct{}
}{ws: map[*IngesterWorker]struct{}{}}

func track(w *IngesterWorker) {
	live.mu.Lock()
	live.ws[w] = struct{}{}
	live.mu.Unlock()
}

func untrack(w *IngesterWorker) {
	live.mu.Lock()
	delete(live.ws, w)
	live.mu.Unlock()
}

// collector reads the metrics of the live workers. It describes nothing, so that it can be registered once and its series come and go with
// the workers.
type collector struct {
	// only, if it is set, is the workers it reads instead of the live ones (a test, whose package has many workers of one shard)
	only []*IngesterWorker
}

func (collector) Describe(chan<- *prometheus.Desc) {}

func (c collector) Collect(ch chan<- prometheus.Metric) {
	ws := c.only
	if ws == nil {
		live.mu.Lock()
		ws = make([]*IngesterWorker, 0, len(live.ws))
		for w := range live.ws {
			ws = append(ws, w)
		}
		live.mu.Unlock()
	}
	for _, w := range ws {
		w.collect(ch)
	}
}

// RegisterMetrics registers the metrics of the Ingester workers with reg, once.
func RegisterMetrics(reg prometheus.Registerer) {
	reg.MustRegister(collector{})
}

func flag(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

func (w *IngesterWorker) collect(ch chan<- prometheus.Metric) {
	shard := w.cfg.Shard.ID
	gauge := func(d *prometheus.Desc, v float64, lv ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, lv...)
	}
	counter := func(d *prometheus.Desc, v float64, lv ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, v, lv...)
	}
	gauge(descLeading, flag(w.Leading()), shard)
	gauge(descFollow, flag(w.Following()), shard)
	for _, p := range []struct {
		name string
		at   *atomic.Int64
	}{{"start", &w.leaderStart}, {"first_poll", &w.firstPoll}, {"first_tick", &w.firstTick}, {"first_flush", &w.firstFlush}} {
		gauge(descPhase, float64(p.at.Load())/1e9, shard, p.name)
	}
	counter(descAdopt, float64(w.adopted.Load()), shard)
	counter(descRuns, float64(w.runsFlushed.Load()), shard)
	counter(descFlush, float64(w.flushNanos.Load())/1e9, shard)

	w.mu.RLock()
	listed, held := len(w.listed), w.nHeld
	var oldest int64
	if listed > 0 {
		oldest = w.listed[0].adoptedAt
	}
	w.mu.RUnlock()
	gauge(descSlices, float64(listed), shard, "listed")
	gauge(descSlices, float64(held), shard, "held")
	if oldest > 0 {
		gauge(descOldest, max(0, float64(time.Now().UnixNano()-oldest)/1e9), shard)
	} else {
		gauge(descOldest, 0, shard)
	}

	if !w.opened.Load() || w.store == nil {
		return
	}
	sh := w.store.Shape()
	for level, n := range sh.Segments {
		l := string(rune('0' + level))
		gauge(descSegments, float64(n), shard, l)
		gauge(descSegBytes, float64(sh.SegmentBytes[level]), shard, l)
	}
	gauge(descWaiting, float64(sh.Waiting), shard)
	counter(descReadRuns, float64(sh.ReadRuns), shard)
	counter(descReadBlock, float64(sh.ReadBlocks), shard)
	counter(descReadSecs, sh.ReadSeconds, shard)
}
