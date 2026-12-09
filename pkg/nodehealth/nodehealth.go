// Package nodehealth reports what a node's operating system and Go runtime say about the process stalling: the pressure of its cgroup
// (the share of time its tasks wait for the disk, the processor, memory), its memory events (page faults that read from the disk, the
// pages of a file that were thrown out and read again, writeback), the counters of the devices of its data and Raft-log directories, of
// its network interface and of TCP (retransmissions), the pauses of the garbage collector and the scheduler's latencies, and a canary: a
// goroutine that sleeps 10 ms over and over and counts the times that it slept much longer, which are the times that the whole process
// did not run (a collection waiting for a thread that is stuck in a page fault, a node that was starved of its processor or its
// network). Everything is a counter or a gauge read at the scrape, so a sample every few seconds still says how many times and how long
// the process stalled between two of them.
//
// It was written to find what moves the leaders of the shards (DESIGN.md 11.3): a Raft leader that does not hear from a quorum of its
// followers for half a second steps down (hashicorp/raft's LeaderLeaseTimeout, which Monstera leaves at its default), so a stall of the
// process of that length is a change of leader, for every shard it leads at once. Linux only: on any other system the files are not
// there and nothing but the canary and the runtime's numbers are reported.
package nodehealth

import (
	"bufio"
	"context"
	"os"
	"path/filepath"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Roots are the places the files are read from: a test points them at a directory of its own.
type Roots struct {
	Cgroup string // /sys/fs/cgroup, the cgroup of the process on cgroup v2
	Proc   string // /proc
}

// DefaultRoots are the places on a Linux host.
var DefaultRoots = Roots{Cgroup: "/sys/fs/cgroup", Proc: "/proc"}

// stallThresholds are the lengths, in seconds, that the canary counts the stalls over.
var stallThresholds = []float64{0.05, 0.1, 0.25, 0.5, 1, 2}

// canaryPeriod is how long the canary sleeps. The stall it sees is the time its sleep took beyond this.
const canaryPeriod = 10 * time.Millisecond

type canary struct {
	over   [6]atomic.Int64 // sleeps that took more than stallThresholds[i] beyond the period
	nanos  atomic.Int64    // the time beyond the period of the sleeps that took 50 ms or more
	maxNs  atomic.Int64    // the longest since the last scrape
	sleeps atomic.Int64
}

// observe records a sleep that took d.
func (c *canary) observe(d time.Duration) {
	late := d - canaryPeriod
	c.sleeps.Add(1)
	if late.Seconds() < stallThresholds[0] {
		return
	}
	for i, th := range stallThresholds {
		if late.Seconds() >= th {
			c.over[i].Add(1)
		}
	}
	c.nanos.Add(int64(late))
	for {
		m := c.maxNs.Load()
		if int64(late) <= m || c.maxNs.CompareAndSwap(m, int64(late)) {
			return
		}
	}
}

func (c *canary) run(ctx context.Context) {
	for ctx.Err() == nil {
		start := time.Now()
		time.Sleep(canaryPeriod)
		c.observe(time.Since(start))
	}
}

// Collector is a prometheus.Collector of the node's health.
type Collector struct {
	roots  Roots
	mounts []string
	canary *canary
}

// NewCollector returns a collector that reports the devices of the directories in mounts (the device that holds the directory: for a
// directory that is not a mount point of its own, the device of the mount that has it) and has a canary, started by Start.
func NewCollector(roots Roots, mounts ...string) *Collector {
	return &Collector{roots: roots, mounts: mounts, canary: &canary{}}
}

// Start runs the canary until ctx ends.
func (c *Collector) Start(ctx context.Context) { go c.canary.run(ctx) }

// Register registers a collector for the host's files on the registerer and starts its canary, which ends with ctx.
func Register(ctx context.Context, reg prometheus.Registerer, mounts ...string) *Collector {
	c := NewCollector(DefaultRoots, mounts...)
	reg.MustRegister(c)
	c.Start(ctx)
	return c
}

var (
	descPressure = prometheus.NewDesc("cowboy_node_pressure_seconds_total", "Time that tasks of the cgroup were stalled (kind some: at least one task, full: every task), by resource, from its pressure files (PSI).", []string{"resource", "kind"}, nil)
	descCgroup   = prometheus.NewDesc("cowboy_node_cgroup", "A value of the cgroup's memory.stat, memory.events, memory.current, cpu.stat or io.stat (by file and key; io.stat by device too: its keys are cumulative bytes and operations). The counters of memory.stat (pgfault, pgmajfault, workingset_refault_file, pgscan, pgsteal) only go up.", []string{"file", "key", "device"}, nil)
	descDisk     = prometheus.NewDesc("cowboy_node_disk", "A field of /proc/diskstats for the device of a directory (cumulative, but inflight): reads and writes completed, sectors, milliseconds, io_ticks_ms (time the device was busy), weighted_ms.", []string{"path", "device", "key"}, nil)
	descNet      = prometheus.NewDesc("cowboy_node_net", "A counter of /proc/net/dev summed over the interfaces but lo, of /proc/net/snmp (Tcp: RetransSegs, OutSegs, InSegs, InErrs, OutRsts) or of /proc/net/netstat (TcpExt: TCPTimeouts, TCPLossProbes, TCPSynRetrans, ListenDrops).", []string{"source", "key"}, nil)
	descStalls   = prometheus.NewDesc("cowboy_node_stalls_total", "Sleeps of the canary (10 ms) that took longer than the period by at least over seconds: the process did not run for that long.", []string{"over"}, nil)
	descStallSum = prometheus.NewDesc("cowboy_node_stall_seconds_total", "The time beyond the period of the canary's sleeps that took 50 ms or more beyond it.", nil, nil)
	descStallMax = prometheus.NewDesc("cowboy_node_stall_max_seconds", "The longest stall the canary saw since the last scrape.", nil, nil)
	descSleeps   = prometheus.NewDesc("cowboy_node_canary_sleeps_total", "Sleeps of the canary.", nil, nil)
	descGCOver   = prometheus.NewDesc("cowboy_node_gc_pauses_over_total", "Stop-the-world pauses of the garbage collector longer than over seconds (the bucket the pause is in is at least that).", []string{"over"}, nil)
	descSchedOvr = prometheus.NewDesc("cowboy_node_sched_latency_over_total", "Times a goroutine that could run waited at least over seconds for a processor.", []string{"over"}, nil)
)

// Describe implements prometheus.Collector.
func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{descPressure, descCgroup, descDisk, descNet, descStalls, descStallSum, descStallMax, descSleeps, descGCOver, descSchedOvr} {
		ch <- d
	}
}

// Collect implements prometheus.Collector.
func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	c.collectCanary(ch)
	c.collectRuntime(ch)
	c.collectPressure(ch)
	c.collectCgroup(ch)
	c.collectDisks(ch)
	c.collectNet(ch)
}

func (c *Collector) collectCanary(ch chan<- prometheus.Metric) {
	for i, th := range stallThresholds {
		ch <- prometheus.MustNewConstMetric(descStalls, prometheus.CounterValue, float64(c.canary.over[i].Load()), strconv.FormatFloat(th, 'f', -1, 64))
	}
	ch <- prometheus.MustNewConstMetric(descStallSum, prometheus.CounterValue, time.Duration(c.canary.nanos.Load()).Seconds())
	ch <- prometheus.MustNewConstMetric(descStallMax, prometheus.GaugeValue, time.Duration(c.canary.maxNs.Swap(0)).Seconds())
	ch <- prometheus.MustNewConstMetric(descSleeps, prometheus.CounterValue, float64(c.canary.sleeps.Load()))
}

var runtimeThresholds = []float64{0.001, 0.01, 0.1, 0.5}

func (c *Collector) collectRuntime(ch chan<- prometheus.Metric) {
	samples := []metrics.Sample{{Name: "/sched/pauses/total/gc:seconds"}, {Name: "/sched/latencies:seconds"}}
	metrics.Read(samples)
	for i, d := range []*prometheus.Desc{descGCOver, descSchedOvr} {
		if samples[i].Value.Kind() != metrics.KindFloat64Histogram {
			continue
		}
		h := samples[i].Value.Float64Histogram()
		for _, th := range runtimeThresholds {
			var n uint64
			for b, count := range h.Counts {
				if h.Buckets[b] >= th { // Buckets[b] is the lower bound of bucket b
					n += count
				}
			}
			ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, float64(n), strconv.FormatFloat(th, 'f', -1, 64))
		}
	}
}

func (c *Collector) collectPressure(ch chan<- prometheus.Metric) {
	for _, res := range []string{"io", "cpu", "memory"} {
		lines, err := readLines(filepath.Join(c.roots.Cgroup, res+".pressure"))
		if err != nil {
			continue
		}
		for _, l := range lines {
			f := strings.Fields(l)
			if len(f) < 2 {
				continue
			}
			for _, kv := range f[1:] {
				if v, ok := strings.CutPrefix(kv, "total="); ok {
					if us, err := strconv.ParseFloat(v, 64); err == nil {
						ch <- prometheus.MustNewConstMetric(descPressure, prometheus.CounterValue, us/1e6, res, f[0])
					}
				}
			}
		}
	}
}

func (c *Collector) collectCgroup(ch chan<- prometheus.Metric) {
	// flat "key value" files
	for _, name := range []string{"memory.stat", "memory.events", "cpu.stat"} {
		lines, err := readLines(filepath.Join(c.roots.Cgroup, name))
		if err != nil {
			continue
		}
		for _, l := range lines {
			f := strings.Fields(l)
			if len(f) != 2 {
				continue
			}
			if v, err := strconv.ParseFloat(f[1], 64); err == nil {
				ch <- prometheus.MustNewConstMetric(descCgroup, prometheus.UntypedValue, v, name, f[0], "")
			}
		}
	}
	// single values
	for _, name := range []string{"memory.current", "memory.max", "memory.swap.current"} {
		lines, err := readLines(filepath.Join(c.roots.Cgroup, name))
		if err != nil || len(lines) == 0 {
			continue
		}
		if v, err := strconv.ParseFloat(strings.TrimSpace(lines[0]), 64); err == nil { // "max" is not a number: no limit
			ch <- prometheus.MustNewConstMetric(descCgroup, prometheus.UntypedValue, v, name, "value", "")
		}
	}
	// io.stat: "259:4 rbytes=.. wbytes=.. rios=.. wios=.. dbytes=.. dios=.."
	if lines, err := readLines(filepath.Join(c.roots.Cgroup, "io.stat")); err == nil {
		for _, l := range lines {
			f := strings.Fields(l)
			if len(f) < 2 {
				continue
			}
			for _, kv := range f[1:] {
				if k, v, ok := strings.Cut(kv, "="); ok {
					if x, err := strconv.ParseFloat(v, 64); err == nil {
						ch <- prometheus.MustNewConstMetric(descCgroup, prometheus.UntypedValue, x, "io.stat", k, f[0])
					}
				}
			}
		}
	}
}

// diskKeys are the fields of a line of /proc/diskstats after the device's name, in order (the first eleven exist on every kernel that has the file).
var diskKeys = []string{"reads_completed", "reads_merged", "read_sectors", "read_ms", "writes_completed", "writes_merged", "write_sectors", "write_ms", "inflight", "io_ticks_ms", "weighted_ms"}

func (c *Collector) collectDisks(ch chan<- prometheus.Metric) {
	if len(c.mounts) == 0 {
		return
	}
	mounts := c.mountTable()
	stats := map[string][]string{} // "major:minor" -> the fields after the name
	if lines, err := readLines(filepath.Join(c.roots.Proc, "diskstats")); err == nil {
		for _, l := range lines {
			f := strings.Fields(l)
			if len(f) >= 3+len(diskKeys) {
				stats[f[0]+":"+f[1]] = f[3:]
			}
		}
	}
	for _, path := range c.mounts {
		dev := deviceOf(mounts, path)
		fields, ok := stats[dev]
		if !ok {
			continue
		}
		for i, k := range diskKeys {
			if v, err := strconv.ParseFloat(fields[i], 64); err == nil {
				ch <- prometheus.MustNewConstMetric(descDisk, prometheus.UntypedValue, v, path, dev, k)
			}
		}
	}
}

type mountPoint struct{ dir, dev string }

// mountTable reads /proc/self/mountinfo: the mount point and the device (major:minor) of every mount.
func (c *Collector) mountTable() []mountPoint {
	lines, err := readLines(filepath.Join(c.roots.Proc, "self", "mountinfo"))
	if err != nil {
		return nil
	}
	var out []mountPoint
	for _, l := range lines {
		f := strings.Fields(l) // id parent major:minor root mountpoint options ...
		if len(f) >= 5 {
			out = append(out, mountPoint{dir: f[4], dev: f[2]})
		}
	}
	return out
}

// deviceOf is the device of the mount that has path: the one with the longest mount point that is a prefix of it.
func deviceOf(mounts []mountPoint, path string) string {
	best, dev := -1, ""
	for _, m := range mounts {
		if (path == m.dir || strings.HasPrefix(path, strings.TrimSuffix(m.dir, "/")+"/")) && len(m.dir) > best {
			best, dev = len(m.dir), m.dev
		}
	}
	return dev
}

func (c *Collector) collectNet(ch chan<- prometheus.Metric) {
	// /proc/net/dev: "iface: rx_bytes rx_packets rx_errs rx_drop fifo frame compressed multicast tx_bytes tx_packets tx_errs tx_drop ..."
	if lines, err := readLines(filepath.Join(c.roots.Proc, "net", "dev")); err == nil {
		sums := map[string]float64{}
		names := []string{"rx_bytes", "rx_packets", "rx_errs", "rx_drop", "", "", "", "", "tx_bytes", "tx_packets", "tx_errs", "tx_drop"}
		for _, l := range lines {
			iface, rest, ok := strings.Cut(l, ":")
			if !ok || strings.TrimSpace(iface) == "lo" {
				continue
			}
			for i, v := range strings.Fields(rest) {
				if i < len(names) && names[i] != "" {
					if x, err := strconv.ParseFloat(v, 64); err == nil {
						sums[names[i]] += x
					}
				}
			}
		}
		for k, v := range sums {
			ch <- prometheus.MustNewConstMetric(descNet, prometheus.UntypedValue, v, "dev", k)
		}
	}
	c.pairs(ch, "snmp", filepath.Join(c.roots.Proc, "net", "snmp"), "Tcp:", map[string]bool{"RetransSegs": true, "OutSegs": true, "InSegs": true, "InErrs": true, "OutRsts": true})
	c.pairs(ch, "netstat", filepath.Join(c.roots.Proc, "net", "netstat"), "TcpExt:", map[string]bool{"TCPTimeouts": true, "TCPLossProbes": true, "TCPSynRetrans": true, "ListenDrops": true})
}

// pairs reads a file of header and value lines ("Tcp: A B C" and "Tcp: 1 2 3") and reports the keys that are wanted.
func (c *Collector) pairs(ch chan<- prometheus.Metric, source, path, prefix string, want map[string]bool) {
	lines, err := readLines(path)
	if err != nil {
		return
	}
	for i := 0; i+1 < len(lines); i++ {
		if !strings.HasPrefix(lines[i], prefix) || !strings.HasPrefix(lines[i+1], prefix) {
			continue
		}
		keys, vals := strings.Fields(lines[i])[1:], strings.Fields(lines[i+1])[1:]
		if len(keys) != len(vals) {
			continue
		}
		for j, k := range keys {
			if want[k] {
				if x, err := strconv.ParseFloat(vals[j], 64); err == nil {
					ch <- prometheus.MustNewConstMetric(descNet, prometheus.UntypedValue, x, source, k)
				}
			}
		}
		i++
	}
}

func readLines(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		out = append(out, sc.Text())
	}
	return out, sc.Err()
}
