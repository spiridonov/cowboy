package nodehealth

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func write(t *testing.T, root, name, content string) {
	t.Helper()
	p := filepath.Join(root, name)
	require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o755))
	require.NoError(t, os.WriteFile(p, []byte(content), 0o644))
}

func TestACollectorReadsTheFilesOfALinuxHost(t *testing.T) {
	root := t.TempDir()
	cg, proc := filepath.Join(root, "cgroup"), filepath.Join(root, "proc")
	write(t, cg, "io.pressure", "some avg10=1.00 avg60=0.50 avg300=0.10 total=2500000\nfull avg10=0.50 avg60=0.20 avg300=0.05 total=1000000\n")
	write(t, cg, "cpu.pressure", "some avg10=0.00 avg60=0.00 avg300=0.00 total=70\n")
	write(t, cg, "memory.stat", "anon 1000\nfile 5000\nfile_dirty 40\npgmajfault 7\nworkingset_refault_file 9\n")
	write(t, cg, "memory.events", "low 0\nhigh 3\nmax 1\noom 0\noom_kill 0\n")
	write(t, cg, "memory.current", "123456\n")
	write(t, cg, "memory.max", "max\n")
	write(t, cg, "io.stat", "259:4 rbytes=10 wbytes=20 rios=1 wios=2 dbytes=0 dios=0\n259:6 rbytes=1 wbytes=2 rios=3 wios=4 dbytes=0 dios=0\n")
	write(t, proc, "self/mountinfo", "20 1 259:4 / /data rw,relatime - ext4 /dev/nvme1n1 rw\n21 20 259:6 / /data/raft rw,relatime - ext4 /dev/nvme3n1 rw\n22 1 259:1 / / rw - xfs /dev/nvme0n1p1 rw\n")
	write(t, proc, "diskstats", "259 4 nvme1n1 333 0 9402 222 17149 1642 8666296 102805 0 8600 103027 0 0 0 0 0 0\n259 6 nvme3n1 177 0 6570 111 3400 1226 949560 7006 0 690 7117 0 0 0 0 0 0\n")
	write(t, proc, "net/dev", "Inter-|   Receive                                                |  Transmit\n face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed\n    lo: 999 9 0 0 0 0 0 0 999 9 0 0 0 0 0 0\n  eth0: 1000 10 1 2 0 0 0 0 2000 20 3 4 0 0 0 0\n")
	write(t, proc, "net/snmp", "Ip: Forwarding\nIp: 1\nTcp: RtoAlgorithm RetransSegs OutSegs InSegs\nTcp: 1 15 1000 900\n")
	write(t, proc, "net/netstat", "TcpExt: SyncookiesSent TCPTimeouts TCPLossProbes\nTcpExt: 0 4 11\n")

	c := NewCollector(Roots{Cgroup: cg, Proc: proc}, "/data", "/data/raft/sub")
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(c)
	got, err := reg.Gather()
	require.NoError(t, err)
	val := func(name string, labels map[string]string) (float64, bool) {
		for _, mf := range got {
			if mf.GetName() != name {
				continue
			}
		next:
			for _, m := range mf.Metric {
				for k, v := range labels {
					found := false
					for _, l := range m.Label {
						if l.GetName() == k && l.GetValue() == v {
							found = true
						}
					}
					if !found {
						continue next
					}
				}
				switch {
				case m.Counter != nil:
					return m.Counter.GetValue(), true
				case m.Gauge != nil:
					return m.Gauge.GetValue(), true
				case m.Untyped != nil:
					return m.Untyped.GetValue(), true
				}
			}
		}
		return 0, false
	}
	check := func(name string, labels map[string]string, want float64) {
		t.Helper()
		v, ok := val(name, labels)
		require.True(t, ok, "%s %v", name, labels)
		require.Equal(t, want, v, "%s %v", name, labels)
	}
	check("cowboy_node_pressure_seconds_total", map[string]string{"resource": "io", "kind": "some"}, 2.5)
	check("cowboy_node_pressure_seconds_total", map[string]string{"resource": "io", "kind": "full"}, 1)
	check("cowboy_node_pressure_seconds_total", map[string]string{"resource": "cpu", "kind": "some"}, 0.00007)
	check("cowboy_node_cgroup", map[string]string{"file": "memory.stat", "key": "pgmajfault"}, 7)
	check("cowboy_node_cgroup", map[string]string{"file": "memory.stat", "key": "file_dirty"}, 40)
	check("cowboy_node_cgroup", map[string]string{"file": "memory.events", "key": "high"}, 3)
	check("cowboy_node_cgroup", map[string]string{"file": "memory.current"}, 123456)
	check("cowboy_node_cgroup", map[string]string{"file": "io.stat", "key": "wbytes", "device": "259:6"}, 2)
	_, ok := val("cowboy_node_cgroup", map[string]string{"file": "memory.max"})
	require.False(t, ok, `"max" is no limit and no number`)
	check("cowboy_node_disk", map[string]string{"path": "/data", "key": "writes_completed"}, 17149)
	check("cowboy_node_disk", map[string]string{"path": "/data", "key": "io_ticks_ms"}, 8600)
	check("cowboy_node_disk", map[string]string{"path": "/data/raft/sub", "key": "write_ms"}, 7006) // a directory of a mount: the device of the mount
	check("cowboy_node_net", map[string]string{"source": "dev", "key": "rx_bytes"}, 1000)
	check("cowboy_node_net", map[string]string{"source": "dev", "key": "tx_drop"}, 4)
	check("cowboy_node_net", map[string]string{"source": "snmp", "key": "RetransSegs"}, 15)
	check("cowboy_node_net", map[string]string{"source": "netstat", "key": "TCPTimeouts"}, 4)
}

func TestACollectorOnAHostWithNoneOfTheFilesReportsTheCanaryAndTheRuntime(t *testing.T) {
	c := NewCollector(Roots{Cgroup: t.TempDir() + "/nope", Proc: t.TempDir() + "/nope"}, "/data")
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(c)
	n, err := testutil.GatherAndCount(reg, "cowboy_node_stalls_total", "cowboy_node_stall_seconds_total", "cowboy_node_canary_sleeps_total")
	require.NoError(t, err)
	require.Equal(t, len(stallThresholds)+2, n)
}

func TestTheCanaryCountsTheSleepsThatTookLongerThanThePeriod(t *testing.T) {
	var c canary
	c.observe(canaryPeriod)                       // on time
	c.observe(canaryPeriod + 20*time.Millisecond) // under 50 ms: not a stall
	c.observe(canaryPeriod + 120*time.Millisecond)
	c.observe(canaryPeriod + 600*time.Millisecond)
	require.EqualValues(t, 4, c.sleeps.Load())
	var over []int64
	for i := range c.over {
		over = append(over, c.over[i].Load())
	}
	require.Equal(t, []int64{2, 2, 1, 1, 0, 0}, over, "0.05, 0.1, 0.25, 0.5, 1, 2")
	require.Equal(t, 720*time.Millisecond, time.Duration(c.nanos.Load()))
	require.Equal(t, 600*time.Millisecond, time.Duration(c.maxNs.Load()))
}

func TestTheCanaryRunsUntilItsContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	c := NewCollector(DefaultRoots)
	c.Start(ctx)
	require.Eventually(t, func() bool { return c.canary.sleeps.Load() >= 5 }, 5*time.Second, 10*time.Millisecond)
	cancel()
	time.Sleep(50 * time.Millisecond)
	n := c.canary.sleeps.Load()
	time.Sleep(100 * time.Millisecond)
	require.LessOrEqual(t, c.canary.sleeps.Load(), n+1, "it stopped")
}

// PRINT=1 go test ./pkg/nodehealth -run TestPrintHost -v: what a real host says (run it on Linux, in a container, to check the parsing).
func TestPrintHost(t *testing.T) {
	if os.Getenv("NODEHEALTH_PRINT") == "" {
		t.Skip("NODEHEALTH_PRINT=1 prints the metrics of this host")
	}
	reg := prometheus.NewPedanticRegistry()
	c := NewCollector(DefaultRoots, "/", "/tmp")
	reg.MustRegister(c)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.Start(ctx)
	time.Sleep(500 * time.Millisecond)
	mfs, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		for _, m := range mf.Metric {
			var v float64
			switch {
			case m.Counter != nil:
				v = m.Counter.GetValue()
			case m.Gauge != nil:
				v = m.Gauge.GetValue()
			case m.Untyped != nil:
				v = m.Untyped.GetValue()
			}
			var ls []string
			for _, l := range m.Label {
				ls = append(ls, l.GetName()+"="+l.GetValue())
			}
			t.Logf("%s{%s} %g", mf.GetName(), strings.Join(ls, ","), v)
		}
	}
}
