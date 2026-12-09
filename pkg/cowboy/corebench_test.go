package cowboy

import (
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"runtime/pprof"
	"slices"
	"testing"
	"time"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/nodestore"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// The cores of the Monstera applications, called one update after another by one goroutine, as Raft's FSM calls them, with the real
// Monstera adapter in front (the request bytes go through it as they do in a node), the real core behind it, and a real Badger store in a
// directory, set up as a node sets it up. What these measure is the time of an update with no Raft in it: no log, no fsync, no network. The
// cluster measures the same thing as monstera_raft_fsm_apply_duration_seconds; a number there that is far from the one here is time that
// the update waited for something (a disk, a processor, a collection) and not time that the core needed.
//
//	go test ./pkg/cowboy -run xxx -bench Core -benchtime 20x -cpuprofile /tmp/cpu.out
//
// The benchmarks report, besides the time of an iteration, the time of each kind of update in microseconds (us/<name>).

// coreOn builds the core of an application on a store, over the whole key space, through the descriptor a node uses.
func coreOn(tb testing.TB, s *nodestore.Store, app string) monstera.ApplicationCore {
	tb.Helper()
	cfg := &Config{PartitionStreams: 100_000}
	d, ok := cfg.ApplicationDescriptors(s)[app]
	require.True(tb, ok, app)
	return d.CoreFactoryFunc(
		&cluster.Shard{Id: app + "_0000_ffff", LowerBound: 0, UpperBound: 0xffffffff},
		&cluster.Replica{NodeId: "node-0", Id: app + "_0000_ffff_r0"})
}

func benchStore(tb testing.TB) *nodestore.Store {
	tb.Helper()
	s, err := nodestore.Open(tb.TempDir())
	require.NoError(tb, err)
	tb.Cleanup(s.Close)
	return s
}

// caller makes the calls of one core: the index of the log grows with each update, and the time is the clock of the request.
type caller struct {
	tb    testing.TB
	core  monstera.ApplicationCore
	log   *slog.Logger
	index uint64
	now   int64
	// spent is the time of the calls, by name
	spent map[string]time.Duration
	calls map[string]int
}

func newCaller(tb testing.TB, core monstera.ApplicationCore) *caller {
	return &caller{tb: tb, core: core, log: slog.New(slog.DiscardHandler), now: time.Now().UnixNano(), spent: map[string]time.Duration{}, calls: map[string]int{}}
}

type marshaler interface{ MarshalBinary() ([]byte, error) }

func (c *caller) request(method int32, payload marshaler) []byte {
	data, err := payload.MarshalBinary()
	require.NoError(c.tb, err)
	b, err := (&mrpc.Request{MethodNumber: method, Data: data, Now: c.now}).MarshalVT()
	require.NoError(c.tb, err)
	return b
}

// update applies one update and returns the response of the core, decoded by the caller if it wants it.
func (c *caller) update(name string, method int32, payload marshaler) *mrpc.Response {
	req := c.request(method, payload)
	c.index++
	c.now += int64(time.Millisecond)
	start := time.Now()
	resp, err := c.core.Update(c.index, req, c.log)
	c.spent[name] += time.Since(start)
	c.calls[name]++
	require.NoError(c.tb, err, name)
	out := &mrpc.Response{}
	require.NoError(c.tb, out.UnmarshalVT(resp.Data), name)
	require.Nil(c.tb, out.Error, "%s: %v", name, out.Error)
	return out
}

// read is a read (which a node serves from the replica, next to the updates, not through Raft).
func (c *caller) read(name string, method int32, payload marshaler) *mrpc.Response {
	req := c.request(method, payload)
	start := time.Now()
	resp, err := c.core.Read(req, c.log)
	c.spent[name] += time.Since(start)
	c.calls[name]++
	require.NoError(c.tb, err, name)
	out := &mrpc.Response{}
	require.NoError(c.tb, out.UnmarshalVT(resp.Data), name)
	require.Nil(c.tb, out.Error, "%s: %v", name, out.Error)
	return out
}

// profile starts the CPU profile of the timed part of a benchmark, if COREBENCH_CPUPROFILE names a file: the set-up of a core (the state that it has after
// hours) is most of the time of a run, and a profile of the whole run (go test -cpuprofile) is a profile of that. The returned function stops it.
func profile(tb testing.TB) func() {
	path := os.Getenv("COREBENCH_CPUPROFILE")
	if path == "" {
		return func() {}
	}
	f, err := os.Create(path)
	require.NoError(tb, err)
	require.NoError(tb, pprof.StartCPUProfile(f))
	return func() { pprof.StopCPUProfile(); f.Close() }
}

// report adds the time of each kind of call to the benchmark, in microseconds a call.
func (c *caller) report(b *testing.B) {
	b.Helper()
	for name, d := range c.spent {
		b.ReportMetric(float64(d.Microseconds())/float64(c.calls[name]), "us/"+name)
	}
}

func (c *caller) reset() {
	clear(c.spent)
	clear(c.calls)
}

// ---------------------------------------------------------------- StagingService

const (
	stRegister  = 1 // update methods
	stReport    = 2
	stDrop      = 3
	stPending   = 1 // read methods
	stDeletable = 2
)

// stagingObject is the registration of an object as a gateway makes it at 1.5 GB/s: 22 MB cut over 12 gateways (one object for each cut),
// in 1024 key buckets (bits 10), all of them with data, which is what the lines of 9,000 streams in a cut do.
func stagingObject(path string) *corepb.ObjectRegistration {
	const bits, buckets, frame = 10, 1 << 10, 22 << 10
	ranges := make([]*corepb.BucketRange, buckets)
	for i := range ranges {
		ranges[i] = &corepb.BucketRange{Bucket: uint32(i), Offset: int64(8 + i*frame), Length: frame}
	}
	return &corepb.ObjectRegistration{Path: path, Size: int64(8 + buckets*frame), Buckets: ranges, Bits: bits}
}

// BenchmarkCoreStagingService is the life of the objects of one StagingService shard, as the cluster of 24 nodes drives it: for each object one
// registration; the 64 Ingester leaders adopt it (each reports the marks of the objects it listed in one call, 8 objects a call, one call for
// each leader), and flush what it adopted (the same, a window of objects later), and the objects that are complete are listed and dropped.
// The window is the objects that a shard holds at 4 objects a second for 10 minutes of flush age and 1 of retain (2,640 of them).
func BenchmarkCoreStagingService(b *testing.B) {
	const (
		ingesters = 64   // the Ingester shards, each of which reports for every object
		batch     = 8    // objects in a call of a report: what the leaders listed in 2 s at 4 objects a second
		window    = 2640 // objects in flight
	)
	c := newCaller(b, coreOn(b, benchStore(b), StagingServiceApp))
	rng := rand.New(rand.NewSource(1))
	next := 0
	newPath := func() string {
		next++
		return fmt.Sprintf("staging/gw-%d-%d-%d/0.cpb", rng.Intn(18), time.Now().UnixNano(), next)
	}
	span := func(shard int) (lo, hi uint32) {
		size := uint32(1<<32/ingesters - 1)
		return uint32(shard) * (size + 1), uint32(shard)*(size+1) + size
	}
	mark := func(path string, shard int) *corepb.SliceMark {
		lo, hi := span(shard)
		return &corepb.SliceMark{Path: path, KeyLo: lo, KeyHi: hi}
	}
	register := func(paths []string) {
		for _, p := range paths {
			c.update("register", stRegister, &corepb.RegisterObjectsRequest{Objects: []*corepb.ObjectRegistration{stagingObject(p)}})
		}
	}
	report := func(paths []string, flushed bool) {
		for s := 0; s < ingesters; s++ {
			marks := make([]*corepb.SliceMark, len(paths))
			for i, p := range paths {
				marks[i] = mark(p, s)
			}
			if flushed {
				c.update("report-flushed", stReport, &corepb.ReportSlicesRequest{Flushed: marks})
			} else {
				c.update("report-adopted", stReport, &corepb.ReportSlicesRequest{Adopted: marks})
			}
		}
	}
	var queue []string // registered and adopted, not flushed
	fresh := func() []string {
		ps := make([]string, batch)
		for i := range ps {
			ps[i] = newPath()
		}
		return ps
	}
	for len(queue) < window { // the state of a shard that has run for a while
		ps := fresh()
		register(ps)
		report(ps, false)
		queue = append(queue, ps...)
	}
	c.reset()

	b.ReportAllocs()
	stop := profile(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ps := fresh()
		register(ps)
		report(ps, false)
		queue = append(queue, ps...)
		old := slices.Clone(queue[:batch])
		queue = queue[batch:]
		report(old, true)
		l := c.read("list-deletable", stDeletable, &corepb.ListDeletableObjectsRequest{Limit: 100})
		_ = l
		c.update("drop", stDrop, &corepb.DropObjectsRequest{Paths: old})
	}
	b.StopTimer()
	stop()
	b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N*batch), "us/object")
	c.report(b)

	// the poll of an Ingester leader (every 2 s, 64 of them), over what the shard holds now
	c.reset()
	start := time.Now()
	const polls = 200
	for i := 0; i < polls; i++ {
		lo, hi := span(i % ingesters)
		c.read("list-pending", stPending, &corepb.ListPendingRequest{KeyLo: lo, KeyHi: hi, Limit: 100})
	}
	b.ReportMetric(float64(time.Since(start).Microseconds())/polls, "us/list-pending")
}

// ---------------------------------------------------------------- IdService

const (
	idResolve = 1
	idTouch   = 2
	idLookup  = 1 // reads
	idGet     = 2
)

// labelsOf is the labels of the stream n of a tenant: about 230 bytes, as the realistic load's.
func labelsOf(tenant, n int) string {
	return fmt.Sprintf(`{app="app-%d", cluster="prod-us-east-0", container="main", job="ns-%d/app-%d", namespace="ns-%d", pod="app-%d-7f9c6d8b5-%05d", stream="stdout"}`,
		n%977, n%61, n%977, n%61, n%977, n)
}

// BenchmarkCoreIdService is the stream registry of one IdService shard over the streams it holds: the creation of streams in batches of 9 (what a
// commit carries in the cluster), the lookup of streams a gateway does not know, the labels a flush asks for, and the touches.
func BenchmarkCoreIdService(b *testing.B) {
	for _, held := range []int{100_000, 1_000_000} {
		b.Run(fmt.Sprintf("held=%d", held), func(b *testing.B) {
			c := newCaller(b, coreOn(b, benchStore(b), IdServiceApp))
			const tenants = 50
			resolve := func(tenant string, from, n int) *corepb.ResolveStreamsResponse {
				regs := make([]*corepb.StreamReg, n)
				for i := range regs {
					regs[i] = &corepb.StreamReg{Labels: labelsOf(0, from+i)}
				}
				r := c.update("resolve", idResolve, &corepb.ResolveStreamsRequest{Tenant: tenant, Streams: regs, Partition: 0, Partitions: 1})
				out := &corepb.ResolveStreamsResponse{}
				require.NoError(b, out.UnmarshalBinary(r.Data))
				return out
			}
			ids := make([][]uint64, tenants)
			const per = 200
			for from := 0; from < held/tenants; from += per {
				for t := 0; t < tenants; t++ {
					r := resolve(fmt.Sprintf("t%04d", t), from, per)
					for _, x := range r.Results {
						ids[t] = append(ids[t], x.Id)
					}
				}
			}
			c.reset()
			next := held / tenants
			rng := rand.New(rand.NewSource(2))
			b.ReportAllocs()
			stop := profile(b)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				t := rng.Intn(tenants)
				tenant := fmt.Sprintf("t%04d", t)
				// 9 streams are created in a commit
				r := resolve(tenant, next, 9)
				next += 9
				for _, x := range r.Results {
					ids[t] = append(ids[t], x.Id)
				}
				// a gateway that lost its cache looks 100 streams up, which exist
				lk := make([]*corepb.StreamReg, 100)
				for j := range lk {
					lk[j] = &corepb.StreamReg{Labels: labelsOf(0, rng.Intn(next))}
				}
				c.read("lookup-100", idLookup, &corepb.LookupStreamsRequest{Tenant: tenant, Streams: lk, Partition: 0, Partitions: 1})
				// a flush asks for the labels of 100 streams
				refs := make([]*corepb.StreamRef, 100)
				for j := range refs {
					refs[j] = &corepb.StreamRef{Id: ids[t][rng.Intn(len(ids[t]))]}
				}
				c.read("get-100", idGet, &corepb.GetStreamsRequest{Tenant: tenant, Streams: refs, Partition: 0, Partitions: 1})
				// a gateway touches 200 streams
				ts := make([]*corepb.TouchedStream, 200)
				for j := range ts {
					ts[j] = &corepb.TouchedStream{Tenant: tenant, Id: ids[t][rng.Intn(len(ids[t]))], LastSeen: c.now}
				}
				c.update("touch-200", idTouch, &corepb.TouchStreamsRequest{Streams: ts})
			}
			b.StopTimer()
			stop()
			c.report(b)
		})
	}
}

var _ = sharding.ByObject
