package cowboy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/evrblk/fenestra"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/distributor"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/staging"
	"github.com/spiridonov/cowboy/pkg/stagingservice"
	"github.com/spiridonov/cowboy/pkg/topology"
	"github.com/spiridonov/cowboy/pkg/workers"
)

// The StagingService is sharded by the hash of the route in the object path (DESIGN.md 5.4), the key bucket bits are a property of each object
// (DESIGN.md 4.4), and an Ingester shard asks every StagingService shard for the objects it has not adopted. The tests here run the whole
// system, in both modes, over several StagingService shards, Distributors with different bits, Ingester layouts finer than the
// buckets, a StagingService shard that cannot be reached, and a worker that starts over. What every one of them ends with is the
// same: every line is queryable once, and the StagingService has nothing left on any shard.

// ---------------------------------------------------------------- a dataset with a known answer

// dataset is a set of pushes whose answer is known: every push p has the same streams, and every stream gets two lines in it.
type dataset struct {
	tenant          string
	tag             string // in the labels and the lines, so that datasets do not overlap
	pushes, streams int
}

var datasetEnvs = []string{"prod", "dev", "stage"}

func (d dataset) labels(j int) map[string]string {
	return map[string]string{"app": fmt.Sprintf("%s-s%02d", d.tag, j), "env": datasetEnvs[j%len(datasetEnvs)]}
}

// at is the second of the line k (0 or 1) of stream j in push p.
func (d dataset) at(p, j, k int) int64 { return int64(p*100 + j + 50*k) }

func (d dataset) line(p, j, k int) string { return fmt.Sprintf("%s p%03d s%02d l%d", d.tag, p, j, k) }

// httpStreams is push p as the HTTP API takes it.
func (d dataset) httpStreams(p int) []pushStream {
	var out []pushStream
	for j := 0; j < d.streams; j++ {
		out = append(out, pushStream{Stream: d.labels(j), Values: [][]string{{ns(d.at(p, j, 0)), d.line(p, j, 0)}, {ns(d.at(p, j, 1)), d.line(p, j, 1)}}})
	}
	return out
}

// distStreams is push p as a Distributor takes it.
func (d dataset) distStreams(p int) []distributor.Stream {
	var out []distributor.Stream
	for j := 0; j < d.streams; j++ {
		s := distributor.Stream{Labels: d.labels(j)}
		for k := 0; k < 2; k++ {
			s.Entries = append(s.Entries, distributor.Entry{Ts: base + d.at(p, j, k)*1_000_000_000, Line: d.line(p, j, k)})
		}
		out = append(out, s)
	}
	return out
}

// expected is what a query over the dataset returns, in the form of harness.query.
func (d dataset) expected() map[string][]string {
	out := map[string][]string{}
	for j := 0; j < d.streams; j++ {
		l := d.labels(j)
		key := "app=" + l["app"] + ",env=" + l["env"]
		for p := 0; p < d.pushes; p++ {
			for k := 0; k < 2; k++ {
				out[key] = append(out[key], ns(d.at(p, j, k))+" "+d.line(p, j, k))
			}
		}
	}
	return out
}

// union merges expected answers of datasets with different tags.
func union(ms ...map[string][]string) map[string][]string {
	out := map[string][]string{}
	for _, m := range ms {
		for k, v := range m {
			out[k] = append(out[k], v...)
		}
	}
	return out
}

// pushAll pushes the dataset through the HTTP API, one push after the other: each is its own staging object.
func (h *harness) pushAll(d dataset) {
	h.t.Helper()
	for p := 0; p < d.pushes; p++ {
		h.mustPush(d.tenant, d.httpStreams(p)...)
	}
}

// pushNoRequire is the push of the HTTP API for goroutines: it returns the failure instead of failing the test.
func (h *harness) pushNoRequire(d dataset, p int) error {
	body, err := json.Marshal(map[string]any{"streams": d.httpStreams(p)})
	if err != nil {
		return err
	}
	req, err := http.NewRequest("POST", h.srv.URL+"/loki/api/v1/push", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("X-Scope-OrgID", d.tenant)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("push: status %d: %s", resp.StatusCode, b)
	}
	return nil
}

// ---------------------------------------------------------------- what the StagingService holds

// shardList lists the StagingService shards of the system.
func (h *harness) shardList() []topology.Shard {
	h.t.Helper()
	shards, err := h.sys.StagingLayout.Shards()
	require.NoError(h.t, err)
	require.NotEmpty(h.t, shards)
	return shards
}

// owner is the StagingService shard that owns the object path.
func (h *harness) owner(path string) string {
	h.t.Helper()
	sh, ok := topology.Find(h.shardList(), sharding.ByObject(path))
	require.True(h.t, ok, "no StagingService shard owns %s", path)
	return sh.ID
}

// stagedPaths lists the staging objects in the bucket.
func (h *harness) stagedPaths() []string {
	h.t.Helper()
	keys, err := h.sys.Bucket.List(context.Background(), "staging/")
	require.NoError(h.t, err)
	return keys
}

// byOwner groups paths by the StagingService shard that owns them.
func (h *harness) byOwner(paths []string) map[string][]string {
	h.t.Helper()
	out := map[string][]string{}
	for _, p := range paths {
		o := h.owner(p)
		out[o] = append(out[o], p)
	}
	return out
}

// report delivers the marks every worker owes.
func (h *harness) report() {
	h.t.Helper()
	for _, w := range h.sys.Workers() {
		require.NoError(h.t, w.ReportSlicesOnce(context.Background()))
	}
}

// pendingOn lists the objects that have keys nobody adopted, as a shard says it, over the whole key space.
func (h *harness) pendingOn(shardID string) []string {
	h.t.Helper()
	var out []string
	var after []byte
	for {
		r, err := h.sys.Staging.ListPending(context.Background(), &corepb.ListPendingRequest{KeyLo: 0, KeyHi: 0xffffffff, After: after, Limit: 50}, shardID)
		require.NoError(h.t, err)
		for _, s := range r.Slices {
			out = append(out, s.Path)
		}
		if len(r.Next) == 0 {
			sort.Strings(out)
			return out
		}
		after = r.Next
	}
}

// deletableOn lists the completed objects of a shard.
func (h *harness) deletableOn(shardID string) []string {
	h.t.Helper()
	var out []string
	after := ""
	for {
		r, err := h.sys.Staging.ListDeletableObjects(context.Background(), &corepb.ListDeletableObjectsRequest{After: after, Limit: 50}, shardID)
		require.NoError(h.t, err)
		out = append(out, r.Paths...)
		if len(r.Paths) < 50 {
			return out
		}
		after = r.Paths[len(r.Paths)-1]
	}
}

// adoptedPaths lists the objects the Ingester shards hold slices of.
func (h *harness) adoptedPaths() []string {
	h.t.Helper()
	seen := map[string]bool{}
	shards, err := h.sys.Layout.Shards()
	require.NoError(h.t, err)
	for _, sh := range shards {
		after := uint64(0)
		for {
			r, err := h.sys.Ingester.ListSlices(context.Background(), &corepb.ListSlicesRequest{AfterSeq: after, Limit: 1000}, sh.ID)
			require.NoError(h.t, err)
			for _, s := range r.Slices {
				seen[s.ObjectPath] = true
				after = s.Seq
			}
			if len(r.Slices) < 1000 {
				break
			}
		}
	}
	out := make([]string, 0, len(seen))
	for p := range seen {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

// stagingReplica is a read-only view of the core of one replica of a StagingService shard: the same Badger store and prefix the
// running core uses.
type stagingReplica struct {
	shard, replica string
	core           *stagingservice.Core
}

// replicas returns the replicas of every StagingService shard: one in the nonclustered system, all the replicas of every shard in
// the cluster.
func (h *harness) stagingReplicas() []stagingReplica {
	h.t.Helper()
	var out []stagingReplica
	if h.sys.Cluster == nil {
		require.Len(h.t, h.sys.stores, 1)
		st := h.sys.stores[0]
		for _, sh := range h.shardList() {
			// the nonclustered stub names the replica of a shard after the shard
			out = append(out, stagingReplica{sh.ID, sh.ID, stagingservice.NewCore(st.DB, st.Prefix(sh.ID), sh.Lower, sh.Upper)})
		}
		return out
	}
	shards, err := h.sys.Cluster.Config.ListShards(StagingServiceApp)
	require.NoError(h.t, err)
	for _, sh := range shards {
		for _, r := range sh.Replicas {
			n, err := strconv.Atoi(strings.TrimPrefix(r.NodeId, "node-"))
			require.NoError(h.t, err, r.NodeId)
			st := h.sys.Cluster.Stores[n-1]
			out = append(out, stagingReplica{sh.Id, r.Id, stagingservice.NewCore(st.DB, st.Prefix(r.Id), sh.LowerKey(), sh.UpperKey())})
		}
	}
	return out
}

// stagingTables are the primary tables of a StagingService core snapshot: the live objects, their marks, and the completed objects
// waiting for the collector.
var stagingTables = []string{"Objects", "Marks", "Deletable"}

// rows counts the rows of each primary table of the core.
func rows(t *testing.T, c *stagingservice.Core) map[string]int {
	t.Helper()
	snap := c.Snapshot()
	defer snap.Release()
	var buf bytes.Buffer
	require.NoError(t, snap.Write(&buf))
	out := map[string]int{}
	r := fenestra.NewReader(&buf, fenestra.Limits{})
	table := ""
	for {
		f, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		switch f.Kind {
		case fenestra.FrameTable:
			table = f.Table
			out[table] += 0
		case fenestra.FrameRecord:
			out[table]++
		}
	}
	for _, name := range stagingTables {
		_, ok := out[name]
		require.True(t, ok, "the snapshot of the StagingService has no %s table: the leak check would see nothing", name)
	}
	return out
}

// stagingTotals sums the rows of the primary tables over the shards. A shard counts once, as its busiest replica says: a follower
// that has not applied everything yet has fewer rows or, after a delete, more, so the leader's numbers are the ones that settle.
func (h *harness) stagingTotals() map[string]int {
	h.t.Helper()
	perShard := map[string]map[string]int{}
	for _, r := range h.stagingReplicas() {
		got := rows(h.t, r.core)
		if perShard[r.shard] == nil {
			perShard[r.shard] = map[string]int{}
		}
		for table, n := range got {
			perShard[r.shard][table] = max(perShard[r.shard][table], n)
		}
	}
	out := map[string]int{}
	for _, m := range perShard {
		for table, n := range m {
			out[table] += n
		}
	}
	return out
}

// requireStagingTotals waits until the live objects and the completed ones that the StagingService shards hold are as given.
func (h *harness) requireStagingTotals(live, deletable int, msg string) {
	h.t.Helper()
	var got map[string]int
	require.Eventually(h.t, func() bool {
		got = h.stagingTotals()
		return got["Objects"] == live && got["Marks"] == live && got["Deletable"] == deletable
	}, 15*time.Second, 20*time.Millisecond, "%s: want %d live objects and %d deletable, the shards hold %v", msg, live, deletable, &got)
}

// requireNoStagingLeaks checks that nothing is left of any staging object, on every StagingService shard: no object in the bucket, none
// listed as pending or as deletable by a shard, and no row of any of the tables on any replica of any shard.
func (h *harness) requireNoStagingLeaks() {
	h.t.Helper()
	require.Empty(h.t, h.stagedPaths(), "no staging object is left in the bucket")
	for _, sh := range h.shardList() {
		require.Empty(h.t, h.pendingOn(sh.ID), "shard %s lists an object nobody adopted", sh.ID)
		require.Empty(h.t, h.deletableOn(sh.ID), "shard %s lists a completed object that was not collected", sh.ID)
	}
	var left []string
	require.Eventually(h.t, func() bool {
		left = left[:0]
		for _, r := range h.stagingReplicas() {
			for table, n := range rows(h.t, r.core) {
				if n != 0 {
					left = append(left, fmt.Sprintf("%s (replica %s): %d rows in %s", r.shard, r.replica, n, table))
				}
			}
		}
		return len(left) == 0
	}, 15*time.Second, 20*time.Millisecond, "the StagingService still holds rows: %v", &left)
}

// ---------------------------------------------------------------- the same scenario over several StagingService shards

// A staging object is on the StagingService shard its path hashes to. With one, two or four shards, and several Ingester shards
// and replicas, every pushed line is queryable, and when the Ingester shards have flushed everything every object is deleted from
// the bucket and every StagingService shard holds nothing.
func runStagingShardsCollectEverything(t *testing.T, mk maker, stagingShards int) {
	h := mk(t, func(c *Config) { c.StagingShards = stagingShards })
	ctx := context.Background()
	shards := h.shardList()
	require.Len(t, shards, stagingShards)

	ds := dataset{tenant: "t", tag: "a", pushes: 24, streams: 6}
	h.pushAll(ds)
	registered := h.stagedPaths()
	require.Len(t, registered, ds.pushes, "every push is an object of its own")
	owners := h.byOwner(registered)
	if stagingShards > 1 {
		require.Greater(t, len(owners), 1, "%d objects are on more than one of the %d shards: %v", len(registered), stagingShards, owners)
	}
	h.requireStagingTotals(ds.pushes, 0, "all registered, none complete")
	for _, sh := range shards {
		require.ElementsMatch(t, owners[sh.ID], h.pendingOn(sh.ID), "nobody adopted anything yet: shard %s lists the objects it owns", sh.ID)
	}

	// every line is queryable, once the sync tick has adopted them from every shard
	want := ds.expected()
	require.Equal(t, want, h.query(ds.tenant, `{app=~"a-.+"}`))
	require.ElementsMatch(t, registered, h.adoptedPaths(), "the Ingester shards adopted the objects of every StagingService shard")
	for _, sh := range shards {
		require.Empty(t, h.pendingOn(sh.ID), "the adopted marks reached shard %s", sh.ID)
	}
	n, err := h.sys.StagingGC.GCOnce(ctx)
	require.NoError(t, err)
	require.Zero(t, n, "nothing is flushed, so nothing may be deleted")
	require.Len(t, h.stagedPaths(), ds.pushes)
	h.requireStagingTotals(ds.pushes, 0, "adopted, not flushed")

	// flushed: every shard of the Ingester has reported, and every StagingService shard completes its objects
	h.flush()
	h.report()
	h.requireStagingTotals(0, ds.pushes, "flushed and reported: complete")
	for _, sh := range shards {
		require.ElementsMatch(t, owners[sh.ID], h.deletableOn(sh.ID), "shard %s lists the objects it owns as deletable", sh.ID)
	}
	n, err = h.sys.StagingGC.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, ds.pushes, n, "the collector visited every shard")
	h.requireNoStagingLeaks()

	require.Equal(t, want, h.query(ds.tenant, `{app=~"a-.+"}`), "the data is still there, from the chunks")
}

func TestStagingShardsCollectEverything(t *testing.T) {
	for _, n := range []int{1, 2, 4} {
		t.Run(fmt.Sprintf("shards=%d", n), func(t *testing.T) { runStagingShardsCollectEverything(t, newHarness, n) })
	}
}

func TestClusteredStagingShardsCollectEverything(t *testing.T) {
	for _, n := range []int{1, 2, 4} {
		t.Run(fmt.Sprintf("shards=%d", n), func(t *testing.T) { runStagingShardsCollectEverything(t, newClusteredHarness, n) })
	}
}

// ---------------------------------------------------------------- Distributors with different bits

// newDistributor makes another Distributor over the clients of the system, with its own bucket bits. Every staging object carries its
// bits, so it writes next to the system's own.
func (h *harness) newDistributor(id string, bits int) *distributor.Distributor {
	h.t.Helper()
	d, err := distributor.New(distributor.Config{
		ID: id, IdService: h.sys.IdService, Staging: h.sys.Staging, Bucket: h.sys.Bucket,
		FlushInterval: 5 * time.Millisecond, BucketBits: bits,
	})
	require.NoError(h.t, err)
	h.t.Cleanup(d.Close)
	return d
}

// distributorOf is the ID of the Distributor that wrote a staging object: the route of its path is <ID>-<time>-<sequence number of the cut>,
// and an ID may have dashes of its own.
func distributorOf(path string) string {
	route := sharding.RouteOf(path)
	for i := 0; i < 2; i++ {
		route = route[:strings.LastIndex(route, "-")]
	}
	return route
}

// objectBits maps the ID of the Distributor that wrote each staging object to the bits in the object, and checks that every object of
// a Distributor has the same.
func (h *harness) objectBits() map[string]int {
	h.t.Helper()
	out := map[string]int{}
	for _, path := range h.stagedPaths() {
		data, err := h.sys.Bucket.Get(context.Background(), path)
		require.NoError(h.t, err)
		bits, _, err := staging.ReadHeader(data)
		require.NoError(h.t, err, path)
		id := distributorOf(path)
		if prev, ok := out[id]; ok {
			require.Equal(h.t, prev, bits, "the objects of %s", id)
		}
		out[id] = bits
	}
	return out
}

// Distributors with bits 6, 10, 12 and 16 write into the same system at the same time: every line is queryable and every object
// completes and is collected, whatever bits it was written with, because the marks are key ranges (DESIGN.md 4.4).
func runDistributorsWithDifferentBitsShareTheSystem(t *testing.T, mk maker) {
	h := mk(t, func(c *Config) { c.StagingShards = 2; c.Distributor.BucketBits = 10 })
	ctx := context.Background()

	type writer struct {
		ds   dataset
		dist *distributor.Distributor // nil: the HTTP API, whose Distributor has 10 bits
	}
	writers := []writer{
		{ds: dataset{tenant: "t", tag: "b10", pushes: 10, streams: 6}},
		{ds: dataset{tenant: "t", tag: "b06", pushes: 10, streams: 6}, dist: h.newDistributor("d-bits6", 6)},
		{ds: dataset{tenant: "t", tag: "b12", pushes: 10, streams: 6}, dist: h.newDistributor("d-bits12", 12)},
		{ds: dataset{tenant: "t", tag: "b16", pushes: 10, streams: 6}, dist: h.newDistributor("d-bits16", 16)},
	}
	var wg sync.WaitGroup
	errs := make(chan error, len(writers))
	for _, w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for p := 0; p < w.ds.pushes; p++ {
				var err error
				if w.dist != nil {
					err = w.dist.Push(ctx, w.ds.tenant, w.ds.distStreams(p))
				} else {
					err = h.pushNoRequire(w.ds, p)
				}
				if err != nil {
					errs <- fmt.Errorf("%s: %w", w.ds.tag, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	require.Equal(t, map[string]int{"d0": 10, "d-bits6": 6, "d-bits12": 12, "d-bits16": 16}, h.objectBits(), "the objects carry the bits of their Distributors")
	registered := h.stagedPaths()
	require.Len(t, registered, 40)
	require.Greater(t, len(h.byOwner(registered)), 1, "on both StagingService shards")

	var all []map[string][]string
	for _, w := range writers {
		all = append(all, w.ds.expected())
	}
	want := union(all...)
	require.Equal(t, want, h.query("t", `{app=~"b.+"}`))
	h.flush()
	h.report()
	n, err := h.sys.StagingGC.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, len(registered), n, "every object completed, whatever its bits")
	h.requireNoStagingLeaks()
	require.Equal(t, want, h.query("t", `{app=~"b.+"}`), "from the chunks")
}

func TestDistributorsWithDifferentBitsShareTheSystem(t *testing.T) {
	runDistributorsWithDifferentBitsShareTheSystem(t, newHarness)
}
func TestClusteredDistributorsWithDifferentBitsShareTheSystem(t *testing.T) {
	runDistributorsWithDifferentBitsShareTheSystem(t, newClusteredHarness)
}

// ---------------------------------------------------------------- Ingester shards narrower than a bucket

// An Ingester layout with more shards than an object has buckets: with 6 bits there are 64 buckets, and each of these shards is half of
// one, so two shards read the same frame, keep their own streams and mark only their own range (DESIGN.md 4.4). Everything is still queryable
// and the objects complete.
func runIngesterShardsNarrowerThanTheBuckets(t *testing.T, mk maker, ingesterShards int) {
	h := mk(t, func(c *Config) {
		c.IngesterShards = ingesterShards
		c.StagingShards = 2
		c.Distributor.BucketBits = 6
	})
	ctx := context.Background()

	shards, err := h.sys.Layout.Shards()
	require.NoError(t, err)
	require.Len(t, shards, ingesterShards)
	shardKeys := uint64(shards[0].Upper) - uint64(shards[0].Lower) + 1
	bucketKeys := uint64(1) << (32 - 6)
	require.Less(t, shardKeys, bucketKeys, "an Ingester shard is narrower than a bucket of 6 bits")

	// enough streams for the keys of the lines to fall in many shards, and some shards to get nothing from an object
	ds := dataset{tenant: "t", tag: "n", pushes: 8, streams: 24}
	h.pushAll(ds)
	require.Equal(t, map[string]int{"d0": 6}, h.objectBits())
	registered := h.stagedPaths()
	require.Len(t, registered, ds.pushes)

	want := ds.expected()
	require.Equal(t, want, h.query("t", `{app=~"n-.+"}`))
	require.ElementsMatch(t, registered, h.adoptedPaths())
	for _, sh := range h.shardList() {
		require.Empty(t, h.pendingOn(sh.ID), "the shards that read a frame together adopted all of it")
	}
	// a frame is the bytes of one bucket of one object: two shards that split a bucket hold the same one
	readers := map[string]int{}
	for _, sh := range shards {
		r, err := h.sys.Ingester.ListSlices(ctx, &corepb.ListSlicesRequest{Limit: 1000}, sh.ID)
		require.NoError(t, err)
		for _, s := range r.Slices {
			readers[fmt.Sprintf("%s@%d+%d", s.ObjectPath, s.Offset, s.Length)]++
		}
	}
	shared := 0
	for _, n := range readers {
		require.LessOrEqual(t, n, 2, "a bucket is split between two shards, no more")
		if n == 2 {
			shared++
		}
	}
	require.Positive(t, shared, "shards narrower than a bucket read the same frame")
	h.flush()
	h.report()
	n, err := h.sys.StagingGC.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, len(registered), n, "every object completed")
	h.requireNoStagingLeaks()
	require.Equal(t, want, h.query("t", `{app=~"n-.+"}`), "from the chunks")
}

func TestIngesterShardsNarrowerThanTheBuckets(t *testing.T) {
	runIngesterShardsNarrowerThanTheBuckets(t, newHarness, 128)
}

// The cluster runs three replicas of each of the 128 Ingester shards, nearly 400 Raft groups in one process.
func TestClusteredIngesterShardsNarrowerThanTheBuckets(t *testing.T) {
	if testing.Short() {
		t.Skip("128 Ingester shards with three replicas each")
	}
	runIngesterShardsNarrowerThanTheBuckets(t, newClusteredHarness, 128)
}

// ---------------------------------------------------------------- a StagingService shard that cannot be reached

// flakyStaging is a StagingService client whose calls to the shards it is told are down fail, as the calls to an unreachable shard do.
// A shard can be down for everything, or for the marks and the collector only. A worker whose poll fails returns from its sync before it
// reads the slices and the clock of its core, which it flushes by, so while a shard is down for the poll it flushes nothing; the
// test of the marks keeps the poll up, to look at the marks and the collector and not at the sync.
type flakyStaging struct {
	coreapis.StagingServiceClientApi
	mu        sync.Mutex
	down      map[string]bool // every call fails
	marksDown map[string]bool // ReportSlices, ListDeletableObjects and DropObjects fail
}

func (f *flakyStaging) setDown(shard string, down bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.down[shard] = down
}

func (f *flakyStaging) setMarksDown(shard string, down bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.marksDown[shard] = down
}

func (f *flakyStaging) check(shard string, marks bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down[shard] || (marks && f.marksDown[shard]) {
		return fmt.Errorf("staging shard %s is unreachable", shard)
	}
	return nil
}

func (f *flakyStaging) ListPending(ctx context.Context, req *corepb.ListPendingRequest, shardID string, opts ...mrpc.CallOption) (*corepb.ListPendingResponse, error) {
	if err := f.check(shardID, false); err != nil {
		return nil, err
	}
	return f.StagingServiceClientApi.ListPending(ctx, req, shardID, opts...)
}

func (f *flakyStaging) ReportSlices(ctx context.Context, req *corepb.ReportSlicesRequest, shardID string, opts ...mrpc.CallOption) (*corepb.ReportSlicesResponse, error) {
	if err := f.check(shardID, true); err != nil {
		return nil, err
	}
	return f.StagingServiceClientApi.ReportSlices(ctx, req, shardID, opts...)
}

func (f *flakyStaging) ListDeletableObjects(ctx context.Context, req *corepb.ListDeletableObjectsRequest, shardID string, opts ...mrpc.CallOption) (*corepb.ListDeletableObjectsResponse, error) {
	if err := f.check(shardID, true); err != nil {
		return nil, err
	}
	return f.StagingServiceClientApi.ListDeletableObjects(ctx, req, shardID, opts...)
}

func (f *flakyStaging) DropObjects(ctx context.Context, req *corepb.DropObjectsRequest, shardID string, opts ...mrpc.CallOption) (*corepb.DropObjectsResponse, error) {
	if err := f.check(shardID, true); err != nil {
		return nil, err
	}
	return f.StagingServiceClientApi.DropObjects(ctx, req, shardID, opts...)
}

// flaky gives every worker a client of the StagingService that can be told that a shard is down, and returns it with a collector that
// uses the same client. The Distributor is left alone: pushes keep working while the workers cannot reach a shard.
func (h *harness) flaky() (*flakyStaging, *workers.StagingGC) {
	h.t.Helper()
	rw := h.sys.replicas
	rw.mu.Lock()
	f := &flakyStaging{StagingServiceClientApi: rw.clients.Staging, down: map[string]bool{}, marksDown: map[string]bool{}}
	c := *rw.clients
	c.Staging = f
	rw.clients = &c
	rw.mu.Unlock()
	for _, w := range h.sys.Workers() {
		h.replace(w) // a worker with an empty store and the new client
	}
	gc := workers.NewStagingGC(workers.StagingGCConfig{Staging: f, StagingLayout: h.sys.StagingLayout, Bucket: h.sys.Bucket})
	return f, gc
}

// A worker whose first poll is incomplete, because a StagingService shard is down, adopts what the other shards listed and none of the
// objects of the one that is down. The sync reports the failure and goes on failing until the shard is back; then the objects of that
// shard are adopted, late, nothing is lost and no object is stuck.
func runIncompletePollIsFinishedLater(t *testing.T, mk maker) {
	h := mk(t, func(c *Config) { c.StagingShards = 2 })
	ctx := context.Background()
	f, gc := h.flaky()
	shards := h.shardList()
	down, up := shards[0].ID, shards[1].ID
	f.setDown(down, true)

	ds := dataset{tenant: "t", tag: "p", pushes: 20, streams: 6}
	h.pushAll(ds)
	registered := h.stagedPaths()
	owners := h.byOwner(registered)
	require.NotEmpty(t, owners[down], "objects on the shard that is down")
	require.NotEmpty(t, owners[up], "and on the one that is up")

	// the poll is incomplete, on every worker, and says which shard it could not ask
	for _, w := range h.sys.Workers() {
		err := w.SyncOnce(ctx)
		require.Error(t, err)
		require.Contains(t, err.Error(), down)
		require.NotContains(t, err.Error(), up)
	}
	require.ElementsMatch(t, owners[up], h.adoptedPaths(), "the objects of the shard that answered were adopted, and no others")
	require.ElementsMatch(t, owners[down], h.pendingOn(down), "the shard that is down still lists its objects: nothing took them off the list")

	// nothing is lost while it is down: a second try fails the same way and adopts nothing twice
	for _, w := range h.sys.Workers() {
		require.Error(t, w.SyncOnce(ctx))
	}
	require.ElementsMatch(t, owners[up], h.adoptedPaths())

	f.setDown(down, false)
	h.sync()
	require.ElementsMatch(t, registered, h.adoptedPaths(), "the objects of the shard that was down are adopted later")
	want := ds.expected()
	require.Equal(t, want, h.query("t", `{app=~"p-.+"}`))

	h.flush()
	h.report()
	n, err := gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, len(registered), n)
	h.requireNoStagingLeaks()
	require.Equal(t, want, h.query("t", `{app=~"p-.+"}`))
}

func TestIncompletePollIsFinishedLater(t *testing.T) {
	runIncompletePollIsFinishedLater(t, newHarness)
}
func TestClusteredIncompletePollIsFinishedLater(t *testing.T) {
	runIncompletePollIsFinishedLater(t, newClusteredHarness)
}

// A shard that cannot be reached for the marks when the Ingester has flushed holds them back: the objects it owns stay in the bucket, never deleted
// early, while the other shard's objects are collected. When it is back the marks arrive from the cores' outboxes and the rest completes.
func runUnreachableShardKeepsItsObjectsUntilItIsBack(t *testing.T, mk maker) {
	h := mk(t, func(c *Config) { c.StagingShards = 2 })
	ctx := context.Background()
	f, gc := h.flaky()
	shards := h.shardList()
	down, up := shards[1].ID, shards[0].ID

	ds := dataset{tenant: "t", tag: "r", pushes: 20, streams: 6}
	h.pushAll(ds)
	registered := h.stagedPaths()
	owners := h.byOwner(registered)
	require.NotEmpty(t, owners[down])
	require.NotEmpty(t, owners[up])
	h.sync() // every object is adopted and the adopted marks are delivered

	f.setMarksDown(down, true)
	err := h.sys.FlushNow(ctx)
	require.Error(t, err, "the reports to the shard that is down failed")
	require.Contains(t, err.Error(), down)
	require.NotContains(t, err.Error(), up)

	n, err := gc.GCOnce(ctx)
	require.Error(t, err)
	require.Contains(t, err.Error(), down)
	require.Equal(t, len(owners[up]), n, "the objects of the shard that is up are collected")
	require.ElementsMatch(t, owners[down], h.stagedPaths(), "the objects of the shard that is down are kept")
	require.Empty(t, h.deletableOn(up))

	// the flush did not depend on the shard, so the answer is the same, from the chunks
	f.setMarksDown(down, false)
	want := ds.expected()
	require.Equal(t, want, h.query("t", `{app=~"r-.+"}`))

	h.report()
	n, err = gc.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, len(owners[down]), n, "the marks arrived and the rest completed")
	h.requireNoStagingLeaks()
	require.Equal(t, want, h.query("t", `{app=~"r-.+"}`))
}

func TestUnreachableShardKeepsItsObjectsUntilItIsBack(t *testing.T) {
	runUnreachableShardKeepsItsObjectsUntilItIsBack(t, newHarness)
}
func TestClusteredUnreachableShardKeepsItsObjectsUntilItIsBack(t *testing.T) {
	runUnreachableShardKeepsItsObjectsUntilItIsBack(t, newClusteredHarness)
}

// ---------------------------------------------------------------- a worker that starts over

// A replaced worker, with an empty store, after part of the objects were adopted and flushed: the first dataset is flushed and
// collected, the second adopted but not flushed, the third not adopted yet. The new workers hold what the cores list, adopt the third
// dataset, and everything converges with every line once.
func runReplacedWorkerConverges(t *testing.T, mk maker) {
	h := mk(t, func(c *Config) { c.StagingShards = 2 })
	ctx := context.Background()
	query := func() map[string][]string { return h.query("t", `{app=~"[123]-.+"}`) }

	flushed := dataset{tenant: "t", tag: "1-flushed", pushes: 6, streams: 6}
	adopted := dataset{tenant: "t", tag: "2-adopted", pushes: 6, streams: 6}
	waiting := dataset{tenant: "t", tag: "3-waiting", pushes: 6, streams: 6}

	h.pushAll(flushed)
	h.sync()
	h.flush()
	h.report()
	n, err := h.sys.StagingGC.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, flushed.pushes, n)
	require.Equal(t, flushed.expected(), query())

	h.pushAll(adopted)
	h.sync()
	h.pushAll(waiting)
	require.Len(t, h.stagedPaths(), adopted.pushes+waiting.pushes)

	for _, w := range h.sys.Workers() {
		h.replace(w)
	}
	for _, w := range h.sys.Workers() {
		require.Zero(t, w.LocalSlices(), "the new workers start empty")
	}
	h.sync()
	want := union(flushed.expected(), adopted.expected(), waiting.expected())
	require.Equal(t, want, query(), "the flushed lines from the chunks, the others from the new workers, none twice")

	h.flush()
	h.report()
	n, err = h.sys.StagingGC.GCOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, adopted.pushes+waiting.pushes, n)
	h.requireNoStagingLeaks()
	require.Equal(t, want, query())
	// and a second round of replacements changes nothing
	for _, w := range h.sys.Workers() {
		h.replace(w)
	}
	h.sync()
	require.Equal(t, want, query())
}

func TestReplacedWorkerConverges(t *testing.T) { runReplacedWorkerConverges(t, newHarness) }
func TestClusteredReplacedWorkerConverges(t *testing.T) {
	runReplacedWorkerConverges(t, newClusteredHarness)
}
