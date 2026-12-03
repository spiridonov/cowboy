package stagingservice

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"sort"
	"testing"

	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/evrblk/monstera/store"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

const full = cluster.ShardKey(0xffffffff)

// lowHalf and highHalf are the bounds of the two cores a split of the whole service makes.
const (
	lowHalfLo   = cluster.ShardKey(0x00000000)
	lowHalfHi   = cluster.ShardKey(0x7fffffff)
	highHalfLo  = cluster.ShardKey(0x80000000)
	highHalfHi  = full
	blockKeys   = uint32(1) << (32 - sharding.PendingBlockBits)
	pendingBlks = 1 << sharding.PendingBlockBits
)

// t0 is the clock of the tests that do not care about time.
const t0 = int64(1_700_000_000_000_000_000)

// replicaPrefix is the replica prefix of the cores of the tests, unless they need several.
var replicaPrefix = []byte{0x1d, 0x36, 0x00, 0x00}

// ---------------------------------------------------------------- cores and stores

// newCore builds a core over the whole key space, on a store of its own.
func newCore(t *testing.T) *Core {
	t.Helper()
	return newCoreWithBounds(t, 0x00000000, full)
}

// newCoreWithBounds builds a core over [lower, upper], on a store of its own.
func newCoreWithBounds(t *testing.T, lower, upper cluster.ShardKey) *Core {
	t.Helper()
	return newCoreOn(t, newStore(t), replicaPrefix, lower, upper)
}

// newCoreOn builds a core on a given store.
func newCoreOn(t *testing.T, badgerStore *store.BadgerStore, prefix []byte, lower, upper cluster.ShardKey) *Core {
	t.Helper()
	return NewCore(badgerStore, prefix, lower, upper)
}

func newStore(t *testing.T) *store.BadgerStore {
	t.Helper()
	badgerStore, err := store.NewBadgerInMemoryStore()
	require.NoError(t, err)
	t.Cleanup(badgerStore.Close)
	return badgerStore
}

func errReason(e *mrpc.Error) string {
	if e == nil {
		return ""
	}
	for _, c := range e.Context {
		if c.Key == "reason" {
			return c.Value
		}
	}
	return ""
}

// shardRanges is the key ranges of the shards of a power-of-two layout.
func shardRanges(n int) [][2]uint32 {
	size := uint64(1) << 32 / uint64(n)
	out := make([][2]uint32, n)
	for i := range out {
		out[i] = [2]uint32{uint32(uint64(i) * size), uint32(uint64(i+1)*size - 1)}
	}
	return out
}

// routePath is the path of the n-th object of a route, in the form the Distributors write them.
func routePath(route string, n int) string { return fmt.Sprintf("staging/%s/%d.cpb", route, n) }

// routeIn is a route with this prefix whose shard key (the hash of it) is in [lo, hi], the same one every
// time.
func routeIn(t testing.TB, prefix string, lo, hi cluster.ShardKey) string {
	t.Helper()
	for i := 0; i < 1_000_000; i++ {
		r := fmt.Sprintf("%s-%d", prefix, i)
		if k := sharding.ByObject(routePath(r, 0)); k >= lo && k <= hi {
			return r
		}
	}
	t.Fatalf("no route in %#x-%#x", lo, hi)
	return ""
}

// pathIn is a path of the form staging/<route>/0.cpb with this prefix in its route, whose shard key (the
// hash of its route) is in [lo, hi], the same one every time.
func pathIn(t testing.TB, prefix string, lo, hi cluster.ShardKey) string {
	t.Helper()
	return routePath(routeIn(t, prefix, lo, hi), 0)
}

// ---------------------------------------------------------------- objects

// obj is what a registration needs of a staging object: the bits of its buckets and its non-empty
// buckets.
type obj struct {
	bits    int
	buckets []uint32
	size    int64
	index   []*corepb.BucketRange
}

// synthetic is an object with a 10-byte frame for each of the (distinct) buckets, which are sorted
// and laid out one after the other from offset 8, as in a real object.
func synthetic(bits int, buckets ...uint32) obj {
	sorted := append([]uint32(nil), buckets...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	o := obj{bits: bits}
	off := int64(8)
	for i, b := range sorted {
		if i > 0 && b == sorted[i-1] {
			continue
		}
		o.buckets = append(o.buckets, b)
		o.index = append(o.index, &corepb.BucketRange{Bucket: b, Offset: off, Length: 10})
		off += 10
	}
	o.size = off
	return o
}

// keysOf is the keys of a bucket of an object with these bits.
func keysOf(bits int, bucket uint32) (lo, hi uint32) {
	shift := uint(32 - bits)
	return bucket << shift, bucket<<shift | (1<<shift - 1)
}

// request is the registration of the object at a path.
func (o obj) request(path string) *corepb.ObjectRegistration {
	return &corepb.ObjectRegistration{Path: path, Size: o.size, Buckets: o.index, Bits: uint32(o.bits)}
}

// entry is an object of a batch of the tests: a path and what is at it.
type entry struct {
	path string
	o    obj
}

// routeEntries is the objects of one route, one for each object given, at routePath(route, 0), 1, ...
func routeEntries(route string, objects ...obj) []entry {
	out := make([]entry, len(objects))
	for i, o := range objects {
		out[i] = entry{routePath(route, i), o}
	}
	return out
}

// requests is the registrations of the entries, in order.
func requests(entries []entry) []*corepb.ObjectRegistration {
	out := make([]*corepb.ObjectRegistration, len(entries))
	for i, e := range entries {
		out[i] = e.o.request(e.path)
	}
	return out
}

// entryPaths is the paths of the entries, in order.
func entryPaths(entries []entry) []string {
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.path
	}
	return out
}

// registerRequests registers a batch at a time and returns the response, which may be an error.
func registerRequests(c *Core, at int64, regs ...*corepb.ObjectRegistration) (*coreapis.RegisterObjectsResponse, error) {
	return c.RegisterObjects(&coreapis.RegisterObjectsRequest{Now: at, Payload: &corepb.RegisterObjectsRequest{Objects: regs}}, nil)
}

// registerBatch registers a batch of objects, which the core must accept, and returns the duplicate flag
// of each, in order.
func registerBatch(t *testing.T, c *Core, at int64, entries ...entry) []bool {
	t.Helper()
	return registerAll(t, c, at, requests(entries)...)
}

// registerAll is registerBatch for registrations.
func registerAll(t *testing.T, c *Core, at int64, regs ...*corepb.ObjectRegistration) []bool {
	t.Helper()
	r, err := registerRequests(c, at, regs...)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError, "%v", r.ApplicationError)
	require.Len(t, r.Payload.Duplicate, len(regs), "one flag for each object")
	return r.Payload.Duplicate
}

// registerBatchNew registers a batch of objects that must be new, all of them.
func registerBatchNew(t *testing.T, c *Core, at int64, entries ...entry) {
	t.Helper()
	require.Equal(t, make([]bool, len(entries)), registerBatch(t, c, at, entries...), "some of %v are registered already", entryPaths(entries))
}

// register registers an object, as a batch of one, and returns whether it is a duplicate.
func register(t *testing.T, c *Core, path string, at int64, o obj) bool {
	t.Helper()
	return registerBatch(t, c, at, entry{path, o})[0]
}

// registerNew registers an object that must not be a duplicate.
func registerNew(t *testing.T, c *Core, path string, at int64, o obj) {
	t.Helper()
	require.False(t, register(t, c, path, at, o), "%s is registered already", path)
}

// registerWithError registers a batch that the core refuses, and returns the error.
func registerWithError(t *testing.T, c *Core, regs ...*corepb.ObjectRegistration) *mrpc.Error {
	t.Helper()
	r, err := registerRequests(c, t0, regs...)
	require.NoError(t, err)
	require.Nil(t, r.Payload)
	require.NotNil(t, r.ApplicationError)
	return r.ApplicationError
}

// ---------------------------------------------------------------- marks

// mark is a mark of the keys lo to hi of an object.
func mark(path string, lo, hi uint32) *corepb.SliceMark {
	return &corepb.SliceMark{Path: path, KeyLo: lo, KeyHi: hi}
}

// bucketMark is the mark of the buckets lo to hi (both included) of an object with these bits.
func bucketMark(path string, bits int, lo, hi uint32) *corepb.SliceMark {
	l, _ := keysOf(bits, lo)
	_, h := keysOf(bits, hi)
	return mark(path, l, h)
}

// reportAt sends a report at the time given and returns how many objects completed.
func reportAt(t *testing.T, c *Core, now int64, adopted, flushed []*corepb.SliceMark) int32 {
	t.Helper()
	r, err := c.ReportSlices(&coreapis.ReportSlicesRequest{Now: now, Payload: &corepb.ReportSlicesRequest{Adopted: adopted, Flushed: flushed}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError, "%v", r.ApplicationError)
	return r.Payload.Completed
}

// adopt reports adopted marks at t0.
func adopt(t *testing.T, c *Core, marks ...*corepb.SliceMark) int32 {
	t.Helper()
	return reportAt(t, c, t0, marks, nil)
}

// flush reports flushed marks at t0.
func flush(t *testing.T, c *Core, marks ...*corepb.SliceMark) int32 {
	t.Helper()
	return reportAt(t, c, t0, nil, marks)
}

// reportWithError sends a report that the core refuses, and returns the error.
func reportWithError(t *testing.T, c *Core, adopted, flushed []*corepb.SliceMark) *mrpc.Error {
	t.Helper()
	r, err := c.ReportSlices(&coreapis.ReportSlicesRequest{Now: t0, Payload: &corepb.ReportSlicesRequest{Adopted: adopted, Flushed: flushed}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.Payload)
	require.NotNil(t, r.ApplicationError)
	return r.ApplicationError
}

// finish flushes the whole key space of the objects, which completes them, and returns how many
// completed.
func finish(t *testing.T, c *Core, paths ...string) int32 {
	t.Helper()
	var marks []*corepb.SliceMark
	for _, p := range paths {
		marks = append(marks, mark(p, 0, 0xffffffff))
	}
	return flush(t, c, marks...)
}

// ---------------------------------------------------------------- reads

// listPending is ListPending with no token, and a limit.
func listPending(t *testing.T, c *Core, lo, hi uint32, limit int32) *corepb.ListPendingResponse {
	t.Helper()
	return listPage(t, c, lo, hi, nil, limit)
}

// listPage is one page of ListPending.
func listPage(t *testing.T, c *Core, lo, hi uint32, after []byte, limit int32) *corepb.ListPendingResponse {
	t.Helper()
	r, err := c.ListPending(&coreapis.ListPendingRequest{Now: t0, Payload: &corepb.ListPendingRequest{KeyLo: lo, KeyHi: hi, After: after, Limit: limit}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError, "%v", r.ApplicationError)
	return r.Payload
}

// listAll walks the pages of ListPending with the limit, and returns the slices of all of them and
// the number of pages.
func listAll(t *testing.T, c *Core, lo, hi uint32, limit int32) ([]*corepb.StagedSlice, int) {
	t.Helper()
	var out []*corepb.StagedSlice
	var after []byte
	for pages := 1; ; pages++ {
		r := listPage(t, c, lo, hi, after, limit)
		out = append(out, r.Slices...)
		if len(r.Next) == 0 {
			return out, pages
		}
		require.Less(t, pages, 2000, "the pages do not end")
		after = r.Next
	}
}

// pendingPaths is the paths of the slices a listing gave.
func pendingPaths(slices []*corepb.StagedSlice) []string {
	var out []string
	for _, s := range slices {
		out = append(out, s.Path)
	}
	return out
}

// listedPaths is the paths ListPending lists for a key range, over all its pages, sorted.
func listedPaths(t *testing.T, c *Core, lo, hi uint32) []string {
	t.Helper()
	all, _ := listAll(t, c, lo, hi, 7)
	out := pendingPaths(all)
	sort.Strings(out)
	return out
}

func listPendingWithError(t *testing.T, c *Core, req *corepb.ListPendingRequest) *mrpc.Error {
	t.Helper()
	r, err := c.ListPending(&coreapis.ListPendingRequest{Now: t0, Payload: req}, nil)
	require.NoError(t, err)
	require.Nil(t, r.Payload)
	require.NotNil(t, r.ApplicationError)
	return r.ApplicationError
}

// deletableList is ListDeletableObjects.
func deletableList(t *testing.T, c *Core, after string, limit int32) []string {
	t.Helper()
	r, err := c.ListDeletableObjects(&coreapis.ListDeletableObjectsRequest{Now: t0, Payload: &corepb.ListDeletableObjectsRequest{After: after, Limit: limit}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return r.Payload.Paths
}

// deletablePaths is the paths of all the deletable objects, in order of path.
func deletablePaths(t *testing.T, c *Core) []string {
	t.Helper()
	return deletableList(t, c, "", corepb.MaxBatch)
}

// drop is DropObjects, and returns how many objects it dropped.
func drop(t *testing.T, c *Core, paths ...string) int32 {
	t.Helper()
	r, err := c.DropObjects(&coreapis.DropObjectsRequest{Now: t0, Payload: &corepb.DropObjectsRequest{Paths: paths}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return r.Payload.Dropped
}

// ---------------------------------------------------------------- rows

// marksRow is the marks of a live object, or nil.
func marksRow(t *testing.T, c *Core, path string) *corepb.ObjectMarks {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	m, err := c.marks.Find(txn, path)
	require.NoError(t, err)
	return m
}

// liveMarks is the marks of an object that has to be live.
func liveMarks(t *testing.T, c *Core, path string) *corepb.ObjectMarks {
	t.Helper()
	m := marksRow(t, c, path)
	require.NotNil(t, m, "object %s has no marks: it is not live", path)
	return m
}

// objectRow is the record of a live object, or nil.
func objectRow(t *testing.T, c *Core, path string) *corepb.StagedObject {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	o, err := c.objects.Find(txn, path)
	require.NoError(t, err)
	return o
}

// livePaths is the paths of the live objects, in order of path.
func livePaths(t *testing.T, c *Core) []string {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	objects, err := c.objects.ListAll(txn)
	require.NoError(t, err)
	out := []string{}
	for _, o := range objects {
		out = append(out, o.Path)
	}
	return out
}

// deletableRows is the deletable rows, in order of path.
func deletableRows(t *testing.T, c *Core) []*corepb.DeletableObject {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	rows, err := c.deletable.ListAll(txn)
	require.NoError(t, err)
	return rows
}

// pendingRows is the pending index as "block/path" strings, in the order of the index.
func pendingRows(t *testing.T, c *Core) []string {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	out := []string{}
	require.NoError(t, c.marks.EachPendingKey(txn, func(key []byte) (bool, error) {
		out = append(out, fmt.Sprintf("%d/%s", key[0], key[1:]))
		return true, nil
	}))
	return out
}

// pendingBlocksOf is the blocks in which an object has a pending row.
func pendingBlocksOf(t *testing.T, c *Core, path string) []int {
	t.Helper()
	out := []int{}
	txn := c.badgerStore.View()
	defer txn.Discard()
	for b := 0; b < pendingBlks; b++ {
		has, err := c.marks.HasPending(txn, uint8(b), path)
		require.NoError(t, err)
		if has {
			out = append(out, b)
		}
	}
	return out
}

// ---------------------------------------------------------------- snapshots

// snapshotBytes is the portable snapshot of a core.
func snapshotBytes(t *testing.T, c *Core) []byte {
	t.Helper()
	var buf bytes.Buffer
	s := c.Snapshot()
	require.NoError(t, s.Write(&buf))
	s.Release()
	return buf.Bytes()
}

// snapshotInto copies the state of one core into another through a portable snapshot.
func snapshotInto(t *testing.T, from *Core, to *Core) {
	t.Helper()
	require.NoError(t, to.Restore(io.NopCloser(bytes.NewReader(snapshotBytes(t, from)))))
}

// restoreFrom restores a core from the snapshots of several others (a merge, or one parent).
func restoreFrom(t *testing.T, to *Core, from ...*Core) error {
	t.Helper()
	var readers []io.ReadCloser
	for _, c := range from {
		readers = append(readers, io.NopCloser(bytes.NewReader(snapshotBytes(t, c))))
	}
	return to.Restore(readers...)
}

// dump is a response as one string.
func dump(v any, e *mrpc.Error) string {
	b, _ := json.Marshal(v)
	if e != nil {
		return string(b) + "|err:" + e.Code.String() + ":" + e.Message + ":" + errReason(e)
	}
	return string(b)
}

// dumpReads is everything the core can be asked, as one string: the deletable objects, and the
// pending slices of the whole key space and of its halves and quarters, with every page.
func dumpReads(t *testing.T, c *Core) string {
	t.Helper()
	var parts []string
	ld, err := c.ListDeletableObjects(&coreapis.ListDeletableObjectsRequest{Now: t0, Payload: &corepb.ListDeletableObjectsRequest{Limit: corepb.MaxBatch}}, nil)
	require.NoError(t, err)
	parts = append(parts, dump(ld.Payload, ld.ApplicationError))
	for _, rg := range [][2]uint32{{0, 0xffffffff}, {0, 0x7fffffff}, {0x80000000, 0xffffffff}, {0x40000000, 0x7fffffff}, {5, 0xfffffff0}} {
		for _, limit := range []int32{0, 3} {
			var after []byte
			for page := 0; page < 1000; page++ {
				lp, err := c.ListPending(&coreapis.ListPendingRequest{Now: t0, Payload: &corepb.ListPendingRequest{KeyLo: rg[0], KeyHi: rg[1], After: after, Limit: limit}}, nil)
				require.NoError(t, err)
				parts = append(parts, dump(lp.Payload, lp.ApplicationError))
				if lp.Payload == nil || len(lp.Payload.Next) == 0 {
					break
				}
				after = lp.Payload.Next
			}
		}
	}
	return fmt.Sprint(parts)
}

// dumpAll is dumpReads and the rows of the core as they are stored, so that two cores are equal
// only if they hold the same objects (with their registration times and bucket indexes), the same
// marks, the same pending index and the same deletable objects (with the time they completed).
func dumpAll(t *testing.T, c *Core) string {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	objects, err := c.objects.ListAll(txn)
	require.NoError(t, err)
	marks, err := c.marks.ListAll(txn)
	require.NoError(t, err)
	deletable, err := c.deletable.ListAll(txn)
	require.NoError(t, err)
	rows, err := json.Marshal([]any{objects, marks, deletable, pendingRows(t, c)})
	require.NoError(t, err)
	return fmt.Sprint(dumpReads(t, c), "|", string(rows))
}

// countRows counts the physical rows of the core in the store: every table and index.
func countRows(t *testing.T, c *Core) int {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	count := 0
	for _, prefix := range [][]byte{tablePrefixObjects, tablePrefixMarks, tablePrefixDeletable, tablePrefixPending} {
		err := txn.EachPrefixKeys(append(slices.Clone(c.replicaPrefix), prefix...), func(key []byte) (bool, error) {
			count++
			return true, nil
		})
		require.NoError(t, err)
	}
	return count
}
