package idservice

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"testing"
	"time"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/store"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

const full = cluster.ShardKey(0xffffffff)

// t0 is the clock of the tests that do not care about time.
const t0 = int64(1_700_000_000_000_000_000)

const sec = int64(time.Second)

// replicaPrefix is the replica prefix of the cores of the tests, unless they need several.
var replicaPrefix = []byte{0x1d, 0x36, 0x00, 0x00}

// newCore builds a core over the whole keyspace, on a store of its own: one shard that holds every partition.
func newCore(t *testing.T, cfg Config) *Core {
	t.Helper()
	return newCoreWithBounds(t, 0x00000000, full, cfg)
}

// newCoreWithBounds builds a core over [lower, upper], on a store of its own.
func newCoreWithBounds(t *testing.T, lower, upper cluster.ShardKey, cfg Config) *Core {
	t.Helper()
	return newCoreOn(t, newStore(t), replicaPrefix, lower, upper, cfg)
}

// newCoreOn builds a core on a given store.
func newCoreOn(t *testing.T, badgerStore *store.BadgerStore, prefix []byte, lower, upper cluster.ShardKey, cfg Config) *Core {
	t.Helper()
	return NewCore(badgerStore, prefix, lower, upper, cfg)
}

// newCollidingCore builds a core over the whole keyspace whose hash is forced.
func newCollidingCore(t *testing.T, hash func(string) uint64, cfg Config) *Core {
	t.Helper()
	c := newCore(t, cfg)
	c.hash = hash
	return c
}

func newStore(t *testing.T) *store.BadgerStore {
	t.Helper()
	badgerStore, err := store.NewBadgerInMemoryStore()
	require.NoError(t, err)
	t.Cleanup(badgerStore.Close)
	return badgerStore
}

// lab is the labels of stream number n.
func lab(n int) string { return fmt.Sprintf(`{n="%d"}`, n) }

// reg is the registration of a stream.
func reg(labels string) *corepb.StreamReg {
	return &corepb.StreamReg{Labels: labels}
}

func regs(labels ...string) []*corepb.StreamReg {
	out := make([]*corepb.StreamReg, len(labels))
	for i, l := range labels {
		out[i] = reg(l)
	}
	return out
}

// resolve resolves streams at time now.
func resolve(t *testing.T, c *Core, tenant string, now int64, labels ...string) []*corepb.StreamRegResult {
	t.Helper()
	return resolveRegs(t, c, tenant, now, regs(labels...)...)
}

func resolveRegs(t *testing.T, c *Core, tenant string, now int64, streams ...*corepb.StreamReg) []*corepb.StreamRegResult {
	t.Helper()
	r, err := c.ResolveStreams(&coreapis.ResolveStreamsRequest{Now: now, Payload: &corepb.ResolveStreamsRequest{Tenant: tenant, Streams: streams}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	require.Len(t, r.Payload.Results, len(streams))
	return r.Payload.Results
}

// lookup looks streams up.
func lookup(t *testing.T, c *Core, tenant string, labels ...string) []*corepb.StreamRegResult {
	t.Helper()
	return lookupRegs(t, c, tenant, regs(labels...)...)
}

func lookupRegs(t *testing.T, c *Core, tenant string, streams ...*corepb.StreamReg) []*corepb.StreamRegResult {
	t.Helper()
	r, err := c.LookupStreams(&coreapis.LookupStreamsRequest{Payload: &corepb.LookupStreamsRequest{Tenant: tenant, Streams: streams}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	require.Len(t, r.Payload.Results, len(streams))
	return r.Payload.Results
}

func getStreams(t *testing.T, c *Core, tenant string, refs ...*corepb.StreamRef) []string {
	t.Helper()
	r, err := c.GetStreams(&coreapis.GetStreamsRequest{Payload: &corepb.GetStreamsRequest{Tenant: tenant, Streams: refs}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return r.Payload.Labels
}

func touch(t *testing.T, c *Core, now int64, streams ...*corepb.TouchedStream) []bool {
	t.Helper()
	r, err := c.TouchStreams(&coreapis.TouchStreamsRequest{Now: now, Payload: &corepb.TouchStreamsRequest{Streams: streams}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	require.Len(t, r.Payload.Known, len(streams))
	return r.Payload.Known
}

// touched is the report of one stream: tenant, ID, last_seen.
func touched(tenant string, id uint64, lastSeen int64) *corepb.TouchedStream {
	return &corepb.TouchedStream{Tenant: tenant, Id: id, LastSeen: lastSeen}
}

// evict only evicts: it has no active window, so nothing is demoted.
func evict(t *testing.T, c *Core, now int64, after time.Duration, limit int32) *corepb.EvictStreamsResponse {
	t.Helper()
	return evictAndDemote(t, c, now, after, 0, limit)
}

// evictAndDemote does both jobs of EvictStreams: it evicts the streams not seen for
// evictAfter and demotes the active ones not seen for activeAfter (0 is no demotion).
func evictAndDemote(t *testing.T, c *Core, now int64, evictAfter, activeAfter time.Duration, limit int32) *corepb.EvictStreamsResponse {
	t.Helper()
	r, err := c.EvictStreams(&coreapis.EvictStreamsRequest{Now: now, Payload: &corepb.EvictStreamsRequest{
		EvictAfterNanos: int64(evictAfter), ActiveAfterNanos: int64(activeAfter), Limit: limit,
	}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return r.Payload
}

func statuses(results []*corepb.StreamRegResult) []corepb.StreamStatus {
	out := make([]corepb.StreamStatus, len(results))
	for i, r := range results {
		out[i] = r.Status
	}
	return out
}

func resultIDs(results []*corepb.StreamRegResult) []uint64 {
	out := make([]uint64, len(results))
	for i, r := range results {
		out[i] = r.Id
	}
	return out
}

const (
	created   = corepb.StreamStatus_STREAM_STATUS_CREATED
	exists    = corepb.StreamStatus_STREAM_STATUS_EXISTS
	limited   = corepb.StreamStatus_STREAM_STATUS_LIMIT
	collision = corepb.StreamStatus_STREAM_STATUS_COLLISION
	invalid   = corepb.StreamStatus_STREAM_STATUS_INVALID
	unknown   = corepb.StreamStatus_STREAM_STATUS_UNKNOWN
)

// row is the stored stream of a tenant, or nil.
func row(t *testing.T, c *Core, tenant string, id uint64) *corepb.Stream {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	s, err := c.streams.table.Get(txn, streamKey(tenant, id))
	if err != nil {
		require.ErrorIs(t, err, store.ErrNotFound)
		return nil
	}
	return s
}

// activeCount is the number of active streams of a tenant, as the core counts them: the sum of the
// counters of its partitions, which the limit is checked against one by one. The inactive streams that are stored are not in it.
func activeCount(t *testing.T, c *Core, tenant string) int {
	t.Helper()
	n := 0
	for p := 0; p < c.lim.Partitions(tenant); p++ {
		n += activeCountIn(t, c, tenant, uint32(p))
	}
	return n
}

// activeCountIn is the number of active streams of a partition of a tenant.
func activeCountIn(t *testing.T, c *Core, tenant string, partition uint32) int {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	n, err := c.streams.Count(txn, tenant, partition)
	require.NoError(t, err)
	return n
}

// keyFreeBounds are bounds of a shard that hold the key of no partition 0 of these tenants: a core with them keeps none of their streams on restore.
func keyFreeBounds(tenants ...string) (lower, upper cluster.ShardKey) {
	keys := make([]uint32, len(tenants))
	for i, tenant := range tenants {
		keys[i] = uint32(sharding.ByPartition(tenant, 0))
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	if keys[0] > 0 {
		return 0, cluster.ShardKey(keys[0] - 1)
	}
	return cluster.ShardKey(keys[len(keys)-1] + 1), full
}

// isInactive reports whether the stored stream of a tenant is inactive; the stream must be
// stored.
func isInactive(t *testing.T, c *Core, tenant string, id uint64) bool {
	t.Helper()
	s := row(t, c, tenant, id)
	require.NotNil(t, s, "stream %d of %q is not stored", id, tenant)
	return s.Inactive
}

// storedCount is the number of stored streams of a tenant, active or not, counted from the
// rows.
func storedCount(t *testing.T, c *Core, tenant string) int {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	n := 0
	require.NoError(t, c.streams.EachEntity(txn, func(key []byte, _ []byte) (bool, error) {
		rowTenant, _, err := splitStreamKey(key)
		require.NoError(t, err)
		if rowTenant == tenant {
			n++
		}
		return true, nil
	}))
	return n
}

// displacedCount is the number of streams of a tenant that live away from home.
func displacedCount(t *testing.T, c *Core, tenant string) int {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	n, err := c.streams.Displaced(txn, tenant)
	require.NoError(t, err)
	return n
}

// rowCount is the number of stream rows of the core, whatever the counts say.
func rowCount(t *testing.T, c *Core) int {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	n := 0
	require.NoError(t, c.streams.EachEntity(txn, func([]byte, []byte) (bool, error) {
		n++
		return true, nil
	}))
	return n
}

// reads is how many stream rows the core has read so far.
func reads(c *Core) int { return int(c.streams.reads.Load()) }

func snapshotBytes(t *testing.T, c *Core) []byte {
	t.Helper()
	var buf bytes.Buffer
	s := c.Snapshot()
	defer s.Release()
	require.NoError(t, s.Write(&buf))
	return buf.Bytes()
}

// snapshotReader is the portable snapshot of a core, ready to be restored from.
func snapshotReader(t *testing.T, c *Core) io.ReadCloser {
	t.Helper()
	return io.NopCloser(bytes.NewReader(snapshotBytes(t, c)))
}

func snapshotInto(t *testing.T, from *Core, to *Core) {
	t.Helper()
	require.NoError(t, to.Restore(snapshotReader(t, from)))
}

func dump(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// dumpReads is everything the core can be asked about the given tenants and labels, as one
// string: the lookup of all labels, and the labels of the IDs found (and of one that is
// not there).
func dumpReads(t *testing.T, c *Core, tenants []string, labels []string) string {
	t.Helper()
	var parts []string
	for _, tenant := range tenants {
		results := lookup(t, c, tenant, labels...)
		parts = append(parts, dump(results))
		var refs []*corepb.StreamRef
		for _, r := range results {
			if r.Status == exists {
				refs = append(refs, &corepb.StreamRef{Id: r.Id})
			}
		}
		refs = append(refs, &corepb.StreamRef{Id: 12345})
		parts = append(parts, dump(getStreams(t, c, tenant, refs...)))
		parts = append(parts, fmt.Sprint(activeCount(t, c, tenant), displacedCount(t, c, tenant)))
	}
	return fmt.Sprint(parts)
}

type labelKey struct {
	tenant string
	labels string
}

// partitionKey names a counter of a partition of a tenant in the audit.
type partitionName struct {
	tenant    string
	partition uint32
}

// checkCounters compares a counter table with what the rows say: every counter is the number of rows it should count, and there is no
// counter without rows.
func checkCounters[K comparable](t *testing.T, txn *store.Txn, name string, table interface {
	ListAll(*store.Txn, []byte) ([]uint64, error)
}, get func(K) (int, error), want map[K]int) {
	t.Helper()
	total := 0
	for k, n := range want {
		got, err := get(k)
		require.NoError(t, err)
		require.Equal(t, n, got, "%s of %v", name, k)
		total += n
	}
	values, err := table.ListAll(txn, []byte{})
	require.NoError(t, err)
	require.Len(t, values, len(want), "%s has rows that count nothing", name)
	sum := 0
	for _, v := range values {
		require.NotZero(t, v, "%s has a zero row", name)
		sum += int(v)
	}
	require.Equal(t, total, sum, "%s adds up", name)
}

// audit checks that everything derived in the core agrees with the primary rows: the
// counts of each partition of each tenant (of the active rows only), the displaced counts of each tenant (of all rows), the last_seen
// index (all rows), the active-seen index (the active rows only, with their last_seen),
// that every row is where its labels' chain says it can be and is found by its labels,
// and that no label set has two rows (the damage a hole in a chain can do). A row found by
// its labels is found whether it is active or not: lookups of a stored stream do not care.
func audit(t *testing.T, c *Core) {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()

	type rowKey struct {
		tenant string
		id     uint64
	}
	var order []rowKey
	rows := map[rowKey]*corepb.Stream{} // lookup only, never iterated
	require.NoError(t, c.streams.EachEntity(txn, func(key []byte, value []byte) (bool, error) {
		tenant, id, err := splitStreamKey(key)
		require.NoError(t, err)
		s := &corepb.Stream{}
		require.NoError(t, s.UnmarshalBinary(value))
		rk := rowKey{tenant, id}
		order = append(order, rk)
		rows[rk] = s
		return true, nil
	}))

	wantCount := map[partitionName]int{}
	wantDisplaced := map[string]int{}
	byLabels := map[labelKey]uint64{}
	var wantIndex, wantActiveIndex []string
	for _, rk := range order {
		s := rows[rk]
		home := c.hash(s.Labels)
		require.GreaterOrEqual(t, slotIndex(home, rk.id), 0, "stream %d of %q is not a slot of its labels", rk.id, rk.tenant)
		if !s.Inactive {
			wantCount[partitionName{rk.tenant, s.Partition}]++
			wantActiveIndex = append(wantActiveIndex, fmt.Sprintf("%d/%q/%d", s.LastSeen, rk.tenant, rk.id))
		}
		if rk.id != home {
			wantDisplaced[rk.tenant]++
		}
		lk := labelKey{rk.tenant, s.Labels}
		other, dup := byLabels[lk]
		require.False(t, dup, "labels %s of %q have two rows, %d and %d", s.Labels, rk.tenant, other, rk.id)
		byLabels[lk] = rk.id
		wantIndex = append(wantIndex, fmt.Sprintf("%d/%q/%d", s.LastSeen, rk.tenant, rk.id))

		loc, err := c.locate(txn, rk.tenant, s.Labels, false)
		require.NoError(t, err)
		require.NotNil(t, loc.stream, "stream %d of %q is not found by its labels", rk.id, rk.tenant)
		require.Equal(t, rk.id, loc.id)
	}

	checkCounters(t, txn, "active count", c.streams.counts, func(k partitionName) (int, error) { return c.streams.Count(txn, k.tenant, k.partition) }, wantCount)
	checkCounters(t, txn, "displaced", c.streams.displaced, func(tn string) (int, error) { return c.streams.Displaced(txn, tn) }, wantDisplaced)

	var gotIndex []string
	prev := int64(-1 << 63)
	require.NoError(t, c.streams.EachOldest(txn, func(lastSeen int64, tenant string, id uint64) (bool, error) {
		require.GreaterOrEqual(t, lastSeen, prev, "the last_seen index is out of order")
		prev = lastSeen
		gotIndex = append(gotIndex, fmt.Sprintf("%d/%q/%d", lastSeen, tenant, id))
		return true, nil
	}))
	sort.Strings(wantIndex)
	sort.Strings(gotIndex)
	require.Equal(t, wantIndex, gotIndex, "the last_seen index disagrees with the streams")

	var gotActiveIndex []string
	prev = int64(-1 << 63)
	require.NoError(t, c.streams.EachActiveFrom(txn, math.MinInt64, func(lastSeen int64, tenant string, id uint64) (bool, error) {
		require.GreaterOrEqual(t, lastSeen, prev, "the active-seen index is out of order")
		prev = lastSeen
		gotActiveIndex = append(gotActiveIndex, fmt.Sprintf("%d/%q/%d", lastSeen, tenant, id))
		return true, nil
	}))
	sort.Strings(wantActiveIndex)
	sort.Strings(gotActiveIndex)
	require.Equal(t, wantActiveIndex, gotActiveIndex, "the active-seen index is not exactly the active streams")
}
