package idservice

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// The tests of a tenant that has several partitions: "big" has a limit of 40 and 10 streams to a partition, so 4 partitions, and each
// admits ceil(1.01 x 40 / 4) = 11. The default tenants have a limit of 5 and are one partition.
var partitionedConfig = Config{
	MaxStreamsPerTenant: 5,
	TenantLimits:        map[string]int{"big": 40},
	PartitionStreams:    10,
}

const bigPartitions = 4

// partitionOfLabels is the partition of a label set of a tenant, for the core's partition count.
func partitionOfLabels(c *Core, tenant, labels string) uint32 {
	return sharding.PartitionOf(ids.StreamID(c.hash(labels)), c.lim.Partitions(tenant))
}

// labelsIn returns n label sets of a tenant that are in a partition, none of which is in skip.
func labelsIn(t *testing.T, c *Core, tenant string, partition uint32, n int, skip map[string]bool) []string {
	t.Helper()
	var out []string
	for i := 0; len(out) < n; i++ {
		require.Less(t, i, 100_000, "no label set found for the partition")
		l := lab(i)
		if !skip[l] && partitionOfLabels(c, tenant, l) == partition {
			out = append(out, l)
		}
	}
	return out
}

// reasonOf is the reason an application error carries.
func reasonOf(e *mrpc.Error) string { return contextOf(e, "reason") }

func contextOf(e *mrpc.Error, key string) string {
	for _, c := range e.GetContext() {
		if c.Key == key {
			return c.Value
		}
	}
	return ""
}

// resolveIn resolves streams of one partition of a tenant, assuming the tenant has this many partitions.
func resolveIn(t *testing.T, c *Core, tenant string, partition, partitions uint32, now int64, labels ...string) []*corepb.StreamRegResult {
	t.Helper()
	r, err := c.ResolveStreams(&coreapis.ResolveStreamsRequest{Now: now, Payload: &corepb.ResolveStreamsRequest{
		Tenant: tenant, Streams: regs(labels...), Partition: partition, Partitions: partitions,
	}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return r.Payload.Results
}

func partitionedCore(t *testing.T) *Core {
	t.Helper()
	require.Equal(t, bigPartitions, partitionedConfig.Limits().Partitions("big"))
	require.Equal(t, 11, partitionedConfig.Limits().Quota("big"))
	return newCore(t, partitionedConfig)
}

// A partition admits its share of the limit and a little more, whatever the others hold: the limit is the counter of a partition.
func TestEachPartitionOfATenantAdmitsItsShareOfTheLimit(t *testing.T) {
	c := partitionedCore(t)
	byPartition := make([][]string, bigPartitions)
	for p := range byPartition {
		byPartition[p] = labelsIn(t, c, "big", uint32(p), 13, nil)
	}

	// partition 0 takes 11 and refuses the 12th and the 13th; the others have their 11 still
	res := resolveIn(t, c, "big", 0, bigPartitions, t0, byPartition[0]...)
	require.Equal(t, 11, countStatus(res, created))
	require.Equal(t, 2, countStatus(res, limited))
	require.Equal(t, 11, activeCountIn(t, c, "big", 0))
	for p := 1; p < bigPartitions; p++ {
		res := resolveIn(t, c, "big", uint32(p), bigPartitions, t0, byPartition[p][:11]...)
		require.Equal(t, 11, countStatus(res, created), "partition %d is not held back by partition 0", p)
	}
	// all four are full: the tenant holds 44, at most its limit and the slack and a stream per partition (40 x 1.01 + 4)
	total := activeCount(t, c, "big")
	require.Equal(t, 44, total)
	require.LessOrEqual(t, total, 40*101/100+bigPartitions)
	for p := 0; p < bigPartitions; p++ {
		require.Equal(t, []corepb.StreamStatus{limited}, statuses(resolveIn(t, c, "big", uint32(p), bigPartitions, t0, byPartition[p][12])))
		// a stream that is there is found, not refused, however full its partition is
		require.Equal(t, []corepb.StreamStatus{exists}, statuses(resolveIn(t, c, "big", uint32(p), bigPartitions, t0+sec, byPartition[p][0])))
	}
	audit(t, c)

	// a tenant of the default limit is one partition: its limit is exact, and the big tenant's partitions do not count against it
	small := resolve(t, c, "small", t0, lab(1), lab(2), lab(3), lab(4), lab(5), lab(6))
	require.Equal(t, []corepb.StreamStatus{created, created, created, created, created, limited}, statuses(small))
	audit(t, c)
}

func countStatus(results []*corepb.StreamRegResult, status corepb.StreamStatus) int {
	n := 0
	for _, r := range results {
		if r.Status == status {
			n++
		}
	}
	return n
}

// A request names the partition count its sender assumes. The core derives the count from its own limits and refuses another, and says
// which it expects, so a configuration that has drifted is an error and not a stream in the wrong place.
func TestARequestThatAssumesAnotherPartitionCountIsRefusedWithTheRightOne(t *testing.T) {
	c := partitionedCore(t)
	l := labelsIn(t, c, "big", 0, 1, nil)[0]

	for _, assumed := range []uint32{0, 1, 2, 8} {
		r, err := c.ResolveStreams(&coreapis.ResolveStreamsRequest{Now: t0, Payload: &corepb.ResolveStreamsRequest{Tenant: "big", Streams: regs(l), Partitions: assumed}}, nil)
		require.NoError(t, err)
		require.NotNil(t, r.ApplicationError, "assumed %d", assumed)
		require.Equal(t, ReasonPartitionsMismatch, reasonOf(r.ApplicationError))
		require.Equal(t, "4", contextOf(r.ApplicationError, "partitions"))
		require.Nil(t, r.Payload, "assumed %d: nothing is done", assumed)
	}
	require.Zero(t, rowCount(t, c))

	lr, err := c.LookupStreams(&coreapis.LookupStreamsRequest{Payload: &corepb.LookupStreamsRequest{Tenant: "big", Streams: regs(l), Partitions: 2}}, nil)
	require.NoError(t, err)
	require.Equal(t, ReasonPartitionsMismatch, reasonOf(lr.ApplicationError))
	gr, err := c.GetStreams(&coreapis.GetStreamsRequest{Payload: &corepb.GetStreamsRequest{Tenant: "big", Streams: refsOf([]uint64{1}), Partitions: 2}}, nil)
	require.NoError(t, err)
	require.Equal(t, ReasonPartitionsMismatch, reasonOf(gr.ApplicationError))

	// the other way round: a tenant of one partition does not take a request that assumes four
	r, err := c.ResolveStreams(&coreapis.ResolveStreamsRequest{Now: t0, Payload: &corepb.ResolveStreamsRequest{Tenant: "small", Streams: regs(l), Partitions: 4}}, nil)
	require.NoError(t, err)
	require.Equal(t, ReasonPartitionsMismatch, reasonOf(r.ApplicationError))
	require.Equal(t, "1", contextOf(r.ApplicationError, "partitions"))
	// and zero is one
	require.Equal(t, []corepb.StreamStatus{created}, statuses(resolveIn(t, c, "small", 0, 0, t0, l)))
	require.Equal(t, []corepb.StreamStatus{exists}, statuses(resolveIn(t, c, "small", 0, 1, t0, l)))
}

// A stream that the request does not put in the partition it names is a bug of the caller, and the whole request is refused with nothing done:
// a stream in the wrong partition would be counted in the wrong place, on a shard that may not hold it.
func TestAStreamInAnotherPartitionThanTheRequestNamesIsRefused(t *testing.T) {
	c := partitionedCore(t)
	in1 := labelsIn(t, c, "big", 1, 2, nil)
	in2 := labelsIn(t, c, "big", 2, 1, nil)

	r, err := c.ResolveStreams(&coreapis.ResolveStreamsRequest{Now: t0, Payload: &corepb.ResolveStreamsRequest{
		Tenant: "big", Streams: regs(in1[0], in2[0]), Partition: 1, Partitions: bigPartitions,
	}}, nil)
	require.NoError(t, err)
	require.Equal(t, ReasonWrongPartition, reasonOf(r.ApplicationError))
	require.Zero(t, rowCount(t, c), "the first stream, which is in the partition, was not created either")

	lr, err := c.LookupStreams(&coreapis.LookupStreamsRequest{Payload: &corepb.LookupStreamsRequest{
		Tenant: "big", Streams: regs(in2[0]), Partition: 1, Partitions: bigPartitions,
	}}, nil)
	require.NoError(t, err)
	require.Equal(t, ReasonWrongPartition, reasonOf(lr.ApplicationError))

	resolveIn(t, c, "big", 1, bigPartitions, t0, in1[0])
	gr, err := c.GetStreams(&coreapis.GetStreamsRequest{Payload: &corepb.GetStreamsRequest{
		Tenant: "big", Streams: refsOf([]uint64{idFor(in1[0])}), Partition: 2, Partitions: bigPartitions,
	}}, nil)
	require.NoError(t, err)
	require.Equal(t, ReasonWrongPartition, reasonOf(gr.ApplicationError))
	require.Equal(t, []string{in1[0]}, getStreamsIn(t, c, "big", 1, bigPartitions, idFor(in1[0])))

	// a partition past the count is refused too, whatever the streams are
	pr, err := c.ResolveStreams(&coreapis.ResolveStreamsRequest{Now: t0, Payload: &corepb.ResolveStreamsRequest{
		Tenant: "big", Streams: regs(in1[1]), Partition: 4, Partitions: bigPartitions,
	}}, nil)
	require.NoError(t, err)
	require.Equal(t, ReasonWrongPartition, reasonOf(pr.ApplicationError))
	audit(t, c)
}

func getStreamsIn(t *testing.T, c *Core, tenant string, partition, partitions uint32, idList ...uint64) []string {
	t.Helper()
	r, err := c.GetStreams(&coreapis.GetStreamsRequest{Payload: &corepb.GetStreamsRequest{Tenant: tenant, Streams: refsOf(idList), Partition: partition, Partitions: partitions}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return r.Payload.Labels
}

// A stream is stored with the partition it is counted in, and eviction and demotion lower the counter of that partition.
func TestEvictionAndDemotionFollowThePartitionOfTheRow(t *testing.T) {
	c := partitionedCore(t)
	l0 := labelsIn(t, c, "big", 0, 3, nil)
	l3 := labelsIn(t, c, "big", 3, 3, nil)
	resolveIn(t, c, "big", 0, bigPartitions, t0, l0...)
	resolveIn(t, c, "big", 3, bigPartitions, t0+10*sec, l3...)
	for _, l := range l0 {
		require.EqualValues(t, 0, row(t, c, "big", idFor(l)).Partition)
	}
	for _, l := range l3 {
		require.EqualValues(t, 3, row(t, c, "big", idFor(l)).Partition)
	}
	audit(t, c)

	// partition 0 went quiet first: demoted, it stops counting there and nowhere else
	r := evictAndDemote(t, c, t0+100*sec, time.Hour, 95*time.Second, 0)
	require.EqualValues(t, 3, r.Demoted)
	require.Equal(t, 0, activeCountIn(t, c, "big", 0))
	require.Equal(t, 3, activeCountIn(t, c, "big", 3))
	audit(t, c)

	// then evicted, and partition 3 is the last to hold anything
	r = evict(t, c, t0+105*sec, 100*time.Second, 0)
	require.EqualValues(t, 3, r.Evicted)
	require.Equal(t, 3, activeCountIn(t, c, "big", 3))
	require.Equal(t, 3, storedCount(t, c, "big"))
	r = evict(t, c, t0+time.Hour.Nanoseconds(), time.Minute, 0)
	require.EqualValues(t, 3, r.Evicted)
	require.Zero(t, rowCount(t, c))
	audit(t, c)
}

// A demoted stream comes back through ResolveStreams or TouchStreams into its partition, if the partition has room; a full partition
// refuses it, and does not hold back the others.
func TestAStreamComesBackIntoItsPartitionIfItHasRoom(t *testing.T) {
	c := partitionedCore(t)
	old := labelsIn(t, c, "big", 2, 1, nil)
	other := labelsIn(t, c, "big", 1, 1, nil)
	fill := labelsIn(t, c, "big", 2, 11, map[string]bool{old[0]: true})

	resolveIn(t, c, "big", 2, bigPartitions, t0, old...)
	resolveIn(t, c, "big", 1, bigPartitions, t0, other...)
	require.EqualValues(t, 2, evictAndDemote(t, c, t0+200*sec, time.Hour, 100*time.Second, 0).Demoted)
	require.Zero(t, activeCount(t, c, "big"))
	// partition 2 fills up with other streams while it is away
	require.Equal(t, 11, countStatus(resolveIn(t, c, "big", 2, bigPartitions, t0+300*sec, fill...), created))

	// a touch cannot bring it back, and says so; the other partition's stream, on the same touch, does come back
	known := touch(t, c, t0+400*sec, touched("big", idFor(old[0]), t0+390*sec), touched("big", idFor(other[0]), t0+390*sec))
	require.Equal(t, []bool{false, true}, known)
	require.True(t, isInactive(t, c, "big", idFor(old[0])))
	require.False(t, isInactive(t, c, "big", idFor(other[0])))
	require.Equal(t, []corepb.StreamStatus{limited}, statuses(resolveIn(t, c, "big", 2, bigPartitions, t0+400*sec, old[0])))

	// the partition's other streams go quiet and are demoted (the 11 that filled it and the one of partition 1), and then it has room
	require.EqualValues(t, 12, evictAndDemote(t, c, t0+1000*sec, time.Hour, 600*time.Second, 0).Demoted)
	require.Zero(t, activeCountIn(t, c, "big", 2))
	require.Equal(t, []bool{true}, touch(t, c, t0+1000*sec, touched("big", idFor(old[0]), t0+990*sec)))
	require.False(t, isInactive(t, c, "big", idFor(old[0])))
	require.Equal(t, 1, activeCountIn(t, c, "big", 2))
	audit(t, c)
}

// A partition moves with the tenant's partition count. The ID of a stream does not change; the stream that comes back into another partition
// than it was counted in is counted in the new one, and the counters of both stay right.
func TestAStreamMovesToItsNewPartitionWhenItComesBackAfterTheCountChanged(t *testing.T) {
	badgerStore := newStore(t)
	prefix := []byte{0xcc, 0x00, 0x00, 0x01}
	one := Config{TenantLimits: map[string]int{"grow": 10}, PartitionStreams: 10} // 10 streams to a partition: one partition
	two := Config{TenantLimits: map[string]int{"grow": 20}, PartitionStreams: 10} // 20 of them: two
	a := newCoreOn(t, badgerStore, prefix, 0, full, one)
	require.Equal(t, 1, a.lim.Partitions("grow"))

	var odd, even []string
	for i := 0; len(odd) < 3 || len(even) < 3; i++ {
		l := lab(i)
		if a.hash(l)&1 == 1 && len(odd) < 3 {
			odd = append(odd, l)
		} else if a.hash(l)&1 == 0 && len(even) < 3 {
			even = append(even, l)
		}
	}
	all := append(append([]string{}, odd...), even...)
	resolve(t, a, "grow", t0, all...)
	require.Equal(t, 6, activeCountIn(t, a, "grow", 0))
	require.EqualValues(t, 6, evictAndDemote(t, a, t0+200*sec, time.Hour, 100*time.Second, 0).Demoted)
	require.Zero(t, activeCount(t, a, "grow"), "all six went quiet")
	audit(t, a)

	// the tenant's limit grows and the same store is served by a core that has two partitions
	b := newCoreOn(t, badgerStore, prefix, 0, full, two)
	require.Equal(t, 2, b.lim.Partitions("grow"))
	known := touch(t, b, t0+300*sec, touched("grow", idFor(odd[0]), t0+290*sec), touched("grow", idFor(even[0]), t0+290*sec))
	require.Equal(t, []bool{true, true}, known)
	require.EqualValues(t, 1, row(t, b, "grow", idFor(odd[0])).Partition, "an odd ID is in partition 1 of two: the row moved there")
	require.EqualValues(t, 0, row(t, b, "grow", idFor(even[0])).Partition)
	require.Equal(t, 1, activeCountIn(t, b, "grow", 0))
	require.Equal(t, 1, activeCountIn(t, b, "grow", 1))
	audit(t, b)

	// and a stream that is asked for through ResolveStreams comes back the same way
	r := resolveIn(t, b, "grow", 1, 2, t0+301*sec, odd[1])
	require.Equal(t, []corepb.StreamStatus{exists}, statuses(r))
	require.Equal(t, idFor(odd[1]), r[0].Id, "the ID did not change")
	require.EqualValues(t, 1, row(t, b, "grow", idFor(odd[1])).Partition)
	require.Equal(t, 2, activeCountIn(t, b, "grow", 1))
	audit(t, b)
}

// A restore keeps the streams of the partitions whose key the core's bounds hold, and the counters follow the rows it kept.
func TestRestoreGivesEachShardTheStreamsOfItsPartitions(t *testing.T) {
	badgerStore := newStore(t)
	parent := newCoreOn(t, badgerStore, []byte{0xdd, 0x00, 0x00, 0x01}, 0, full, partitionedConfig)
	for p := 0; p < bigPartitions; p++ {
		resolveIn(t, parent, "big", uint32(p), bigPartitions, t0+int64(p)*sec, labelsIn(t, parent, "big", uint32(p), 7, nil)...)
	}
	for i := 0; i < 20; i++ {
		tenant := fmt.Sprintf("tenant-%d", i)
		resolve(t, parent, tenant, t0, lab(i), lab(i+100))
	}
	audit(t, parent)

	mid := cluster.ShardKey(0x7fffffff)
	lower := newCoreOn(t, badgerStore, []byte{0xdd, 0x00, 0x00, 0x02}, 0, mid, partitionedConfig)
	upper := newCoreOn(t, badgerStore, []byte{0xdd, 0x00, 0x00, 0x03}, mid+1, full, partitionedConfig)
	snapshotInto(t, parent, lower)
	snapshotInto(t, parent, upper)
	audit(t, lower)
	audit(t, upper)
	require.Equal(t, rowCount(t, parent), rowCount(t, lower)+rowCount(t, upper), "every stream went to exactly one of them")

	holds := func(bounds [2]cluster.ShardKey, tenant string, partition uint32) bool {
		k := sharding.ByPartition(tenant, partition)
		return k >= bounds[0] && k <= bounds[1]
	}
	lowerBounds, upperBounds := [2]cluster.ShardKey{0, mid}, [2]cluster.ShardKey{mid + 1, full}
	for p := uint32(0); p < bigPartitions; p++ {
		inLower, inUpper := holds(lowerBounds, "big", p), holds(upperBounds, "big", p)
		require.NotEqual(t, inLower, inUpper, "partition %d is on one side", p)
		want := 7
		if inLower {
			require.Equal(t, want, activeCountIn(t, lower, "big", p))
			require.Zero(t, activeCountIn(t, upper, "big", p))
		} else {
			require.Equal(t, want, activeCountIn(t, upper, "big", p))
			require.Zero(t, activeCountIn(t, lower, "big", p))
		}
	}
	// the four partitions of the one tenant are on both sides, which is the point: its load is divided
	sides := map[bool]int{}
	for p := uint32(0); p < 64; p++ {
		sides[holds(lowerBounds, "wide", p)]++
	}
	require.Positive(t, sides[true])
	require.Positive(t, sides[false])
}

// A collision chain stays in one partition: its slots differ only in bits 32 to 34, and a partition is the low bits of an ID.
func TestADisplacedStreamIsInThePartitionOfItsHomeSlot(t *testing.T) {
	c := newCollidingCore(t, func(string) uint64 { return 0xabc0_0000_0000_0003 }, partitionedConfig)
	// every label set has the same home slot, which is in partition 3 of 4
	a, b := lab(1), lab(2)
	r := resolveIn(t, c, "big", 3, bigPartitions, t0, a, b)
	require.Equal(t, []corepb.StreamStatus{created, created}, statuses(r))
	require.NotEqual(t, r[0].Id, r[1].Id, "the second took the next slot of the chain")
	require.EqualValues(t, 3, sharding.PartitionOf(ids.StreamID(r[0].Id), bigPartitions))
	require.EqualValues(t, 3, sharding.PartitionOf(ids.StreamID(r[1].Id), bigPartitions), "and it is in the same partition")
	require.Equal(t, 2, activeCountIn(t, c, "big", 3))
	require.Equal(t, 1, displacedCount(t, c, "big"))
	require.Equal(t, []string{a, b}, getStreamsIn(t, c, "big", 3, bigPartitions, r[0].Id, r[1].Id))
	require.Equal(t, []corepb.StreamStatus{exists, exists}, statuses(lookupIn(t, c, "big", 3, bigPartitions, a, b)))
	audit(t, c)
}

func lookupIn(t *testing.T, c *Core, tenant string, partition, partitions uint32, labels ...string) []*corepb.StreamRegResult {
	t.Helper()
	r, err := c.LookupStreams(&coreapis.LookupStreamsRequest{Payload: &corepb.LookupStreamsRequest{Tenant: tenant, Streams: regs(labels...), Partition: partition, Partitions: partitions}}, nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	return r.Payload.Results
}

// A tenant without a limit is one partition with no quota: nothing refuses it.
func TestATenantWithoutALimitIsOnePartitionAndNeverLimited(t *testing.T) {
	c := newCore(t, Config{TenantLimits: map[string]int{"free": 0}, MaxStreamsPerTenant: 2})
	labels := make([]string, 50)
	for i := range labels {
		labels[i] = lab(i)
	}
	require.Equal(t, 50, countStatus(resolve(t, c, "free", t0, labels...), created))
	require.Equal(t, 2, countStatus(resolve(t, c, "other", t0, lab(1), lab(2), lab(3)), created))
	audit(t, c)
}

// Random operations on a tenant of several partitions and one of a single partition: after every step the counters, the indexes and the rows
// agree (audit), no partition is over its quota, and a core restored from a snapshot of the result is the same core.
func TestPartitionedCountersStayConsistentUnderRandomOperations(t *testing.T) {
	for seed := int64(1); seed <= 8; seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			rnd := rand.New(rand.NewSource(seed))
			c := newCore(t, partitionedConfig)
			var pool []string
			for i := 0; i < 70; i++ {
				pool = append(pool, lab(i))
			}
			clock := t0
			for step := 0; step < 250; step++ {
				clock += int64(rnd.Intn(40)) * sec
				switch rnd.Intn(6) {
				case 0, 1, 2:
					// a few streams of a tenant, grouped by partition as a caller does
					tenant := []string{"big", "big", "big", "small"}[rnd.Intn(4)]
					groups := map[uint32][]string{}
					var order []uint32 // the partitions in the order they were first picked: the test is replayable
					for n := 1 + rnd.Intn(8); n > 0; n-- {
						l := pool[rnd.Intn(len(pool))]
						p := partitionOfLabels(c, tenant, l)
						if _, ok := groups[p]; !ok {
							order = append(order, p)
						}
						groups[p] = append(groups[p], l)
					}
					for _, p := range order {
						resolveIn(t, c, tenant, p, uint32(c.lim.Partitions(tenant)), clock, groups[p]...)
					}
				case 3, 4:
					var ts []*corepb.TouchedStream
					for n := 1 + rnd.Intn(5); n > 0; n-- {
						tenant := []string{"big", "small", "nobody"}[rnd.Intn(3)]
						ts = append(ts, touched(tenant, idFor(pool[rnd.Intn(len(pool))]), clock-int64(rnd.Intn(60))*sec))
					}
					touch(t, c, clock, ts...)
				default:
					evictAndDemote(t, c, clock, time.Duration(30+rnd.Intn(120))*time.Second, time.Duration(rnd.Intn(40))*time.Second, int32(rnd.Intn(4)))
				}
				audit(t, c)
				for p := uint32(0); p < bigPartitions; p++ {
					require.LessOrEqual(t, activeCountIn(t, c, "big", p), 11, "step %d: partition %d is over its quota", step, p)
				}
				require.LessOrEqual(t, activeCount(t, c, "small"), 5, "step %d", step)
			}
			restored := newCoreOn(t, newStore(t), []byte{0xee, 0x00, 0x00, 0x01}, 0, full, partitionedConfig)
			snapshotInto(t, c, restored)
			audit(t, restored)
			require.Equal(t, snapshotBytes(t, c), snapshotBytes(t, restored))
			for p := uint32(0); p < bigPartitions; p++ {
				require.Equal(t, activeCountIn(t, c, "big", p), activeCountIn(t, restored, "big", p), "partition %d after the restore", p)
			}
		})
	}
}
