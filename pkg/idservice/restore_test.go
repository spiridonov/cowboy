package idservice

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"testing"
	"time"

	"github.com/evrblk/monstera/store"
	"github.com/evrblk/yellowstone-common/honey"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
)

// parentFixture is a core over the whole keyspace with streams of two tenants all over it,
// seen at different times.
func parentFixture(t *testing.T, badgerStore *store.BadgerStore, prefix []byte) (*Core, []string) {
	t.Helper()
	parent := newCoreOn(t, badgerStore, prefix, 0, full, Config{})
	var labels []string
	for n := 0; n < 120; n++ {
		labels = append(labels, lab(n))
	}
	for i, l := range labels {
		resolve(t, parent, "t1", t0+int64(i)*sec, l)
		if i%3 == 0 {
			resolve(t, parent, "t2", t0+int64(i)*sec+7, l)
		}
	}
	audit(t, parent)
	return parent, labels
}

// A stream is kept by the core whose bounds hold the key of its partition (sharding.ByPartition): a core that holds the key of the
// partitions of the tenants keeps every stream of a snapshot, and a core whose bounds hold none of them keeps none.
func TestCore_RestoreKeepsTheStreamsOfThePartitionsInTheBounds(t *testing.T) {
	badgerStore := newStore(t)
	parent, labels := parentFixture(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x01})
	serving := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x02}, 0x00000000, full, Config{})
	lo, hi := keyFreeBounds("t1", "t2")
	idle := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x03}, lo, hi, Config{})
	parentBytes := snapshotBytes(t, parent)

	snapshotInto(t, parent, serving)
	snapshotInto(t, parent, idle)
	audit(t, serving)
	audit(t, idle)
	require.Equal(t, parentBytes, snapshotBytes(t, parent), "the parent is not touched")
	require.Equal(t, parentBytes, snapshotBytes(t, serving), "it keeps everything")
	require.Zero(t, rowCount(t, idle), "and the other keeps nothing")

	for _, tenant := range []string{"t1", "t2"} {
		require.Positive(t, activeCount(t, serving, tenant))
		require.Equal(t, activeCount(t, parent, tenant), activeCount(t, serving, tenant))
		require.Zero(t, activeCount(t, idle, tenant))
		for i, l := range labels {
			if tenant == "t2" && i%3 != 0 {
				continue
			}
			require.Equal(t, row(t, parent, tenant, idFor(l)), row(t, serving, tenant, idFor(l)), "%s %s", tenant, l)
		}
	}

	// last_seen was rebuilt: eviction takes the oldest streams
	r := evict(t, serving, t0+60*sec, 30*time.Second, 0)
	var want int32
	for i := range labels {
		if int64(i)*sec+t0 < t0+30*sec {
			want++
		}
		if i%3 == 0 && int64(i)*sec+t0+7 < t0+30*sec {
			want++
		}
	}
	require.Equal(t, want, r.Evicted)
	// and it works: the streams that are left are found
	require.Equal(t, []corepb.StreamStatus{exists}, statuses(resolve(t, serving, "t1", t0+1000*sec, labels[len(labels)-1])))
	audit(t, serving)
}

// inactiveFixture is parentFixture after some of its streams went idle and were demoted, and
// some of those came back: streams of both tenants, active and inactive, all over the keyspace.
// The tenants are tenants "t1" (every stream) and "t2" (every third one).
func inactiveFixture(t *testing.T, badgerStore *store.BadgerStore, prefix []byte) (*Core, []string) {
	t.Helper()
	parent, labels := parentFixture(t, badgerStore, prefix)
	// the streams are seen at t0 + i s: those of the first 50 seconds are idle at t0 + 80 s
	r := evictAndDemote(t, parent, t0+80*sec, 1000*time.Hour, 30*time.Second, 0)
	require.EqualValues(t, 50+17, r.Demoted)
	// every fifth of the inactive streams is seen again
	for i, l := range labels {
		if i < 50 && i%5 == 0 {
			require.Equal(t, []corepb.StreamStatus{exists}, statuses(resolve(t, parent, "t1", t0+81*sec, l)))
		}
	}
	require.Positive(t, inactiveRows(t, parent))
	require.Positive(t, activeCount(t, parent, "t1"))
	require.Less(t, activeCount(t, parent, "t1"), storedCount(t, parent, "t1"))
	audit(t, parent)
	return parent, labels
}

// inactiveRows is the number of stored streams that are inactive.
func inactiveRows(t *testing.T, c *Core) int {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	n := 0
	require.NoError(t, c.streams.EachEntity(txn, func(_ []byte, value []byte) (bool, error) {
		s := &corepb.Stream{}
		require.NoError(t, s.UnmarshalBinary(value))
		if s.Inactive {
			n++
		}
		return true, nil
	}))
	return n
}

func TestCore_RestoreRebuildsTheActiveIndexes(t *testing.T) {
	tenants := []string{"t1", "t2"}

	t.Run("a portable round trip of active and inactive streams", func(t *testing.T) {
		badgerStore := newStore(t)
		parent, labels := inactiveFixture(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x01})
		copyOf := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x02}, 0, full, Config{})
		snapshotInto(t, parent, copyOf)
		audit(t, copyOf)
		require.Equal(t, snapshotBytes(t, parent), snapshotBytes(t, copyOf))
		require.Equal(t, dumpReads(t, parent, tenants, labels), dumpReads(t, copyOf, tenants, labels))
		require.Equal(t, inactiveRows(t, parent), inactiveRows(t, copyOf))
		for _, tenant := range tenants {
			require.Equal(t, activeCount(t, parent, tenant), activeCount(t, copyOf, tenant), tenant)
			require.Equal(t, storedCount(t, parent, tenant), storedCount(t, copyOf, tenant), tenant)
		}
		for i, l := range labels {
			require.Equal(t, row(t, parent, "t1", idFor(l)), row(t, copyOf, "t1", idFor(l)), "stream %d", i)
		}

		// what is rebuilt behaves like what it was built from, for every request that reads
		// an index: the demotion walks the active-seen index, the eviction the last_seen index
		for step, now := range []int64{t0 + 100*sec, t0 + 130*sec, t0 + 5000*sec} {
			a := evictAndDemote(t, parent, now, 4000*time.Second, 40*time.Second, 25)
			b := evictAndDemote(t, copyOf, now, 4000*time.Second, 40*time.Second, 25)
			require.Equal(t, dump(a), dump(b), "step %d", step)
			require.Equal(t, snapshotBytes(t, parent), snapshotBytes(t, copyOf), "step %d", step)
			audit(t, parent)
			audit(t, copyOf)
		}
		require.Positive(t, inactiveRows(t, copyOf))
	})

	t.Run("the limit is checked against the active streams of a restored core", func(t *testing.T) {
		badgerStore := newStore(t)
		parent := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x01}, 0, full, Config{})
		resolve(t, parent, "t", t0, lab(1), lab(2), lab(3), lab(4))
		evictAndDemote(t, parent, tAt(3*time.Hour), evictWindow, activeWindow, 0)
		resolve(t, parent, "t", tAt(3*time.Hour), lab(1), lab(2))
		require.Equal(t, 2, activeCount(t, parent, "t"))

		// the same streams, with a limit of 3 active streams
		child := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x02}, 0, full, Config{MaxStreamsPerTenant: 3})
		snapshotInto(t, parent, child)
		require.Equal(t, 2, activeCount(t, child, "t"))
		res := resolve(t, child, "t", tAt(4*time.Hour), lab(3), lab(4), lab(5))
		require.Equal(t, []corepb.StreamStatus{exists, limited, limited}, statuses(res),
			"one slot was left for the four stored streams: the inactive ones do not count")
		audit(t, child)
	})

	t.Run("bounds that hold the partitions keep every stream, active or not, and others keep none", func(t *testing.T) {
		badgerStore := newStore(t)
		parent, labels := inactiveFixture(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x01})
		serving := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x02}, 0x00000000, full, Config{})
		lo, hi := keyFreeBounds("t1", "t2")
		idle := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x03}, lo, hi, Config{})
		parentBytes := snapshotBytes(t, parent)
		snapshotInto(t, parent, serving)
		snapshotInto(t, parent, idle)
		audit(t, serving)
		audit(t, idle)
		require.Equal(t, parentBytes, snapshotBytes(t, parent), "the parent is not touched")
		require.Equal(t, parentBytes, snapshotBytes(t, serving))
		require.Zero(t, rowCount(t, idle))

		for _, tenant := range tenants {
			for i, l := range labels {
				if tenant == "t2" && i%3 != 0 {
					continue
				}
				s := row(t, parent, tenant, idFor(l))
				require.NotNil(t, s)
				require.Equal(t, s, row(t, serving, tenant, idFor(l)), "%s %s keeps its state, inactive or not", tenant, l)
			}
			require.Equal(t, activeCount(t, parent, tenant), activeCount(t, serving, tenant), tenant)
			require.Equal(t, storedCount(t, parent, tenant), storedCount(t, serving, tenant), tenant)
			require.Zero(t, storedCount(t, idle, tenant), tenant)
		}

		// the active-seen index holds exactly the active streams: a demotion takes those and no others
		now := t0 + 200*sec
		r := evictAndDemote(t, serving, now, 4000*time.Second, 100*time.Second, 0)
		var want int32
		for i, l := range labels {
			if s := row(t, parent, "t1", idFor(l)); !s.Inactive && s.LastSeen < now-100*sec {
				want++
			}
			if i%3 == 0 {
				if s := row(t, parent, "t2", idFor(l)); !s.Inactive && s.LastSeen < now-100*sec {
					want++
				}
			}
		}
		require.Positive(t, want)
		require.Equal(t, want, r.Demoted)
		audit(t, serving)
	})

	t.Run("merging two snapshots", func(t *testing.T) {
		badgerStore := newStore(t)
		parent, labels := inactiveFixture(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x01})
		other := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x02}, 0x00000000, full, Config{})
		resolve(t, other, "t3", t0, lab(1000), lab(1001)) // streams the parent does not have
		merged := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x03}, 0x00000000, full, Config{})
		require.NoError(t, merged.Restore(snapshotReader(t, parent), snapshotReader(t, other)))
		audit(t, merged)
		require.Equal(t, dumpReads(t, parent, tenants, labels), dumpReads(t, merged, tenants, labels))
		for _, tenant := range tenants {
			require.Equal(t, activeCount(t, parent, tenant), activeCount(t, merged, tenant))
		}
		require.Equal(t, 2, activeCount(t, merged, "t3"))
		require.Equal(t, rowCount(t, parent)+2, rowCount(t, merged), "the union")

		// the same streams, active and inactive, in both snapshots are counted once
		twice := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x04}, 0x00000000, full, Config{})
		require.NoError(t, twice.Restore(snapshotReader(t, parent), snapshotReader(t, parent)))
		audit(t, twice)
		require.Equal(t, snapshotBytes(t, parent), snapshotBytes(t, twice))
		require.Equal(t, activeCount(t, parent, "t1"), activeCount(t, twice, "t1"))
	})

	t.Run("a restore replaces the inactive streams that were there", func(t *testing.T) {
		from := newCore(t, Config{})
		resolve(t, from, "t", t0, `{a="1"}`)
		to := newCore(t, Config{})
		resolve(t, to, "t", t0, lab(1), lab(2), lab(3))
		resolve(t, to, "u", t0, lab(1))
		evictAndDemote(t, to, tAt(3*time.Hour), evictWindow, activeWindow, 0)
		require.Equal(t, 4, inactiveRows(t, to))
		snapshotInto(t, from, to)
		audit(t, to)
		require.Zero(t, inactiveRows(t, to))
		require.Equal(t, snapshotBytes(t, from), snapshotBytes(t, to))
		require.Zero(t, activeCount(t, to, "u"))
		require.Equal(t, []corepb.StreamStatus{unknown}, statuses(lookup(t, to, "t", lab(1))))
		// the active-seen index of the old state is gone too, or this would demote ghosts
		r := evictAndDemote(t, to, tAt(10*time.Hour), evictWindow, activeWindow, 0)
		require.EqualValues(t, 1, r.Demoted)
		audit(t, to)
	})

	t.Run("a row says whether a stream is inactive", func(t *testing.T) {
		parent := newCore(t, Config{})
		resolve(t, parent, "t", t0, lab(1), lab(2))
		resolve(t, parent, "t", tAt(time.Hour), lab(2))
		evictAndDemote(t, parent, tAt(3*time.Hour), evictWindow, 150*time.Minute, 0) // lab(1) only
		child := newCore(t, Config{})
		snapshotInto(t, parent, child)
		require.True(t, isInactive(t, child, "t", idFor(lab(1))))
		require.False(t, isInactive(t, child, "t", idFor(lab(2))))
		require.Equal(t, 1, activeCount(t, child, "t"))
		require.Equal(t, []corepb.StreamStatus{unknown, exists}, statuses(lookup(t, child, "t", lab(1), lab(2))))
		audit(t, child)
	})
}

// Evicting streams of a chain of displaced streams leaves holes in it, which is the case the
// displaced counter exists for: a restored core must rebuild the counter, or a lookup would stop
// at the first hole and miss the streams behind it.
func TestCore_RestoreRebuildsTheDisplacedCounterAndTheChainsStillWork(t *testing.T) {
	badgerStore := newStore(t)
	parent := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x01}, 0, full, Config{})
	parent.hash = collideAll
	resolveRegs(t, parent, "t", t0, chainRegs(maxSlots)...)
	require.Equal(t, maxSlots-1, displacedCount(t, parent, "t"))
	// the streams of the odd slots are seen again, so that eviction takes the even ones
	var odd []*corepb.StreamReg
	for i := 1; i < maxSlots; i += 2 {
		odd = append(odd, chainReg(lab(i)))
	}
	resolveRegs(t, parent, "t", t0+20*sec, odd...)
	require.EqualValues(t, 4, evict(t, parent, t0+30*sec, 15*time.Second, 0).Evicted)
	require.Equal(t, 4, displacedCount(t, parent, "t"), "slots 1, 3, 5, 7 are away from home, behind holes")

	child := newCoreOn(t, badgerStore, []byte{0xaa, 0x00, 0x00, 0x02}, 0, full, Config{})
	child.hash = collideAll
	snapshotInto(t, parent, child)
	audit(t, child)
	require.Equal(t, 4, displacedCount(t, child, "t"))
	require.Equal(t, snapshotBytes(t, parent), snapshotBytes(t, child))

	// each is found where it was, behind the holes of the chain, and none is created again
	res := resolveRegs(t, child, "t", t0+40*sec, odd...)
	for j, r := range res {
		require.Equal(t, exists, r.Status, "slot %d", 2*j+1)
		require.Equal(t, slotID(chainHome, 2*j+1), r.Id)
	}
	require.Equal(t, 4, rowCount(t, child))
	require.Equal(t, []corepb.StreamStatus{exists, exists, exists, exists}, statuses(lookupRegs(t, child, "t", odd...)))
	// and a new stream takes the first free slot of the chain
	fresh := resolveRegs(t, child, "t", t0+50*sec, chainReg(lab(50)))
	require.Equal(t, []corepb.StreamStatus{created}, statuses(fresh))
	require.Equal(t, slotID(chainHome, 0), fresh[0].Id)
	audit(t, child)
}

func TestCore_RestoreReplacesWhatWasThere(t *testing.T) {
	from := newCore(t, Config{})
	resolve(t, from, "t", t0, `{a="1"}`)
	resolve(t, from, "t", t0+5*sec, `{a="9"}`)

	to := newCollidingCore(t, collideAll, Config{})
	resolveRegs(t, to, "t", t0, chainRegs(5)...)
	resolve(t, to, "u", t0, `{a="1"}`)
	require.NotZero(t, displacedCount(t, to, "t"))

	to.hash = from.hash // the snapshot is of cores with the default hash
	snapshotInto(t, from, to)
	audit(t, to)
	require.Equal(t, snapshotBytes(t, from), snapshotBytes(t, to))
	require.Equal(t, 2, activeCount(t, to, "t"))
	require.Equal(t, 0, activeCount(t, to, "u"))
	require.Zero(t, displacedCount(t, to, "t"), "the displaced counter of the old state is gone")
	require.Equal(t, 2, rowCount(t, to))
	require.Equal(t, []corepb.StreamStatus{unknown}, statuses(lookup(t, to, "u", `{a="1"}`)))
	require.Equal(t, []corepb.StreamStatus{unknown}, statuses(lookup(t, to, "t", lab(1))))

	// restoring an empty core empties it
	empty := newCore(t, Config{})
	require.NoError(t, to.Restore(snapshotReader(t, empty)))
	require.Zero(t, rowCount(t, to))
	require.Zero(t, activeCount(t, to, "t"))
	audit(t, to)
}

// Cores with different replica prefixes share a Badger store and must not see, or touch,
// each other's rows.
func TestCore_ReplicaPrefixesIsolateCores(t *testing.T) {
	badgerStore := newStore(t)
	x := newCoreOn(t, badgerStore, []byte{0x1d, 0x36, 0x00, 0x01}, 0, full, Config{MaxStreamsPerTenant: 5})
	y := newCoreOn(t, badgerStore, []byte{0x1d, 0x36, 0x00, 0x02}, 0, full, Config{MaxStreamsPerTenant: 5})

	resolve(t, x, "t", t0, lab(1), lab(2), lab(3))
	require.Equal(t, []corepb.StreamStatus{unknown, unknown}, statuses(lookup(t, y, "t", lab(1), lab(2))))
	require.Zero(t, activeCount(t, y, "t"))
	require.Zero(t, rowCount(t, y))
	require.Zero(t, evict(t, y, t0+1000*sec, time.Second, 0).Evicted)
	require.Equal(t, 3, activeCount(t, x, "t"))

	// the cores keep working side by side, with limits of their own
	require.Equal(t, []corepb.StreamStatus{created, created, created, created, created, limited}, statuses(resolve(t, y, "t", t0, lab(1), lab(2), lab(3), lab(4), lab(5), lab(6))))
	require.Equal(t, []corepb.StreamStatus{exists, exists, created, created, limited}, statuses(resolve(t, x, "t", t0, lab(1), lab(2), lab(4), lab(5), lab(6))))

	// evicting in one leaves the other's streams, restoring one leaves the other too
	resolve(t, y, "t", t0+100*sec, lab(1))
	require.EqualValues(t, 4, evict(t, y, t0+110*sec, 50*time.Second, 0).Evicted)
	require.Equal(t, 5, activeCount(t, x, "t"))
	audit(t, x)
	audit(t, y)

	xBytes := snapshotBytes(t, x)
	require.NoError(t, y.Restore(readerOf(xBytes)))
	require.Equal(t, xBytes, snapshotBytes(t, y))
	require.Equal(t, xBytes, snapshotBytes(t, x), "x is untouched by the restore of y")
	audit(t, x)
	audit(t, y)
	require.NoError(t, y.Restore(readerOf(snapshotBytes(t, newCore(t, Config{})))))
	require.Zero(t, rowCount(t, y))
	require.Equal(t, 5, rowCount(t, x))
	audit(t, x)
}

func readerOf(b []byte) io.ReadCloser { return io.NopCloser(bytes.NewReader(b)) }

// Updates after Snapshot() are not in what the snapshot writes, even if it is written
// later: a snapshot is a pinned view.
func TestCore_SnapshotIsolatedFromLaterUpdates(t *testing.T) {
	a := newCore(t, Config{MaxStreamsPerTenant: 100})
	resolve(t, a, "t", t0, lab(1), lab(2))
	resolve(t, a, "t", t0+100*sec, lab(2))
	labels := []string{lab(1), lab(2), lab(3)}
	before := dumpReads(t, a, []string{"t"}, labels)
	beforeBytes := snapshotBytes(t, a)

	snapshot := a.Snapshot()

	// every kind of update
	resolve(t, a, "t", t0+200*sec, lab(3))
	touch(t, a, t0+300*sec, touched("t", uint64(ids.Hash(lab(2))), t0+250*sec))
	evict(t, a, t0+1000*sec, 500*time.Second, 0)
	require.NotEqual(t, before, dumpReads(t, a, []string{"t"}, labels), "the updates did something")

	var buf bytes.Buffer
	require.NoError(t, snapshot.Write(&buf))
	snapshot.Release()
	require.Equal(t, beforeBytes, buf.Bytes(), "the snapshot is the state at Snapshot()")

	b := newCore(t, Config{MaxStreamsPerTenant: 100})
	require.NoError(t, b.Restore(io.NopCloser(&buf)))
	audit(t, b)
	require.Equal(t, before, dumpReads(t, b, []string{"t"}, labels))
}

func TestCore_SnapshotWrittenTwiceIsTheSame(t *testing.T) {
	a := newCore(t, Config{})
	resolve(t, a, "t", t0, lab(1))

	snapshot := a.Snapshot()
	defer snapshot.Release()
	var first, second bytes.Buffer
	require.NoError(t, snapshot.Write(&first))
	resolve(t, a, "t", t0, lab(2))
	require.NoError(t, snapshot.Write(&second))
	require.Equal(t, first.Bytes(), second.Bytes())
}

// Nothing in the state may depend on anything but the requests: the same requests on two
// cores give the same snapshot, byte for byte, and so does a restored core.
func TestCore_SameRequestsGiveTheSameSnapshot(t *testing.T) {
	cores := []*Core{newCore(t, Config{MaxStreamsPerTenant: 40}), newCore(t, Config{MaxStreamsPerTenant: 40})}
	cores = append(cores, newCoreOn(t, newStore(t), []byte{9, 9, 9, 9}, 0, full, Config{MaxStreamsPerTenant: 40}))
	for _, c := range cores {
		for i := 0; i < 60; i++ {
			tenant := fmt.Sprint("t", i%3)
			resolve(t, c, tenant, t0+int64(i)*sec, lab(i), lab(i/2))
			if i%7 == 0 {
				touch(t, c, t0+int64(i)*sec, touched(tenant, uint64(ids.Hash(lab(i))), t0+int64(i)*sec-3))
			}
			if i%11 == 0 {
				evict(t, c, t0+int64(i)*sec, 20*time.Second, 3)
			}
		}
		audit(t, c)
	}
	want := snapshotBytes(t, cores[0])
	require.NotEmpty(t, want)
	for _, c := range cores[1:] {
		require.Equal(t, want, snapshotBytes(t, c))
	}
	restored := newCoreOn(t, newStore(t), []byte{7, 7, 7, 7}, 0, full, Config{})
	snapshotInto(t, cores[0], restored)
	require.Equal(t, want, snapshotBytes(t, restored))
}

func TestCore_RestoreRefusesUnknownSnapshots(t *testing.T) {
	c := newCore(t, Config{})
	require.Error(t, c.Restore(io.NopCloser(bytes.NewReader([]byte("not a snapshot")))))
}

func TestStreamsTable_RestoreRefusesRowsThatContradictTheirKeys(t *testing.T) {
	badgerStore := newStore(t)
	table := newStreamsTable(replicaPrefix, func(l string) uint64 { return uint64(ids.Hash(l)) })
	bounds := honey.ShardRange{Lower: 0, Upper: full}
	txn := badgerStore.Update()
	defer txn.Discard()

	marshal := func(m interface{ MarshalBinary() ([]byte, error) }) []byte {
		b, err := m.MarshalBinary()
		require.NoError(t, err)
		return b
	}
	l := `{a="1"}`
	home := uint64(ids.Hash(l))

	_, err := table.RestoreEntity(txn, []byte{0, 0, 0, 9, 'a'}, marshal(&corepb.Stream{Labels: l}), bounds)
	require.Error(t, err, "a stream under a key that is cut short")
	_, err = table.RestoreEntity(txn, append([]byte{0, 0, 0, 1, 'a'}, 1, 2, 3), marshal(&corepb.Stream{Labels: l}), bounds)
	require.Error(t, err, "a stream under a key with a short id")
	_, err = table.RestoreEntity(txn, streamKey("t", home^1), marshal(&corepb.Stream{Labels: l}), bounds)
	require.Error(t, err, "an ID that is not a slot of the labels' chain could never be found")
	_, err = table.RestoreEntity(txn, streamKey("t", home^(1<<35)), marshal(&corepb.Stream{Labels: l}), bounds)
	require.Error(t, err, "nor one past the eight slots")
	kept, err := table.RestoreEntity(txn, streamKey("t", home^(7<<32)), marshal(&corepb.Stream{Labels: l}), bounds)
	require.NoError(t, err, "the last slot of the chain is fine")
	require.True(t, kept)
	lo, hi := keyFreeBounds("t")
	kept, err = table.RestoreEntity(txn, streamKey("t", home), marshal(&corepb.Stream{Labels: l}), honey.ShardRange{Lower: lo, Upper: hi})
	require.NoError(t, err)
	require.False(t, kept, "bounds that do not hold the key of its partition leave a stream out, not refused")
}

func TestStreamsTable_PutCountsAStreamOnceAndKeepsTheIndexesInStep(t *testing.T) {
	badgerStore := newStore(t)
	home := uint64(0x4000)
	table := newStreamsTable(replicaPrefix, func(string) uint64 { return home })
	txn := badgerStore.Update()
	defer txn.Discard()

	count := func(tenant string) int {
		n, err := table.Count(txn, tenant, 0)
		require.NoError(t, err)
		return n
	}
	displaced := func(tenant string) int {
		n, err := table.Displaced(txn, tenant)
		require.NoError(t, err)
		return n
	}
	oldest := func() []string {
		var out []string
		require.NoError(t, table.EachOldest(txn, func(lastSeen int64, tenant string, id uint64) (bool, error) {
			out = append(out, fmt.Sprintf("%d/%s/%d", lastSeen, tenant, id))
			return true, nil
		}))
		return out
	}

	require.NoError(t, table.Put(txn, "t", home, &corepb.Stream{Labels: `{a="1"}`, LastSeen: 10}))
	require.NoError(t, table.Put(txn, "t", home, &corepb.Stream{Labels: `{a="1"}`, LastSeen: 20, CreatedAt: 5}))
	require.NoError(t, table.Put(txn, "t", home^1<<32, &corepb.Stream{Labels: `{a="2"}`, LastSeen: 15}))
	require.NoError(t, table.Put(txn, "u", home, &corepb.Stream{Labels: `{a="1"}`, LastSeen: 1}))
	require.Equal(t, 2, count("t"))
	require.Equal(t, 1, count("u"))
	require.Equal(t, 0, count("v"))
	require.Equal(t, 1, displaced("t"))
	require.Equal(t, 0, displaced("u"))
	require.Equal(t, []string{fmt.Sprint("1/u/", home), fmt.Sprint("15/t/", home^1<<32), fmt.Sprint("20/t/", home)}, oldest(),
		"the second put of a stream moved its entry in the index")

	stream, err := table.Get(txn, "t", home)
	require.NoError(t, err)
	require.EqualValues(t, 5, stream.CreatedAt, "the second put replaced the row")

	// a put that moves a stream from at home to away counts it as displaced, and back
	require.NoError(t, table.Put(txn, "u", home, &corepb.Stream{Labels: `{a="1"}`, LastSeen: 1}))
	require.Equal(t, 0, displaced("u"))

	// a tenant that is a prefix of another one has streams and a count of its own
	require.NoError(t, table.Put(txn, "ab", home, &corepb.Stream{Labels: `{a="1"}`}))
	require.NoError(t, table.Put(txn, "abc", home, &corepb.Stream{Labels: `{a="1"}`}))
	require.NoError(t, table.Put(txn, "abc", home^1<<32, &corepb.Stream{Labels: `{a="2"}`}))
	require.Equal(t, 1, count("ab"))
	require.Equal(t, 2, count("abc"))

	// deleting counts down to nothing, and a counter never goes below zero
	require.NoError(t, table.Delete(txn, "abc", home, &corepb.Stream{Labels: `{a="1"}`}))
	require.NoError(t, table.Delete(txn, "abc", home^1<<32, &corepb.Stream{Labels: `{a="2"}`}))
	require.Equal(t, 0, count("abc"))
	require.Equal(t, 0, displaced("abc"))
	require.Error(t, table.Delete(txn, "abc", home, &corepb.Stream{Labels: `{a="1"}`}), "there is nothing left to count down")
}

func TestStreamsTable_InactiveStreamsAreStoredButNotCounted(t *testing.T) {
	badgerStore := newStore(t)
	home := uint64(0x4000)
	table := newStreamsTable(replicaPrefix, func(string) uint64 { return home })
	txn := badgerStore.Update()
	defer txn.Discard()

	count := func(tenant string) int {
		n, err := table.Count(txn, tenant, 0)
		require.NoError(t, err)
		return n
	}
	displaced := func(tenant string) int {
		n, err := table.Displaced(txn, tenant)
		require.NoError(t, err)
		return n
	}
	each := func(each func(*store.Txn, func(int64, string, uint64) (bool, error)) error) []string {
		var out []string
		require.NoError(t, each(txn, func(lastSeen int64, tenant string, id uint64) (bool, error) {
			out = append(out, fmt.Sprintf("%d/%s/%d", lastSeen, tenant, id))
			return true, nil
		}))
		return out
	}
	stored := func() []string { return each(table.EachOldest) }
	active := func() []string {
		return each(func(txn *store.Txn, fn func(int64, string, uint64) (bool, error)) error {
			return table.EachActiveFrom(txn, math.MinInt64, fn)
		})
	}
	other := home ^ 1<<32

	// a stream that is put inactive is stored and in the last_seen index, but is not counted
	// and not in the active-seen index, though it is displaced like any other
	require.NoError(t, table.Put(txn, "t", home, &corepb.Stream{Labels: `{a="1"}`, LastSeen: 10, Inactive: true}))
	require.NoError(t, table.Put(txn, "t", other, &corepb.Stream{Labels: `{a="2"}`, LastSeen: 20, Inactive: true}))
	require.Equal(t, 0, count("t"))
	require.Equal(t, 1, displaced("t"))
	require.Equal(t, []string{fmt.Sprint("10/t/", home), fmt.Sprint("20/t/", other)}, stored())
	require.Empty(t, active())

	// put again as active: counted, indexed; put again as inactive: not
	require.NoError(t, table.Put(txn, "t", home, &corepb.Stream{Labels: `{a="1"}`, LastSeen: 30}))
	require.Equal(t, 1, count("t"))
	require.Equal(t, []string{fmt.Sprint("20/t/", other), fmt.Sprint("30/t/", home)}, stored(), "the old entry is gone")
	require.Equal(t, []string{fmt.Sprint("30/t/", home)}, active())
	require.NoError(t, table.Put(txn, "t", home, &corepb.Stream{Labels: `{a="1"}`, LastSeen: 30, Inactive: true}))
	require.Equal(t, 0, count("t"))
	require.Empty(t, active())

	// deleting an inactive stream does not count anything down, and does not need the count
	require.NoError(t, table.Delete(txn, "t", other, &corepb.Stream{Labels: `{a="2"}`, LastSeen: 20, Inactive: true}))
	require.Equal(t, 0, displaced("t"))
	require.Equal(t, []string{fmt.Sprint("30/t/", home)}, stored())
	require.NoError(t, table.Delete(txn, "t", home, &corepb.Stream{Labels: `{a="1"}`, LastSeen: 30, Inactive: true}))
	require.Empty(t, stored())

	// Demote and Reactivate move a stream between the states and keep the indexes in step
	s := &corepb.Stream{Labels: `{a="1"}`, LastSeen: 40, CreatedAt: 3}
	require.NoError(t, table.Insert(txn, "t", home, s))
	require.Equal(t, 1, count("t"))
	require.NoError(t, table.Demote(txn, "t", home, s))
	require.True(t, s.Inactive)
	require.Equal(t, 0, count("t"))
	require.Empty(t, active())
	require.Equal(t, []string{fmt.Sprint("40/t/", home)}, stored(), "demotion leaves the last_seen index alone")
	got, err := table.Get(txn, "t", home)
	require.NoError(t, err)
	require.True(t, got.Inactive, "and stores the row")
	require.EqualValues(t, 40, got.LastSeen)
	require.Error(t, table.Demote(txn, "t", home, s), "it is inactive already")
	require.Equal(t, 0, count("t"))

	require.NoError(t, table.Reactivate(txn, "t", home, s, 50, 0))
	require.False(t, s.Inactive)
	require.EqualValues(t, 50, s.LastSeen)
	require.Equal(t, 1, count("t"))
	require.Equal(t, []string{fmt.Sprint("50/t/", home)}, active())
	require.Equal(t, []string{fmt.Sprint("50/t/", home)}, stored())
	got, err = table.Get(txn, "t", home)
	require.NoError(t, err)
	require.False(t, got.Inactive)
	require.EqualValues(t, 50, got.LastSeen)
	require.EqualValues(t, 3, got.CreatedAt)
	require.Error(t, table.Reactivate(txn, "t", home, s, 60, 0), "it is active already")
	require.Equal(t, 1, count("t"))

	// SetLastSeen moves the stream in both indexes while it is active, in one while it is not
	require.NoError(t, table.SetLastSeen(txn, "t", home, s, 70))
	require.Equal(t, []string{fmt.Sprint("70/t/", home)}, active())
	require.Equal(t, []string{fmt.Sprint("70/t/", home)}, stored())
	require.NoError(t, table.Demote(txn, "t", home, s))
	require.NoError(t, table.SetLastSeen(txn, "t", home, s, 80))
	require.Empty(t, active())
	require.Equal(t, []string{fmt.Sprint("80/t/", home)}, stored())
	require.Equal(t, 0, count("t"))
}

func TestStreamsTable_EachActiveFromStartsAtItsBound(t *testing.T) {
	badgerStore := newStore(t)
	home := uint64(0x4000)
	table := newStreamsTable(replicaPrefix, func(string) uint64 { return home })
	txn := badgerStore.Update()
	defer txn.Discard()

	for i, lastSeen := range []int64{-5, 0, 10, 10, 11, 12, math.MaxInt64} {
		require.NoError(t, table.Put(txn, "t", home^uint64(i)<<32, &corepb.Stream{Labels: lab(i), LastSeen: lastSeen}))
	}
	// an inactive stream is never listed
	require.NoError(t, table.Put(txn, "t", home^7<<32, &corepb.Stream{Labels: lab(7), LastSeen: 11, Inactive: true}))

	from := func(from int64) []int64 {
		var out []int64
		require.NoError(t, table.EachActiveFrom(txn, from, func(lastSeen int64, _ string, _ uint64) (bool, error) {
			out = append(out, lastSeen)
			return true, nil
		}))
		return out
	}
	require.Equal(t, []int64{-5, 0, 10, 10, 11, 12, math.MaxInt64}, from(math.MinInt64))
	require.Equal(t, []int64{0, 10, 10, 11, 12, math.MaxInt64}, from(-4))
	require.Equal(t, []int64{10, 10, 11, 12, math.MaxInt64}, from(10), "the bound itself is in")
	require.Equal(t, []int64{11, 12, math.MaxInt64}, from(11))
	require.Equal(t, []int64{math.MaxInt64}, from(13))
	require.Equal(t, []int64{math.MaxInt64}, from(math.MaxInt64))

	var stopped []int64
	require.NoError(t, table.EachActiveFrom(txn, 10, func(lastSeen int64, _ string, _ uint64) (bool, error) {
		stopped = append(stopped, lastSeen)
		return len(stopped) < 2, nil
	}))
	require.Equal(t, []int64{10, 10}, stopped, "it stops when it is told to")
}

func TestKeys(t *testing.T) {
	for _, tenant := range []string{"", "a", "a\x00\x00\x00\x01", "ключ", string(make([]byte, 300))} {
		for _, id := range []uint64{0, 1, 1 << 63, 1<<64 - 1} {
			gotTenant, gotID, err := splitStreamKey(streamKey(tenant, id))
			require.NoError(t, err)
			require.Equal(t, tenant, gotTenant)
			require.Equal(t, id, gotID)
			for _, ls := range []int64{-1 << 63, -5, 0, 5, 1 << 62} {
				gl, gt, gi, err := splitLastSeenKey(lastSeenKey(ls, tenant, id))
				require.NoError(t, err)
				require.Equal(t, ls, gl)
				require.Equal(t, tenant, gt)
				require.Equal(t, id, gi)
			}
		}
	}
	// the last_seen keys sort by last_seen, whatever its sign
	var prev []byte
	for _, ls := range []int64{-1 << 63, -100, -1, 0, 1, 100, 1<<63 - 1} {
		k := lastSeenKey(ls, "t", 7)
		if prev != nil {
			require.Negative(t, bytes.Compare(prev, k))
		}
		prev = k
	}
	for _, bad := range [][]byte{nil, {1}, {0, 0, 0, 5, 'a'}} {
		_, _, err := splitStreamKey(bad)
		require.Error(t, err)
	}
	_, _, _, err := splitLastSeenKey([]byte{1, 2, 3})
	require.Error(t, err)
}
