package idservice

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// chainHome is the home slot that every label set of the collision tests shares. Its bits
// 32 to 34 are not zero, so the chain is not the one of a plain "home + i".
const chainHome = uint64(0xa5c3_0005_1234_5678)

func collideAll(string) uint64 { return chainHome }

// collideAt forces the home slot of the listed label sets and leaves the others to the
// real hash.
func collideAt(homes map[string]uint64) func(string) uint64 {
	return func(l string) uint64 {
		if h, ok := homes[l]; ok {
			return h
		}
		return uint64(ids.Hash(l))
	}
}

// chainReg registers a label set.
func chainReg(labels string) *corepb.StreamReg {
	return &corepb.StreamReg{Labels: labels}
}

func chainRegs(n int) []*corepb.StreamReg {
	out := make([]*corepb.StreamReg, n)
	for i := range out {
		out[i] = chainReg(lab(i))
	}
	return out
}

func TestSlots(t *testing.T) {
	for _, home := range []uint64{0, 1, chainHome, 0xffff_ffff_ffff_ffff, 0x0000_0007_0000_0000} {
		seen := map[uint64]bool{}
		for i := 0; i < maxSlots; i++ {
			id := slotID(home, i)
			require.False(t, seen[id], "slots are distinct")
			seen[id] = true
			require.Equal(t, i, slotIndex(home, id))
			if i == 0 {
				require.Equal(t, home, id, "slot 0 is the home")
			}
			// the low 32 bits and the top 29 bits never change
			require.Equal(t, uint32(home), uint32(id))
			require.Equal(t, home>>35, id>>35)
		}
		// and the chain is the same chain from any of its slots
		for id := range seen {
			for j := 0; j < maxSlots; j++ {
				require.True(t, seen[slotID(id, j)])
			}
		}
		for i := 0; i < maxSlots; i++ {
			for j := 0; j < maxSlots; j++ {
				require.Equal(t, slotID(home, i)^slotID(home, j), uint64(i^j)<<32)
			}
		}
		require.Equal(t, -1, slotIndex(home, home^1))
		require.Equal(t, -1, slotIndex(home, home^(1<<31)))
		require.Equal(t, -1, slotIndex(home, home^(1<<35)))
		require.Equal(t, -1, slotIndex(home, home^(1<<63)))
	}
}

func TestCollisions_Displacement(t *testing.T) {
	c := newCollidingCore(t, collideAll, Config{})
	res := resolveRegs(t, c, "t", t0, chainRegs(maxSlots+1)...)
	want := make([]corepb.StreamStatus, maxSlots+1)
	for i := 0; i < maxSlots; i++ {
		want[i] = created
		require.Equal(t, slotID(chainHome, i), res[i].Id, "the stream %d takes slot %d", i, i)
	}
	want[maxSlots] = collision
	require.Equal(t, want, statuses(res), "the ninth stream finds all 8 slots taken")
	require.Zero(t, res[maxSlots].Id)
	require.Equal(t, maxSlots, activeCount(t, c, "t"))
	require.Equal(t, maxSlots-1, displacedCount(t, c, "t"))
	audit(t, c)

	t.Run("lookup finds each stream where it lives", func(t *testing.T) {
		lk := lookupRegs(t, c, "t", chainRegs(maxSlots+1)...)
		for i := 0; i < maxSlots; i++ {
			require.Equal(t, exists, lk[i].Status)
			require.Equal(t, slotID(chainHome, i), lk[i].Id)
		}
		require.Equal(t, unknown, lk[maxSlots].Status, "the ninth is not registered")
		require.Zero(t, lk[maxSlots].Id)
	})

	t.Run("resolving again is idempotent, in any order", func(t *testing.T) {
		order := []int{7, 3, 0, 5, 1, 6, 2, 4}
		var regs []*corepb.StreamReg
		for _, i := range order {
			regs = append(regs, chainReg(lab(i)))
		}
		for j, r := range resolveRegs(t, c, "t", t0+sec, regs...) {
			require.Equal(t, exists, r.Status)
			require.Equal(t, slotID(chainHome, order[j]), r.Id)
		}
		require.Equal(t, maxSlots, activeCount(t, c, "t"))
		require.Equal(t, maxSlots, rowCount(t, c))
	})

	t.Run("get streams returns the labels of every slot", func(t *testing.T) {
		var refs []*corepb.StreamRef
		var want []string
		for i := 0; i < maxSlots; i++ {
			refs = append(refs, &corepb.StreamRef{Id: slotID(chainHome, i)})
			want = append(want, lab(i))
		}
		require.Equal(t, want, getStreams(t, c, "t", refs...))
	})

	t.Run("another tenant has a chain of its own", func(t *testing.T) {
		before := reads(c)
		res := resolveRegs(t, c, "u", t0, chainReg(lab(5)))
		require.Equal(t, []corepb.StreamStatus{created}, statuses(res))
		require.Equal(t, chainHome, res[0].Id, "slot 0 of u is free")
		require.Equal(t, 1, reads(c)-before)
		require.Zero(t, displacedCount(t, c, "u"))
	})

	t.Run("the labels are what counts, not the order of arrival", func(t *testing.T) {
		d := newCollidingCore(t, collideAll, Config{})
		res := resolveRegs(t, d, "t", t0, chainReg(lab(7)), chainReg(lab(3)), chainReg(lab(5)))
		require.Equal(t, []uint64{slotID(chainHome, 0), slotID(chainHome, 1), slotID(chainHome, 2)}, resultIDs(res))
		require.Equal(t, 2, displacedCount(t, d, "t"))
	})
}

// Every slot of a chain has the Ingester shard key and the Indexer bucket of the home slot, so
// anything can recompute the shard key of a stream, displaced or not, from its tenant and ID.
func TestCollisions_EverySlotHasTheShardKeyAndBucketOfTheHome(t *testing.T) {
	for _, home := range []uint64{chainHome, 0, 0xffff_ffff_ffff_ffff, 0x8000_0007_8000_0001} {
		for _, bits := range []int{32, 28, 25} {
			c := newCollidingCore(t, func(string) uint64 { return home }, Config{})
			key := sharding.ByStream("tenant-a", ids.StreamID(home), bits)
			var regs []*corepb.StreamReg
			for i := 0; i < maxSlots; i++ {
				regs = append(regs, &corepb.StreamReg{Labels: lab(i)})
			}
			res := resolveRegs(t, c, "tenant-a", t0, regs...)
			for i, r := range res {
				require.Equal(t, created, r.Status)
				id := ids.StreamID(r.Id)
				require.Equal(t, key, sharding.ByStream("tenant-a", id, bits), "shard key of slot %d", i)
				require.Equal(t, sharding.Bucket(ids.StreamID(home), 256), sharding.Bucket(id, 256), "bucket of slot %d", i)
				require.Equal(t, sharding.Bucket(ids.StreamID(home), 4096), sharding.Bucket(id, 4096), "bucket of slot %d", i)
			}
		}
	}
}

// The trap: A at its home slot, B displaced to the next slot, A evicted. A lookup that
// stops at the first free slot would miss B and create it a second time.
func TestCollisions_EvictingTheHomeStreamDoesNotLoseTheDisplacedOne(t *testing.T) {
	t.Run("two streams", func(t *testing.T) {
		c := newCollidingCore(t, collideAll, Config{})
		res := resolveRegs(t, c, "t", t0, chainReg(lab(0)), chainReg(lab(1)))
		homeID, displacedID := res[0].Id, res[1].Id
		require.NotEqual(t, homeID, displacedID)
		resolveRegs(t, c, "t", t0+10*sec, chainReg(lab(1))) // B is seen later than A

		r := evict(t, c, t0+20*sec, 15*time.Second, 0)
		require.EqualValues(t, 1, r.Evicted)
		require.Nil(t, row(t, c, "t", homeID), "A is gone")
		require.Equal(t, 1, displacedCount(t, c, "t"), "B still lives away from home")
		audit(t, c)

		lk := lookupRegs(t, c, "t", chainReg(lab(1)), chainReg(lab(0)))
		require.Equal(t, []corepb.StreamStatus{exists, unknown}, statuses(lk))
		require.Equal(t, displacedID, lk[0].Id)

		before := rowCount(t, c)
		rs := resolveRegs(t, c, "t", t0+30*sec, chainReg(lab(1)))
		require.Equal(t, []corepb.StreamStatus{exists}, statuses(rs), "B is found behind the hole, not created again")
		require.Equal(t, displacedID, rs[0].Id)
		require.Equal(t, before, rowCount(t, c))
		require.Equal(t, 1, activeCount(t, c, "t"))
		audit(t, c)

		// A comes back into its home slot, with its old ID
		rs = resolveRegs(t, c, "t", t0+40*sec, chainReg(lab(0)))
		require.Equal(t, []corepb.StreamStatus{created}, statuses(rs))
		require.Equal(t, homeID, rs[0].Id)
		require.Equal(t, 1, displacedCount(t, c, "t"))
		audit(t, c)
	})

	t.Run("a hole in any place of a full chain", func(t *testing.T) {
		for hole := 0; hole < maxSlots; hole++ {
			t.Run(fmt.Sprint("slot ", hole), func(t *testing.T) {
				c := newCollidingCore(t, collideAll, Config{})
				resolveRegs(t, c, "t", t0, chainRegs(maxSlots)...)
				// everyone but the stream of the hole is seen again
				var others []*corepb.StreamReg
				for i := 0; i < maxSlots; i++ {
					if i != hole {
						others = append(others, chainReg(lab(i)))
					}
				}
				resolveRegs(t, c, "t", t0+10*sec, others...)
				require.EqualValues(t, 1, evict(t, c, t0+20*sec, 15*time.Second, 0).Evicted)
				require.Nil(t, row(t, c, "t", slotID(chainHome, hole)))

				// every other stream is found where it was, even those behind the hole
				for _, r := range resolveRegs(t, c, "t", t0+30*sec, others...) {
					require.Equal(t, exists, r.Status)
				}
				require.Equal(t, maxSlots-1, activeCount(t, c, "t"))
				require.Equal(t, maxSlots-1, rowCount(t, c), "no stream got a second row")
				audit(t, c)

				// the stream that was evicted gets the only free slot, which is its old one
				again := resolveRegs(t, c, "t", t0+40*sec, chainReg(lab(hole)))
				require.Equal(t, []corepb.StreamStatus{created}, statuses(again))
				require.Equal(t, slotID(chainHome, hole), again[0].Id)
				require.Equal(t, maxSlots, rowCount(t, c))
				audit(t, c)
			})
		}
	})

	t.Run("a new stream takes the first free slot of the chain, the hole", func(t *testing.T) {
		c := newCollidingCore(t, collideAll, Config{})
		resolveRegs(t, c, "t", t0, chainRegs(4)...)
		// evict slots 0 and 2
		resolveRegs(t, c, "t", t0+10*sec, chainReg(lab(1)), chainReg(lab(3)))
		require.EqualValues(t, 2, evict(t, c, t0+20*sec, 15*time.Second, 0).Evicted)
		res := resolveRegs(t, c, "t", t0+30*sec, chainReg(lab(9)), chainReg(lab(8)), chainReg(lab(2)))
		require.Equal(t, []corepb.StreamStatus{created, created, created}, statuses(res))
		require.Equal(t, []uint64{slotID(chainHome, 0), slotID(chainHome, 2), slotID(chainHome, 4)}, resultIDs(res), "holes first, then past the end")
		require.Equal(t, 5, activeCount(t, c, "t"))
		require.Equal(t, 5, rowCount(t, c))
		audit(t, c)
	})

	t.Run("a stream that was behind a hole and is evicted and comes back may change its id, but never has two", func(t *testing.T) {
		c := newCollidingCore(t, collideAll, Config{})
		resolveRegs(t, c, "t", t0, chainRegs(4)...)
		resolveRegs(t, c, "t", t0+10*sec, chainReg(lab(3)))
		// lab(0), lab(1), lab(2) go; lab(3) at slot 3 stays
		require.EqualValues(t, 3, evict(t, c, t0+20*sec, 15*time.Second, 0).Evicted)
		res := resolveRegs(t, c, "t", t0+30*sec, chainReg(lab(3)), chainReg(lab(2)))
		require.Equal(t, []corepb.StreamStatus{exists, created}, statuses(res))
		require.Equal(t, slotID(chainHome, 3), res[0].Id)
		require.Equal(t, slotID(chainHome, 0), res[1].Id, "lab(2) is a new stream and takes the first free slot")
		require.Equal(t, 2, rowCount(t, c))
		audit(t, c)
	})
}

func TestCollisions_NinthStreamAndTheDisplacedCounter(t *testing.T) {
	c := newCollidingCore(t, collideAll, Config{})
	for i := 0; i < maxSlots; i++ {
		resolveRegs(t, c, "t", t0+int64(i)*sec, chainReg(lab(i)))
	}
	require.Equal(t, collision, resolveRegs(t, c, "t", t0+10*sec, chainReg(lab(99)))[0].Status)
	require.Equal(t, collision, resolveRegs(t, c, "t", t0+10*sec, chainReg(lab(99)))[0].Status, "and again: nothing was created")
	require.Equal(t, maxSlots, rowCount(t, c))
	require.Equal(t, maxSlots-1, displacedCount(t, c, "t"))
	require.Equal(t, []corepb.StreamStatus{unknown}, statuses(lookupRegs(t, c, "t", chainReg(lab(99)))))

	// the oldest stream is the one at home; when it goes, the ninth label set takes its slot
	now := t0 + 60*sec
	require.EqualValues(t, 1, evict(t, c, now, time.Second, 1).Evicted)
	require.Equal(t, maxSlots-1, displacedCount(t, c, "t"), "the stream that went was not displaced")
	res := resolveRegs(t, c, "t", t0+100*sec, chainReg(lab(99)))
	require.Equal(t, []corepb.StreamStatus{created}, statuses(res))
	require.Equal(t, slotID(chainHome, 0), res[0].Id)
	require.Equal(t, maxSlots-1, displacedCount(t, c, "t"), "and the new one is at home")
	audit(t, c)

	// the displaced counter follows the streams that live away from home, down to zero
	for i := 1; i < maxSlots; i++ {
		require.EqualValues(t, 1, evict(t, c, now, time.Second, 1).Evicted)
		require.Equal(t, maxSlots-1-i, displacedCount(t, c, "t"))
		audit(t, c)
	}
	require.Equal(t, 1, activeCount(t, c, "t"))
	require.Equal(t, []corepb.StreamStatus{exists}, statuses(lookupRegs(t, c, "t", chainReg(lab(99)))))

	// with nothing displaced, a lookup is one read again
	before := reads(c)
	lookupRegs(t, c, "t", chainReg(lab(1)), chainReg(lab(99)))
	require.Equal(t, 2, reads(c)-before)
}

// The reads: one while nothing of the tenant is displaced, the whole chain for a stream
// that is not at home or not there once something is.
func TestCollisions_ReadsPerLookup(t *testing.T) {
	c := newCollidingCore(t, collideAll, Config{})
	resolveRegs(t, c, "t", t0, chainReg(lab(0)))
	resolveRegs(t, c, "u", t0, chainReg(lab(0)))

	reads1 := func(f func()) int {
		before := reads(c)
		f()
		return reads(c) - before
	}
	// one stream, no collision yet
	require.Equal(t, 1, reads1(func() { lookupRegs(t, c, "t", chainReg(lab(0))) }))
	require.Equal(t, 1, reads1(func() { lookupRegs(t, c, "t", chainReg(lab(1))) }), "a stream that is not there: home is taken and nothing is displaced")

	resolveRegs(t, c, "t", t0, chainReg(lab(1)))
	require.Equal(t, 1, displacedCount(t, c, "t"))
	require.Equal(t, 1, reads1(func() { lookupRegs(t, c, "t", chainReg(lab(0))) }), "the stream at home is found in one read")
	require.Equal(t, 2, reads1(func() { lookupRegs(t, c, "t", chainReg(lab(1))) }), "the displaced stream is the next slot")
	require.Equal(t, maxSlots, reads1(func() { lookupRegs(t, c, "t", chainReg(lab(2))) }), "one that is not there: the whole chain")
	require.Equal(t, 1, reads1(func() { lookupRegs(t, c, "u", chainReg(lab(0))) }), "another tenant is not slowed down")
	require.Equal(t, 1, reads1(func() { lookupRegs(t, c, "u", chainReg(lab(1))) }))
}

// Chains of different homes share slots when the homes differ only in bits 32 to 34: the
// second slot of one is the home of the other.
func TestCollisions_OverlappingChains(t *testing.T) {
	h1 := chainHome
	h2 := chainHome ^ 1<<32 // the second slot of h1
	h3 := chainHome ^ 2<<32
	homes := map[string]uint64{lab(0): h1, lab(1): h2, lab(2): h1, lab(3): h3, lab(4): h2}
	c := newCollidingCore(t, collideAt(homes), Config{})
	key := func(l string) *corepb.StreamReg { return reg(l) }

	// the eight slots are the IDs whose bits 32 to 34 are 0 to 7; h1 is slot 5, h2 slot 4, h3 slot 7
	at := func(bits uint64) uint64 { return chainHome&^(7<<32) | bits<<32 }
	res := resolveRegs(t, c, "t", t0, key(lab(0)), key(lab(1)), key(lab(2)), key(lab(3)), key(lab(4)))
	require.Equal(t, []corepb.StreamStatus{created, created, created, created, created}, statuses(res))
	require.Equal(t, at(5), res[0].Id, "lab(0) is at home")
	require.Equal(t, at(4), res[1].Id, "lab(1) is at home, in the second slot of lab(0)'s chain")
	require.Equal(t, at(7), res[2].Id, "lab(2) has the home of lab(0), passes lab(1) and takes the third slot")
	require.Equal(t, at(6), res[3].Id, "lab(3) has the home 7, which is taken by lab(2), so it takes 6")
	require.Equal(t, at(0), res[4].Id, "lab(4) has the home 4 and finds 4, 5, 6 and 7 taken")
	audit(t, c)
	require.Equal(t, 3, displacedCount(t, c, "t"))

	// every stream is found, and none is found twice
	for round := 0; round < 2; round++ {
		again := resolveRegs(t, c, "t", t0+sec, key(lab(4)), key(lab(3)), key(lab(2)), key(lab(1)), key(lab(0)))
		require.Equal(t, []corepb.StreamStatus{exists, exists, exists, exists, exists}, statuses(again))
		require.Equal(t, []uint64{res[4].Id, res[3].Id, res[2].Id, res[1].Id, res[0].Id}, resultIDs(again))
	}
	require.Equal(t, 5, rowCount(t, c))

	// evict the stream in the middle of a chain and the ones around it stay found
	resolveRegs(t, c, "t", t0+100*sec, key(lab(0)), key(lab(2)), key(lab(3)), key(lab(4)))
	require.EqualValues(t, 1, evict(t, c, t0+110*sec, 50*time.Second, 0).Evicted)
	require.Nil(t, row(t, c, "t", h2), "lab(1) was the one that was not seen")
	for _, r := range resolveRegs(t, c, "t", t0+120*sec, key(lab(0)), key(lab(2)), key(lab(3)), key(lab(4))) {
		require.Equal(t, exists, r.Status)
	}
	require.Equal(t, 4, rowCount(t, c))
	audit(t, c)
}

func TestCollisions_LimitComesBeforeCollision(t *testing.T) {
	c := newCollidingCore(t, collideAll, Config{MaxStreamsPerTenant: 3})
	res := resolveRegs(t, c, "t", t0, chainRegs(5)...)
	require.Equal(t, []corepb.StreamStatus{created, created, created, limited, limited}, statuses(res))
	require.Equal(t, 3, rowCount(t, c))
}

func TestCollisions_DifferentTenantsDoNotShareChains(t *testing.T) {
	c := newCollidingCore(t, collideAll, Config{})
	for _, tenant := range []string{"a", "b"} {
		res := resolveRegs(t, c, tenant, t0, chainRegs(maxSlots)...)
		for i, r := range res {
			require.Equal(t, created, r.Status)
			require.Equal(t, slotID(chainHome, i), r.Id)
		}
	}
	require.Equal(t, 2*maxSlots, rowCount(t, c))
	audit(t, c)
}
