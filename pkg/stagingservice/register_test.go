package stagingservice

import (
	"fmt"
	"strings"
	"testing"

	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/evrblk/monstera/utils"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// The tests of RegisterObjects that are about batches: what a batch of several objects of one route does that a
// batch of one does not. (The tests of a batch of one are in core_test.go, and the random operations of the
// property test have batches too.)

// someObjects are objects of every kind of bits, with buckets in several blocks.
func someObjects() []obj {
	return []obj{synthetic(10, 3, 9), synthetic(6, 0, 63), synthetic(16, 5, 65535), synthetic(12, 100, 101, 4000)}
}

// sectionEntries is how many entries each section of the snapshot of a core has.
func sectionEntries(t *testing.T, c *Core) map[string]int {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	out := map[string]int{}
	for _, sec := range c.snapshotSections() {
		require.NoError(t, sec.Table.EachEntity(txn, func(key []byte, value []byte) (bool, error) {
			out[sec.Name]++
			return true, nil
		}))
	}
	return out
}

// nothingChanged is what a refused request leaves: the snapshot, the rows and every read, the same as before.
func nothingChanged(t *testing.T, c *Core) func() {
	t.Helper()
	snapshot, rows, reads := snapshotBytes(t, c), countRows(t, c), dumpAll(t, c)
	return func() {
		t.Helper()
		require.Equal(t, snapshot, snapshotBytes(t, c), "the snapshot changed")
		require.Equal(t, rows, countRows(t, c), "a row was written or deleted")
		require.Equal(t, reads, dumpAll(t, c), "a read changed")
	}
}

func TestCore_RegisterObjects_ABatchIsRegisteredWhole(t *testing.T) {
	c := newCore(t)
	entries := routeEntries("cut-1", someObjects()...)

	require.Equal(t, []bool{false, false, false, false}, registerBatch(t, c, 1234, entries...))

	// everything of every object is there after the one call: the records, the marks, the pending rows
	m := newModel()
	_, reason := m.registerBatch(1234, entries)
	require.Empty(t, reason)
	checkAgainstModel(t, c, m, "after the batch")
	audit(t, c)
	require.Equal(t, entryPaths(entries), livePaths(t, c))
	for _, e := range entries {
		require.EqualValues(t, 1234, objectRow(t, c, e.path).RegisteredAt, "every object of the batch has the time of the request")
		require.NotEmpty(t, pendingBlocksOf(t, c, e.path), "%s has pending rows at once", e.path)
		require.Equal(t, e.o.index, objectRow(t, c, e.path).Buckets)
	}
	require.Equal(t, []string{"0/staging/cut-1/0.cpb", "0/staging/cut-1/1.cpb", "0/staging/cut-1/2.cpb", "1/staging/cut-1/3.cpb"}, pendingRows(t, c)[:4],
		"the first three have their data in block 0 and the fourth in block 1 (its bucket 100 of 12 bits)")

	// the objects of the batch are listed together, and nothing else is
	require.Equal(t, entryPaths(entries), listedPaths(t, c, 0, 0xffffffff))
	require.Equal(t, entryPaths(entries), pendingPaths(listPending(t, c, 0, 0xffffffff, 0).Slices))

	// one entry in the snapshot for each object, in the sections of objects and marks, and none in the other
	require.Equal(t, map[string]int{"Objects": 4, "Marks": 4}, sectionEntries(t, c))
	restored := newCore(t)
	snapshotInto(t, c, restored)
	require.Equal(t, entryPaths(entries), livePaths(t, restored))
	require.Equal(t, dumpAll(t, c), dumpAll(t, restored))

	// a batch of one object is one entry; a second batch adds its own
	registerBatchNew(t, c, 1300, routeEntries("cut-2", synthetic(10, 7), synthetic(10, 8))...)
	require.Equal(t, map[string]int{"Objects": 6, "Marks": 6}, sectionEntries(t, c))
	audit(t, c)
}

// A batch has the effect of its objects registered one by one, in any order: the state is the same bytes.
func TestCore_RegisterObjects_ABatchIsTheObjectsOneByOne(t *testing.T) {
	entries := routeEntries("cut-1", someObjects()...)
	reversed := make([]entry, len(entries))
	for i, e := range entries {
		reversed[len(entries)-1-i] = e
	}

	batch, oneByOne, backwards, inTwo, ofOne := newCore(t), newCore(t), newCore(t), newCore(t), newCore(t)
	require.Equal(t, []bool{false, false, false, false}, registerBatch(t, batch, 77, entries...))
	for _, e := range entries {
		registerNew(t, oneByOne, e.path, 77, e.o)
	}
	require.Equal(t, []bool{false, false, false, false}, registerBatch(t, backwards, 77, reversed...))
	registerBatchNew(t, inTwo, 77, entries[:2]...)
	registerBatchNew(t, inTwo, 77, entries[2:]...)
	for _, e := range entries {
		registerBatchNew(t, ofOne, 77, e)
	}

	want := snapshotBytes(t, batch)
	require.NotEmpty(t, want)
	for name, c := range map[string]*Core{"one by one": oneByOne, "in the other order": backwards, "in two batches": inTwo, "as batches of one": ofOne} {
		require.Equal(t, want, snapshotBytes(t, c), name)
		require.Equal(t, dumpAll(t, batch), dumpAll(t, c), name)
		require.Equal(t, countRows(t, batch), countRows(t, c), name)
		audit(t, c)
	}
}

func TestCore_RegisterObjects_DuplicateFlags(t *testing.T) {
	entries := routeEntries("cut-1", synthetic(10, 1), synthetic(10, 2), synthetic(10, 3), synthetic(10, 4))

	t.Run("all new, then all duplicate, and a retry changes nothing", func(t *testing.T) {
		c := newCore(t)
		require.Equal(t, []bool{false, false, false, false}, registerBatch(t, c, 100, entries...))
		unchanged := nothingChanged(t, c)
		require.Equal(t, []bool{true, true, true, true}, registerBatch(t, c, 200, entries...))
		unchanged()
		require.Equal(t, []bool{true, true, true, true}, registerBatch(t, c, 300, entries...))
		unchanged()
		for _, e := range entries {
			require.EqualValues(t, 100, objectRow(t, c, e.path).RegisteredAt, "the retry did not change the time")
		}
		audit(t, c)
	})

	t.Run("mixed: a retry of a batch and a new object, wherever it is", func(t *testing.T) {
		for position := 0; position <= 3; position++ {
			t.Run(fmt.Sprint("at ", position), func(t *testing.T) {
				c := newCore(t)
				first := entries[:3]
				registerBatchNew(t, c, 100, first...)
				rowsOf := func(path string) string { return dump(marksRow(t, c, path), nil) + dump(objectRow(t, c, path), nil) }
				before := map[string]string{}
				for _, e := range first {
					before[e.path] = rowsOf(e.path)
				}

				// the new object is the fourth object of the cut, in the batch at the position
				retry := append(append(append([]entry(nil), first[:position]...), entries[3]), first[position:]...)
				want := []bool{true, true, true, true}
				want[position] = false
				require.Equal(t, want, registerBatch(t, c, 200, retry...), "one flag for each object, in the order of the request")

				for _, e := range first {
					require.Equal(t, before[e.path], rowsOf(e.path), "%s is as it was", e.path)
					require.EqualValues(t, 100, objectRow(t, c, e.path).RegisteredAt)
				}
				require.EqualValues(t, 200, objectRow(t, c, entries[3].path).RegisteredAt, "the new one is registered at the time of the retry")
				require.Equal(t, entryPaths(entries), livePaths(t, c))
				m := newModel()
				m.registerBatch(100, first)
				m.registerBatch(200, retry)
				checkAgainstModel(t, c, m, "mixed")
				audit(t, c)
			})
		}
	})

	t.Run("duplicates of objects that completed or were dropped", func(t *testing.T) {
		c := newCore(t)
		registerBatchNew(t, c, 100, entries...)
		require.EqualValues(t, 2, finish(t, c, entries[1].path, entries[3].path), "two of the four are complete and wait to be deleted")
		require.Equal(t, []bool{true, true, true, true}, registerBatch(t, c, 200, entries...), "a complete object is a duplicate until it is dropped")

		require.EqualValues(t, 1, drop(t, c, entries[1].path))
		require.Equal(t, []bool{true, false, true, true}, registerBatch(t, c, 300, entries...), "a dropped path is registered again, and the others are duplicates")
		require.EqualValues(t, 300, objectRow(t, c, entries[1].path).RegisteredAt)
		require.EqualValues(t, 100, objectRow(t, c, entries[0].path).RegisteredAt)
		require.Equal(t, []string{entries[3].path}, deletablePaths(t, c))
		audit(t, c)

		require.EqualValues(t, 1, drop(t, c, entries[3].path))
		require.EqualValues(t, 2, finish(t, c, entries[0].path, entries[1].path))
		require.EqualValues(t, 2, drop(t, c, entries[0].path, entries[1].path))
		require.Equal(t, []bool{false, false, true, false}, registerBatch(t, c, 400, entries...))
		audit(t, c)
	})

	t.Run("a duplicate is not looked at: it carries what it likes", func(t *testing.T) {
		c := newCore(t)
		registerBatchNew(t, c, 100, entries[:3]...)
		unchanged := nothingChanged(t, c)
		garbage := []*corepb.ObjectRegistration{
			{Path: entries[0].path, Size: 1},
			{Path: entries[1].path, Size: 5, Bits: 3, Buckets: entries[1].o.index},
			{Path: entries[2].path, Bits: 99, Buckets: []*corepb.BucketRange{nil}},
		}
		require.Equal(t, []bool{true, true, true}, registerAll(t, c, 999, garbage...))
		unchanged()

		// next to a new object that is fine, it is still a duplicate, and the new one is registered
		require.Equal(t, []bool{true, false, true}, registerAll(t, c, 500, garbage[0], entries[3].o.request(entries[3].path), garbage[2]))
		require.EqualValues(t, 500, objectRow(t, c, entries[3].path).RegisteredAt)

		// and next to one that is not, the batch is refused, whatever the duplicates are
		c = newCore(t)
		registerBatchNew(t, c, 100, entries[:3]...)
		unchanged = nothingChanged(t, c)
		bad := &corepb.ObjectRegistration{Path: entries[3].path, Size: 1, Bits: 5}
		e := registerWithError(t, c, garbage[0], bad, garbage[2])
		require.Equal(t, "bad_object", errReason(e))
		unchanged()
	})
}

func TestCore_RegisterObjects_ARefusedBatchAppliesNothing(t *testing.T) {
	route := "cut-1"
	good := synthetic(10, 1, 2)
	// something is there already, live and complete, so that "nothing changed" is a statement about a core with state
	setup := func(t *testing.T) *Core {
		c := newCore(t)
		registerNew(t, c, "staging/before/0.cpb", 10, synthetic(10, 5))
		registerNew(t, c, "staging/before/1.cpb", 11, synthetic(10, 6))
		adopt(t, c, bucketMark("staging/before/0.cpb", 10, 5, 5))
		finish(t, c, "staging/before/1.cpb")
		return c
	}
	long := strings.Repeat("p", corepb.MaxPathLen)
	kinds := []struct {
		name string
		bad  func(path string) *corepb.ObjectRegistration
	}{
		{"5 bits", func(p string) *corepb.ObjectRegistration {
			return &corepb.ObjectRegistration{Path: p, Size: 100, Bits: 5, Buckets: good.index}
		}},
		{"17 bits", func(p string) *corepb.ObjectRegistration {
			return &corepb.ObjectRegistration{Path: p, Size: 100, Bits: 17, Buckets: good.index}
		}},
		{"no bits", func(p string) *corepb.ObjectRegistration {
			return &corepb.ObjectRegistration{Path: p, Size: 100, Buckets: good.index}
		}},
		{"no buckets", func(p string) *corepb.ObjectRegistration {
			return &corepb.ObjectRegistration{Path: p, Size: 100, Bits: 10}
		}},
		{"a bucket beyond the bits", func(p string) *corepb.ObjectRegistration {
			return &corepb.ObjectRegistration{Path: p, Size: 100, Bits: 10, Buckets: bucketRanges(1, 1024)}
		}},
		{"a bucket of 16 bits at 6 bits", func(p string) *corepb.ObjectRegistration {
			return &corepb.ObjectRegistration{Path: p, Size: 100, Bits: 6, Buckets: bucketRanges(64)}
		}},
		{"buckets out of order", func(p string) *corepb.ObjectRegistration {
			return &corepb.ObjectRegistration{Path: p, Size: 100, Bits: 10, Buckets: bucketRanges(5, 3)}
		}},
		{"a repeated bucket", func(p string) *corepb.ObjectRegistration {
			return &corepb.ObjectRegistration{Path: p, Size: 100, Bits: 10, Buckets: bucketRanges(3, 3)}
		}},
		{"a nil bucket", func(p string) *corepb.ObjectRegistration {
			return &corepb.ObjectRegistration{Path: p, Size: 100, Bits: 10, Buckets: []*corepb.BucketRange{nil}}
		}},
		{"a path that is too long", func(p string) *corepb.ObjectRegistration {
			return &corepb.ObjectRegistration{Path: p + long, Size: 100, Bits: 10, Buckets: good.index}
		}},
	}

	for _, position := range []int{0, 1, 2, 3} {
		for _, kind := range kinds {
			t.Run(fmt.Sprintf("%s at %d of 4", kind.name, position), func(t *testing.T) {
				c := setup(t)
				entries := routeEntries(route, good, good, good, good)
				regs := requests(entries)
				regs[position] = kind.bad(entries[position].path)
				unchanged := nothingChanged(t, c)

				r, err := registerRequests(c, 500, regs...)
				require.NoError(t, err)
				require.Nil(t, r.Payload, "an error has no flags")
				require.NotNil(t, r.ApplicationError)
				require.Equal(t, mrpc.InvalidRequest, r.ApplicationError.Code)
				require.Equal(t, "bad_object", errReason(r.ApplicationError))
				require.Contains(t, r.ApplicationError.Message, fmt.Sprintf("object %d (", position), "the message says which object")
				unchanged()
				audit(t, c)

				// none of the others was registered, not even those before the bad one: they are all new
				var others []entry
				for i, e := range entries {
					if i != position {
						others = append(others, e)
					}
				}
				registerBatchNew(t, c, 600, others...)
				require.Len(t, livePaths(t, c), 1+len(others), "the live one that was there and the others")
			})
		}
	}

	t.Run("a nil object", func(t *testing.T) {
		for _, position := range []int{0, 1, 3} {
			c := setup(t)
			regs := requests(routeEntries(route, good, good, good, good))
			regs[position] = nil
			unchanged := nothingChanged(t, c)
			e := registerWithError(t, c, regs...)
			require.Equal(t, "bad_object", errReason(e), "nil at %d", position)
			unchanged()
		}
	})

	t.Run("the first bad object gives the reason, and the batch is refused whole", func(t *testing.T) {
		c := setup(t)
		entries := routeEntries(route, good, good, good, good)
		regs := requests(entries)
		regs[1] = kinds[0].bad(entries[1].path)
		regs[2] = kinds[3].bad(entries[2].path)
		unchanged := nothingChanged(t, c)
		e := registerWithError(t, c, regs...)
		require.Equal(t, "bad_object", errReason(e))
		require.Contains(t, e.Message, "object 1 (")
		require.Contains(t, e.Message, "5 bucket bits")
		unchanged()
	})

	t.Run("an object with no path, alone", func(t *testing.T) {
		c := setup(t)
		unchanged := nothingChanged(t, c)
		e := registerWithError(t, c, &corepb.ObjectRegistration{Size: 100, Bits: 10, Buckets: good.index})
		require.Equal(t, "bad_object", errReason(e))
		unchanged()
	})

	t.Run("an object with no path, among others of a route, is of another route", func(t *testing.T) {
		c := setup(t)
		regs := requests(routeEntries(route, good, good))
		regs[1] = &corepb.ObjectRegistration{Size: 100, Bits: 10, Buckets: good.index}
		unchanged := nothingChanged(t, c)
		e := registerWithError(t, c, regs...)
		require.Equal(t, "bad_batch", errReason(e))
		unchanged()
	})
}

func TestCore_RegisterObjects_RefusesARouteThatIsNotTheCores(t *testing.T) {
	low := newCoreWithBounds(t, lowHalfLo, lowHalfHi)
	high := newCoreWithBounds(t, highHalfLo, highHalfHi)
	routeHigh := routeIn(t, "h", highHalfLo, highHalfHi)
	routeLow := routeIn(t, "l", lowHalfLo, lowHalfHi)
	batchHigh := routeEntries(routeHigh, synthetic(10, 1), synthetic(10, 2), synthetic(10, 3))
	batchLow := routeEntries(routeLow, synthetic(10, 1), synthetic(10, 2), synthetic(10, 3))
	unchanged := nothingChanged(t, low)

	t.Run("the whole batch is refused and nothing is applied", func(t *testing.T) {
		e := registerWithError(t, low, requests(batchHigh)...)
		require.Equal(t, mrpc.InvalidRequest, e.Code)
		require.Equal(t, "range_mismatch", errReason(e))
		require.Contains(t, e.Message, batchHigh[0].path)
		unchanged()
		require.Zero(t, countRows(t, low))

		e = registerWithError(t, high, requests(batchLow)...)
		require.Equal(t, "range_mismatch", errReason(e))
		require.Zero(t, countRows(t, high))
	})

	t.Run("the core that owns the route takes the batch", func(t *testing.T) {
		registerBatchNew(t, high, 1, batchHigh...)
		registerBatchNew(t, low, 1, batchLow...)
		audit(t, low)
		audit(t, high)
		require.Equal(t, entryPaths(batchHigh), livePaths(t, high))
		require.Equal(t, entryPaths(batchLow), livePaths(t, low))
	})

	t.Run("a path of another shard is no duplicate, whatever the other shard holds", func(t *testing.T) {
		unchanged := nothingChanged(t, low)
		e := registerWithError(t, low, requests(batchHigh)...)
		require.Equal(t, "range_mismatch", errReason(e))
		unchanged()
		// a batch of its own route is a duplicate
		require.Equal(t, []bool{true, true, true}, registerBatch(t, low, 2, batchLow...))
	})

	t.Run("the range comes before what is wrong with an object", func(t *testing.T) {
		c := newCoreWithBounds(t, lowHalfLo, lowHalfHi)
		regs := requests(batchHigh)
		regs[1] = &corepb.ObjectRegistration{Path: batchHigh[1].path, Size: 1, Bits: 5}
		unchanged := nothingChanged(t, c)
		e := registerWithError(t, c, regs...)
		require.Equal(t, "range_mismatch", errReason(e))
		unchanged()
	})

	t.Run("the shape of the batch comes before the range", func(t *testing.T) {
		c := newCoreWithBounds(t, lowHalfLo, lowHalfHi)
		e := registerWithError(t, c, batchHigh[0].o.request(batchHigh[0].path), batchLow[0].o.request(batchLow[0].path))
		require.Equal(t, "bad_batch", errReason(e), "two routes are refused as that, whichever shard they are on")
		require.Zero(t, countRows(t, c))
	})

	t.Run("the bounds are inclusive and the key is the hash of the route", func(t *testing.T) {
		entries := routeEntries("edge", synthetic(10, 1), synthetic(10, 2), synthetic(10, 3))
		k := sharding.ByObject(entries[0].path)
		for _, e := range entries {
			require.Equal(t, k, sharding.ByObject(e.path), "the objects of a route have one key")
		}
		c := newCoreWithBounds(t, k, k)
		registerBatchNew(t, c, 1, entries...)
		audit(t, c)

		c = newCoreWithBounds(t, k+1, full)
		require.Equal(t, "range_mismatch", errReason(registerWithError(t, c, requests(entries)...)))
		require.Zero(t, countRows(t, c))
		if k > 0 {
			c = newCoreWithBounds(t, 0, k-1)
			require.Equal(t, "range_mismatch", errReason(registerWithError(t, c, requests(entries)...)))
			require.Zero(t, countRows(t, c))
		}
	})

	t.Run("the hash of the whole path is not the key", func(t *testing.T) {
		entries := routeEntries("edge", synthetic(10, 1), synthetic(10, 2))
		for _, e := range entries {
			whole := utils.GetShardKey([]byte(e.path))
			require.NotEqual(t, sharding.ByObject(e.path), whole)
			c := newCoreWithBounds(t, whole, whole)
			require.Equal(t, "range_mismatch", errReason(registerWithError(t, c, requests(entries)...)), "a core whose only key is the hash of %s does not own the route", e.path)
		}
	})
}

// A batch is of one route, and the core says so itself: the validating wrapper is in front of it only in the
// service, and a core that took any batch would put objects of two routes where a split could part them.
func TestCore_RegisterObjects_RefusesAnythingThatIsNotABatchOfOneRoute(t *testing.T) {
	good := synthetic(10, 1, 2)
	reg := func(paths ...string) []*corepb.ObjectRegistration {
		out := make([]*corepb.ObjectRegistration, len(paths))
		for i, p := range paths {
			out[i] = good.request(p)
		}
		return out
	}
	over := make([]*corepb.ObjectRegistration, corepb.MaxObjectsPerRegistration+1)
	for i := range over {
		over[i] = synthetic(10, uint32(i)).request(routePath("big", i))
	}

	for _, tc := range []struct {
		name string
		regs []*corepb.ObjectRegistration
	}{
		{"two routes", reg("staging/r/0.cpb", "staging/s/0.cpb")},
		{"two routes, the odd one last", reg("staging/r/0.cpb", "staging/r/1.cpb", "staging/s/2.cpb")},
		{"two routes, the odd one first", reg("staging/s/0.cpb", "staging/r/1.cpb", "staging/r/2.cpb")},
		{"routes that differ by a suffix", reg("staging/r/0.cpb", "staging/rr/1.cpb")},
		{"routes that differ by case", reg("staging/r/0.cpb", "staging/R/1.cpb")},
		{"the same file in other routes", reg("staging/r/0.cpb", "staging/s/0.cpb", "staging/t/0.cpb")},
		{"paths of two elements are their own routes", reg("staging/a", "staging/b")},
		{"paths of one element are their own routes", reg("a", "b")},
		{"a path of two elements among a route", reg("staging/r/0.cpb", "staging/r")},
		{"a path twice", reg("staging/r/0.cpb", "staging/r/1.cpb", "staging/r/0.cpb")},
		{"a path twice, next to itself", reg("staging/r/0.cpb", "staging/r/0.cpb")},
		{"a path of one element twice", reg("a", "a")},
		{"nothing", nil},
		{"too many", over},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCore(t)
			registerNew(t, c, "staging/there/0.cpb", 1, good)
			unchanged := nothingChanged(t, c)

			e := registerWithError(t, c, tc.regs...)
			require.Equal(t, mrpc.InvalidRequest, e.Code)
			require.Equal(t, "bad_batch", errReason(e))
			unchanged()

			// and the validator in front of it says no too
			v := coreapis.NewCowboyStagingServiceValidatingCore(c)
			r, err := v.RegisterObjects(&coreapis.RegisterObjectsRequest{Now: t0, Payload: &corepb.RegisterObjectsRequest{Objects: tc.regs}}, nil)
			require.NoError(t, err)
			require.NotNil(t, r.ApplicationError)
			require.Equal(t, mrpc.InvalidRequest, r.ApplicationError.Code)
			require.Equal(t, "", errReason(r.ApplicationError), "the wrapper's errors have no reason: they are not the core's")
			unchanged()
		})
	}

	t.Run("a batch of objects that are all registered is refused all the same", func(t *testing.T) {
		c := newCore(t)
		registerNew(t, c, "staging/r/0.cpb", 1, good)
		registerNew(t, c, "staging/s/0.cpb", 1, good)
		unchanged := nothingChanged(t, c)
		e := registerWithError(t, c, reg("staging/r/0.cpb", "staging/s/0.cpb")...)
		require.Equal(t, "bad_batch", errReason(e), "the objects are duplicates, and the batch is still not one")
		unchanged()
	})

	t.Run("a path of one element may be the route of the others", func(t *testing.T) {
		// "r" is its own route, and the second element of staging/r/0.cpb: the same route, so the same shard
		c := newCore(t)
		require.Equal(t, []bool{false, false}, registerBatch(t, c, 1, entry{"staging/r/0.cpb", good}, entry{"r", good}))
		require.Equal(t, sharding.ByObject("r"), sharding.ByObject("staging/r/0.cpb"))
		audit(t, c)
	})
}

func TestCore_RegisterObjects_TheBiggestBatch(t *testing.T) {
	objects := make([]obj, corepb.MaxObjectsPerRegistration+1)
	for i := range objects {
		objects[i] = synthetic(10, uint32(i), uint32(1023-i))
	}
	entries := routeEntries("big", objects...)
	biggest := entries[:corepb.MaxObjectsPerRegistration]

	t.Run("the most objects are registered, by the core and through the wrapper", func(t *testing.T) {
		for name, register := range map[string]func(c *Core) []bool{
			"core": func(c *Core) []bool { return registerBatch(t, c, 5, biggest...) },
			"wrapper": func(c *Core) []bool {
				v := coreapis.NewCowboyStagingServiceValidatingCore(c)
				r, err := v.RegisterObjects(&coreapis.RegisterObjectsRequest{Now: 5, Payload: &corepb.RegisterObjectsRequest{Objects: requests(biggest)}}, nil)
				require.NoError(t, err)
				require.Nil(t, r.ApplicationError, "%v", r.ApplicationError)
				return r.Payload.Duplicate
			},
		} {
			c := newCore(t)
			flags := register(c)
			require.Len(t, flags, corepb.MaxObjectsPerRegistration, name)
			require.NotContains(t, flags, true, name)
			require.Len(t, livePaths(t, c), corepb.MaxObjectsPerRegistration, name)
			require.Equal(t, map[string]int{"Objects": corepb.MaxObjectsPerRegistration, "Marks": corepb.MaxObjectsPerRegistration}, sectionEntries(t, c), name)
			audit(t, c)
			// and its retry is one flag for each
			flags = register(c)
			require.Len(t, flags, corepb.MaxObjectsPerRegistration, name)
			require.NotContains(t, flags, false, name)
		}
	})

	t.Run("one more is refused and nothing is applied", func(t *testing.T) {
		c := newCore(t)
		unchanged := nothingChanged(t, c)
		e := registerWithError(t, c, requests(entries)...)
		require.Equal(t, mrpc.InvalidRequest, e.Code)
		require.Equal(t, "bad_batch", errReason(e))
		unchanged()
		require.Zero(t, countRows(t, c))

		v := coreapis.NewCowboyStagingServiceValidatingCore(c)
		r, err := v.RegisterObjects(&coreapis.RegisterObjectsRequest{Now: 5, Payload: &corepb.RegisterObjectsRequest{Objects: requests(entries)}}, nil)
		require.NoError(t, err)
		require.NotNil(t, r.ApplicationError)
		require.Equal(t, mrpc.InvalidRequest, r.ApplicationError.Code)
		unchanged()
	})

	t.Run("a batch of the smallest size and the biggest next to it", func(t *testing.T) {
		c := newCore(t)
		require.Equal(t, []bool{false}, registerBatch(t, c, 5, entries[0]))
		require.Equal(t, append([]bool{true}, make([]bool, corepb.MaxObjectsPerRegistration-1)...), registerBatch(t, c, 6, biggest...))
		audit(t, c)
	})
}

// The same requests give the same answers and the same bytes on every replica, whatever the store they are on: the
// answers are a function of the requests and the state, and the clock of a request is its own.
func TestCore_RegisterObjects_IsDeterministic(t *testing.T) {
	good := synthetic(10, 1, 2)
	type request struct {
		at   int64
		regs []*corepb.ObjectRegistration
	}
	cut1 := routeEntries("cut-1", someObjects()...)
	cut2 := routeEntries("cut-2", synthetic(10, 7), synthetic(10, 8))
	cut4 := routeEntries("cut-4", good, good)
	nine := entry{routePath("cut-1", 9), good}
	cut3 := entry{routePath("cut-3", 0), good}
	refused := requests(cut4)
	refused[1] = &corepb.ObjectRegistration{Path: cut4[1].path, Size: 1, Bits: 5}
	requestsInOrder := []request{
		{100, requests(cut1)},
		{200, requests(cut1)}, // a retry
		{300, requests(cut2)},
		{400, refused},
		{500, requests([]entry{cut1[1], nine, cut1[0]})}, // two duplicates and a new object
		{600, requests([]entry{cut3})},
		{700, []*corepb.ObjectRegistration{cut1[0].o.request(cut1[0].path), cut2[0].o.request(cut2[0].path)}}, // two routes
		{800, nil},
		{900, requests(cut4)},
	}

	a, b := newCore(t), newCore(t)
	var copyOfA *Core
	for i, rq := range requestsInOrder {
		ra, errA := registerRequests(a, rq.at, rq.regs...)
		rb, errB := registerRequests(b, rq.at, rq.regs...)
		require.NoError(t, errA)
		require.NoError(t, errB)
		require.Equal(t, dump(ra.Payload, ra.ApplicationError), dump(rb.Payload, rb.ApplicationError), "request %d", i)
		require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, b), "request %d", i)
		if i == 3 { // a replica that was restored from a snapshot in the middle, on a store of its own
			copyOfA = newCore(t)
			snapshotInto(t, a, copyOfA)
		} else if copyOfA != nil {
			rc, err := registerRequests(copyOfA, rq.at, rq.regs...)
			require.NoError(t, err)
			require.Equal(t, dump(ra.Payload, ra.ApplicationError), dump(rc.Payload, rc.ApplicationError), "request %d on the restored replica", i)
			require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, copyOfA), "request %d on the restored replica", i)
		}
	}
	require.Equal(t, []string{
		"staging/cut-1/0.cpb", "staging/cut-1/1.cpb", "staging/cut-1/2.cpb", "staging/cut-1/3.cpb", "staging/cut-1/9.cpb",
		"staging/cut-2/0.cpb", "staging/cut-2/1.cpb", "staging/cut-3/0.cpb", "staging/cut-4/0.cpb", "staging/cut-4/1.cpb",
	}, livePaths(t, a))
	audit(t, a)
	audit(t, b)

	// the clock is the request's: nothing else tells the time to a core
	require.EqualValues(t, 100, objectRow(t, a, cut1[0].path).RegisteredAt)
	require.EqualValues(t, 300, objectRow(t, a, cut2[0].path).RegisteredAt)
	require.EqualValues(t, 500, objectRow(t, a, nine.path).RegisteredAt)
	require.EqualValues(t, 600, objectRow(t, a, cut3.path).RegisteredAt)
	require.EqualValues(t, 900, objectRow(t, a, cut4[0].path).RegisteredAt, "the refused request registered nothing, so the later one is the first")
}
