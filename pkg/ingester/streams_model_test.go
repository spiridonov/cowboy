package ingester

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

// trickyTenants are tenants that are prefixes of each other, empty, with a zero byte or past ASCII.
var trickyTenants = []string{"", "a", "ab", "b", "aa", "a\x00", "\x00", "abc", "é", "\xff", "a\xffb"}

// trickyIDs are IDs on the edges of their bytes, and one that spells a letter.
var trickyIDs = []uint64{0, 1, 2, 255, 256, 65535, 65536, 1 << 32, 1<<32 + 1, uint64('b') << 56, 1 << 63, math.MaxUint64 - 1, math.MaxUint64}

func TestStreamKeys(t *testing.T) {
	t.Run("the exact layout", func(t *testing.T) {
		require.Equal(t, []byte{0, 0, 0, 2, 'a', 'b', 1, 2, 3, 4, 5, 6, 7, 8}, streamKey("ab", 0x0102030405060708))
		require.Equal(t, []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 9}, streamKey("", 9))
		require.Equal(t,
			[]byte{0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0, 0, 0, 1, 'a', 0, 0, 0, 0, 0, 0, 0, 9},
			throughKey(0x1112131415161718, "a", 9))
		require.Equal(t, []byte{0, 0, 0, 3, 'x', 'y', 'z'}, tenantKey("xyz"))
	})

	t.Run("a key is split into what it was made of, whatever the tenant looks like", func(t *testing.T) {
		for _, tenant := range trickyTenants {
			for _, id := range trickyIDs {
				key := streamKey(tenant, id)
				require.Len(t, key, 4+len(tenant)+8)
				gotTenant, gotID, err := splitStreamKey(key)
				require.NoError(t, err)
				require.Equal(t, tenant, gotTenant)
				require.Equal(t, id, gotID)

				for _, through := range []uint64{0, 1, 256, 1 << 40, math.MaxUint64} {
					key := throughKey(through, tenant, id)
					require.Len(t, key, 8+4+len(tenant)+8)
					gotThrough, gotTenant, gotID, err := splitThroughKey(key)
					require.NoError(t, err)
					require.Equal(t, [3]any{through, tenant, id}, [3]any{gotThrough, gotTenant, gotID})
				}
			}
		}
		tenant, rest, err := splitTenantKey(append(tenantKey("ab"), 7, 8, 9))
		require.NoError(t, err)
		require.Equal(t, "ab", tenant)
		require.Equal(t, []byte{7, 8, 9}, rest, "what follows the tenant is handed back")
		tenant, rest, err = splitTenantKey(tenantKey(""))
		require.NoError(t, err)
		require.Empty(t, tenant)
		require.Empty(t, rest)
	})

	t.Run("two streams have two keys, and no key is the prefix of another", func(t *testing.T) {
		seen := map[string]string{}
		for _, tenant := range trickyTenants {
			for _, id := range trickyIDs {
				k := string(streamKey(tenant, id))
				name := fmt.Sprintf("%q/%d", tenant, id)
				require.NotContains(t, seen, k, "%s and %s have one key", name, seen[k])
				seen[k] = name
				for other := range seen {
					if other != k {
						require.False(t, bytes.HasPrefix([]byte(other), []byte(k)), "the key of %s is the prefix of that of %s", name, seen[other])
					}
				}
			}
		}
	})

	t.Run("keys that are bad are refused, not read", func(t *testing.T) {
		good := streamKey("ab", 5)
		for name, key := range map[string][]byte{
			"nothing":                     nil,
			"a short length":              {0, 0, 1},
			"a tenant longer than data":   {0, 0, 0, 9, 'a', 'b'},
			"a tenant and no ID":          tenantKey("ab"),
			"seven bytes of ID":           good[:len(good)-1],
			"nine bytes of ID":            append(append([]byte(nil), good...), 0),
			"a huge length":               {0xff, 0xff, 0xff, 0xff, 'a', 0, 0, 0, 0, 0, 0, 0, 0},
			"the ID is in the length":     {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
			"a tenant that eats the ID":   {0, 0, 0, 12, 'a', 'b', 0, 0, 0, 0, 0, 0, 0, 0},
			"a tenant that leaves 7":      {0, 0, 0, 1, 'a', 0, 0, 0, 0, 0, 0, 0},
			"a tenant that leaves 9":      {0, 0, 0, 1, 'a', 0, 0, 0, 0, 0, 0, 0, 0, 0},
			"one byte, then a tenant":     {1, 0, 0, 0, 'a'},
			"all the bytes the same":      bytes.Repeat([]byte{0xff}, 20),
			"a zero length and 7 bytes":   {0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7},
			"a zero length and 9 bytes":   {0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9},
			"a length of three, two left": {0, 0, 0, 3, 'a', 'b'},
		} {
			_, _, err := splitStreamKey(key)
			require.Error(t, err, name)
		}
		for name, key := range map[string][]byte{
			"nothing":                     nil,
			"seven bytes":                 {1, 2, 3, 4, 5, 6, 7},
			"a number only":               {1, 2, 3, 4, 5, 6, 7, 8},
			"a number and a tenant":       append([]byte{1, 2, 3, 4, 5, 6, 7, 8}, tenantKey("a")...),
			"a number and a short tenant": {1, 2, 3, 4, 5, 6, 7, 8, 0, 0},
		} {
			_, _, _, err := splitThroughKey(key)
			require.Error(t, err, name)
		}
	})

	t.Run("the keys of the table sort by the length of the tenant, then the tenant, then the ID: a tenant is together", func(t *testing.T) {
		var rows []streamRow
		for _, tenant := range trickyTenants {
			for _, id := range trickyIDs {
				rows = append(rows, streamRow{tenant, id, 1})
			}
		}
		rnd := rand.New(rand.NewSource(3))
		rnd.Shuffle(len(rows), func(i, j int) { rows[i], rows[j] = rows[j], rows[i] })
		sort.Slice(rows, func(i, j int) bool {
			return bytes.Compare(streamKey(rows[i].Tenant, rows[i].ID), streamKey(rows[j].Tenant, rows[j].ID)) < 0
		})
		require.Equal(t, byKey(rows), rows)

		// "a" is all before "ab", and "ab" all before "abc", whichever IDs they have: the IDs of "a" run up to the
		// largest while "ab" has the smallest
		last := map[string]int{}
		first := map[string]int{}
		for i, r := range rows {
			if _, ok := first[r.Tenant]; !ok {
				first[r.Tenant] = i
			}
			last[r.Tenant] = i
		}
		for _, tenant := range trickyTenants {
			require.Equal(t, len(trickyIDs), last[tenant]-first[tenant]+1, "the rows of %q are together", tenant)
		}
		require.Less(t, last["a"], first["ab"])
		require.Less(t, last["ab"], first["abc"])
		require.Less(t, last["b"], first["aa"], "the longer tenant comes after, not the one that is smaller as a string")
	})

	t.Run("the keys of the index sort by the number, as a number, then as the table does", func(t *testing.T) {
		numbers := []uint64{0, 1, 2, 255, 256, 257, 65535, 65536, 1 << 32, 1 << 56, 1<<56 + 1, 1 << 63, math.MaxUint64}
		var rows []streamRow
		for _, n := range numbers {
			for _, tenant := range []string{"a", "ab", "b"} {
				for _, id := range []uint64{0, 255, 256, math.MaxUint64} {
					rows = append(rows, streamRow{tenant, id, n})
				}
			}
		}
		rnd := rand.New(rand.NewSource(5))
		rnd.Shuffle(len(rows), func(i, j int) { rows[i], rows[j] = rows[j], rows[i] })
		sort.Slice(rows, func(i, j int) bool {
			return bytes.Compare(throughKey(rows[i].Through, rows[i].Tenant, rows[i].ID), throughKey(rows[j].Through, rows[j].Tenant, rows[j].ID)) < 0
		})
		require.Equal(t, byThroughKey(rows), rows)
		for i := 1; i < len(rows); i++ {
			require.LessOrEqual(t, rows[i-1].Through, rows[i].Through, "numeric order of the numbers")
		}

		// the IDs, and the numbers, go up with their keys: the key of a larger one is a larger key
		for i := 1; i < len(trickyIDs); i++ {
			require.Equal(t, -1, bytes.Compare(streamKey("a", trickyIDs[i-1]), streamKey("a", trickyIDs[i])), "ID %d", trickyIDs[i])
			require.Equal(t, -1, bytes.Compare(throughKey(trickyIDs[i-1], "a", 0), throughKey(trickyIDs[i], "a", 0)), "number %d", trickyIDs[i])
		}
	})
}

// streamModel is what a test needs of the slices to know the finalized prefix, worked out from outside the core: from the slices
// that were adopted and finalized, and not from the tables.
type streamModel struct {
	last      uint64
	finalized []bool // finalized[i] is slice i+1
}

type modelStream struct {
	tenant string
	id     uint64
}

func (m *streamModel) prefix() uint64 {
	for i, done := range m.finalized {
		if !done {
			return uint64(i)
		}
	}
	return m.last
}

// modelStats counts what the model test did, to see that it did enough.
type modelStats struct {
	adopts, advances, rejected, moved, ignoredLow, ignoredStored, twice int
	deleted, finalizes, noopFinalizes, reads, restores, purges          int
}

func (s *modelStats) add(o modelStats) {
	s.adopts += o.adopts
	s.advances += o.advances
	s.rejected += o.rejected
	s.moved += o.moved
	s.ignoredLow += o.ignoredLow
	s.ignoredStored += o.ignoredStored
	s.twice += o.twice
	s.deleted += o.deleted
	s.finalizes += o.finalizes
	s.noopFinalizes += o.noopFinalizes
	s.reads += o.reads
	s.restores += o.restores
	s.purges += o.purges
}

// Random operations on a core, and on a model of what they must do. After every one the rows of the core are those
// of the model, in the order of the keys, in both tables, and the audit holds. Now and then the core is replaced by a restore
// of a snapshot of itself, and has to behave as it did.
func TestCore_StreamProgressMatchesAModel(t *testing.T) {
	var total modelStats
	for seed := int64(1); seed <= 24; seed++ {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			total.add(runStreamModel(t, seed))
		})
	}
	t.Logf("what the seeds did: %+v", total)
	require.Positive(t, total.adopts)
	require.Positive(t, total.advances, "requests that were applied")
	require.Positive(t, total.rejected, "requests that were rejected for a number that is not a slice")
	require.Positive(t, total.moved, "rows that moved")
	require.Positive(t, total.ignoredLow, "entries that were ignored because the prefix had reached them")
	require.Positive(t, total.ignoredStored, "entries that were ignored because the row was as far or further")
	require.Positive(t, total.deleted, "rows that a finalize deleted")
	require.Positive(t, total.finalizes)
	require.Positive(t, total.noopFinalizes, "finalizes that finalized nothing")
	require.Positive(t, total.reads)
	require.Positive(t, total.restores)
	require.Positive(t, total.purges)
	require.Positive(t, total.twice, "streams that were named twice in a request")
}

func runStreamModel(t *testing.T, seed int64) (stats modelStats) {
	rnd := rand.New(rand.NewSource(seed))
	c := newCore(t)
	m := &streamModel{}
	stored := map[modelStream]uint64{}
	covered := map[modelStream]uint64{}
	now := int64(1000)
	tenants := trickyTenants[1:] // not the empty one: it is no tenant
	ids := trickyIDs[:6]
	pick := func() modelStream { return modelStream{tenants[rnd.Intn(len(tenants))], ids[rnd.Intn(len(ids))]} }

	check := func(step int, what string) {
		t.Helper()
		var want []streamRow
		for k, n := range stored {
			want = append(want, streamRow{k.tenant, k.id, n})
		}
		require.Equal(t, byKey(want), streamRows(t, c), "seed %d, step %d, after %s: the rows", seed, step, what)
		require.Equal(t, byThroughKey(want), throughIndex(t, c), "seed %d, step %d, after %s: the index", seed, step, what)
		audit(t, c)

		// the read says the rows and the prefix of one state; what a stream is covered through, the larger of the two, never goes back
		var refs []*corepb.TenantStream
		var keys []modelStream
		for _, tenant := range tenants {
			for _, id := range ids {
				refs = append(refs, tenantStream(tenant, id))
				keys = append(keys, modelStream{tenant, id})
			}
		}
		r, err := c.GetStreamProgress(&coreapis.GetStreamProgressRequest{Payload: &corepb.GetStreamProgressRequest{Streams: refs}}, nil)
		require.NoError(t, err)
		require.EqualValues(t, m.prefix(), r.Payload.Finalized, "seed %d, step %d, after %s: the prefix", seed, step, what)
		for i, k := range keys {
			require.Equal(t, stored[k], r.Payload.Through[i], "seed %d, step %d, after %s: %v", seed, step, what, k)
			now := max(r.Payload.Through[i], r.Payload.Finalized)
			require.GreaterOrEqual(t, now, covered[k], "seed %d, step %d, after %s: %v is covered as far as it was", seed, step, what, k)
			covered[k] = now
		}
	}

	for step := 0; step < 70; step++ {
		now += int64(1 + rnd.Intn(5))
		switch kind := rnd.Intn(12); kind {
		case 0, 1, 2: // adopt a slice or two
			for i := 0; i < 1+rnd.Intn(2); i++ {
				addSlice(t, c, now)
				m.last++
				m.finalized = append(m.finalized, false)
				stats.adopts++
			}
			check(step, "an adoption")

		case 3, 4, 5, 6, 7: // advance some streams, now and then with a number that is not a slice
			var entries []*corepb.StreamThrough
			bad := false
			largest := map[modelStream]uint64{}
			var order []modelStream
			for i := 0; i < 1+rnd.Intn(5); i++ {
				k := pick()
				// mostly a slice above the prefix, some below it or at it, now and then none, or one that is not adopted
				n := uint64(0)
				switch r := rnd.Intn(16); {
				case r == 0:
					n = 0
				case r == 1:
					n = m.last + 1 + uint64(rnd.Intn(3))
				case r < 5 && m.last > 0:
					n = 1 + uint64(rnd.Intn(int(m.last)))
				case m.last > m.prefix():
					n = m.prefix() + 1 + uint64(rnd.Intn(int(m.last-m.prefix())))
				default:
					n = m.last
				}
				if rnd.Intn(5) == 0 && len(entries) > 0 {
					prev := entries[rnd.Intn(len(entries))] // the same stream again
					k = modelStream{prev.Tenant, prev.Id}
				}
				entries = append(entries, thru(k.tenant, k.id, n))
				if n == 0 || n > m.last {
					bad = true
				}
				if held, again := largest[k]; again {
					stats.twice++
					largest[k] = max(held, n)
				} else {
					largest[k] = n
					order = append(order, k)
				}
			}
			r := advanceAt(t, c, now, entries...)
			if bad {
				stats.rejected++
				require.NotNil(t, r.ApplicationError, "seed %d, step %d: a number that is not a slice", seed, step)
				require.Equal(t, "bad_through", errReason(r.ApplicationError))
				check(step, "a rejected advance")
				continue
			}
			stats.advances++
			require.Nil(t, r.ApplicationError, "seed %d, step %d", seed, step)
			moved := int32(0)
			for _, k := range order {
				n := largest[k]
				switch {
				case n <= m.prefix():
					stats.ignoredLow++
				case n <= stored[k]:
					stats.ignoredStored++
				default:
					stored[k] = n
					moved++
				}
			}
			stats.moved += int(moved)
			require.Equal(t, moved, r.Payload.Advanced, "seed %d, step %d: the rows that moved", seed, step)
			check(step, "an advance")

		case 8, 9: // finalize through some number, a repeat of one that was done, or one above every slice
			seq := m.prefix() + uint64(rnd.Intn(4)) // a little past the prefix
			switch rnd.Intn(8) {
			case 0:
				seq = math.MaxUint64
			case 1:
				seq = 0
			}
			wantFinalized := int32(0)
			for i := range m.finalized {
				if uint64(i+1) <= seq && !m.finalized[i] {
					m.finalized[i] = true
					wantFinalized++
				}
			}
			if wantFinalized == 0 {
				stats.noopFinalizes++
			}
			stats.finalizes++
			require.Equal(t, wantFinalized, finalizeThrough(t, c, now, seq), "seed %d, step %d: finalized through %d", seed, step, seq)
			for k, n := range stored {
				if n <= m.prefix() {
					delete(stored, k)
					stats.deleted++
				}
			}
			check(step, fmt.Sprint("a finalize through ", seq))

		case 10: // purge the finalized slices, which changes no row
			if runGC(t, c, now, 0).PurgedSlices > 0 {
				stats.purges++
			}
			check(step, "a purge")

		case 11: // read some streams, or replace the core by a restore of itself
			if rnd.Intn(3) == 0 {
				restored := newCore(t)
				snapshotInto(t, c, restored)
				c = restored
				stats.restores++
				check(step, "a restore")
				continue
			}
			var refs []*corepb.TenantStream
			var want []uint64
			for i := 0; i < 1+rnd.Intn(6); i++ {
				k := pick()
				refs = append(refs, tenantStream(k.tenant, k.id))
				want = append(want, stored[k])
			}
			require.Equal(t, want, throughOf(t, c, refs...), "seed %d, step %d: the numbers of the streams, in the order asked", seed, step)
			stats.reads++
		}
	}
	return stats
}
