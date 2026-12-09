package sharding

import (
	"fmt"
	"strings"
	"testing"

	"github.com/evrblk/monstera/cluster"
	"github.com/evrblk/monstera/utils"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/ids"
)

// Golden values: what once was assigned a shard key must always keep that shard key.
// If a test here fails, a routing function changed and existing data would be misrouted.
func TestGolden(t *testing.T) {
	id := ids.Hash(`{app="a", job="b"}`)
	require.Equal(t, uint32(0xdee91dd3), uint32(ByStream("tenant-a", id, 32))) // low 32 bits of the ID
	require.Equal(t, uint32(0x80e91dd3), uint32(ByStream("tenant-a", id, 25))) // tenant base 0x80000000 | low 25 bits
	require.Equal(t, uint32(0x80a707af), ByTenant("tenant-a"))                 // sha256("tenant-a")[:4]
	require.Equal(t, uint32(0xe193653f), uint32(ByUnit("tenant-a", 1234, 0)))  // sha256("tenant-a" | 1234 | 0)[:4]
}

func TestByStreamSpread(t *testing.T) {
	id := ids.Hash(`{a="b"}`)
	// the whole keyspace: the key is the low 32 bits of the ID, whatever the tenant
	require.Equal(t, ByStream("t1", id, 32), ByStream("t2", id, 32))
	// a narrower slice stays inside the tenant's aligned range
	for _, bits := range []int{25, 28} {
		k := uint32(ByStream("tenant-a", id, bits))
		mask := uint32(1)<<uint(bits) - 1
		require.Equal(t, ByTenant("tenant-a")&^mask, k&^mask)
		require.Equal(t, uint32(id)&mask, k&mask)
	}
	// widening keeps the key inside the wider slice, and the slices are nested
	narrow := uint32(ByStream("tenant-a", id, 25))
	wide := uint32(ByStream("tenant-a", id, 28))
	require.Equal(t, narrow&^(1<<28-1), wide&^(1<<28-1))
}

func TestBucketAndKeyBucket(t *testing.T) {
	require.Equal(t, 0, Bucket(ids.StreamID(0xffff_ffff_ffff_ffff), 1))
	require.Equal(t, 1, Bucket(ids.StreamID(0x8000_0000_0000_0000), 2))
	require.Equal(t, 3, Bucket(ids.StreamID(0xc000_0000_0000_0000), 4))
	require.EqualValues(t, 4095, KeyBucket(0xffffffff, 12))
	require.EqualValues(t, 0, KeyBucket(0x000fffff, 12))
	require.EqualValues(t, 1, KeyBucket(0x00100000, 12))
	require.EqualValues(t, 1023, KeyBucket(0xffffffff, 10))
	require.EqualValues(t, 0, KeyBucket(0x003fffff, 10))
	require.EqualValues(t, 1, KeyBucket(0x00400000, 10))
	require.EqualValues(t, 65535, KeyBucket(0xffffffff, 16))
	require.NotEqual(t, ByUnit("a", 1, 0), ByUnit("a", 2, 0))
	require.NotEqual(t, ByUnit("a", 1, 0), ByUnit("a", 1, 1))
	require.Equal(t, ByUnit("a", 1, 0), ByUnit("a", 1, 0))
}

// A bucket is a prefix of the key, so the buckets of more bits refine the buckets of fewer exactly (DESIGN.md 4.4).
func TestKeyBucketsRefine(t *testing.T) {
	for _, k := range []uint32{0, 1, 0x003fffff, 0x00400000, 0x7fffffff, 0x80000000, 0xdeadbeef, 0xffffffff} {
		for bits := MinKeyBucketBits; bits < MaxKeyBucketBits; bits++ {
			for more := bits + 1; more <= MaxKeyBucketBits; more++ {
				require.EqualValues(t, KeyBucket(cluster.ShardKey(k), bits), KeyBucket(cluster.ShardKey(k), more)>>uint(more-bits), "%#x, %d and %d bits", k, bits, more)
			}
		}
	}
}

func TestBucketKeys(t *testing.T) {
	for _, bits := range []int{6, 10, 12, 16} {
		for _, k := range []uint32{0, 1, 0x00400000, 0x7fffffff, 0xdeadbeef, 0xffffffff} {
			b := KeyBucket(cluster.ShardKey(k), bits)
			lo, hi := BucketKeys(b, bits)
			require.LessOrEqual(t, lo, k)
			require.GreaterOrEqual(t, hi, k)
			require.EqualValues(t, b, KeyBucket(cluster.ShardKey(lo), bits))
			require.EqualValues(t, b, KeyBucket(cluster.ShardKey(hi), bits))
			require.EqualValues(t, uint32(1)<<uint(32-bits)-1, hi-lo)
		}
	}
	lo, hi := BucketKeys(1, 10)
	require.EqualValues(t, 0x00400000, lo)
	require.EqualValues(t, 0x007fffff, hi)
	lo, hi = BucketKeys(1023, 10)
	require.EqualValues(t, 0xffc00000, lo)
	require.EqualValues(t, 0xffffffff, hi)
}

func TestValidKeyBucketBits(t *testing.T) {
	require.False(t, ValidKeyBucketBits(5))
	require.True(t, ValidKeyBucketBits(6))
	require.True(t, ValidKeyBucketBits(DefaultKeyBucketBits))
	require.True(t, ValidKeyBucketBits(16))
	require.False(t, ValidKeyBucketBits(17))
	// the pending index is by the top PendingBlockBits bits, which every object's buckets are at least as fine as
	require.LessOrEqual(t, PendingBlockBits, MinKeyBucketBits)
}

func TestPendingBlock(t *testing.T) {
	require.EqualValues(t, 0, PendingBlock(0))
	require.EqualValues(t, 0, PendingBlock(0x03ffffff))
	require.EqualValues(t, 1, PendingBlock(0x04000000))
	require.EqualValues(t, 63, PendingBlock(0xffffffff))
}

// RouteOf is the second element of a path that has at least three, and the whole path for any other.
func TestRouteOf(t *testing.T) {
	for _, tc := range []struct {
		name, path, route string
	}{
		{"the normal form", "staging/r1/0.cpb", "r1"},
		{"a route with dashes and digits", "staging/20261130T120000-0007-3/2.cpb", "20261130T120000-0007-3"},
		{"more than three elements, still the second", "staging/2026/11/30/x.cpb", "2026"},
		{"exactly three elements", "a/b/c", "b"},
		{"exactly two elements: the whole path", "staging/a", "staging/a"},
		{"one element: the whole path", "staging", "staging"},
		{"an empty path is its own route", "", ""},
		{"a trailing slash after the route: three elements", "staging/r/", "r"},
		{"a trailing slash on two elements: the whole path", "staging/", "staging/"},
		{"a slash alone: two empty elements, the whole path", "/", "/"},
		{"an empty second element", "staging//x.cpb", ""},
		{"only empty elements", "//", ""},
		{"an empty first element", "/a/b", "a"},
		{"an empty second and an empty last", "a//", ""},
		{"the route is not trimmed", "staging/ r /x", " r "},
		{"a route with a dot and a colon", "staging/a.b:c/1.cpb", "a.b:c"},
		{"multi-byte characters in the route", "staging/ключ-é/1.cpb", "ключ-é"},
		{"a NUL in the path", "a\x00/b\x00/c", "b\x00"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.route, RouteOf(tc.path))
		})
	}
}

// The shard of an object is the hash of its route: it is part of the data layout, so it is pinned. The
// expected values are the first four bytes of the SHA-256 of the route, worked out outside the code
// (printf '%s' route | shasum -a 256).
func TestByObjectIsPinned(t *testing.T) {
	for path, want := range map[string]uint32{
		// a path of fewer than three elements is its own route
		"":          3820012610, // e3b0c442, the hash of ""
		"staging/a": 1643403409, // 61f45891, the hash of "staging/a"
		"staging":   3910772563, // e919a753, the hash of "staging"
		// the route of any other is its second element, whatever the rest of the path
		"staging/2026/11/30/x.cpb":             361378362,  // 158a323a, the hash of "2026"
		"staging/r1/0.cpb":                     2197023174, // 82f3e9c6, the hash of "r1"
		"staging/r1/7.cpb":                     2197023174,
		"elsewhere/r1/deeper/than/that":        2197023174,
		"staging/r1/":                          2197023174,
		"staging/20261130T120000-0007-3/2.cpb": 228747522,  // 0da26902, the hash of "20261130T120000-0007-3"
		"a/b/c":                                1042540566, // 3e23e816, the hash of "b"
		"staging//x.cpb":                       3820012610, // the empty route hashes as the empty path does
	} {
		require.EqualValues(t, want, ByObject(path), path)
	}
}

// Objects with the same route have the same key, whatever the rest of the path; and the key is the hash of the
// route alone.
func TestByObjectIsTheKeyOfTheRoute(t *testing.T) {
	route := "20261130T120000-0007-3"
	want := ByObject("staging/" + route + "/0.cpb")
	for _, path := range []string{
		"staging/" + route + "/0.cpb",
		"staging/" + route + "/1.cpb",
		"staging/" + route + "/63.cpb",
		"staging/" + route + "/",
		"staging/" + route + "/a/b/c/d.cpb",
		"other/" + route + "/0.cpb",
		"/" + route + "/",
		"x/" + route + "/staging/" + route,
		"staging/" + route + "/" + strings.Repeat("p", 900),
	} {
		require.Equal(t, want, ByObject(path), path)
		require.Equal(t, route, RouteOf(path), path)
	}
	// a route that is a path of fewer than three elements is hashed as it is
	require.Equal(t, ByObject(route), ByObject("x/"+route+"/y"))
	require.Equal(t, utils.GetShardKey([]byte(route)), want)
	// another route is another key (sha-256 does not collide on these)
	require.NotEqual(t, want, ByObject("staging/20261130T120000-0007-4/0.cpb"))
	require.NotEqual(t, want, ByObject("staging/"+route+"-/0.cpb"))
	require.NotEqual(t, ByObject("staging/a/0.cpb"), ByObject("staging/b/0.cpb"))
	// the whole path no longer counts when there is a route: the keys of the objects of one cut do not spread
	require.NotEqual(t, ByObject("staging/"+route+"/0.cpb"), utils.GetShardKey([]byte("staging/"+route+"/0.cpb")))
}

// Routes spread over a power-of-two number of shards about evenly: the Distributor makes one route for each
// cut, so the cuts must spread over the shards.
func TestByObjectSpreadsRoutesOverShards(t *testing.T) {
	const routes = 8192
	for _, shards := range []int{2, 4, 8, 16} {
		bits := 0
		for 1<<uint(bits) < shards {
			bits++
		}
		counts := make([]int, shards)
		for i := 0; i < routes; i++ {
			// the shape of a real route: the ID of a Distributor, the time and a sequence number of the cut
			path := fmt.Sprintf("staging/d%d-20261130T1200%02d.%03d-%d/0.cpb", i%7, i%60, i%1000, i)
			k := uint32(ByObject(path))
			counts[k>>(32-uint(bits))]++
		}
		mean := routes / shards
		for shard, n := range counts {
			require.Greater(t, n, mean*8/10, "%d shards: shard %d has %d of %d routes", shards, shard, n, routes)
			require.Less(t, n, mean*12/10, "%d shards: shard %d has %d of %d routes", shards, shard, n, routes)
		}
	}
}
