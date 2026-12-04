package idservice

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
)

// Run the same random operations on a core and on a restored copy of it. Responses must
// be identical: no hidden nondeterminism, and restore rebuilds every index, among them the
// one of the active streams. The operations include the eviction with both of its windows,
// so streams go inactive, come back by resolve and by touch, are refused at the limit and
// are evicted while inactive. Some seeds force collisions (everything hashes into one, two
// or three homes).
func TestCore_ReplayEquivalenceAfterRestore(t *testing.T) {
	tally := map[string]int{}
	// homes: 0 is the real hash, k > 0 forces k homes (long chains). limit: 0 is none; with
	// forced homes a tenant never has more than 8 streams, so a limit above 8 only ever meets
	// collisions and one below only ever meets the limit.
	for i, tc := range []struct {
		homes int
		limit int
	}{
		{0, 10}, {0, 6}, {1, 10}, {1, 6},
		{2, 10}, {2, 0}, {3, 6}, {3, 10},
		{1, 0}, {2, 6}, {3, 0}, {0, 6},
		{1, 10}, {2, 10}, {3, 0}, {0, 0},
		// tight limits, so that inactive streams meet them
		{0, 3}, {0, 4}, {2, 3}, {0, 3}, {0, 3}, {3, 4},
	} {
		seed := int64(i + 1)
		t.Run(fmt.Sprintf("seed %d homes %d limit %d", seed, tc.homes, tc.limit), func(t *testing.T) {
			replayEquivalence(t, seed, tc.homes, tc.limit, tally)
		})
	}
	t.Logf("outcomes: %v", tally)
	// the random operations reach every outcome, or the test proves less than it seems to
	for _, outcome := range []string{"created", "exists", "limit", "collision", "invalid", "unknown",
		"touched", "touch unknown", "evicted", "evict more", "displaced created", "displaced exists", "evicted a displaced stream",
		"demoted", "demote more", "reactivated by resolve", "limit on inactive", "unknown for inactive", "touch reactivated",
		"touch inactive at limit", "evicted an inactive stream", "displaced demoted", "restored with inactive streams"} {
		require.Positive(t, tally[outcome], outcome)
	}
}

// forcedHash maps every label set into k homes that differ in bits 32 to 34, so the chains
// of the homes are the same eight slots. k = 0 is the real hash.
func forcedHash(k int) func(string) uint64 {
	if k == 0 {
		return func(l string) uint64 { return uint64(ids.Hash(l)) }
	}
	return func(l string) uint64 { return chainHome ^ (uint64(ids.Hash(l))%uint64(k))<<32 }
}

var statusNames = map[corepb.StreamStatus]string{
	created:   "created",
	exists:    "exists",
	limited:   "limit",
	collision: "collision",
	invalid:   "invalid",
	unknown:   "unknown",
}

type knownStream struct {
	tenant string
	id     uint64
}

func replayEquivalence(t *testing.T, seed int64, homes int, limit int, tally map[string]int) {
	rnd := rand.New(rand.NewSource(seed))
	cfg := Config{MaxStreamsPerTenant: limit}
	a := newCoreOn(t, newStore(t), replicaPrefix, 0, full, cfg)
	a.hash = forcedHash(homes)

	clock := t0
	tenants := []string{"t1", "t2"}
	var pool []string
	for n := 0; n < 14; n++ {
		pool = append(pool, lab(n))
	}
	pool = append(pool, "garbage")

	var known []knownStream
	isKnown := map[knownStream]bool{} // membership only, never iterated
	// the operations, with the weight they get
	kinds := []string{"resolve", "resolve", "resolve", "resolve", "touch", "touch", "evict", "evict", "evict", "lookup"}

	step := 0
	op := func(cores ...*Core) {
		step++
		// every random choice is made once per operation, before any core runs it
		clock += int64(rnd.Intn(30)) * sec
		kind := kinds[rnd.Intn(len(kinds))]
		tenant := tenants[rnd.Intn(len(tenants))]
		var labels []string
		for n := 1 + rnd.Intn(4); n > 0; n-- {
			labels = append(labels, pool[rnd.Intn(len(pool))])
		}
		type touchPick struct {
			index   int
			skew    int64
			unknown bool
			random  uint64
		}
		var picks []touchPick
		for n := 1 + rnd.Intn(4); n > 0; n-- {
			picks = append(picks, touchPick{rnd.Intn(1 << 20), int64(rnd.Intn(240)-120) * sec, rnd.Intn(6) == 0, rnd.Uint64()})
		}
		after := time.Duration(5+rnd.Intn(120)) * time.Second
		// the active window is usually shorter than the eviction window, sometimes longer
		// (nothing is demoted then) and sometimes zero (no demotion at all)
		activeAfter := time.Duration(1+rnd.Intn(60)) * time.Second
		if rnd.Intn(5) == 0 {
			activeAfter = 0
		}
		evictLimit := int32(rnd.Intn(4)) // 0 is the default

		var outs []string
		var created []knownStream
		for ci, c := range cores {
			var out string
			switch kind {
			case "resolve":
				wasInactive := inactiveLabels(t, c, tenant, labels)
				r, err := c.ResolveStreams(&coreapis.ResolveStreamsRequest{Now: clock, Payload: &corepb.ResolveStreamsRequest{Tenant: tenant, Streams: regs(labels...)}}, nil)
				require.NoError(t, err)
				out = dump(r.Payload) + fmt.Sprint(r.ApplicationError)
				if ci == 0 {
					named := map[string]bool{} // membership only, never iterated
					for i, res := range r.Payload.Results {
						tally[statusNames[res.Status]]++
						// the first time a request names a stream is the one that finds it as it was
						if wasInactive[i] && !named[labels[i]] {
							switch res.Status {
							case exists:
								tally["reactivated by resolve"]++
							case limited:
								tally["limit on inactive"]++
							}
						}
						named[labels[i]] = true
						if res.Status == corepb.StreamStatus_STREAM_STATUS_CREATED || res.Status == corepb.StreamStatus_STREAM_STATUS_EXISTS {
							created = append(created, knownStream{tenant, res.Id})
							if res.Id != a.hash(labels[i]) {
								tally["displaced "+statusNames[res.Status]]++
							}
						}
					}
				}
			case "touch":
				if len(known) == 0 {
					break
				}
				var streams []*corepb.TouchedStream
				for _, p := range picks {
					k := known[p.index%len(known)]
					id := k.id
					if p.unknown {
						id = p.random
					}
					streams = append(streams, &corepb.TouchedStream{Tenant: k.tenant, Id: id, LastSeen: clock + p.skew})
				}
				var wasInactive []bool
				for _, ts := range streams {
					s := row(t, c, ts.Tenant, ts.Id)
					wasInactive = append(wasInactive, s != nil && s.Inactive)
				}
				r, err := c.TouchStreams(&coreapis.TouchStreamsRequest{Now: clock, Payload: &corepb.TouchStreamsRequest{Streams: streams}}, nil)
				require.NoError(t, err)
				out = dump(r.Payload) + fmt.Sprint(r.ApplicationError)
				if ci == 0 {
					for i, known := range r.Payload.Known {
						switch {
						case known && wasInactive[i]:
							tally["touch reactivated"]++
						case known:
							tally["touched"]++
						case wasInactive[i]:
							tally["touch inactive at limit"]++
						default:
							tally["touch unknown"]++
						}
					}
				}
			case "evict":
				displacedBefore := displacedCount(t, c, "t1") + displacedCount(t, c, "t2")
				inactiveBefore := inactiveRows(t, c)
				r, err := c.EvictStreams(&coreapis.EvictStreamsRequest{Now: clock, Payload: &corepb.EvictStreamsRequest{
					EvictAfterNanos: int64(after), ActiveAfterNanos: int64(activeAfter), Limit: evictLimit,
				}}, nil)
				require.NoError(t, err)
				out = dump(r.Payload) + fmt.Sprint(r.ApplicationError)
				if ci == 0 {
					if r.Payload.Evicted > 0 {
						tally["evicted"]++
					}
					if r.Payload.More {
						tally["evict more"]++
					}
					if r.Payload.Demoted > 0 {
						tally["demoted"]++
						if r.Payload.More {
							tally["demote more"]++
						}
					}
					if activeAfter == 0 {
						require.Zero(t, r.Payload.Demoted, "no active window, no demotion")
					}
					// the inactive streams went up by the demoted ones and down by the evicted inactive ones
					if inactiveBefore+int(r.Payload.Demoted) > inactiveRows(t, c) {
						tally["evicted an inactive stream"]++
					}
					displacedAfter := displacedCount(t, c, "t1") + displacedCount(t, c, "t2")
					if displacedAfter < displacedBefore {
						tally["evicted a displaced stream"]++
					}
					if r.Payload.Demoted > 0 && displacedAfter > 0 {
						tally["displaced demoted"]++
					}
				}
			case "lookup":
				wasInactive := inactiveLabels(t, c, tenant, labels)
				r, err := c.LookupStreams(&coreapis.LookupStreamsRequest{Payload: &corepb.LookupStreamsRequest{Tenant: tenant, Streams: regs(labels...)}}, nil)
				require.NoError(t, err)
				out = dump(r.Payload) + fmt.Sprint(r.ApplicationError)
				if ci == 0 {
					for i, res := range r.Payload.Results {
						tally[statusNames[res.Status]]++
						if wasInactive[i] {
							require.Equal(t, unknown, res.Status, "an inactive stream is unknown to a lookup")
							tally["unknown for inactive"]++
						}
					}
				}
			}
			// read the state after each operation as well, and audit the indexes now and then
			outs = append(outs, out+"|"+dumpReads(t, c, tenants, pool))
			if step%10 == 0 {
				audit(t, c)
			}
		}
		for _, k := range created {
			if !isKnown[k] {
				isKnown[k] = true
				known = append(known, k)
			}
		}
		for i := 1; i < len(outs); i++ {
			if outs[0] != outs[i] {
				t.Fatalf("seed %d diverged after %s:\n  A: %.1200s\n  B: %.1200s", seed, kind, outs[0], outs[i])
			}
		}
	}

	for i, n := 0, 20+rnd.Intn(40); i < n; i++ {
		op(a)
	}

	if inactiveRows(t, a) > 0 {
		tally["restored with inactive streams"]++
	}

	// restore into a fresh core of the same store, under another replica prefix
	b := newCoreOn(t, a.badgerStore.Store(), []byte{0xbb, 0x00, 0x00, 0x02}, 0, full, cfg)
	b.hash = a.hash
	snapshotInto(t, a, b)
	audit(t, b)
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, b), "the restored core has the same streams")
	require.Equal(t, dumpReads(t, a, tenants, pool), dumpReads(t, b, tenants, pool), "and reads the same")

	for i := 0; i < 90; i++ {
		op(a, b)
	}
	audit(t, a)
	audit(t, b)
	require.Equal(t, dumpReads(t, a, tenants, pool), dumpReads(t, b, tenants, pool))
	require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, b), "seed %d: after the same requests the same streams", seed)
}

// inactiveLabels says, for each label set, whether the tenant has it stored as an inactive
// stream. It is a plain read of the rows, the test's own view of the state.
func inactiveLabels(t *testing.T, c *Core, tenant string, labels []string) []bool {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()
	out := make([]bool, len(labels))
	for i, l := range labels {
		if _, err := ids.ParseCanonical(l); err != nil {
			continue
		}
		loc, err := c.locate(txn, tenant, l, false)
		require.NoError(t, err)
		out[i] = loc.stream != nil && loc.stream.Inactive
	}
	return out
}
