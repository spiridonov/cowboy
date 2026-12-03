package idservice

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
)

// The windows of the deployment these tests are modelled on: a stream is active for two
// hours after it was last seen, and stored for two days.
const (
	activeWindow = 2 * time.Hour
	evictWindow  = 48 * time.Hour
)

// tAt is t0 plus d, a time of the tests.
func tAt(d time.Duration) int64 { return t0 + int64(d) }

// idFor is the ID of a stream with the real hash and no collision.
func idFor(labels string) uint64 { return uint64(ids.Hash(labels)) }

// refsOf are the references of streams, by ID.
func refsOf(idList []uint64) []*corepb.StreamRef {
	refs := make([]*corepb.StreamRef, len(idList))
	for i, id := range idList {
		refs[i] = &corepb.StreamRef{Id: id}
	}
	return refs
}

// The story the split is for: a tenant fills its limit of active streams, the streams go
// idle and are demoted, new streams take their slots, and the old streams are still there,
// with their IDs and labels, and come back when there is room.
func TestInactiveStreams_TheStory(t *testing.T) {
	const limit = 3
	c := newCore(t, Config{MaxStreamsPerTenant: limit})
	old := []string{lab(1), lab(2), lab(3)}
	fresh := []string{lab(11), lab(12), lab(13)}

	res := resolve(t, c, "t", t0, old...)
	require.Equal(t, []corepb.StreamStatus{created, created, created}, statuses(res))
	oldIDs := resultIDs(res)
	require.Equal(t, []corepb.StreamStatus{limited}, statuses(resolve(t, c, "t", t0+sec, fresh[0])), "at the limit")
	require.Equal(t, limit, activeCount(t, c, "t"))

	// seen exactly active_after ago, they are still active
	r := evictAndDemote(t, c, tAt(activeWindow), evictWindow, activeWindow, 0)
	require.EqualValues(t, 0, r.Demoted)
	require.Equal(t, []corepb.StreamStatus{limited}, statuses(resolve(t, c, "t", tAt(activeWindow), fresh[0])))

	// a second later they are not: all of them are demoted, none is evicted
	now := tAt(activeWindow + 3*time.Hour)
	r = evictAndDemote(t, c, now, evictWindow, activeWindow, 0)
	require.EqualValues(t, 0, r.Evicted)
	require.EqualValues(t, limit, r.Demoted)
	require.False(t, r.More)
	require.Zero(t, activeCount(t, c, "t"), "inactive streams do not count")
	require.Equal(t, limit, storedCount(t, c, "t"), "but they are stored")
	audit(t, c)

	// L new streams fit, the next one does not
	res = resolve(t, c, "t", now, fresh...)
	require.Equal(t, []corepb.StreamStatus{created, created, created}, statuses(res))
	freshIDs := resultIDs(res)
	require.Equal(t, []corepb.StreamStatus{limited}, statuses(resolve(t, c, "t", now, lab(14))))
	require.Equal(t, limit, activeCount(t, c, "t"))
	require.Equal(t, 2*limit, storedCount(t, c, "t"))
	audit(t, c)

	// GetStreams resolves every stored stream, active or not
	allLabels := append(append([]string{}, old...), fresh...)
	allIDs := append(append([]uint64{}, oldIDs...), freshIDs...)
	require.Equal(t, allLabels, getStreams(t, c, "t", refsOf(allIDs)...))

	// LookupStreams reports the inactive streams as unknown, and the active ones as they are
	lk := lookup(t, c, "t", allLabels...)
	require.Equal(t, []corepb.StreamStatus{unknown, unknown, unknown, exists, exists, exists}, statuses(lk))
	require.Equal(t, append([]uint64{0, 0, 0}, freshIDs...), resultIDs(lk))

	// resolving an old stream at the limit is refused and changes nothing at all
	before := snapshotBytes(t, c)
	res = resolve(t, c, "t", now+sec, old[0])
	require.Equal(t, []corepb.StreamStatus{limited}, statuses(res))
	require.Zero(t, res[0].Id, "a refused stream has no ID")
	require.True(t, isInactive(t, c, "t", oldIDs[0]))
	require.EqualValues(t, t0, row(t, c, "t", oldIDs[0]).LastSeen, "last_seen did not move")
	require.Equal(t, before, snapshotBytes(t, c))
	audit(t, c)

	// room: fresh[1] and fresh[2] are seen, fresh[0] goes idle and is demoted
	resolve(t, c, "t", now+int64(time.Hour), fresh[1], fresh[2])
	require.Equal(t, []corepb.StreamStatus{limited}, statuses(resolve(t, c, "t", now+int64(time.Hour), old[0])), "still no room")
	later := now + int64(activeWindow) + sec
	r = evictAndDemote(t, c, later, evictWindow, activeWindow, 0)
	require.EqualValues(t, 1, r.Demoted, "only the stream that was not seen")
	require.True(t, isInactive(t, c, "t", freshIDs[0]))
	require.False(t, isInactive(t, c, "t", freshIDs[1]))
	require.Equal(t, limit-1, activeCount(t, c, "t"))
	audit(t, c)

	// the old stream is reactivated, with the ID it always had, and takes the slot
	res = resolve(t, c, "t", later+sec, old[0], old[1])
	require.Equal(t, []corepb.StreamStatus{exists, limited}, statuses(res), "the second finds the slot taken by the first")
	require.Equal(t, oldIDs[0], res[0].Id, "the same ID")
	require.Zero(t, res[1].Id)
	s := row(t, c, "t", oldIDs[0])
	require.False(t, s.Inactive)
	require.EqualValues(t, later+sec, s.LastSeen)
	require.EqualValues(t, t0, s.CreatedAt, "it is the same stream, not a new one")
	require.Equal(t, old[0], s.Labels)
	require.Equal(t, limit, activeCount(t, c, "t"), "count +1")
	require.Equal(t, 2*limit, storedCount(t, c, "t"))
	require.True(t, isInactive(t, c, "t", oldIDs[1]))
	audit(t, c)

	lk = lookup(t, c, "t", old[0], old[1], fresh[0], fresh[1])
	require.Equal(t, []corepb.StreamStatus{exists, unknown, unknown, exists}, statuses(lk))
	require.Equal(t, allLabels, getStreams(t, c, "t", refsOf(allIDs)...), "all are still resolvable")
}

func TestInactiveStreams_LookupResolveAndGetOfAnInactiveStream(t *testing.T) {
	c := newCore(t, Config{MaxStreamsPerTenant: 5})
	a, b := lab(1), lab(2)
	res := resolve(t, c, "t", t0, a, b)
	resolve(t, c, "t", tAt(time.Hour), b)
	evictAndDemote(t, c, tAt(3*time.Hour), evictWindow, 2*time.Hour+30*time.Minute, 0) // a is demoted, b is not
	require.True(t, isInactive(t, c, "t", res[0].Id))
	require.False(t, isInactive(t, c, "t", res[1].Id))

	t.Run("lookup says unknown and changes nothing", func(t *testing.T) {
		before := snapshotBytes(t, c)
		lk := lookup(t, c, "t", a, b, "garbage")
		require.Equal(t, []corepb.StreamStatus{unknown, exists, invalid}, statuses(lk))
		require.Equal(t, []uint64{0, res[1].Id, 0}, resultIDs(lk))
		require.Equal(t, before, snapshotBytes(t, c), "a lookup does not reactivate")
		require.True(t, isInactive(t, c, "t", res[0].Id))
	})

	t.Run("invalid labels are invalid, not unknown", func(t *testing.T) {
		d := newCore(t, Config{})
		resolve(t, d, "t", t0, a)
		evictAndDemote(t, d, tAt(3*time.Hour), evictWindow, activeWindow, 0)
		lk := lookup(t, d, "t", a, "garbage")
		require.Equal(t, []corepb.StreamStatus{unknown, invalid}, statuses(lk))
	})

	t.Run("get resolves the labels of an inactive stream", func(t *testing.T) {
		require.Equal(t, []string{a, b}, getStreams(t, c, "t", refsOf(resultIDs(res))...))
	})

	t.Run("the same labels twice in a request see each other", func(t *testing.T) {
		d := newCore(t, Config{MaxStreamsPerTenant: 2})
		one, two, three := lab(1), lab(2), lab(3)
		resolve(t, d, "t", t0, one, two)
		evictAndDemote(t, d, tAt(3*time.Hour), evictWindow, activeWindow, 0)
		require.Zero(t, activeCount(t, d, "t"))
		resolve(t, d, "t", tAt(3*time.Hour), three) // one of two slots
		got := resolve(t, d, "t", tAt(3*time.Hour), one, one, two, two)
		require.Equal(t, []corepb.StreamStatus{exists, exists, limited, limited}, statuses(got),
			"the first reactivates it and the second finds it; the last slot is taken, so the other is refused twice")
		require.Equal(t, got[0].Id, got[1].Id)
		require.Equal(t, 2, activeCount(t, d, "t"))
		require.True(t, isInactive(t, d, "t", idFor(two)))
		audit(t, d)
	})

	t.Run("no limit reactivates always", func(t *testing.T) {
		d := newCore(t, Config{})
		var labels []string
		for n := 0; n < 20; n++ {
			labels = append(labels, lab(n))
		}
		resolve(t, d, "t", t0, labels...)
		evictAndDemote(t, d, tAt(3*time.Hour), evictWindow, activeWindow, 0)
		require.Zero(t, activeCount(t, d, "t"))
		for _, r := range resolve(t, d, "t", tAt(4*time.Hour), labels...) {
			require.Equal(t, exists, r.Status)
		}
		require.Equal(t, 20, activeCount(t, d, "t"))
		audit(t, d)
	})
}

func TestInactiveStreams_Touch(t *testing.T) {
	// two streams, both demoted
	setup := func(t *testing.T, limit int) (*Core, []string, []uint64) {
		c := newCore(t, Config{MaxStreamsPerTenant: limit})
		labels := []string{lab(1), lab(2)}
		res := resolve(t, c, "t", t0, labels...)
		r := evictAndDemote(t, c, tAt(3*time.Hour), evictWindow, activeWindow, 0)
		require.EqualValues(t, 2, r.Demoted)
		require.Zero(t, activeCount(t, c, "t"))
		return c, labels, resultIDs(res)
	}
	now := tAt(4 * time.Hour)

	t.Run("reactivates under the limit", func(t *testing.T) {
		c, labels, idList := setup(t, 2)
		known := touch(t, c, now, touched("t", idList[0], now-sec))
		require.Equal(t, []bool{true}, known)
		s := row(t, c, "t", idList[0])
		require.False(t, s.Inactive)
		require.EqualValues(t, now-sec, s.LastSeen, "the report")
		require.Equal(t, 1, activeCount(t, c, "t"))
		require.True(t, isInactive(t, c, "t", idList[1]), "the other one was not touched")
		require.Equal(t, []corepb.StreamStatus{exists, unknown}, statuses(lookup(t, c, "t", labels...)))
		audit(t, c)
	})

	t.Run("the report is clamped to the clock and never moves last_seen back", func(t *testing.T) {
		c, _, idList := setup(t, 2)
		known := touch(t, c, now,
			touched("t", idList[0], now+int64(time.Hour)), // a clock far ahead
			touched("t", idList[1], t0-sec))               // a stale report
		require.Equal(t, []bool{true, true}, known)
		require.EqualValues(t, now, row(t, c, "t", idList[0]).LastSeen)
		require.EqualValues(t, t0, row(t, c, "t", idList[1]).LastSeen, "a stale report reactivates, it does not rewind")
		require.Equal(t, 2, activeCount(t, c, "t"))
		audit(t, c)
	})

	t.Run("at the limit it returns false and changes nothing", func(t *testing.T) {
		c, labels, idList := setup(t, 2)
		resolve(t, c, "t", now, lab(7), lab(8)) // the tenant is full again
		require.Equal(t, 2, activeCount(t, c, "t"))
		before := snapshotBytes(t, c)
		known := touch(t, c, now, touched("t", idList[0], now), touched("t", idList[1], now))
		require.Equal(t, []bool{false, false}, known)
		require.Equal(t, before, snapshotBytes(t, c))
		require.True(t, isInactive(t, c, "t", idList[0]))
		require.EqualValues(t, t0, row(t, c, "t", idList[0]).LastSeen)
		require.Equal(t, 2, activeCount(t, c, "t"))
		audit(t, c)
		// and the next push of the stream is refused, as the reporter will find out
		require.Equal(t, []corepb.StreamStatus{limited}, statuses(resolve(t, c, "t", now, labels[0])))
	})

	t.Run("a batch takes the slots in order", func(t *testing.T) {
		c, _, idList := setup(t, 2)
		resolve(t, c, "t", now, lab(7)) // one slot left
		known := touch(t, c, now,
			touched("t", idList[0], now),
			touched("t", idList[0], now), // the same stream again: it is active now
			touched("t", idList[1], now))
		require.Equal(t, []bool{true, true, false}, known)
		require.False(t, isInactive(t, c, "t", idList[0]))
		require.True(t, isInactive(t, c, "t", idList[1]))
		require.Equal(t, 2, activeCount(t, c, "t"))
		audit(t, c)
	})

	t.Run("a stream of another tenant is not counted against this one", func(t *testing.T) {
		c, _, idList := setup(t, 2)
		resolve(t, c, "other", now, lab(7), lab(8))
		known := touch(t, c, now, touched("t", idList[0], now))
		require.Equal(t, []bool{true}, known)
		audit(t, c)
	})

	t.Run("unknown stays false", func(t *testing.T) {
		c, _, idList := setup(t, 2)
		before := snapshotBytes(t, c)
		known := touch(t, c, now,
			touched("t", idList[0]+1, now),    // an ID nobody has
			touched("nobody", idList[0], now), // somebody else's stream
			touched("t", 0, now))              // ID 0
		require.Equal(t, []bool{false, false, false}, known)
		require.Equal(t, before, snapshotBytes(t, c))
	})

	t.Run("an active stream is touched as before", func(t *testing.T) {
		c, labels, idList := setup(t, 2)
		resolve(t, c, "t", now, labels[0])
		known := touch(t, c, now+10*sec, touched("t", idList[0], now+5*sec))
		require.Equal(t, []bool{true}, known)
		require.EqualValues(t, now+5*sec, row(t, c, "t", idList[0]).LastSeen)
		audit(t, c)
	})

	t.Run("no limit reactivates always", func(t *testing.T) {
		c, _, idList := setup(t, 0)
		known := touch(t, c, now, touched("t", idList[0], now), touched("t", idList[1], now))
		require.Equal(t, []bool{true, true}, known)
		require.Equal(t, 2, activeCount(t, c, "t"))
		audit(t, c)
	})
}

func TestInactiveStreams_Evict(t *testing.T) {
	t.Run("an inactive stream is deleted when it is older than evict_after, and the count does not change", func(t *testing.T) {
		c := newCore(t, Config{})
		a, b := lab(1), lab(2)
		ra := resolve(t, c, "t", t0, a)
		rb := resolve(t, c, "t", tAt(10*time.Hour), b)
		r := evictAndDemote(t, c, tAt(11*time.Hour), evictWindow, activeWindow, 0)
		require.EqualValues(t, 1, r.Demoted, "a is idle, b is not")
		require.True(t, isInactive(t, c, "t", ra[0].Id))
		require.Equal(t, 1, activeCount(t, c, "t"))
		audit(t, c)

		// seen exactly evict_after ago: stays, inactive. Demotion off.
		r = evictAndDemote(t, c, tAt(evictWindow), evictWindow, 0, 0)
		require.EqualValues(t, 0, r.Evicted)
		require.NotNil(t, row(t, c, "t", ra[0].Id))
		// a nanosecond later: goes. The count of active streams is not touched, and does not go below zero.
		r = evictAndDemote(t, c, tAt(evictWindow)+1, evictWindow, 0, 0)
		require.EqualValues(t, 1, r.Evicted)
		require.EqualValues(t, 0, r.Demoted)
		require.False(t, r.More)
		require.Nil(t, row(t, c, "t", ra[0].Id))
		require.Equal(t, 1, activeCount(t, c, "t"), "the inactive stream did not count")
		require.Equal(t, 1, storedCount(t, c, "t"))
		require.Equal(t, []string{"", b}, getStreams(t, c, "t", refsOf([]uint64{ra[0].Id, rb[0].Id})...), "its labels are forgotten")
		audit(t, c)
	})

	t.Run("an active stream older than evict_after is deleted and the count drops", func(t *testing.T) {
		c := newCore(t, Config{})
		resolve(t, c, "t", t0, lab(1), lab(2))
		resolve(t, c, "t", tAt(40*time.Hour), lab(3))
		require.Equal(t, 3, activeCount(t, c, "t"))
		// demotion is off, so the old streams are active when they are evicted
		r := evict(t, c, tAt(evictWindow+time.Second), evictWindow, 0)
		require.EqualValues(t, 2, r.Evicted)
		require.EqualValues(t, 0, r.Demoted)
		require.Equal(t, 1, activeCount(t, c, "t"))
		audit(t, c)
	})

	t.Run("a stream eligible for both is evicted, not demoted", func(t *testing.T) {
		c := newCore(t, Config{})
		resolve(t, c, "t", t0, lab(1))                // older than both
		resolve(t, c, "t", tAt(40*time.Hour), lab(2)) // older than active_after only
		resolve(t, c, "t", tAt(48*time.Hour), lab(3)) // recent
		r := evictAndDemote(t, c, tAt(49*time.Hour), evictWindow, activeWindow, 0)
		require.EqualValues(t, 1, r.Evicted)
		require.EqualValues(t, 1, r.Demoted, "one, the second stream: the first is gone, not demoted")
		require.False(t, r.More)
		require.Nil(t, row(t, c, "t", idFor(lab(1))))
		require.True(t, isInactive(t, c, "t", idFor(lab(2))))
		require.False(t, isInactive(t, c, "t", idFor(lab(3))))
		require.Equal(t, 1, activeCount(t, c, "t"))
		audit(t, c)

		// only the old one: evicted and nothing demoted
		d := newCore(t, Config{})
		resolve(t, d, "t", t0, lab(1))
		r = evictAndDemote(t, d, tAt(49*time.Hour), evictWindow, activeWindow, 0)
		require.EqualValues(t, 1, r.Evicted)
		require.EqualValues(t, 0, r.Demoted)
		require.Zero(t, rowCount(t, d))
		audit(t, d)
	})

	t.Run("a limit that leaves old streams in place does not demote them either", func(t *testing.T) {
		c := newCore(t, Config{})
		// three streams old enough to be evicted, three that are only idle
		for n := 0; n < 3; n++ {
			resolve(t, c, "t", t0+int64(n)*sec, lab(n))
			resolve(t, c, "t", tAt(40*time.Hour)+int64(n)*sec, lab(10+n))
		}
		now := tAt(49 * time.Hour)
		r := evictAndDemote(t, c, now, evictWindow, activeWindow, 2)
		require.EqualValues(t, 2, r.Evicted)
		require.EqualValues(t, 2, r.Demoted)
		require.True(t, r.More)
		require.Nil(t, row(t, c, "t", idFor(lab(0))))
		require.Nil(t, row(t, c, "t", idFor(lab(1))))
		require.False(t, isInactive(t, c, "t", idFor(lab(2))), "old enough to be evicted: it will be, not demoted first")
		require.True(t, isInactive(t, c, "t", idFor(lab(10))))
		require.True(t, isInactive(t, c, "t", idFor(lab(11))))
		require.False(t, isInactive(t, c, "t", idFor(lab(12))), "the limit of the demotion")
		audit(t, c)

		r = evictAndDemote(t, c, now, evictWindow, activeWindow, 2)
		require.EqualValues(t, 1, r.Evicted)
		require.EqualValues(t, 1, r.Demoted)
		require.False(t, r.More)
		require.Nil(t, row(t, c, "t", idFor(lab(2))))
		require.Zero(t, activeCount(t, c, "t"))
		require.Equal(t, 3, rowCount(t, c))
		audit(t, c)
	})

	t.Run("an active_after longer than evict_after demotes nothing", func(t *testing.T) {
		c := newCore(t, Config{})
		resolve(t, c, "t", t0, lab(1))
		resolve(t, c, "t", tAt(9*time.Hour), lab(2))
		r := evictAndDemote(t, c, tAt(11*time.Hour), 10*time.Hour, 100*time.Hour, 0)
		require.EqualValues(t, 1, r.Evicted)
		require.EqualValues(t, 0, r.Demoted)
		require.Equal(t, 1, activeCount(t, c, "t"))
		audit(t, c)
	})

	t.Run("an inactive stream that is seen again is not evicted", func(t *testing.T) {
		c := newCore(t, Config{})
		res := resolve(t, c, "t", t0, lab(1))
		evictAndDemote(t, c, tAt(3*time.Hour), evictWindow, activeWindow, 0)
		require.Equal(t, []corepb.StreamStatus{exists}, statuses(resolve(t, c, "t", tAt(40*time.Hour), lab(1))))
		r := evictAndDemote(t, c, tAt(49*time.Hour), evictWindow, activeWindow, 0)
		require.EqualValues(t, 0, r.Evicted)
		require.EqualValues(t, 1, r.Demoted, "it went idle again")
		require.True(t, isInactive(t, c, "t", res[0].Id))
		require.NotNil(t, row(t, c, "t", res[0].Id))
		audit(t, c)
	})
}

func TestInactiveStreams_EvictBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name         string
		age          time.Duration
		wantEvicted  int32
		wantDemoted  int32
		wantInactive bool // of the stream, if it is still there
	}{
		{"just seen", 0, 0, 0, false},
		{"exactly active_after ago stays active", activeWindow, 0, 0, false},
		{"a nanosecond past active_after is demoted", activeWindow + 1, 0, 1, true},
		{"between the windows", 10 * time.Hour, 0, 1, true},
		{"exactly evict_after ago is stored, and idle", evictWindow, 0, 1, true},
		{"a nanosecond past evict_after is evicted, not demoted", evictWindow + 1, 1, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCore(t, Config{})
			res := resolve(t, c, "t", t0, lab(1))
			r := evictAndDemote(t, c, t0+int64(tc.age), evictWindow, activeWindow, 0)
			require.Equal(t, tc.wantEvicted, r.Evicted)
			require.Equal(t, tc.wantDemoted, r.Demoted)
			require.False(t, r.More)
			if tc.wantEvicted == 0 {
				require.Equal(t, tc.wantInactive, isInactive(t, c, "t", res[0].Id))
				require.Equal(t, 1-int(tc.wantDemoted), activeCount(t, c, "t"))
			} else {
				require.Nil(t, row(t, c, "t", res[0].Id))
				require.Zero(t, activeCount(t, c, "t"))
			}
			audit(t, c)
		})
	}

	t.Run("an active_after of zero never demotes", func(t *testing.T) {
		c := newCore(t, Config{})
		resolve(t, c, "t", t0, lab(1), lab(2))
		for _, age := range []time.Duration{time.Second, time.Hour, 47 * time.Hour} {
			r := evictAndDemote(t, c, t0+int64(age), evictWindow, 0, 0)
			require.EqualValues(t, 0, r.Demoted)
			require.EqualValues(t, 0, r.Evicted)
		}
		require.Equal(t, 2, activeCount(t, c, "t"))
		audit(t, c)
	})

	t.Run("a huge active_after does not overflow", func(t *testing.T) {
		c := newCore(t, Config{})
		resolve(t, c, "t", 0, lab(1))
		r := evictAndDemote(t, c, 5, evictWindow, time.Duration(math.MaxInt64), 0)
		require.EqualValues(t, 0, r.Demoted)
		e, err := c.EvictStreams(requestOf(-(1<<62), 1<<63-1, 1<<63-1, 0), nil)
		require.NoError(t, err)
		require.EqualValues(t, 0, e.Payload.Demoted)
		require.EqualValues(t, 0, e.Payload.Evicted)
		audit(t, c)
	})
}

func TestInactiveStreams_EvictPaging(t *testing.T) {
	// five streams, seen one second apart
	setup := func(t *testing.T) (*Core, func(n int) bool) {
		c := newCore(t, Config{})
		for _, n := range []int{3, 1, 4, 0, 2} {
			resolve(t, c, "t", t0+int64(n)*sec, lab(n))
		}
		return c, func(n int) bool { return isInactive(t, c, "t", idFor(lab(n))) }
	}
	now := tAt(3 * time.Hour)

	t.Run("demotion pages by limit, oldest first, and says more", func(t *testing.T) {
		c, inactive := setup(t)
		r := evictAndDemote(t, c, now, evictWindow, time.Hour, 2)
		require.EqualValues(t, 2, r.Demoted)
		require.EqualValues(t, 0, r.Evicted)
		require.True(t, r.More)
		require.True(t, inactive(0) && inactive(1))
		require.False(t, inactive(2) || inactive(3) || inactive(4))
		require.Equal(t, 3, activeCount(t, c, "t"))
		audit(t, c)

		r = evictAndDemote(t, c, now, evictWindow, time.Hour, 2)
		require.EqualValues(t, 2, r.Demoted)
		require.True(t, r.More)
		require.True(t, inactive(2) && inactive(3))
		require.False(t, inactive(4))

		r = evictAndDemote(t, c, now, evictWindow, time.Hour, 2)
		require.EqualValues(t, 1, r.Demoted)
		require.False(t, r.More)
		require.True(t, inactive(4))
		require.Zero(t, activeCount(t, c, "t"))
		audit(t, c)

		r = evictAndDemote(t, c, now, evictWindow, time.Hour, 2)
		require.EqualValues(t, 0, r.Demoted, "the inactive streams are not demoted again")
		require.False(t, r.More)
	})

	t.Run("a limit that meets the eligible streams exactly is not more", func(t *testing.T) {
		c, _ := setup(t)
		// the streams are seen at t0 .. t0+4s; at t0+1h+3.5s the first four are idle for more than an hour
		r := evictAndDemote(t, c, t0+int64(time.Hour)+3*sec+sec/2, evictWindow, time.Hour, 4)
		require.EqualValues(t, 4, r.Demoted)
		require.False(t, r.More, "the fifth is not old enough")
		r = evictAndDemote(t, c, now, evictWindow, time.Hour, 1)
		require.EqualValues(t, 1, r.Demoted)
		require.False(t, r.More)
	})

	t.Run("a limit of zero is the default", func(t *testing.T) {
		c := newCore(t, Config{})
		var labels []string
		for n := 0; n < defaultEvictLimit+5; n++ {
			labels = append(labels, lab(n))
		}
		resolve(t, c, "t", t0, labels...)
		r := evictAndDemote(t, c, now, evictWindow, time.Hour, 0)
		require.EqualValues(t, defaultEvictLimit, r.Demoted)
		require.True(t, r.More)
		r = evictAndDemote(t, c, now, evictWindow, time.Hour, 0)
		require.EqualValues(t, 5, r.Demoted)
		require.False(t, r.More)
		audit(t, c)
	})

	t.Run("more comes from either job", func(t *testing.T) {
		c := newCore(t, Config{})
		// three streams to evict, nothing to demote
		resolve(t, c, "t", t0, lab(1), lab(2), lab(3))
		r := evictAndDemote(t, c, tAt(49*time.Hour), evictWindow, activeWindow, 2)
		require.EqualValues(t, 2, r.Evicted)
		require.EqualValues(t, 0, r.Demoted)
		require.True(t, r.More, "the eviction stopped at the limit")
		r = evictAndDemote(t, c, tAt(49*time.Hour), evictWindow, activeWindow, 2)
		require.EqualValues(t, 1, r.Evicted)
		require.False(t, r.More)

		// the eviction is done, the demotion is not
		d := newCore(t, Config{})
		resolve(t, d, "t", t0, lab(1))
		resolve(t, d, "t", tAt(40*time.Hour), lab(2), lab(3), lab(4))
		r = evictAndDemote(t, d, tAt(49*time.Hour), evictWindow, activeWindow, 2)
		require.EqualValues(t, 1, r.Evicted)
		require.EqualValues(t, 2, r.Demoted)
		require.True(t, r.More, "the demotion stopped at the limit")
		r = evictAndDemote(t, d, tAt(49*time.Hour), evictWindow, activeWindow, 2)
		require.EqualValues(t, 0, r.Evicted)
		require.EqualValues(t, 1, r.Demoted)
		require.False(t, r.More)
		audit(t, d)
	})

	t.Run("ties go by tenant and then by id", func(t *testing.T) {
		c := newCore(t, Config{})
		resolve(t, c, "b", t0, lab(1), lab(2))
		resolve(t, c, "a", t0, lab(1), lab(2))
		lo, hi := idFor(lab(1)), idFor(lab(2))
		if lo > hi {
			lo, hi = hi, lo
		}
		for _, want := range []struct {
			tenant string
			id     uint64
		}{{"a", lo}, {"a", hi}, {"b", lo}, {"b", hi}} {
			require.False(t, isInactive(t, c, want.tenant, want.id))
			require.EqualValues(t, 1, evictAndDemote(t, c, now, evictWindow, time.Hour, 1).Demoted)
			require.True(t, isInactive(t, c, want.tenant, want.id), "%s/%d goes next", want.tenant, want.id)
		}
		require.Zero(t, activeCount(t, c, "a")+activeCount(t, c, "b"))
		require.Equal(t, 4, rowCount(t, c))
		audit(t, c)
	})

	t.Run("it reads only the streams it demotes", func(t *testing.T) {
		c := newCore(t, Config{})
		var labels []string
		for n := 0; n < 300; n++ {
			labels = append(labels, lab(n))
		}
		resolve(t, c, "t", tAt(10*time.Hour), labels...)
		resolve(t, c, "t", t0, `{old="1"}`, `{old="2"}`)
		before := reads(c)
		r := evictAndDemote(t, c, tAt(10*time.Hour), evictWindow, time.Hour, 0)
		require.EqualValues(t, 2, r.Demoted)
		require.Equal(t, 2, reads(c)-before, "one row read per demoted stream")

		// and the streams that are inactive already are not read again
		before = reads(c)
		r = evictAndDemote(t, c, tAt(10*time.Hour), evictWindow, time.Hour, 0)
		require.EqualValues(t, 0, r.Demoted)
		require.Zero(t, reads(c)-before)
	})

	t.Run("counts of every tenant go down", func(t *testing.T) {
		c := newCore(t, Config{})
		resolve(t, c, "x", t0, lab(1), lab(2), lab(3))
		resolve(t, c, "y", tAt(time.Hour), lab(1), lab(2))
		r := evictAndDemote(t, c, tAt(2*time.Hour+30*time.Minute), evictWindow, 90*time.Minute, 0)
		require.EqualValues(t, 3, r.Demoted, "only x is idle")
		require.Zero(t, activeCount(t, c, "x"))
		require.Equal(t, 2, activeCount(t, c, "y"))
		require.Equal(t, 3, storedCount(t, c, "x"))
		audit(t, c)
	})
}

// The ID of a stream does not change when it is demoted and brought back, however many
// times, and neither do its labels, creation time or place in the chain.
func TestInactiveStreams_IdentityAcrossDemoteAndReactivate(t *testing.T) {
	c := newCore(t, Config{MaxStreamsPerTenant: 100})
	var labels []string
	for n := 0; n < 40; n++ {
		labels = append(labels, lab(n))
	}
	res := resolve(t, c, "t", t0, labels...)
	idList := resultIDs(res)
	for i, l := range labels {
		require.Equal(t, idFor(l), idList[i])
	}

	now := t0
	for cycle := 0; cycle < 3; cycle++ {
		now += int64(3 * time.Hour)
		r := evictAndDemote(t, c, now, evictWindow, activeWindow, 0)
		require.EqualValues(t, len(labels), r.Demoted)
		require.Zero(t, activeCount(t, c, "t"))
		require.Equal(t, labels, getStreams(t, c, "t", refsOf(idList)...))

		// back, in the opposite order, some by ResolveStreams and some by TouchStreams
		now += sec
		for i := len(labels) - 1; i >= 0; i-- {
			if i%2 == 0 {
				got := resolve(t, c, "t", now, labels[i])
				require.Equal(t, []corepb.StreamStatus{exists}, statuses(got))
				require.Equal(t, idList[i], got[0].Id)
			} else {
				require.Equal(t, []bool{true}, touch(t, c, now, touched("t", idList[i], now)))
			}
		}
		require.Equal(t, len(labels), activeCount(t, c, "t"))
		for i, l := range labels {
			s := row(t, c, "t", idList[i])
			require.Equal(t, l, s.Labels)
			require.EqualValues(t, t0, s.CreatedAt)
			require.False(t, s.Inactive)
		}
		require.Equal(t, lookupIDs(t, c, labels), idList)
		audit(t, c)
	}
}

func lookupIDs(t *testing.T, c *Core, labels []string) []uint64 {
	t.Helper()
	res := lookup(t, c, "t", labels...)
	for _, r := range res {
		require.Equal(t, exists, r.Status)
	}
	return resultIDs(res)
}

// Inactive streams hold their slots in their chains and count as displaced like any other
// stored stream.
func TestInactiveStreams_Collisions(t *testing.T) {
	t.Run("a full chain of inactive streams is still full", func(t *testing.T) {
		c := newCollidingCore(t, collideAll, Config{})
		res := resolveRegs(t, c, "t", t0, chainRegs(maxSlots)...)
		r := evictAndDemote(t, c, tAt(3*time.Hour), evictWindow, activeWindow, 0)
		require.EqualValues(t, maxSlots, r.Demoted)
		require.Zero(t, activeCount(t, c, "t"))
		require.Equal(t, maxSlots-1, displacedCount(t, c, "t"), "the displaced counter counts stored streams")
		audit(t, c)

		lk := lookupRegs(t, c, "t", chainRegs(maxSlots+1)...)
		for _, l := range lk {
			require.Equal(t, unknown, l.Status)
			require.Zero(t, l.Id)
		}
		// the stored label sets keep their slots: the ninth label set finds the chain full
		ninth := resolveRegs(t, c, "t", tAt(3*time.Hour), chainReg(lab(maxSlots)))
		require.Equal(t, []corepb.StreamStatus{collision}, statuses(ninth))
		require.Equal(t, maxSlots, rowCount(t, c))
		require.Zero(t, activeCount(t, c, "t"), "nothing was created or reactivated")

		// each is found in its own slot, behind the others, and comes back with its ID
		order := []int{5, 0, 7, 2, 3, 6, 1, 4}
		var regs []*corepb.StreamReg
		for _, i := range order {
			regs = append(regs, chainReg(lab(i)))
		}
		for j, got := range resolveRegs(t, c, "t", tAt(4*time.Hour), regs...) {
			require.Equal(t, exists, got.Status)
			require.Equal(t, res[order[j]].Id, got.Id)
			require.Equal(t, slotID(chainHome, order[j]), got.Id)
		}
		require.Equal(t, maxSlots, rowCount(t, c), "no stream got a second row")
		require.Equal(t, maxSlots, activeCount(t, c, "t"))
		require.Equal(t, maxSlots-1, displacedCount(t, c, "t"))
		audit(t, c)
	})

	t.Run("a displaced inactive stream is found behind a hole", func(t *testing.T) {
		c := newCollidingCore(t, collideAll, Config{})
		res := resolveRegs(t, c, "t", t0, chainReg(lab(0)))
		res = append(res, resolveRegs(t, c, "t", tAt(10*time.Second), chainReg(lab(1)))...)
		homeID, displacedID := res[0].Id, res[1].Id
		require.NotEqual(t, homeID, displacedID)

		// both go idle; the one at home is the older and is evicted, so the other is behind a hole
		r := evictAndDemote(t, c, tAt(16*time.Second), 100*time.Second, 5*time.Second, 0)
		require.EqualValues(t, 2, r.Demoted)
		r = evictAndDemote(t, c, tAt(21*time.Second), 15*time.Second, 5*time.Second, 0)
		require.EqualValues(t, 1, r.Evicted)
		require.EqualValues(t, 0, r.Demoted)
		require.Nil(t, row(t, c, "t", homeID))
		require.Equal(t, 1, displacedCount(t, c, "t"), "the inactive displaced stream still counts as displaced")
		require.Zero(t, activeCount(t, c, "t"), "evicting an inactive stream did not lower the count")
		audit(t, c)

		require.Equal(t, []corepb.StreamStatus{unknown, unknown}, statuses(lookupRegs(t, c, "t", chainReg(lab(1)), chainReg(lab(0)))))
		before := rowCount(t, c)
		got := resolveRegs(t, c, "t", tAt(30*time.Second), chainReg(lab(1)))
		require.Equal(t, []corepb.StreamStatus{exists}, statuses(got), "found behind the hole, not created again")
		require.Equal(t, displacedID, got[0].Id)
		require.Equal(t, before, rowCount(t, c))
		require.Equal(t, 1, activeCount(t, c, "t"))
		require.Equal(t, 1, displacedCount(t, c, "t"))
		audit(t, c)

		again := resolveRegs(t, c, "t", tAt(40*time.Second), chainReg(lab(0)))
		require.Equal(t, []corepb.StreamStatus{created}, statuses(again))
		require.Equal(t, homeID, again[0].Id, "the evicted stream is a new stream and takes its old slot")
	})

	t.Run("a hole of an inactive stream in any place of a full chain", func(t *testing.T) {
		for hole := 0; hole < maxSlots; hole++ {
			t.Run(fmt.Sprint("slot ", hole), func(t *testing.T) {
				c := newCollidingCore(t, collideAll, Config{})
				resolveRegs(t, c, "t", t0, chainRegs(maxSlots)...)
				// everyone is idle and demoted ...
				r := evictAndDemote(t, c, tAt(6*time.Second), 100*time.Second, 5*time.Second, 0)
				require.EqualValues(t, maxSlots, r.Demoted)
				// ... everyone but the stream of the hole is seen again and reactivated
				var others []*corepb.StreamReg
				for i := 0; i < maxSlots; i++ {
					if i != hole {
						others = append(others, chainReg(lab(i)))
					}
				}
				for _, got := range resolveRegs(t, c, "t", tAt(10*time.Second), others...) {
					require.Equal(t, exists, got.Status)
				}
				require.Equal(t, maxSlots-1, activeCount(t, c, "t"))
				require.True(t, isInactive(t, c, "t", slotID(chainHome, hole)))

				// the inactive stream of the hole is the one that is evicted
				r = evictAndDemote(t, c, tAt(20*time.Second), 15*time.Second, 0, 0)
				require.EqualValues(t, 1, r.Evicted)
				require.EqualValues(t, 0, r.Demoted)
				require.Nil(t, row(t, c, "t", slotID(chainHome, hole)))
				require.Equal(t, maxSlots-1, activeCount(t, c, "t"), "the count did not change")
				wantDisplaced := maxSlots - 1
				if hole != 0 {
					wantDisplaced--
				}
				require.Equal(t, wantDisplaced, displacedCount(t, c, "t"))
				audit(t, c)

				// every other stream is found where it was, even those behind the hole
				for _, got := range resolveRegs(t, c, "t", tAt(30*time.Second), others...) {
					require.Equal(t, exists, got.Status)
				}
				require.Equal(t, maxSlots-1, rowCount(t, c), "no stream got a second row")

				// the stream that was evicted gets the only free slot, which is its old one
				again := resolveRegs(t, c, "t", tAt(40*time.Second), chainReg(lab(hole)))
				require.Equal(t, []corepb.StreamStatus{created}, statuses(again))
				require.Equal(t, slotID(chainHome, hole), again[0].Id)
				require.Equal(t, maxSlots, rowCount(t, c))
				require.Equal(t, maxSlots, activeCount(t, c, "t"))
				audit(t, c)
			})
		}
	})

	t.Run("the limit comes before the collision for an inactive stream too", func(t *testing.T) {
		c := newCollidingCore(t, collideAll, Config{MaxStreamsPerTenant: 3})
		resolveRegs(t, c, "t", t0, chainRegs(3)...)
		evictAndDemote(t, c, tAt(3*time.Hour), evictWindow, activeWindow, 0)
		// three other label sets fill the share, in the free slots of the chain
		fresh := resolveRegs(t, c, "t", tAt(3*time.Hour), chainReg(lab(10)), chainReg(lab(11)), chainReg(lab(12)))
		require.Equal(t, []corepb.StreamStatus{created, created, created}, statuses(fresh))
		for _, id := range resultIDs(fresh) {
			require.GreaterOrEqual(t, slotIndex(chainHome, id), 3, "they took the slots after the stored ones")
		}
		got := resolveRegs(t, c, "t", tAt(3*time.Hour), chainReg(lab(0)), chainReg(lab(13)))
		require.Equal(t, []corepb.StreamStatus{limited, limited}, statuses(got))
		audit(t, c)
	})
}

// requestOf builds an EvictStreams request without the helper, for values the helper cannot
// carry (a clock far in the past).
func requestOf(now, evictAfter, activeAfter int64, limit int32) *coreapis.EvictStreamsRequest {
	return &coreapis.EvictStreamsRequest{Now: now, Payload: &corepb.EvictStreamsRequest{EvictAfterNanos: evictAfter, ActiveAfterNanos: activeAfter, Limit: limit}}
}
