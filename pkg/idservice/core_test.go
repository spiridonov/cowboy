package idservice

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
)

func TestCore_ResolveStreams(t *testing.T) {
	t.Run("created, exists and limit", func(t *testing.T) {
		c := newCore(t, Config{MaxStreamsPerTenant: 3})
		res := resolve(t, c, "t", t0, `{a="1"}`, `{a="2"}`, `{a="1"}`)
		require.Equal(t, []corepb.StreamStatus{created, created, exists}, statuses(res), "the same labels twice in one request")
		require.EqualValues(t, ids.Hash(`{a="1"}`), res[0].Id)
		require.Equal(t, res[0].Id, res[2].Id, "the second finds what the first made")

		res = resolve(t, c, "t", t0, `{a="3"}`, `{a="4"}`, `{a="2"}`)
		require.Equal(t, []corepb.StreamStatus{created, limited, exists}, statuses(res),
			"the third live stream is within the limit of 3, the fourth is not, existing streams still resolve")
		require.Zero(t, res[1].Id, "a stream that was refused has no ID")
		require.Equal(t, []corepb.StreamStatus{created}, statuses(resolve(t, c, "other", t0, `{a="4"}`)), "limits are per tenant")
		require.Equal(t, 3, activeCount(t, c, "t"))
		require.Equal(t, 1, activeCount(t, c, "other"))
		audit(t, c)
	})

	t.Run("the limit is exact", func(t *testing.T) {
		const limit = 5000
		c := newCore(t, Config{MaxStreamsPerTenant: limit})

		// fill the limit in a few batches, then the next stream is refused
		for n := 0; n < limit; {
			var labels []string
			for ; len(labels) < 2000 && n < limit; n++ {
				labels = append(labels, lab(n))
			}
			for _, r := range resolve(t, c, "t", t0, labels...) {
				require.Equal(t, created, r.Status)
			}
		}
		require.Equal(t, []corepb.StreamStatus{limited}, statuses(resolve(t, c, "t", t0, lab(limit))))
		require.Equal(t, limit, activeCount(t, c, "t"))
		require.Equal(t, []corepb.StreamStatus{exists}, statuses(resolve(t, c, "t", t0, lab(0))), "at the limit, existing streams still resolve")
	})

	t.Run("no limit", func(t *testing.T) {
		c := newCore(t, Config{})
		var labels []string
		for n := 0; n < 200; n++ {
			labels = append(labels, lab(n))
		}
		for _, r := range resolve(t, c, "t", t0, labels...) {
			require.Equal(t, created, r.Status)
		}
	})

	t.Run("invalid labels", func(t *testing.T) {
		c := newCore(t, Config{})
		for _, bad := range []string{"garbage", "{a=1}", `{a="1"`, `{="1"}`, `a="1"`, "{a=\"1\\\"}"} {
			res := resolve(t, c, "t", t0, bad)
			require.Equal(t, invalid, res[0].Status, bad)
			require.Zero(t, res[0].Id)
		}
		require.Equal(t, 0, activeCount(t, c, "t"))
		require.Zero(t, rowCount(t, c))
		// and a request keeps going after one
		require.Equal(t, []corepb.StreamStatus{invalid, created}, statuses(resolve(t, c, "t", t0, "garbage", `{a="1"}`)))
	})

	t.Run("a stream stores its labels and times", func(t *testing.T) {
		c := newCore(t, Config{})
		l := `{a="1"}`
		res := resolveRegs(t, c, "t", 1234, &corepb.StreamReg{Labels: l})
		require.Equal(t, []corepb.StreamStatus{created}, statuses(res))
		s := row(t, c, "t", uint64(ids.Hash(l)))
		require.NotNil(t, s)
		require.Equal(t, l, s.Labels)
		require.EqualValues(t, 1234, s.CreatedAt)
		require.EqualValues(t, 1234, s.LastSeen)
	})

	t.Run("an existing stream is marked as seen, never backwards", func(t *testing.T) {
		c := newCore(t, Config{})
		l := `{a="1"}`
		id := uint64(ids.Hash(l))
		resolve(t, c, "t", 1000, l)
		require.Equal(t, []corepb.StreamStatus{exists}, statuses(resolve(t, c, "t", 5000, l)))
		require.EqualValues(t, 5000, row(t, c, "t", id).LastSeen)
		require.EqualValues(t, 1000, row(t, c, "t", id).CreatedAt, "created_at stays")
		resolve(t, c, "t", 3000, l)
		require.EqualValues(t, 5000, row(t, c, "t", id).LastSeen, "an older request does not move it back")
		audit(t, c)
	})

	t.Run("an existing stream is marked as seen at the limit", func(t *testing.T) {
		c := newCore(t, Config{MaxStreamsPerTenant: 1})
		in := &corepb.StreamReg{Labels: `{a="1"}`}
		resolveRegs(t, c, "t", 1000, in)
		res := resolveRegs(t, c, "t", 2000, in, &corepb.StreamReg{Labels: `{a="2"}`})
		require.Equal(t, []corepb.StreamStatus{exists, limited}, statuses(res))
		require.EqualValues(t, 2000, row(t, c, "t", uint64(ids.Hash(in.Labels))).LastSeen)
	})

	t.Run("tenants have streams of their own", func(t *testing.T) {
		c := newCore(t, Config{})
		a := resolve(t, c, "a", t0, `{x="1"}`)
		b := resolve(t, c, "b", t0, `{x="1"}`)
		require.Equal(t, []corepb.StreamStatus{created}, statuses(a))
		require.Equal(t, []corepb.StreamStatus{created}, statuses(b))
		require.Equal(t, a[0].Id, b[0].Id, "the ID is a function of the labels")
		require.Equal(t, 1, activeCount(t, c, "a"))
		require.Equal(t, 1, activeCount(t, c, "b"))
	})

	t.Run("the validating wrapper rejects bad requests", func(t *testing.T) {
		v := coreapis.NewCowboyIdServiceValidatingCore(newCore(t, Config{}))
		r, err := v.ResolveStreams(&coreapis.ResolveStreamsRequest{Now: 1, Payload: &corepb.ResolveStreamsRequest{}}, nil)
		require.NoError(t, err)
		require.NotNil(t, r.ApplicationError)
		r, err = v.ResolveStreams(&coreapis.ResolveStreamsRequest{Now: 1, Payload: &corepb.ResolveStreamsRequest{Tenant: "t", Streams: regs(`{a="1"}`)}}, nil)
		require.NoError(t, err)
		require.Nil(t, r.ApplicationError)
		require.Equal(t, created, r.Payload.Results[0].Status)
		e, err := v.EvictStreams(&coreapis.EvictStreamsRequest{Now: 1, Payload: &corepb.EvictStreamsRequest{}}, nil)
		require.NoError(t, err)
		require.NotNil(t, e.ApplicationError, "evict_after must be positive")

		evictRequest := func(evictAfter, activeAfter int64, limit int32) *coreapis.EvictStreamsRequest {
			return &coreapis.EvictStreamsRequest{Now: 1, Payload: &corepb.EvictStreamsRequest{EvictAfterNanos: evictAfter, ActiveAfterNanos: activeAfter, Limit: limit}}
		}
		e, err = v.EvictStreams(evictRequest(1, -1, 0), nil)
		require.NoError(t, err)
		require.NotNil(t, e.ApplicationError, "active_after must not be negative")
		require.Nil(t, e.Payload, "and nothing was done")
		e, err = v.EvictStreams(evictRequest(1, -(1<<62), 0), nil)
		require.NoError(t, err)
		require.NotNil(t, e.ApplicationError)
		e, err = v.EvictStreams(evictRequest(1, 1, -1), nil)
		require.NoError(t, err)
		require.NotNil(t, e.ApplicationError, "the limit is still checked")
		for _, activeAfter := range []int64{0, 1, 1 << 62} {
			e, err = v.EvictStreams(evictRequest(1, activeAfter, 5), nil)
			require.NoError(t, err)
			require.Nil(t, e.ApplicationError, "active_after %d", activeAfter)
			require.NotNil(t, e.Payload)
		}
	})
}

func TestCore_LookupStreams(t *testing.T) {
	c := newCore(t, Config{})
	resolve(t, c, "t", t0, `{a="1"}`, `{a="2", b="3"}`)
	idOf := func(l string) uint64 { return uint64(ids.Hash(l)) }

	for _, tc := range []struct {
		name   string
		tenant string
		labels []string
		want   []corepb.StreamStatus
		ids    []uint64
	}{
		{"known", "t", []string{`{a="1"}`}, []corepb.StreamStatus{exists}, []uint64{idOf(`{a="1"}`)}},
		{"known and unknown, in order", "t", []string{`{a="3"}`, `{a="2", b="3"}`, `{a="1"}`},
			[]corepb.StreamStatus{unknown, exists, exists}, []uint64{0, idOf(`{a="2", b="3"}`), idOf(`{a="1"}`)}},
		{"it is the exact labels that count", "t", []string{`{b="3", a="2"}`, `{a="1",}`},
			[]corepb.StreamStatus{unknown, invalid}, []uint64{0, 0}},
		{"streams are per tenant", "other", []string{`{a="1"}`}, []corepb.StreamStatus{unknown}, []uint64{0}},
		{"invalid", "t", []string{"garbage", `{a="1"}`}, []corepb.StreamStatus{invalid, exists}, []uint64{0, idOf(`{a="1"}`)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := lookup(t, c, tc.tenant, tc.labels...)
			require.Equal(t, tc.want, statuses(res))
			require.Equal(t, tc.ids, resultIDs(res))
		})
	}

	t.Run("a lookup changes nothing", func(t *testing.T) {
		before := snapshotBytes(t, c)
		rowsBefore := rowCount(t, c)
		for i := 0; i < 3; i++ {
			lookup(t, c, "t", `{a="1"}`, `{a="9"}`, "garbage")
		}
		require.Equal(t, before, snapshotBytes(t, c))
		require.Equal(t, rowsBefore, rowCount(t, c))
		require.Equal(t, []corepb.StreamStatus{unknown}, statuses(lookup(t, c, "t", `{a="9"}`)), "an unknown stream stays unknown")
		require.Equal(t, 2, activeCount(t, c, "t"))
		require.EqualValues(t, t0, row(t, c, "t", idOf(`{a="1"}`)).LastSeen, "and last_seen does not move")
	})

	t.Run("invalid labels", func(t *testing.T) {
		c := newCore(t, Config{})
		resolve(t, c, "t", t0, `{a="1"}`)
		require.Equal(t, []corepb.StreamStatus{exists, invalid, unknown}, statuses(lookup(t, c, "t", `{a="1"}`, "garbage", `{a="2"}`)))
	})
}

func TestCore_GetStreams(t *testing.T) {
	c := newCore(t, Config{})
	a, b := `{a="1"}`, `{a="2"}`
	resolve(t, c, "t", t0, a, b)
	resolve(t, c, "u", t0, b)
	ida, idb := uint64(ids.Hash(a)), uint64(ids.Hash(b))

	for _, tc := range []struct {
		name   string
		tenant string
		refs   []*corepb.StreamRef
		want   []string
	}{
		{"known", "t", []*corepb.StreamRef{{Id: ida}}, []string{a}},
		{"in request order", "t", []*corepb.StreamRef{{Id: idb}, {Id: ida}, {Id: idb}}, []string{b, a, b}},
		{"unknown id", "t", []*corepb.StreamRef{{Id: 42}, {Id: ida}}, []string{"", a}},
		{"a tenant without it", "v", []*corepb.StreamRef{{Id: ida}}, []string{""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, getStreams(t, c, tc.tenant, tc.refs...))
		})
	}
	require.Equal(t, []string{b}, getStreams(t, c, "u", &corepb.StreamRef{Id: idb}))
	require.Equal(t, []string{""}, getStreams(t, c, "u", &corepb.StreamRef{Id: ida}), "a tenant's streams are its own")
}

func TestCore_TouchStreams(t *testing.T) {
	setup := func(t *testing.T) (*Core, uint64) {
		c := newCore(t, Config{})
		resolve(t, c, "t", 1000, `{a="1"}`)
		return c, uint64(ids.Hash(`{a="1"}`))
	}

	for _, tc := range []struct {
		name     string
		now      int64
		reported int64
		want     int64
	}{
		{"moves forward", 5000, 3000, 3000},
		{"to the report, not to the clock", 9000, 2000, 2000},
		{"never backwards", 5000, 500, 1000},
		{"the same time", 5000, 1000, 1000},
		{"clamped to the clock of the core", 5000, 9000, 5000},
		{"clamped, far in the future", 5000, 1 << 62, 5000},
		{"a clock behind the stream does not move it", 800, 900, 1000},
		{"a clock behind the stream and a report ahead", 800, 5000, 1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, id := setup(t)
			known := touch(t, c, tc.now, touched("t", id, tc.reported))
			require.Equal(t, []bool{true}, known)
			require.EqualValues(t, tc.want, row(t, c, "t", id).LastSeen)
			audit(t, c)
		})
	}

	t.Run("unknown streams are not known and not created", func(t *testing.T) {
		c, id := setup(t)
		known := touch(t, c, 5000,
			touched("t", id+1, 3000),   // an ID nobody has
			touched("other", id, 3000), // someone else's stream
			touched("t", id, 3000),     // the real one
			touched("t", id, 4000),     // the same stream again, later: the later report wins
			touched("t", 0, 3000),      // ID 0
			touched("t", 1<<63, 3000))  // a far ID
		require.Equal(t, []bool{false, false, true, true, false, false}, known)
		require.Equal(t, 1, activeCount(t, c, "t"))
		require.Zero(t, activeCount(t, c, "other"))
		require.Equal(t, 1, rowCount(t, c), "touching never creates")
		require.EqualValues(t, 4000, row(t, c, "t", id).LastSeen)
		audit(t, c)
	})

	t.Run("a batch can touch many tenants", func(t *testing.T) {
		c := newCore(t, Config{})
		resolve(t, c, "x", 1000, `{a="1"}`)
		resolve(t, c, "y", 1000, `{a="1"}`)
		id := uint64(ids.Hash(`{a="1"}`))
		known := touch(t, c, 5000, touched("x", id, 2000), touched("y", id, 3000), touched("x", id, 1500))
		require.Equal(t, []bool{true, true, true}, known)
		require.EqualValues(t, 2000, row(t, c, "x", id).LastSeen)
		require.EqualValues(t, 3000, row(t, c, "y", id).LastSeen)
		audit(t, c)
	})

	t.Run("the last_seen index follows, so eviction sees the touch", func(t *testing.T) {
		c := newCore(t, Config{})
		resolve(t, c, "t", t0, `{a="1"}`, `{a="2"}`)
		id := uint64(ids.Hash(`{a="1"}`))
		now := t0 + 100*sec
		touch(t, c, now, touched("t", id, now))
		audit(t, c)
		r := evict(t, c, now, 50*time.Second, 0)
		require.EqualValues(t, 1, r.Evicted, "only the stream that was not touched")
		require.NotNil(t, row(t, c, "t", id))
		require.Nil(t, row(t, c, "t", uint64(ids.Hash(`{a="2"}`))))
	})
}

func TestCore_EvictStreams(t *testing.T) {
	t.Run("the boundary is exactly evict_after", func(t *testing.T) {
		c := newCore(t, Config{})
		resolve(t, c, "t", t0, `{a="1"}`)
		after := 100 * time.Second
		// seen exactly evict_after ago: stays
		r := evict(t, c, t0+int64(after), after, 0)
		require.EqualValues(t, 0, r.Evicted)
		require.False(t, r.More)
		require.Equal(t, 1, activeCount(t, c, "t"))
		// one nanosecond later: goes
		r = evict(t, c, t0+int64(after)+1, after, 0)
		require.EqualValues(t, 1, r.Evicted)
		require.False(t, r.More)
		require.Equal(t, 0, activeCount(t, c, "t"))
		require.Zero(t, rowCount(t, c))
		audit(t, c)
	})

	t.Run("oldest first, up to the limit, and more", func(t *testing.T) {
		c := newCore(t, Config{})
		// created out of order of their names, so the order of eviction is the order of last_seen
		for _, n := range []int{3, 1, 4, 0, 2} {
			resolve(t, c, "t", t0+int64(n)*sec, lab(n))
		}
		now := t0 + 1000*sec
		gone := func(n int) bool { return row(t, c, "t", uint64(ids.Hash(lab(n)))) == nil }

		r := evict(t, c, now, 10*time.Second, 2)
		require.EqualValues(t, 2, r.Evicted)
		require.True(t, r.More)
		require.True(t, gone(0) && gone(1))
		require.False(t, gone(2) || gone(3) || gone(4))
		require.Equal(t, 3, activeCount(t, c, "t"))
		audit(t, c)

		r = evict(t, c, now, 10*time.Second, 2)
		require.EqualValues(t, 2, r.Evicted)
		require.True(t, r.More)
		require.True(t, gone(2) && gone(3))

		r = evict(t, c, now, 10*time.Second, 2)
		require.EqualValues(t, 1, r.Evicted)
		require.False(t, r.More)
		require.Zero(t, activeCount(t, c, "t"))
		audit(t, c)
	})

	t.Run("the limit exactly meeting the eligible streams is not more", func(t *testing.T) {
		c := newCore(t, Config{})
		resolve(t, c, "t", t0, lab(0), lab(1))
		resolve(t, c, "t", t0+500*sec, lab(2))
		r := evict(t, c, t0+600*sec, 300*time.Second, 2)
		require.EqualValues(t, 2, r.Evicted)
		require.False(t, r.More, "the third is not old enough")
		resolve(t, c, "t", t0, lab(3), lab(4))
		r = evict(t, c, t0+600*sec, 300*time.Second, 1)
		require.EqualValues(t, 1, r.Evicted)
		require.True(t, r.More)
	})

	t.Run("a limit of zero is the default", func(t *testing.T) {
		c := newCore(t, Config{})
		var labels []string
		for n := 0; n < defaultEvictLimit+5; n++ {
			labels = append(labels, lab(n))
		}
		resolve(t, c, "t", t0, labels...)
		r := evict(t, c, t0+sec, time.Millisecond, 0)
		require.EqualValues(t, defaultEvictLimit, r.Evicted)
		require.True(t, r.More)
		r = evict(t, c, t0+sec, time.Millisecond, 0)
		require.EqualValues(t, 5, r.Evicted)
		require.False(t, r.More)
		audit(t, c)
	})

	t.Run("ties go by tenant and then by id", func(t *testing.T) {
		c := newCore(t, Config{})
		resolve(t, c, "b", t0, lab(1), lab(2))
		resolve(t, c, "a", t0, lab(1), lab(2))
		lo, hi := uint64(ids.Hash(lab(1))), uint64(ids.Hash(lab(2)))
		if lo > hi {
			lo, hi = hi, lo
		}
		// tenants sort by their length-prefixed bytes, so "a" comes before "b"
		for _, want := range []struct {
			tenant string
			id     uint64
		}{{"a", lo}, {"a", hi}, {"b", lo}, {"b", hi}} {
			require.NotNil(t, row(t, c, want.tenant, want.id))
			require.EqualValues(t, 1, evict(t, c, t0+sec, time.Millisecond, 1).Evicted)
			require.Nil(t, row(t, c, want.tenant, want.id), "%s/%d goes next", want.tenant, want.id)
		}
		require.Zero(t, rowCount(t, c))
	})

	t.Run("counts of every tenant go down", func(t *testing.T) {
		c := newCore(t, Config{})
		resolve(t, c, "x", t0, lab(1), lab(2), lab(3))
		resolve(t, c, "y", t0+10*sec, lab(1), lab(2))
		r := evict(t, c, t0+100*sec, 95*time.Second, 0)
		require.EqualValues(t, 3, r.Evicted, "only x is old enough")
		require.Equal(t, 0, activeCount(t, c, "x"))
		require.Equal(t, 2, activeCount(t, c, "y"))
		audit(t, c)
		r = evict(t, c, t0+1000*sec, 95*time.Second, 0)
		require.EqualValues(t, 2, r.Evicted)
		audit(t, c)
	})

	t.Run("an evicted stream comes back with the same id, and the limit counts only active streams", func(t *testing.T) {
		c := newCore(t, Config{MaxStreamsPerTenant: 2})
		first := resolve(t, c, "t", t0, lab(1), lab(2))
		require.Equal(t, []corepb.StreamStatus{limited}, statuses(resolve(t, c, "t", t0+10*sec, lab(3))))

		// lab(1) is touched, lab(2) is not
		resolve(t, c, "t", t0+50*sec, lab(1))
		r := evict(t, c, t0+100*sec, 60*time.Second, 0)
		require.EqualValues(t, 1, r.Evicted)

		res := resolve(t, c, "t", t0+200*sec, lab(3), lab(2))
		require.Equal(t, []corepb.StreamStatus{created, limited}, statuses(res), "the evicted stream made room for one")
		evict(t, c, t0+1000*sec, 10*time.Second, 0)
		res = resolve(t, c, "t", t0+2000*sec, lab(2), lab(1))
		require.Equal(t, []corepb.StreamStatus{created, created}, statuses(res))
		require.Equal(t, first[1].Id, res[0].Id, "the same ID as before the eviction")
		require.Equal(t, first[0].Id, res[1].Id)
		require.EqualValues(t, t0+2000*sec, row(t, c, "t", res[0].Id).CreatedAt, "it is a new stream")
		audit(t, c)
	})

	t.Run("the evict_after of a huge age does not overflow", func(t *testing.T) {
		c := newCore(t, Config{})
		resolve(t, c, "t", 0, lab(1))
		r := evict(t, c, 5, time.Duration(1<<62), 0)
		require.EqualValues(t, 0, r.Evicted)
		e, err := c.EvictStreams(&coreapis.EvictStreamsRequest{Now: -(1 << 62), Payload: &corepb.EvictStreamsRequest{EvictAfterNanos: 1<<63 - 1}}, nil)
		require.NoError(t, err)
		require.EqualValues(t, 0, e.Payload.Evicted)
	})

	t.Run("nothing to evict", func(t *testing.T) {
		c := newCore(t, Config{})
		r := evict(t, c, t0, time.Second, 10)
		require.EqualValues(t, 0, r.Evicted)
		require.False(t, r.More)
	})

	t.Run("it does not read the streams that stay", func(t *testing.T) {
		c := newCore(t, Config{})
		var labels []string
		for n := 0; n < 300; n++ {
			labels = append(labels, lab(n))
		}
		resolve(t, c, "t", t0+1000*sec, labels...)
		resolve(t, c, "t", t0, `{old="1"}`, `{old="2"}`)
		before := reads(c)
		r := evict(t, c, t0+1000*sec, 100*time.Second, 0)
		require.EqualValues(t, 2, r.Evicted)
		require.Equal(t, 2, reads(c)-before, "one row read per evicted stream")
	})
}

// Tenants are free-form strings. Their keys must never be taken for one another's, in the
// rows, the counts and the last_seen index.
func TestCore_TenantsThatLookAlikeDoNotMix(t *testing.T) {
	// the second tenant is the first one followed by the bytes of the first one's stream id,
	// which is how a layout without a length would let one tenant's key be a prefix of
	// another's
	home := uint64(5)
	one := "a"
	two := "a\x00\x00\x00\x00\x00\x00\x00\x05"
	tenants := []string{one, two, "ab", "abc", "", "a\x00", strings.Repeat("long", 100), "ключ", "\x00\x00\x00\x01a"}

	c := newCollidingCore(t, func(string) uint64 { return home }, Config{})
	for i, tenant := range tenants {
		res := resolve(t, c, tenant, t0+int64(i)*sec, lab(i))
		require.Equal(t, []corepb.StreamStatus{created}, statuses(res), "tenant %q", tenant)
		require.Equal(t, home, res[0].Id)
	}
	for i, tenant := range tenants {
		require.Equal(t, 1, activeCount(t, c, tenant), "tenant %q", tenant)
		require.Equal(t, []corepb.StreamStatus{exists}, statuses(lookup(t, c, tenant, lab(i))), "tenant %q", tenant)
		require.Equal(t, []corepb.StreamStatus{unknown}, statuses(lookup(t, c, tenant, lab(i+100))), "tenant %q", tenant)
	}
	audit(t, c)

	// each tenant is evicted alone, in the order of last_seen, and nobody else loses anything
	for i, tenant := range tenants {
		now := t0 + int64(i)*sec + 10*sec
		r := evict(t, c, now, 10*time.Second-1, 1)
		require.EqualValues(t, 1, r.Evicted, "tenant %q", tenant)
		require.Equal(t, 0, activeCount(t, c, tenant), "tenant %q", tenant)
		for _, other := range tenants[i+1:] {
			require.Equal(t, 1, activeCount(t, c, other), "evicting %q must not touch %q", tenant, other)
		}
		audit(t, c)
	}
	require.Zero(t, rowCount(t, c))
}

// A full batch (the largest the validation lets through) is one Badger transaction, for
// both of the updates that write the most.
func TestCore_LargestBatchesFitInOneTransaction(t *testing.T) {
	c := newCore(t, Config{})
	long := strings.Repeat("v", 100)
	labels := make([]string, corepb.MaxResolveStreams)
	for n := range labels {
		labels[n] = fmt.Sprintf(`{n="%d", pad="%s"}`, n, long)
	}
	for _, r := range resolve(t, c, "t", t0, labels...) {
		require.Equal(t, created, r.Status)
	}
	require.Equal(t, corepb.MaxResolveStreams, activeCount(t, c, "t"))
	for _, r := range resolve(t, c, "t", t0+sec, labels...) {
		require.Equal(t, exists, r.Status, "and a batch of refreshes")
	}
	// a call evicts at most MaxEvictLimit, whatever its limit says, and says there is more
	evicted := 0
	for calls := 0; ; calls++ {
		r := evict(t, c, t0+1000*sec, time.Second, corepb.MaxBatch)
		require.LessOrEqual(t, int(r.Evicted), corepb.MaxEvictLimit)
		evicted += int(r.Evicted)
		if !r.More {
			require.Equal(t, (corepb.MaxResolveStreams+corepb.MaxEvictLimit-1)/corepb.MaxEvictLimit-1, calls, "every call but the last did the most")
			break
		}
	}
	require.Equal(t, corepb.MaxResolveStreams, evicted)
	require.Zero(t, rowCount(t, c))
}

func TestCore_ReadsInTheCommonCase(t *testing.T) {
	c := newCore(t, Config{})
	var labels []string
	for n := 0; n < 50; n++ {
		labels = append(labels, lab(n))
	}
	var unknownLabels []string
	for n := 100; n < 150; n++ {
		unknownLabels = append(unknownLabels, lab(n))
	}

	before := reads(c)
	resolve(t, c, "t", t0, labels...)
	require.Equal(t, 50, reads(c)-before, "creating a stream reads one row")
	require.Zero(t, displacedCount(t, c, "t"), "hashes of 50 streams do not collide")

	before = reads(c)
	resolve(t, c, "t", t0+sec, labels...)
	require.Equal(t, 50, reads(c)-before, "resolving an existing stream reads one row")

	before = reads(c)
	lookup(t, c, "t", labels...)
	require.Equal(t, 50, reads(c)-before, "so does looking one up")

	before = reads(c)
	lookup(t, c, "t", unknownLabels...)
	require.Equal(t, 50, reads(c)-before, "and looking up one that is not there")
}
