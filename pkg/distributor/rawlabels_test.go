package distributor

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func pushRaw(f *fixture, raw string, ts int64) error {
	return f.d.Push(context.Background(), "t", []Stream{{Raw: raw, Entries: []Entry{{Ts: ts, Line: "x"}}}})
}

func TestAStreamSentWithRawLabelsIsFoundByThemTheSecondTime(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.CacheIdleTTL = time.Hour })
	require.NoError(t, pushRaw(f, `{app="web", env="prod"}`, 1))
	require.EqualValues(t, 1, f.ids.lookups.Load())
	require.NoError(t, pushRaw(f, `{app="web", env="prod"}`, 2))
	require.EqualValues(t, 1, f.ids.lookups.Load(), "the second push of the stream asks the IdService nothing")
	require.NotNil(t, f.d.rawLookup("t", `{app="web", env="prod"}`), "and the labels as they were sent find the stream")

	// the same labels in another order are the same stream: one ID, one cache entry, and the new spelling is found by itself after that
	require.NoError(t, pushRaw(f, `{env="prod",app="web"}`, 3))
	require.Equal(t, 1, f.d.CacheLen(), "one stream")
	require.EqualValues(t, 1, f.ids.resolves.Load(), "created once")
	require.NoError(t, pushRaw(f, `{env="prod",app="web"}`, 4))
	require.NotNil(t, f.d.rawLookup("t", `{env="prod",app="web"}`))

	// the lines of all four pushes are in one stream
	got := f.staged(t)
	n := 0
	for _, es := range got {
		n += len(es)
	}
	require.Equal(t, 4, n)
	require.Len(t, got, 1)
}

func TestRawLabelsThatAreNotLabelsAreABadPush(t *testing.T) {
	f := newFixture(t, nil)
	for _, bad := range []string{`{app=web}`, `{a="1", a="2"}`, `{}`, `app="b"`, ``} {
		var inv *InvalidError
		require.ErrorAs(t, pushRaw(f, bad, 5), &inv, "%q", bad)
	}
	require.Zero(t, f.d.CacheLen())
}

func TestRawLabelsOfAStreamThatLeftTheCacheAreAMiss(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.CacheIdleTTL = time.Minute; c.TouchInterval = time.Hour })
	raw := `{app="web"}`
	require.NoError(t, pushRaw(f, raw, 1))
	require.Equal(t, 1, f.d.CacheLen())
	c := f.d.rawLookup("t", raw)
	require.NotNil(t, c)
	f.now.Add(int64(2 * time.Minute))
	f.d.expireCache()
	require.Zero(t, f.d.CacheLen())
	require.True(t, c.dead.Load())
	require.Nil(t, f.d.rawLookup("t", raw), "the raw entry is a miss: it points to an entry that is gone")
	require.Empty(t, f.d.raw, "and the sweep took it out")
	require.NoError(t, pushRaw(f, raw, 2))
	require.Equal(t, 1, f.d.CacheLen(), "the stream is resolved again")
	require.EqualValues(t, 2, f.ids.lookups.Load())
	require.NotNil(t, f.d.rawLookup("t", raw))
}

func TestARawKeyIsACopyOfTheLabels(t *testing.T) {
	f := newFixture(t, nil)
	buf := []byte(`{app="web"}`)
	require.NoError(t, pushRaw(f, string(buf), 1))
	for i := range buf {
		buf[i] = 'z' // the push's buffer is reused
	}
	require.NotNil(t, f.d.rawLookup("t", `{app="web"}`))
}
