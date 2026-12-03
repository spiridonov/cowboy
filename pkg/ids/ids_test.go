package ids

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Golden values: these must never change. If a test here fails, a function that is
// part of the data layout changed, and existing data would be misrouted.
func TestGolden(t *testing.T) {
	ls, canon := Canonical(map[string]string{"job": "api", "app": "x\"y"})
	require.Equal(t, `{app="x\"y", job="api"}`, canon)
	require.Equal(t, []Label{{"app", `x"y`}, {"job", "api"}}, ls)

	// the library itself: the reference xxhash64 test vector for the empty input
	require.Equal(t, StreamID(0xef46db3751d8e999), Hash(""))
	require.Equal(t, uint64(0x8280d0b4dee91dd3), uint64(Hash(`{app="a", job="b"}`)))
}

func TestWindow(t *testing.T) {
	require.EqualValues(t, 0, Window(time.Unix(0, 0)))
	require.EqualValues(t, 0, Window(time.Unix(12*3600-1, 0)))
	require.EqualValues(t, 1, Window(time.Unix(12*3600, 0)))
	require.EqualValues(t, -1, Window(time.Unix(-1, 0)))
	w := Window(time.Date(2026, 10, 30, 13, 0, 0, 0, time.UTC))
	require.True(t, WindowStart(w).Before(time.Date(2026, 10, 30, 13, 0, 0, 1, time.UTC)))
	require.True(t, WindowEnd(w).After(time.Date(2026, 10, 30, 13, 0, 0, 0, time.UTC)))
	require.Equal(t, WindowEnd(w), WindowStart(w+1))
}

func TestParseCanonicalRoundTrip(t *testing.T) {
	m := map[string]string{"a": "1", "b": `with "quote" and \ back`, "c": "", "d": "x, y=z}"}
	ls, canon := Canonical(m)
	got, err := ParseCanonical(canon)
	require.NoError(t, err)
	require.Equal(t, ls, got)
	for _, bad := range []string{"", "{", `{a=}`, `{a="b}`, `a="b"`, `{="b"}`} {
		_, err := ParseCanonical(bad)
		require.Error(t, err, bad)
	}
	empty, err := ParseCanonical("{}")
	require.NoError(t, err)
	require.Empty(t, empty)
}
