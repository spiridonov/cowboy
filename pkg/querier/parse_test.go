package querier

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
)

func TestParseQuery(t *testing.T) {
	ms, fs, err := ParseQuery(` {app="web", env=~"prod|dev", zone!="a", team!~"x.*"} |= "error" != "time\"out" |~ ` + "`code=5..`" + ` !~ "debug" `)
	require.NoError(t, err)
	require.Equal(t, []*corepb.Matcher{
		{Name: "app", Type: corepb.MatchType_MATCH_TYPE_EQUAL, Value: "web"},
		{Name: "env", Type: corepb.MatchType_MATCH_TYPE_REGEXP, Value: "prod|dev"},
		{Name: "zone", Type: corepb.MatchType_MATCH_TYPE_NOT_EQUAL, Value: "a"},
		{Name: "team", Type: corepb.MatchType_MATCH_TYPE_NOT_REGEXP, Value: "x.*"},
	}, ms)
	require.Len(t, fs, 4)
	require.True(t, fs[0].Keep("an error here", ""))
	require.False(t, fs[0].Keep("fine", ""))
	require.False(t, fs[1].Keep(`a time"out`, ""))
	require.True(t, fs[1].Keep("ok", ""))
	require.True(t, fs[2].Keep("code=503", ""))
	require.False(t, fs[2].Keep("code=200", ""))
	require.False(t, fs[3].Keep("a debug line", ""))

	ms, fs, err = ParseQuery(`{a="b"}`)
	require.NoError(t, err)
	require.Len(t, ms, 1)
	require.Empty(t, fs)
}

func TestParseQueryErrors(t *testing.T) {
	for _, q := range []string{
		``, `app="x"`, `{`, `{}`, `{app}`, `{app="x"`, `{app="x" env="y"}`, `{app=x}`, `{app="x"} |= error`, `{app="x"} | "x"`,
		`{app="x"} |= "unterminated`, `{app=~"("}`, `{app="x"} |~ "("`,
		`{app=""}`,    // matches everything: not allowed, like Loki
		`{app=~".*"}`, // same
		`{app!="x"}`,  // only negative matchers
		`{1bad="x"}`,
	} {
		_, _, err := ParseQuery(q)
		require.Error(t, err, "query %q", q)
	}
	// at least one positive matcher is enough, even beside an "empty" one
	_, _, err := ParseQuery(`{app="x", env=~".*"}`)
	require.NoError(t, err)
}
