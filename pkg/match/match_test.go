package match

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
)

func ls(kv ...string) []ids.Label {
	var out []ids.Label
	for i := 0; i < len(kv); i += 2 {
		out = append(out, ids.Label{Name: kv[i], Value: kv[i+1]})
	}
	return out
}

func TestSemantics(t *testing.T) {
	web := ls("app", "web", "env", "prod")
	for _, tc := range []struct {
		name string
		m    []*corepb.Matcher
		want bool
	}{
		{"equal", []*corepb.Matcher{{Name: "app", Type: corepb.MatchType_MATCH_TYPE_EQUAL, Value: "web"}}, true},
		{"equal no", []*corepb.Matcher{{Name: "app", Type: corepb.MatchType_MATCH_TYPE_EQUAL, Value: "db"}}, false},
		{"not equal", []*corepb.Matcher{{Name: "app", Type: corepb.MatchType_MATCH_TYPE_NOT_EQUAL, Value: "db"}}, true},
		{"absent label equals empty", []*corepb.Matcher{{Name: "zone", Type: corepb.MatchType_MATCH_TYPE_EQUAL, Value: ""}}, true},
		{"absent label not equal empty", []*corepb.Matcher{{Name: "zone", Type: corepb.MatchType_MATCH_TYPE_NOT_EQUAL, Value: ""}}, false},
		{"present label is not empty", []*corepb.Matcher{{Name: "app", Type: corepb.MatchType_MATCH_TYPE_EQUAL, Value: ""}}, false},
		{"regexp is anchored", []*corepb.Matcher{{Name: "app", Type: corepb.MatchType_MATCH_TYPE_REGEXP, Value: "we"}}, false},
		{"regexp full", []*corepb.Matcher{{Name: "app", Type: corepb.MatchType_MATCH_TYPE_REGEXP, Value: "we.|db"}}, true},
		{"regexp matching empty matches absent", []*corepb.Matcher{{Name: "zone", Type: corepb.MatchType_MATCH_TYPE_REGEXP, Value: ".*"}}, true},
		{"negative regexp", []*corepb.Matcher{{Name: "env", Type: corepb.MatchType_MATCH_TYPE_NOT_REGEXP, Value: "dev|stage"}}, true},
		{"negative regexp no", []*corepb.Matcher{{Name: "env", Type: corepb.MatchType_MATCH_TYPE_NOT_REGEXP, Value: "pr.*"}}, false},
		{"all must hold", []*corepb.Matcher{{Name: "app", Type: corepb.MatchType_MATCH_TYPE_EQUAL, Value: "web"}, {Name: "env", Type: corepb.MatchType_MATCH_TYPE_EQUAL, Value: "dev"}}, false},
		{"none means true", nil, true},
	} {
		s, err := Compile(tc.m)
		require.NoError(t, err, tc.name)
		require.Equal(t, tc.want, s.Matches(web), tc.name)
	}
	_, err := Compile([]*corepb.Matcher{{Name: "a", Type: corepb.MatchType_MATCH_TYPE_REGEXP, Value: "("}})
	require.Error(t, err)
}
