// Package match evaluates label matchers against one stream's labels, with the
// same Prometheus semantics the Indexer applies to whole units: an absent label
// is the empty string, regular expressions are anchored, and every matcher must
// hold.
package match

import (
	"fmt"
	"regexp"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
)

// Set is a compiled list of matchers.
type Set struct {
	ms  []*corepb.Matcher
	res []*regexp.Regexp
}

// Compile prepares a matcher list. It fails on an invalid regular expression.
func Compile(ms []*corepb.Matcher) (*Set, error) {
	s := &Set{ms: ms, res: make([]*regexp.Regexp, len(ms))}
	for i, m := range ms {
		if m.Type == corepb.MatchType_MATCH_TYPE_REGEXP || m.Type == corepb.MatchType_MATCH_TYPE_NOT_REGEXP {
			re, err := regexp.Compile("^(?:" + m.Value + ")$")
			if err != nil {
				return nil, fmt.Errorf("matcher %q: %v", m.Name, err)
			}
			s.res[i] = re
		}
	}
	return s, nil
}

// Matches reports whether a stream with the given labels satisfies every matcher.
func (s *Set) Matches(labels []ids.Label) bool {
	for i, m := range s.ms {
		v := ""
		for _, l := range labels {
			if l.Name == m.Name {
				v = l.Value
				break
			}
		}
		var ok bool
		switch m.Type {
		case corepb.MatchType_MATCH_TYPE_EQUAL:
			ok = v == m.Value
		case corepb.MatchType_MATCH_TYPE_NOT_EQUAL:
			ok = v != m.Value
		case corepb.MatchType_MATCH_TYPE_REGEXP:
			ok = s.res[i].MatchString(v)
		case corepb.MatchType_MATCH_TYPE_NOT_REGEXP:
			ok = !s.res[i].MatchString(v)
		}
		if !ok {
			return false
		}
	}
	return true
}
