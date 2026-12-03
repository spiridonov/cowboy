package indexer

import (
	"math/rand"
	"regexp"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
)

// Names, values and regular expressions of the random label sets and matchers: a few of
// them, some empty, some prefixes of each other, so that queries meet them often.
var (
	labelNames  = []string{"app", "env", "zone", "team", "a", "ab"}
	labelValues = []string{"", "a", "b", "ab", "prod", "dev", "x-1", "x-22", "bc", "c", `q"t`, "A.b"}
	regexps     = []string{"", ".*", "a|b", "a.*", "x-.+", "prod|dev|", "(ab)?", ".+", "b.", "[a-c]*", `q"t`, `A\.b`, "p.*|"}
)

// randomLabels returns a label set of the pools above. It may have labels with an empty
// value (the same as an absent label) and it is never empty.
func randomLabels(rnd *rand.Rand) map[string]string {
	for {
		m := map[string]string{}
		for _, n := range labelNames {
			if rnd.Intn(3) != 0 {
				m[n] = labelValues[rnd.Intn(len(labelValues))]
			}
		}
		if len(m) > 0 {
			return m
		}
	}
}

// randomMatchers returns 1 to 3 matchers of the pools above.
func randomMatchers(rnd *rand.Rand) []*corepb.Matcher {
	var ms []*corepb.Matcher
	for k := 0; k < 1+rnd.Intn(3); k++ {
		m := &corepb.Matcher{
			Name:  labelNames[rnd.Intn(len(labelNames))],
			Type:  corepb.MatchType(rnd.Intn(4)),
			Value: labelValues[rnd.Intn(len(labelValues))],
		}
		if m.Type == corepb.MatchType_MATCH_TYPE_REGEXP || m.Type == corepb.MatchType_MATCH_TYPE_NOT_REGEXP {
			m.Value = regexps[rnd.Intn(len(regexps))]
		}
		ms = append(ms, m)
	}
	return ms
}

// matcherCase is a query against one unit and the stream IDs a naive model says it
// selects, in the order in which the unit learned the streams.
type matcherCase struct {
	unit     *corepb.UnitRef
	matchers []*corepb.Matcher
	want     []uint64
}

// The matcher semantics follow Prometheus; compare against a naive model. The units are
// built from random label sets, with absent labels, explicit empty values and label names
// and values that are prefixes of each other, and the streams have arbitrary distinct IDs
// that say nothing about their labels or their order. The same queries are run again on a
// core restored from a snapshot, whose postings were rebuilt from the streams alone.
func TestCore_MatchersAgainstModel(t *testing.T) {
	rnd := rand.New(rand.NewSource(11))

	core := newIndexerCore(t)
	var cases []matcherCase
	usedIDs := map[uint64]bool{}
	newID := func() uint64 {
		for {
			id := rnd.Uint64()
			if !usedIDs[id] {
				usedIDs[id] = true
				return id
			}
		}
	}

	for iter := 0; iter < 60; iter++ {
		unit := unitRef("t", int64(iter))
		var sets []map[string]string
		seen := map[string]bool{}
		for i := 0; i < 1+rnd.Intn(40); i++ {
			m := randomLabels(rnd) // may have an explicit empty value
			_, canonical := ids.Canonical(m)
			if seen[canonical] {
				continue
			}
			seen[canonical] = true
			sets = append(sets, m)
		}
		if len(sets) == 0 {
			continue
		}

		// register the streams in a few requests, so that the postings are built up
		// incrementally; a request may repeat a known stream, with other labels, which must
		// change nothing
		streamIDs := make([]uint64, len(sets))
		for i := range streamIDs {
			streamIDs[i] = newID()
		}
		for start := 0; start < len(sets); {
			end := min(len(sets), start+1+rnd.Intn(12))
			defs := make([]*corepb.StreamDef, 0, end-start+1)
			for i := start; i < end; i++ {
				defs = append(defs, streamDef(streamIDs[i], sets[i]))
			}
			if start > 0 && rnd.Intn(2) == 0 {
				again := rnd.Intn(start)
				defs = append(defs, streamDef(streamIDs[again], map[string]string{"app": "again", "env": "again", "zone": "again", "a": "again"}))
			}
			require.EqualValues(t, end-start, addStreams(t, core, unit, defs...))
			start = end
		}
		// the chunks are registered in no particular order of streams
		listed := slices.Clone(streamIDs)
		rnd.Shuffle(len(listed), func(i, j int) { listed[i], listed[j] = listed[j], listed[i] })
		require.EqualValues(t, len(listed), addChunk(t, core, unit, 0, 10, listed...))

		for q := 0; q < 25; q++ {
			ms := randomMatchers(rnd)
			var want []uint64
			for i, m := range sets {
				if modelMatch(m, ms) {
					want = append(want, streamIDs[i])
				}
			}
			cases = append(cases, matcherCase{unit: unit, matchers: ms, want: want})
		}
	}
	require.NotEmpty(t, cases)

	checkMatcherCases(t, core, cases)
	restored := restoreInto(t, newIndexerCore(t), core)
	checkMatcherCases(t, restored, cases)
}

func checkMatcherCases(t *testing.T, core *Core, cases []matcherCase) {
	t.Helper()
	for i, c := range cases {
		got := selectChunks(t, core, c.unit, 0, 10, c.matchers...)
		if len(c.want) == 0 {
			require.Empty(t, got, "case %d unit %d matchers %v", i, c.unit.Window, c.matchers)
			continue
		}
		require.Equal(t, c.want, idsOf(got), "case %d unit %d matchers %v", i, c.unit.Window, c.matchers)
	}
}

// modelMatch is the specification: an absent label is the empty string, regular
// expressions are anchored, and every matcher must hold.
func modelMatch(labels map[string]string, ms []*corepb.Matcher) bool {
	for _, m := range ms {
		v := labels[m.Name]
		var ok bool
		switch m.Type {
		case corepb.MatchType_MATCH_TYPE_EQUAL:
			ok = v == m.Value
		case corepb.MatchType_MATCH_TYPE_NOT_EQUAL:
			ok = v != m.Value
		case corepb.MatchType_MATCH_TYPE_REGEXP:
			ok = regexp.MustCompile("^(?:" + m.Value + ")$").MatchString(v)
		case corepb.MatchType_MATCH_TYPE_NOT_REGEXP:
			ok = !regexp.MustCompile("^(?:" + m.Value + ")$").MatchString(v)
		}
		if !ok {
			return false
		}
	}
	return true
}
