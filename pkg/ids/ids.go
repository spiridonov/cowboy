// Package ids defines how Cowboy names things: windows and streams. Every function
// here is part of the on-disk and on-wire contract: the same input must give the same
// output forever, and golden tests pin them. Where things live is in pkg/sharding.
package ids

import (
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/cespare/xxhash/v2"
)

// WindowSize is the span of one index window.
const WindowSize = 12 * time.Hour

// Window returns the window index of a timestamp: floor(unix / 12h) in UTC.
func Window(ts time.Time) int64 {
	return WindowOfNanos(ts.UnixNano())
}

// WindowOfNanos is Window for a Unix timestamp in nanoseconds.
func WindowOfNanos(ns int64) int64 {
	w := int64(WindowSize)
	q := ns / w
	if ns%w < 0 {
		q--
	}
	return q
}

// WindowStart is the first instant of a window.
func WindowStart(w int64) time.Time { return time.Unix(0, w*int64(WindowSize)).UTC() }

// WindowEnd is the first instant after a window.
func WindowEnd(w int64) time.Time { return WindowStart(w + 1) }

// StreamShardLabel is the label of a stream that an Ingester has split off a hot stream (DESIGN.md 5.9), as in Loki: the name of the
// label the derived streams carry, whose value is the number of the shard. Nothing a client sends has it, as far as the limit of active
// streams is concerned: a stream that does is counted like any other.
const StreamShardLabel = "__stream_shard__"

// StreamID identifies a stream within a tenant: the 64-bit hash of its canonical
// label set. The Ingester core may remap it on a hash collision.
type StreamID uint64

// Label is one name/value pair.
type Label struct{ Name, Value string }

// Canonical returns the sorted label list and its canonical string form
// {a="1", b="2"}, which is what gets hashed.
func Canonical(m map[string]string) ([]Label, string) {
	ls := make([]Label, 0, len(m))
	for k, v := range m {
		ls = append(ls, Label{k, v})
	}
	sort.Slice(ls, func(i, j int) bool { return ls[i].Name < ls[j].Name })
	return ls, CanonicalFromSorted(ls)
}

// CanonicalFromSorted formats an already sorted label list.
func CanonicalFromSorted(ls []Label) string {
	var b strings.Builder
	b.WriteByte('{')
	for i, l := range ls {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(l.Name)
		b.WriteByte('=')
		b.WriteString(strconv.Quote(l.Value))
	}
	b.WriteByte('}')
	return b.String()
}

// Hash is the stream ID of a canonical label string.
func Hash(canonical string) StreamID { return StreamID(xxhash.Sum64String(canonical)) }

// ParseCanonical parses the output of Canonical back into labels.
func ParseCanonical(s string) ([]Label, error) {
	s = strings.TrimSpace(s)
	if len(s) < 2 || s[0] != '{' || s[len(s)-1] != '}' {
		return nil, errBadLabels
	}
	s = s[1 : len(s)-1]
	var out []Label
	for len(strings.TrimSpace(s)) > 0 {
		s = strings.TrimLeft(s, " ,")
		eq := strings.IndexByte(s, '=')
		if eq <= 0 {
			return nil, errBadLabels
		}
		name := s[:eq]
		rest := s[eq+1:]
		if len(rest) == 0 || rest[0] != '"' {
			return nil, errBadLabels
		}
		// find the closing quote, honouring backslash escapes
		i := 1
		for i < len(rest) {
			if rest[i] == '\\' {
				i += 2
				continue
			}
			if rest[i] == '"' {
				break
			}
			i++
		}
		if i >= len(rest) {
			return nil, errBadLabels
		}
		v, err := strconv.Unquote(rest[:i+1])
		if err != nil {
			return nil, errBadLabels
		}
		out = append(out, Label{name, v})
		s = rest[i+1:]
	}
	return out, nil
}

type idsError string

func (e idsError) Error() string { return string(e) }

const errBadLabels = idsError("ids: malformed canonical label string")
