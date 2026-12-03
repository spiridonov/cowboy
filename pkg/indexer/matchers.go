package indexer

import (
	"errors"
	"fmt"
	"regexp"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/evrblk/monstera/store"

	"github.com/spiridonov/cowboy/pkg/corepb"
)

// matcher is a compiled label matcher. It has Prometheus semantics: an absent label is
// the empty string, regular expressions are anchored, and a negative matcher selects the
// complement of its positive form over all streams of the unit.
type matcher struct {
	name   string
	value  string
	negate bool
	// re is set for regular expression matchers, anchored as ^(?:value)$.
	re *regexp.Regexp
}

// compileMatchers compiles a list of matchers. An invalid regular expression or an
// unknown matcher type is an error that the caller reports as an invalid request.
func compileMatchers(ms []*corepb.Matcher) ([]matcher, error) {
	out := make([]matcher, len(ms))
	for i, m := range ms {
		if m == nil {
			return nil, errors.New("nil matcher")
		}
		out[i] = matcher{name: m.Name, value: m.Value}
		switch m.Type {
		case corepb.MatchType_MATCH_TYPE_EQUAL:
		case corepb.MatchType_MATCH_TYPE_NOT_EQUAL:
			out[i].negate = true
		case corepb.MatchType_MATCH_TYPE_REGEXP, corepb.MatchType_MATCH_TYPE_NOT_REGEXP:
			re, err := regexp.Compile("^(?:" + m.Value + ")$")
			if err != nil {
				return nil, fmt.Errorf("matcher %q: %v", m.Name, err)
			}
			out[i].re = re
			out[i].negate = m.Type == corepb.MatchType_MATCH_TYPE_NOT_REGEXP
		default:
			return nil, fmt.Errorf("matcher %q: unknown type %d", m.Name, m.Type)
		}
	}
	return out, nil
}

// unitIndex evaluates matchers against the postings of one unit in a transaction. It
// loads only the postings a matcher needs, and the bitmap of all streams at most once.
type unitIndex struct {
	postings *postingsTable
	txn      *store.Txn
	unit     []byte

	// all is loaded on first use and must not be modified.
	all *roaring.Bitmap
}

func newUnitIndex(postings *postingsTable, txn *store.Txn, unit []byte) *unitIndex {
	return &unitIndex{postings: postings, txn: txn, unit: unit}
}

// match returns the ordinals of the streams that satisfy every matcher. An empty list of
// matchers matches nothing.
func (u *unitIndex) match(ms []matcher) (*roaring.Bitmap, error) {
	var acc *roaring.Bitmap
	for _, m := range ms {
		s, err := u.matchOne(m)
		if err != nil {
			return nil, err
		}
		if m.negate {
			all, err := u.allStreams()
			if err != nil {
				return nil, err
			}
			s = roaring.AndNot(all, s)
		}
		if acc == nil {
			acc = s
		} else {
			acc.And(s)
		}
		if acc.IsEmpty() {
			return acc, nil
		}
	}
	if acc == nil {
		return roaring.New(), nil
	}
	return acc, nil
}

// matchOne returns the streams that satisfy the positive form of the matcher. The result
// is a new bitmap that the caller may modify.
func (u *unitIndex) matchOne(m matcher) (*roaring.Bitmap, error) {
	if m.re == nil {
		return u.equal(m.name, m.value)
	}
	return u.regexp(m.name, m.re)
}

func (u *unitIndex) allStreams() (*roaring.Bitmap, error) {
	if u.all == nil {
		all, err := u.postings.All(u.txn, u.unit)
		if err != nil {
			return nil, err
		}
		u.all = all
	}
	return u.all, nil
}

// absent returns the streams that do not have the label.
func (u *unitIndex) absent(name string) (*roaring.Bitmap, error) {
	all, err := u.allStreams()
	if err != nil {
		return nil, err
	}
	with, err := u.postings.Name(u.txn, u.unit, name)
	if err != nil {
		return nil, err
	}
	return roaring.AndNot(all, with), nil
}

// equal returns the streams whose value of the label is exactly value. The empty value
// matches the streams without the label.
func (u *unitIndex) equal(name string, value string) (*roaring.Bitmap, error) {
	if value == "" {
		return u.absent(name)
	}
	return u.postings.Value(u.txn, u.unit, name, value)
}

// regexp returns the streams whose value of the label matches re. That is a prefix scan
// over the values of the label name; the postings of values that do not match are not
// decoded. If re matches the empty string, the streams without the label match too.
func (u *unitIndex) regexp(name string, re *regexp.Regexp) (*roaring.Bitmap, error) {
	out, err := u.postings.OrValues(u.txn, u.unit, name, re.MatchString)
	if err != nil {
		return nil, err
	}
	if re.MatchString("") {
		absent, err := u.absent(name)
		if err != nil {
			return nil, err
		}
		out.Or(absent)
	}
	return out, nil
}
