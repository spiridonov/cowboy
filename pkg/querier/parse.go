package querier

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/structmeta"
)

// FilterType is a line filter operator.
type FilterType int

const (
	FilterContains    FilterType = iota // |= "text"
	FilterNotContains                   // != "text"
	FilterRegexp                        // |~ "re"
	FilterNotRegexp                     // !~ "re"
	// The filters of a line's structured metadata, `| name = "value"` and the others: a label that the line does not have is the empty
	// string, as it is in Loki.
	FilterMetaEqual     // | name = "value"
	FilterMetaNotEqual  // | name != "value"
	FilterMetaRegexp    // | name =~ "re"
	FilterMetaNotRegexp // | name !~ "re"
)

// LineFilter keeps or drops lines.
type LineFilter struct {
	Type  FilterType
	Value string
	// Name is the structured metadata label of a Filter...Meta filter.
	Name string
	re   *regexp.Regexp
}

// Keep reports whether the line passes the filter. meta is the line's structured metadata, packed.
func (f LineFilter) Keep(line, meta string) bool {
	switch f.Type {
	case FilterContains:
		return strings.Contains(line, f.Value)
	case FilterNotContains:
		return !strings.Contains(line, f.Value)
	case FilterRegexp:
		return f.re.MatchString(line)
	case FilterNotRegexp:
		return !f.re.MatchString(line)
	}
	v, _ := structmeta.Get(meta, f.Name)
	switch f.Type {
	case FilterMetaEqual:
		return v == f.Value
	case FilterMetaNotEqual:
		return v != f.Value
	case FilterMetaRegexp:
		return f.re.MatchString(v)
	default:
		return !f.re.MatchString(v)
	}
}

// ParseQuery parses the subset of LogQL the prototype evaluates itself: a stream
// selector followed by line filters and filters on structured metadata, for example
//
//	{app="web", env=~"prod|dev"} |= "error" != "timeout" |~ "code=5.." | trace_id="4bf92f35"
//
// Loki's engine replaces this once it is plugged in.
func ParseQuery(q string) ([]*corepb.Matcher, []LineFilter, error) {
	p := &parser{s: strings.TrimSpace(q)}
	ms, err := p.selector()
	if err != nil {
		return nil, nil, err
	}
	var fs []LineFilter
	for {
		p.skipSpace()
		if p.eof() {
			break
		}
		f, err := p.filter()
		if err != nil {
			return nil, nil, err
		}
		fs = append(fs, f)
	}
	return ms, fs, nil
}

type parser struct {
	s string
	i int
}

func (p *parser) eof() bool { return p.i >= len(p.s) }

func (p *parser) skipSpace() {
	for p.i < len(p.s) && unicode.IsSpace(rune(p.s[p.i])) {
		p.i++
	}
}

func (p *parser) errf(format string, a ...any) error {
	return fmt.Errorf("parse error at offset %d: %s", p.i, fmt.Sprintf(format, a...))
}

func (p *parser) selector() ([]*corepb.Matcher, error) {
	p.skipSpace()
	if p.eof() || p.s[p.i] != '{' {
		return nil, p.errf("expected a stream selector starting with '{'")
	}
	p.i++
	var ms []*corepb.Matcher
	for {
		p.skipSpace()
		if p.eof() {
			return nil, p.errf("unterminated selector")
		}
		if p.s[p.i] == '}' && len(ms) > 0 {
			p.i++
			break
		}
		start := p.i
		for p.i < len(p.s) && (p.s[p.i] == '_' || unicode.IsLetter(rune(p.s[p.i])) || (p.i > start && unicode.IsDigit(rune(p.s[p.i])))) {
			p.i++
		}
		if p.i == start {
			return nil, p.errf("expected a label name")
		}
		name := p.s[start:p.i]
		p.skipSpace()
		var typ corepb.MatchType
		switch {
		case strings.HasPrefix(p.s[p.i:], "=~"):
			typ, p.i = corepb.MatchType_MATCH_TYPE_REGEXP, p.i+2
		case strings.HasPrefix(p.s[p.i:], "!~"):
			typ, p.i = corepb.MatchType_MATCH_TYPE_NOT_REGEXP, p.i+2
		case strings.HasPrefix(p.s[p.i:], "!="):
			typ, p.i = corepb.MatchType_MATCH_TYPE_NOT_EQUAL, p.i+2
		case strings.HasPrefix(p.s[p.i:], "="):
			typ, p.i = corepb.MatchType_MATCH_TYPE_EQUAL, p.i+1
		default:
			return nil, p.errf("expected one of = != =~ !~ after %q", name)
		}
		p.skipSpace()
		val, err := p.str()
		if err != nil {
			return nil, err
		}
		if typ == corepb.MatchType_MATCH_TYPE_REGEXP || typ == corepb.MatchType_MATCH_TYPE_NOT_REGEXP {
			if _, err := regexp.Compile("^(?:" + val + ")$"); err != nil {
				return nil, p.errf("bad regular expression %q: %v", val, err)
			}
		}
		ms = append(ms, &corepb.Matcher{Name: name, Type: typ, Value: val})
		p.skipSpace()
		if !p.eof() && p.s[p.i] == ',' {
			p.i++
			continue
		}
		if !p.eof() && p.s[p.i] == '}' {
			p.i++
			break
		}
		return nil, p.errf("expected ',' or '}'")
	}
	// like Loki, a selector must name at least one label with a non-empty match
	for _, m := range ms {
		if (m.Type == corepb.MatchType_MATCH_TYPE_EQUAL && m.Value != "") || m.Type == corepb.MatchType_MATCH_TYPE_REGEXP && m.Value != "" && !matchesEmpty(m.Value) {
			return ms, nil
		}
	}
	return nil, fmt.Errorf("queries require at least one matcher that cannot match the empty value")
}

func matchesEmpty(re string) bool {
	r, err := regexp.Compile("^(?:" + re + ")$")
	return err == nil && r.MatchString("")
}

func (p *parser) filter() (LineFilter, error) {
	if strings.HasPrefix(p.s[p.i:], "|") && !strings.HasPrefix(p.s[p.i:], "|=") && !strings.HasPrefix(p.s[p.i:], "|~") {
		return p.metaFilter()
	}
	var t FilterType
	switch {
	case strings.HasPrefix(p.s[p.i:], "|="):
		t = FilterContains
	case strings.HasPrefix(p.s[p.i:], "!="):
		t = FilterNotContains
	case strings.HasPrefix(p.s[p.i:], "|~"):
		t = FilterRegexp
	case strings.HasPrefix(p.s[p.i:], "!~"):
		t = FilterNotRegexp
	default:
		return LineFilter{}, p.errf("expected a line filter (|= != |~ !~)")
	}
	p.i += 2
	p.skipSpace()
	val, err := p.str()
	if err != nil {
		return LineFilter{}, err
	}
	f := LineFilter{Type: t, Value: val}
	if t == FilterRegexp || t == FilterNotRegexp {
		if f.re, err = regexp.Compile(val); err != nil {
			return LineFilter{}, p.errf("bad regular expression %q: %v", val, err)
		}
	}
	return f, nil
}

// metaFilter reads `| name op "value"`, a filter on a line's structured metadata.
func (p *parser) metaFilter() (LineFilter, error) {
	p.i++ // the |
	p.skipSpace()
	start := p.i
	for p.i < len(p.s) && (p.s[p.i] == '_' || unicode.IsLetter(rune(p.s[p.i])) || (p.i > start && unicode.IsDigit(rune(p.s[p.i])))) {
		p.i++
	}
	if p.i == start {
		return LineFilter{}, p.errf("expected a label name after '|' (only filters on structured metadata are evaluated)")
	}
	name := p.s[start:p.i]
	p.skipSpace()
	var t FilterType
	switch {
	case strings.HasPrefix(p.s[p.i:], "=~"):
		t, p.i = FilterMetaRegexp, p.i+2
	case strings.HasPrefix(p.s[p.i:], "!~"):
		t, p.i = FilterMetaNotRegexp, p.i+2
	case strings.HasPrefix(p.s[p.i:], "!="):
		t, p.i = FilterMetaNotEqual, p.i+2
	case strings.HasPrefix(p.s[p.i:], "=="):
		t, p.i = FilterMetaEqual, p.i+2
	case strings.HasPrefix(p.s[p.i:], "="):
		t, p.i = FilterMetaEqual, p.i+1
	default:
		return LineFilter{}, p.errf("expected one of = != =~ !~ after %q", name)
	}
	p.skipSpace()
	val, err := p.str()
	if err != nil {
		return LineFilter{}, err
	}
	f := LineFilter{Type: t, Name: name, Value: val}
	if t == FilterMetaRegexp || t == FilterMetaNotRegexp {
		if f.re, err = regexp.Compile("^(?:" + val + ")$"); err != nil {
			return LineFilter{}, p.errf("bad regular expression %q: %v", val, err)
		}
	}
	return f, nil
}

// str reads a "double quoted" Go-style string or a `raw` string.
func (p *parser) str() (string, error) {
	if p.eof() {
		return "", p.errf("expected a string")
	}
	switch p.s[p.i] {
	case '`':
		end := strings.IndexByte(p.s[p.i+1:], '`')
		if end < 0 {
			return "", p.errf("unterminated raw string")
		}
		v := p.s[p.i+1 : p.i+1+end]
		p.i += end + 2
		return v, nil
	case '"':
		j := p.i + 1
		for j < len(p.s) {
			if p.s[j] == '\\' {
				j += 2
				continue
			}
			if p.s[j] == '"' {
				v, err := strconv.Unquote(p.s[p.i : j+1])
				if err != nil {
					return "", p.errf("bad string: %v", err)
				}
				p.i = j + 1
				return v, nil
			}
			j++
		}
		return "", p.errf("unterminated string")
	}
	return "", p.errf("expected a string")
}
