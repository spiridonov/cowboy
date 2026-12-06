// Package structmeta is the packed form of the structured metadata of a log line: the name and value pairs that Loki's push API
// carries next to the line (a trace id, a pod's UID), which are not part of the stream's identity and are not indexed. A line's
// metadata travels through Cowboy as one string, the packed form, so that a line costs no allocation for each pair (DESIGN.md, 5.1):
//
//	packed := ε                                              no metadata: the empty string
//	        | n(uvarint) { nameLen(uvarint) name valueLen(uvarint) value }*n
//
// The pairs are sorted by name and a name is there once, so the same metadata is the same string whatever order a client sent it in, and
// metadata compares and hashes as a string. A line without any is the empty string, which is what nearly every line of a stream
// that has none has.
package structmeta

import (
	"encoding/binary"
	"errors"
)

// Pair is one name and value.
type Pair struct{ Name, Value string }

// ErrBad means a packed string is not a packed form.
var ErrBad = errors.New("structmeta: bad packed metadata")

// Pack returns the packed form of the pairs: sorted by name, and where a name is repeated its last value. It returns "" for no pairs.
func Pack(ps []Pair) string {
	if len(ps) == 0 {
		return ""
	}
	return string(Append(nil, ps))
}

// Append appends the packed form of the pairs to dst. The pairs are not changed.
func Append(dst []byte, ps []Pair) []byte {
	switch len(ps) {
	case 0:
		return dst
	case 1:
		dst = binary.AppendUvarint(dst, 1)
		return appendPair(dst, ps[0])
	}
	sorted := true
	for i := 1; i < len(ps); i++ {
		if ps[i-1].Name >= ps[i].Name {
			sorted = false
			break
		}
	}
	if !sorted {
		// a few pairs, as an entry has: an insertion sort of a copy on the stack, which is stable, so that of the pairs that share a name the
		// last one sent stays
		var buf [32]Pair
		cp := buf[:0]
		if len(ps) > len(buf) {
			cp = make([]Pair, 0, len(ps))
		}
		cp = append(cp, ps...)
		for i := 1; i < len(cp); i++ {
			for j := i; j > 0 && cp[j-1].Name > cp[j].Name; j-- {
				cp[j-1], cp[j] = cp[j], cp[j-1]
			}
		}
		out := cp[:0]
		for i := range cp {
			if i+1 < len(cp) && cp[i+1].Name == cp[i].Name {
				continue
			}
			out = append(out, cp[i])
		}
		ps = out
	}
	dst = binary.AppendUvarint(dst, uint64(len(ps)))
	for _, p := range ps {
		dst = appendPair(dst, p)
	}
	return dst
}

func appendPair(dst []byte, p Pair) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(p.Name)))
	dst = append(dst, p.Name...)
	dst = binary.AppendUvarint(dst, uint64(len(p.Value)))
	return append(dst, p.Value...)
}

// Unpack returns the pairs of a packed string, in the order they are stored in (by name).
func Unpack(s string) ([]Pair, error) {
	if s == "" {
		return nil, nil
	}
	return AppendPairs(nil, s)
}

// AppendPairs appends the pairs of a packed string to dst, which a caller that reads many strings reuses. The names and the values are substrings
// of s.
func AppendPairs(dst []Pair, s string) ([]Pair, error) {
	if s == "" {
		return dst, nil
	}
	n, k := readUvarint(s)
	if k <= 0 || n > uint64(len(s)) {
		return dst, ErrBad
	}
	s = s[k:]
	from := len(dst)
	for i := uint64(0); i < n; i++ {
		var p Pair
		var ok bool
		if p.Name, s, ok = readString(s); !ok {
			return dst[:from], ErrBad
		}
		if p.Value, s, ok = readString(s); !ok {
			return dst[:from], ErrBad
		}
		dst = append(dst, p)
	}
	if len(s) != 0 {
		return dst[:from], ErrBad
	}
	return dst, nil
}

// readUvarint reads a uvarint from the front of s: the value and the bytes it took, or 0 bytes if there is none.
func readUvarint(s string) (v uint64, n int) {
	var shift uint
	for i := 0; i < len(s) && i < binary.MaxVarintLen64; i++ {
		b := s[i]
		v |= uint64(b&0x7f) << shift
		if b < 0x80 {
			return v, i + 1
		}
		shift += 7
	}
	return 0, 0
}

// readString reads a length and the bytes it counts from the front of s.
func readString(s string) (str, rest string, ok bool) {
	v, n := readUvarint(s)
	if n == 0 || v > uint64(len(s)-n) {
		return "", "", false
	}
	return s[n : n+int(v)], s[n+int(v):], true
}

// Get returns the value of a name in a packed string.
func Get(s, name string) (string, bool) {
	ps, err := Unpack(s)
	if err != nil {
		return "", false
	}
	for _, p := range ps {
		if p.Name == name {
			return p.Value, true
		}
	}
	return "", false
}

// Size is the number of bytes the pairs take as a client sent them: the names and values, which is what a limit on the metadata of a
// line counts.
func Size(ps []Pair) int {
	n := 0
	for _, p := range ps {
		n += len(p.Name) + len(p.Value)
	}
	return n
}

// PackedSize is Size of the pairs of a packed string: the bytes of their names and values. A string that is not a packed form counts
// what could be read of it.
func PackedSize(s string) int {
	if s == "" {
		return 0
	}
	n, k := readUvarint(s)
	if k == 0 {
		return 0
	}
	s = s[k:]
	total := 0
	for i := uint64(0); i < n; i++ {
		var a, b string
		var ok bool
		if a, s, ok = readString(s); !ok {
			break
		}
		if b, s, ok = readString(s); !ok {
			break
		}
		total += len(a) + len(b)
	}
	return total
}

// Valid says whether a string is a packed form that Unpack reads, with its pairs sorted by name and no name repeated, which is
// what Pack makes.
func Valid(s string) bool {
	ps, err := Unpack(s)
	if err != nil {
		return false
	}
	for i := 1; i < len(ps); i++ {
		if ps[i-1].Name >= ps[i].Name {
			return false
		}
	}
	return len(ps) > 0 || s == ""
}
