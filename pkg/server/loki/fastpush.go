package loki

import (
	"errors"
	"fmt"
	"math"
	"unsafe"

	"github.com/spiridonov/cowboy/pkg/distributor"
	"github.com/spiridonov/cowboy/pkg/structmeta"
)

// parsePush reads a push in Loki's native form, a logproto.PushRequest in protobuf, from the bytes snappy gave, and makes the Distributor's
// streams of it without copying a label set or a line: they are views of raw, which the entries keep alive until the push is written. The
// generated decoder makes a string for every label set and every line (and a slice for every entry's metadata); at the rate a gateway takes
// pushes that was a fifth of its CPU, in the allocations and the collection of them.
//
// The wire format is that of push.proto: a PushRequest is streams (1), a stream is its labels (1, a string) and its entries (2) and a hash (3),
// an entry is a timestamp (1: seconds (1) and nanoseconds (2)), the line (2), its structured metadata (3, repeated: a name (1) and a value (2))
// and its parsed labels (4). A field that it does not know is skipped.
func parsePush(raw []byte) ([]distributor.Stream, error) {
	var (
		streams []distributor.Stream
		entries = make([]distributor.Entry, 0, len(raw)/256+8)
		arena   = make([]byte, 0, len(raw)/16)
		pairs   []structmeta.Pair
	)
	for len(raw) > 0 {
		tag, rest, err := readTag(raw)
		if err != nil {
			return nil, err
		}
		field, wire := tag>>3, tag&7
		if field != 1 || wire != 2 {
			if raw, err = skip(rest, wire); err != nil {
				return nil, err
			}
			continue
		}
		body, rest, err := readBytes(rest)
		if err != nil {
			return nil, err
		}
		raw = rest
		var st distributor.Stream
		start := len(entries)
		for len(body) > 0 {
			tag, rest, err := readTag(body)
			if err != nil {
				return nil, err
			}
			field, wire := tag>>3, tag&7
			switch {
			case field == 1 && wire == 2:
				b, rest, err := readBytes(rest)
				if err != nil {
					return nil, err
				}
				st.Raw = view(b)
				body = rest
			case field == 2 && wire == 2:
				b, rest, err := readBytes(rest)
				if err != nil {
					return nil, err
				}
				var e distributor.Entry
				pairs = pairs[:0]
				if err := parseEntry(b, &e, &pairs); err != nil {
					return nil, err
				}
				if len(pairs) > 0 {
					if err := checkMeta(pairs); err != nil {
						return nil, err
					}
					from := len(arena)
					arena = structmeta.Append(arena, pairs)
					e.Meta = view(arena[from:])
				}
				entries = append(entries, e)
				body = rest
			default:
				if body, err = skip(rest, wire); err != nil {
					return nil, err
				}
			}
		}
		if st.Raw == "" {
			return nil, errors.New("bad push body: a stream has no labels")
		}
		st.Entries = entries[start:len(entries):len(entries)]
		streams = append(streams, st)
	}
	return streams, nil
}

// parseEntry reads an entry: its time, its line, and its metadata as pairs, which the caller packs.
func parseEntry(b []byte, e *distributor.Entry, pairs *[]structmeta.Pair) error {
	var sec, nanos int64
	for len(b) > 0 {
		tag, rest, err := readTag(b)
		if err != nil {
			return err
		}
		field, wire := tag>>3, tag&7
		switch {
		case field == 1 && wire == 2: // the timestamp
			ts, rest, err := readBytes(rest)
			if err != nil {
				return err
			}
			for len(ts) > 0 {
				tag, r2, err := readTag(ts)
				if err != nil {
					return err
				}
				if tag&7 == 0 && (tag>>3 == 1 || tag>>3 == 2) {
					v, r3, err := readVarint(r2)
					if err != nil {
						return err
					}
					if tag>>3 == 1 {
						sec = int64(v)
					} else {
						nanos = int64(int32(v))
					}
					ts = r3
					continue
				}
				if ts, err = skip(r2, tag&7); err != nil {
					return err
				}
			}
			b = rest
		case field == 2 && wire == 2: // the line
			l, rest, err := readBytes(rest)
			if err != nil {
				return err
			}
			e.Line = view(l)
			b = rest
		case field == 3 && wire == 2: // a pair of structured metadata
			pb, rest, err := readBytes(rest)
			if err != nil {
				return err
			}
			var p structmeta.Pair
			for len(pb) > 0 {
				tag, r2, err := readTag(pb)
				if err != nil {
					return err
				}
				if tag&7 == 2 && (tag>>3 == 1 || tag>>3 == 2) {
					v, r3, err := readBytes(r2)
					if err != nil {
						return err
					}
					if tag>>3 == 1 {
						p.Name = view(v)
					} else {
						p.Value = view(v)
					}
					pb = r3
					continue
				}
				if pb, err = skip(r2, tag&7); err != nil {
					return err
				}
			}
			*pairs = append(*pairs, p)
			b = rest
		default:
			if b, err = skip(rest, wire); err != nil {
				return err
			}
		}
	}
	ns, err := nanosOf(sec, nanos)
	if err != nil {
		return err
	}
	e.Ts = ns
	return nil
}

// nanosOf is the Unix nanosecond count of a timestamp. A time before 1970 is -1, which the Distributor refuses, as it does a negative one in a
// JSON push; one that has no count is refused here.
func nanosOf(sec, nanos int64) (int64, error) {
	switch {
	case sec < 0:
		return -1, nil
	case sec > math.MaxInt64/1_000_000_000-1:
		return 0, errors.New("a timestamp is after the year 2262")
	}
	return sec*1_000_000_000 + nanos, nil
}

var errTruncated = errors.New("bad push body: a field runs past the end")

// readVarint reads a varint from the front of b.
func readVarint(b []byte) (v uint64, rest []byte, err error) {
	var shift uint
	for i := 0; i < len(b) && i < 10; i++ {
		c := b[i]
		v |= uint64(c&0x7f) << shift
		if c < 0x80 {
			return v, b[i+1:], nil
		}
		shift += 7
	}
	return 0, nil, errTruncated
}

func readTag(b []byte) (tag uint64, rest []byte, err error) { return readVarint(b) }

// readBytes reads a length and that many bytes from the front of b.
func readBytes(b []byte) (v, rest []byte, err error) {
	n, rest, err := readVarint(b)
	if err != nil || n > uint64(len(rest)) {
		return nil, nil, errTruncated
	}
	return rest[:n], rest[n:], nil
}

// skip skips a field of the wire type that has its tag read.
func skip(b []byte, wire uint64) ([]byte, error) {
	switch wire {
	case 0:
		_, rest, err := readVarint(b)
		return rest, err
	case 1:
		if len(b) < 8 {
			return nil, errTruncated
		}
		return b[8:], nil
	case 2:
		_, rest, err := readBytes(b)
		return rest, err
	case 5:
		if len(b) < 4 {
			return nil, errTruncated
		}
		return b[4:], nil
	}
	return nil, fmt.Errorf("bad push body: not a push request: wire type %d", wire)
}

// view is a string over the bytes, which must not be changed while the string is used.
func view(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(&b[0], len(b))
}
