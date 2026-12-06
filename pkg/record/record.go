// Package record is the packed form of the lines of one stream that travel together: the entries of a stream in a push, in a staging object
// and in an Ingester's local store are the same bytes, made once by the Distributor and never taken apart until a flush builds a chunk of
// them (DESIGN.md 5.2, 5.5). Nothing in between decodes a line or compresses it again.
//
//	record := form(byte) count(uvarint) plainLen(uvarint) bodyLen(uvarint) crc32c(body)(u32, big endian) body
//	plain  := { tsDelta(zigzag varint) lineLen(uvarint) line [metaLen(uvarint) meta] }*count    tsDelta is from the previous entry, the first from 0
//	body   := plain (form 0), or plain compressed with snappy (form 1: bodyLen is the compressed length and plainLen the length of plain)
//
// Bit 2 of the form says that the entries carry structured metadata, packed (package structmeta): a length and the bytes after the line of each
// entry, 0 for a line that has none. A body is compressed when that makes it smaller. The compression is snappy, the compression of the chunk the
// lines end up in, so what a record takes is about what its lines will take in a chunk (Cost), and it takes about half of the CPU of zstd's
// fastest level, both ways.
package record

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"sync"
	"unsafe"

	"github.com/golang/snappy"
)

// Entry is one log line: its time in Unix nanoseconds, the line, and its structured metadata in the packed form of package structmeta
// (empty for a line that has none). The metadata is stored with the line and is not part of the line's identity: two entries with the same
// time and the same line are one, whatever their metadata.
type Entry struct {
	Ts   int64
	Line string
	Meta string
}

// The forms a body is stored in.
const (
	FormPlain  byte = 0 // the entries, as they are
	FormSnappy byte = 1 // the entries, compressed with snappy
	// FormMeta is a bit of the form: the entries carry structured metadata.
	FormMeta byte = 4
)

// MaxPlainLen bounds what a record may say its entries take, so that a header that is damaged cannot make a reader allocate a lot.
const MaxPlainLen = 1 << 30

// ErrCorrupt means a record is complete but does not match its checksum or does not decode.
var ErrCorrupt = errors.New("record: corrupt")

// ErrShort means a buffer ends inside a record.
var ErrShort = errors.New("record: short")

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Record is a parsed record: its header, and its body, which is a part of the buffer it was parsed from.
type Record struct {
	Form     byte
	Count    uint64
	PlainLen uint64
	Body     []byte
	Sum      uint32
}

// Cost is what the record's lines take in a chunk, as nearly as it can be told from the record alone: what its body takes (a chunk is snappy
// too). It is the same on every replica, which is what the size of a run (localstore) needs.
func (r Record) Cost() int64 {
	if r.Form&^FormMeta == FormSnappy {
		return int64(len(r.Body))
	}
	return int64(r.PlainLen)
}

// Parse reads one record from the front of b and returns it with its length. ErrShort means b ends inside the record. The checksum is not
// checked (Check), because the one place that reads a record in volume, a replica that keeps it, has no use for the lines.
func Parse(b []byte) (Record, int, error) {
	if len(b) < 1 {
		return Record{}, 0, ErrShort
	}
	r := Record{Form: b[0]}
	off := 1
	var fields [3]uint64 // count, plainLen, bodyLen
	for i := range fields {
		v, n := binary.Uvarint(b[off:])
		if n <= 0 {
			return Record{}, 0, ErrShort
		}
		fields[i] = v
		off += n
	}
	r.Count, r.PlainLen = fields[0], fields[1]
	bodyLen := fields[2]
	if len(b)-off < 4 || uint64(len(b)-off-4) < bodyLen {
		return Record{}, 0, ErrShort
	}
	r.Sum = binary.BigEndian.Uint32(b[off:])
	off += 4
	r.Body = b[off : off+int(bodyLen)]
	if base := r.Form &^ FormMeta; (base != FormPlain && base != FormSnappy) || r.PlainLen > MaxPlainLen || (base == FormPlain && r.PlainLen != bodyLen) {
		return Record{}, 0, ErrCorrupt
	}
	return r, off + int(bodyLen), nil
}

// Check says whether the body matches the record's checksum.
func (r Record) Check() error {
	if crc32.Checksum(r.Body, castagnoli) != r.Sum {
		return ErrCorrupt
	}
	return nil
}

// Entries returns the entries of a record, whose checksum the caller has checked (Check) if it wants it checked. The lines and the metadata
// are substrings of one string that holds the record's plain bytes, so decoding a record costs the one allocation, not one for each line; the
// string is not changed afterwards, and lives as long as an entry that points into it does.
func (r Record) Entries() ([]Entry, error) {
	if err := r.Valid(); err != nil {
		return nil, err
	}
	var buf []byte
	if r.Form&^FormMeta == FormSnappy {
		buf = make([]byte, r.PlainLen)
	}
	return r.AppendEntries(make([]Entry, 0, r.Count), buf)
}

// Valid checks what the header says against the body, before anything is allocated for what it says: the plain length of a compressed body is what
// the body decodes to, and the count of entries is not more than the length can hold (two bytes an entry at the least).
func (r Record) Valid() error {
	if r.Count > r.PlainLen/2 {
		return ErrCorrupt
	}
	if r.Form&^FormMeta == FormSnappy {
		if n, err := snappy.DecodedLen(r.Body); err != nil || uint64(n) != r.PlainLen {
			return ErrCorrupt
		}
	}
	return nil
}

// AppendEntries appends the entries of the record to dst. A compressed body is decoded into buf, which must be as long as PlainLen and is the
// memory of the strings of the entries, so it must not be used again; buf is not looked at for a body that is not compressed. A caller that
// reads many records takes one buffer, and one slice of entries, for all of them.
func (r Record) AppendEntries(dst []Entry, buf []byte) ([]Entry, error) {
	b := r.Body
	if r.Form&^FormMeta == FormSnappy {
		if n, err := snappy.DecodedLen(r.Body); err != nil || uint64(n) != r.PlainLen || uint64(len(buf)) < r.PlainLen {
			return dst, ErrCorrupt
		}
		var err error
		if b, err = snappy.Decode(buf[:r.PlainLen], r.Body); err != nil {
			return dst, ErrCorrupt
		}
	}
	if r.Count > uint64(len(b))/2 { // an entry takes two bytes at the least (three with metadata, which is not checked)
		return dst, ErrCorrupt
	}
	if len(b) == 0 {
		return dst, nil
	}
	// b is memory that nobody writes to again: the body of a record, or the buffer it was decoded into. It is the strings' memory
	all := unsafe.String(unsafe.SliceData(b), len(b))
	ts := int64(0)
	off := 0
	for i := uint64(0); i < r.Count; i++ {
		d, n := binary.Varint(b[off:])
		if n <= 0 {
			return dst, ErrCorrupt
		}
		off += n
		l, n := binary.Uvarint(b[off:])
		if n <= 0 || uint64(len(b)-off-n) < l {
			return dst, ErrCorrupt
		}
		off += n
		ts += d
		e := Entry{Ts: ts, Line: all[off : off+int(l)]}
		off += int(l)
		if r.Form&FormMeta != 0 {
			ml, n := binary.Uvarint(b[off:])
			if n <= 0 || uint64(len(b)-off-n) < ml {
				return dst, ErrCorrupt
			}
			off += n
			e.Meta = all[off : off+int(ml)]
			off += int(ml)
		}
		dst = append(dst, e)
	}
	if off != len(b) {
		return dst, ErrCorrupt
	}
	return dst, nil
}

// Encoder makes records. It keeps the buffers it works in, so it is not safe for use by more than one goroutine; Get gives one from a pool.
type Encoder struct {
	plain, comp []byte
}

var encoders = sync.Pool{New: func() any { return new(Encoder) }}

// Get returns an Encoder; Put gives it back.
func Get() *Encoder { return encoders.Get().(*Encoder) }

// Put returns an Encoder to the pool.
func Put(e *Encoder) { encoders.Put(e) }

// Append appends the record of the entries to dst and returns it, with the size the entries take as plain (the length of the record's plain
// bytes) and the record's cost.
func (e *Encoder) Append(dst []byte, es []Entry) (out []byte, plainLen int, cost int64) {
	plain := e.plain[:0]
	var meta byte
	for i := range es {
		if es[i].Meta != "" {
			meta = FormMeta
			break
		}
	}
	prev := int64(0)
	for i := range es {
		x := &es[i]
		plain = binary.AppendVarint(plain, x.Ts-prev)
		prev = x.Ts
		plain = binary.AppendUvarint(plain, uint64(len(x.Line)))
		plain = append(plain, x.Line...)
		if meta != 0 {
			plain = binary.AppendUvarint(plain, uint64(len(x.Meta)))
			plain = append(plain, x.Meta...)
		}
	}
	e.plain = plain
	return e.AppendPlain(dst, len(es), plain, meta)
}

// AppendPlain appends the record of entries that are encoded already (count of them, plain bytes, meta the FormMeta bit or 0), compressing
// the body if that makes it smaller.
func (e *Encoder) AppendPlain(dst []byte, count int, plain []byte, meta byte) (out []byte, plainLen int, cost int64) {
	form, body := FormPlain|meta, plain
	if need := snappy.MaxEncodedLen(len(plain)); cap(e.comp) < need {
		e.comp = make([]byte, need)
	}
	z := snappy.Encode(e.comp[:cap(e.comp)], plain)
	cost = int64(len(plain))
	if len(z) < len(plain) {
		form, body = FormSnappy|meta, z
		cost = int64(len(z))
	}
	dst = append(dst, form)
	dst = binary.AppendUvarint(dst, uint64(count))
	dst = binary.AppendUvarint(dst, uint64(len(plain)))
	dst = binary.AppendUvarint(dst, uint64(len(body)))
	dst = binary.BigEndian.AppendUint32(dst, crc32.Checksum(body, castagnoli))
	return append(dst, body...), len(plain), max(cost, 1)
}
