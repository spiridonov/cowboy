// Package record is the packed form of the lines of one stream that travel together: the entries of a stream in a push, in a staging object
// and in an Ingester's local store are the same bytes, made once by the Distributor and never taken apart until a flush builds a chunk of
// them (DESIGN.md 5.2, 5.5). Nothing in between decodes a line or compresses it again.
//
//	record := form(byte) count(uvarint) plainLen(uvarint) bodyLen(uvarint) crc32c(body)(u32, big endian) body
//	plain  := { tsDelta(zigzag varint) lineLen(uvarint) line [metaLen(uvarint) meta] }*count    tsDelta is from the previous entry, the first from 0
//	body   := plain (form 0), or plain compressed (form 1 with snappy, form 2 with zstd: bodyLen is the compressed length and plainLen the length of plain)
//
// Bit 2 of the form says that the entries carry structured metadata, packed (package structmeta): a length and the bytes after the line of each
// entry, 0 for a line that has none. A body is compressed when that makes it smaller. The compression is zstd's fastest level: a record is the
// lines of one stream in one staging object, a few lines of a thin stream, and zstd takes 28% less than snappy of them (0.36 of the plain bytes
// against 0.50 on the realistic load, for about twice the CPU), which is 28% less for every replica to write and for the objects to hold. A
// record that snappy compressed (form 1, written by an earlier version) is still read, and a chunk is snappy, as Loki's are: what a record takes is
// about what its lines will take in a chunk (Cost), to within a third.
package record

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"runtime"
	"sync"
	"unsafe"

	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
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
	FormSnappy byte = 1 // the entries, compressed with snappy (read, no longer written)
	FormZstd   byte = 2 // the entries, compressed with zstd's fastest level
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

// Cost is what the record's lines take in a chunk, as nearly as it can be told from the record alone, which is what the size of a run (localstore)
// needs: the same on every replica. A chunk is snappy, which makes of a log what zstd makes of it and half as much again (1.4 times of the lines of
// thin streams and 1.7 of the blocks of thick ones, on the realistic load), so a zstd body counts for one and a half times its bytes, and no more than
// the lines themselves.
func (r Record) Cost() int64 { return costOf(r.Form, uint64(len(r.Body)), r.PlainLen) }

func costOf(form byte, body, plain uint64) int64 {
	switch form &^ FormMeta {
	case FormZstd:
		return max(1, int64(min(plain, body+body/2)))
	case FormSnappy:
		return max(1, int64(body))
	}
	return max(1, int64(plain))
}

// Compressed says whether the body is compressed: the buffer that Entries decodes it into is PlainLen long.
func (r Record) Compressed() bool { return r.Form&^FormMeta != FormPlain }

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
	if base := r.Form &^ FormMeta; (base != FormPlain && base != FormSnappy && base != FormZstd) || r.PlainLen > MaxPlainLen || (base == FormPlain && r.PlainLen != bodyLen) {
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
	if r.Compressed() {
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
	switch r.Form &^ FormMeta {
	case FormSnappy:
		if n, err := snappy.DecodedLen(r.Body); err != nil || uint64(n) != r.PlainLen {
			return ErrCorrupt
		}
	case FormZstd:
		if !zstdFits(r.Body, r.PlainLen) {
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
	switch r.Form &^ FormMeta {
	case FormSnappy:
		if n, err := snappy.DecodedLen(r.Body); err != nil || uint64(n) != r.PlainLen || uint64(len(buf)) < r.PlainLen {
			return dst, ErrCorrupt
		}
		var err error
		if b, err = snappy.Decode(buf[:r.PlainLen], r.Body); err != nil {
			return dst, ErrCorrupt
		}
	case FormZstd:
		if !zstdFits(r.Body, r.PlainLen) || uint64(len(buf)) < r.PlainLen {
			return dst, ErrCorrupt
		}
		var err error
		if b, err = zstdDecoder().DecodeAll(r.Body, buf[:0]); err != nil || uint64(len(b)) != r.PlainLen {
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
	z := zstdEncoder().EncodeAll(plain, e.comp[:0])
	e.comp = z
	if len(z) < len(plain) {
		form, body = FormZstd|meta, z
	}
	cost = costOf(form, uint64(len(body)), uint64(len(plain)))
	dst = append(dst, form)
	dst = binary.AppendUvarint(dst, uint64(count))
	dst = binary.AppendUvarint(dst, uint64(len(plain)))
	dst = binary.AppendUvarint(dst, uint64(len(body)))
	dst = binary.BigEndian.AppendUint32(dst, crc32.Checksum(body, castagnoli))
	return append(dst, body...), len(plain), cost
}

// The zstd coder and decoder are shared by every goroutine (EncodeAll and DecodeAll are safe for it, up to as many at a time as there are
// processors, and wait beyond that). The window is a megabyte: a record is the lines of one stream in one object, and one of more than that is
// one of a stream that is thick, whose lines repeat within a block. The checksum is not written, a record has its own.
var (
	zstdEncoder = sync.OnceValue(func() *zstd.Encoder {
		e, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(runtime.GOMAXPROCS(0)),
			zstd.WithEncoderCRC(false), zstd.WithWindowSize(1<<20))
		if err != nil {
			panic("record: " + err.Error())
		}
		return e
	})
	zstdDecoder = sync.OnceValue(func() *zstd.Decoder {
		d, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(runtime.GOMAXPROCS(0)), zstd.WithDecoderMaxMemory(MaxPlainLen))
		if err != nil {
			panic("record: " + err.Error())
		}
		return d
	})
)

// zstdFits says whether a zstd frame is one that decodes to plain bytes, as far as its header can tell before anything is allocated: it says the
// length (RFC 8878, 3.1.1.1), which the encoder writes for a frame it makes in one piece (EncodeAll) but not for a frame of less than 256 bytes,
// which has no room for it, so a short one is taken on the length of its record. The header is read here, not by the library's Header, which
// allocates.
func zstdFits(body []byte, plain uint64) bool {
	if len(body) < 5 || binary.LittleEndian.Uint32(body) != 0xFD2FB528 {
		return false
	}
	d := body[4]
	single := d&0x20 != 0
	off := 5
	if !single {
		off++ // the window descriptor
	}
	off += [4]int{0, 1, 2, 4}[d&3] // the dictionary ID
	size := [4]int{0, 2, 4, 8}[d>>6]
	if size == 0 && single {
		size = 1
	}
	if size == 0 {
		return plain < 256
	}
	if len(body) < off+size {
		return false
	}
	var v uint64
	for i := size - 1; i >= 0; i-- {
		v = v<<8 | uint64(body[off+i])
	}
	if size == 2 {
		v += 256
	}
	return v == plain
}
