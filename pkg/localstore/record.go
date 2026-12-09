package localstore

import (
	"encoding/binary"
	"errors"

	"github.com/spiridonov/cowboy/pkg/chunk"
	rcd "github.com/spiridonov/cowboy/pkg/record"
)

// What the store keeps of a stream in a slice is its record (package record, the bytes the Distributor made and the staging object carried),
// with the number of the slice in front of it:
//
//	stored := seq(u64, big endian) record
//
// The records of a stream are kept one after another, in the order of their slices, in the blocks of the segments (segment.go); a record is
// never changed once it is stored. The body is compressed with zstd (package record), so what a record
// takes is about what its lines will take in a chunk, which is snappy: the cost of a record is the bytes of its body, and a run closes when its records
// cost as much as a chunk should be (the package comment).
var errShort = errors.New("localstore: short record")

// The forms of a record's body, and the bit that says it carries structured metadata.
const (
	formPlain  = rcd.FormPlain
	formSnappy = rcd.FormSnappy
	formZstd   = rcd.FormZstd
	formMeta   = rcd.FormMeta
)

// record is a decoded header and the undecoded body of a stored record.
type record struct {
	seq      uint64
	form     byte
	count    uint64
	plainLen uint64
	body     []byte
	sum      uint32
}

// encode returns the stored record of the lines of a stream in a slice, its size as a store that does not compress would count it (8 of the
// slice number, the header, and the plain bytes) and its cost.
func encode(seq uint64, es []chunk.Entry) (rec []byte, size, cost int64) {
	enc := rcd.Get()
	defer rcd.Put(enc)
	rec = make([]byte, 8, 8+len(es)*40)
	binary.BigEndian.PutUint64(rec, seq)
	rec, plain, cost := enc.Append(rec, es)
	return rec, plainSize(len(es), plain), cost
}

// encodeRecord makes the record of the lines of a stream (package record), without the number of a slice in front: the number goes in front when
// it is written to a block, and a record that came in a staging object is kept as it is. It returns the plain size and the cost of it.
func encodeRecord(es []chunk.Entry) (rec []byte, plain int, cost int64) {
	enc := rcd.Get()
	defer rcd.Put(enc)
	return enc.Append(make([]byte, 0, len(es)*40), es)
}

// plainSize is what a record of count entries whose plain bytes are plain long takes in a store that does not compress.
func plainSize(count, plain int) int64 {
	return int64(8 + 1 + uvarintLen(uint64(count)) + 2*uvarintLen(uint64(plain)) + 4 + plain)
}

func uvarintLen(x uint64) int {
	var b [binary.MaxVarintLen64]byte
	return binary.PutUvarint(b[:], x)
}

// wrap makes the stored record of a record that came in a staging object: the slice number in front of its bytes, in a buffer of its own.
func wrap(seq uint64, rec []byte) []byte {
	out := make([]byte, 8+len(rec))
	binary.BigEndian.PutUint64(out, seq)
	copy(out[8:], rec)
	return out
}

// decodeHeader reads one stored record from the front of b and returns it with its length. errShort means b ends inside the record; a
// checksum that does not match is ErrCorrupt.
func decodeHeader(b []byte) (record, int, error) {
	if len(b) < 9 {
		return record{}, 0, errShort
	}
	r, n, err := rcd.Parse(b[8:])
	switch {
	case errors.Is(err, rcd.ErrShort):
		return record{}, 0, errShort
	case err != nil:
		return record{}, 0, ErrCorrupt
	}
	if r.Check() != nil {
		return record{}, 0, ErrCorrupt
	}
	return record{seq: binary.BigEndian.Uint64(b), form: r.Form, count: r.Count, plainLen: r.PlainLen, body: r.Body, sum: r.Sum}, 8 + n, nil
}

// toRecord is the record of package record that a decoded header is.
func toRecord(r record) rcd.Record {
	return rcd.Record{Form: r.form, Count: r.count, PlainLen: r.plainLen, Body: r.body, Sum: r.sum}
}

// decodeBody returns the entries of a record: the lines are substrings of one string, so it costs one allocation (package record).
func decodeBody(r record) ([]chunk.Entry, error) {
	es, err := rcd.Record{Form: r.form, Count: r.count, PlainLen: r.plainLen, Body: r.body, Sum: r.sum}.Entries()
	if err != nil {
		return nil, ErrCorrupt
	}
	return es, nil
}

// walk calls fn for each record at the front of b, in order. A record cut short at the end ends the walk without an error: it is a record
// that was not written whole. A record that does not match its checksum is an error.
func walk(b []byte, fn func(r record) error) error {
	for len(b) > 0 {
		r, n, err := decodeHeader(b)
		if errors.Is(err, errShort) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := fn(r); err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}
