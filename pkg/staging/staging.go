// Package staging is the format of the objects Distributors write to the object
// store. An object holds the lines of many tenants and streams, grouped by the
// top bits of their Ingester shard key (a key bucket, `bits` bits wide, written in
// the header), so that any shard whose key range is a run of whole buckets owns one
// contiguous byte range of it and can read that range with a single ranged GET. A
// shard whose range is narrower than a bucket reads the frame of the bucket it is
// in and keeps its streams (DESIGN.md, 4.4).
//
//	object  := header frame*
//	header  := "CPB4" bits(u8) nGroups(u32) { bucket(u16) offset(u64) length(u32) }*
//	frame   := bucket(u16) payloadLen(u32) payload
//	payload := nTenants(uv) { len(uv) bytes }*  nStreams(uv) { tenantIdx(uv) id(u64) record }*
//
// A record is the lines of one stream, compressed on their own with snappy, by the Distributor (package record), and it is what an Ingester
// replica keeps: the Distributor is the one place the lines are compressed, and the replicas, which are three for every shard, copy the
// bytes. The frame is not compressed itself. It costs object-store volume, which a staging object has for a few minutes, and a stream that
// has a line in an object has a record of its own in it (about 20 bytes of header besides the body).
//
// A frame is self-delimiting and self-contained, so a range of consecutive frames decodes without the header or the rest of the object.
package staging

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"

	"github.com/evrblk/monstera/cluster"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/record"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

const (
	magic        = "CPB4"
	frameHeader  = 2 + 4
	maxFrameRaw  = 1 << 30
	headerFixed  = 4 + 1 + 4
	headerPerGrp = 2 + 8 + 4
)

// Entry is one log line (package record).
type Entry = record.Entry

// StreamData is the lines of one stream.
type StreamData struct {
	Tenant  string
	ID      ids.StreamID
	Key     cluster.ShardKey // set by the writer's caller; not stored in the object
	Entries []Entry
}

// Group locates one frame in an object.
type Group struct {
	Bucket uint16
	Offset int64
	Length int64
}

// Object is a finished staging object.
type Object struct {
	Data   []byte
	Groups []Group // ascending by bucket
	// Bits is the width of a bucket, in bits of the shard key.
	Bits int
}

// Builder collects streams and writes an Object. It is not safe for concurrent use.
type Builder struct {
	bits     int
	byBucket map[uint16][]StreamData
	size     int
}

// NewBuilder returns an empty builder for an object whose buckets are bits bits of the shard key wide
// (sharding.MinKeyBucketBits to sharding.MaxKeyBucketBits; Finish says no to any other).
func NewBuilder(bits int) *Builder { return &Builder{bits: bits, byBucket: map[uint16][]StreamData{}} }

// Add appends lines for a stream. Calls for the same (tenant, id) are merged.
func (b *Builder) Add(tenant string, id ids.StreamID, key cluster.ShardKey, entries []Entry) {
	if len(entries) == 0 {
		return
	}
	bk := sharding.KeyBucket(key, b.bits)
	for i := range b.byBucket[bk] {
		s := &b.byBucket[bk][i]
		if s.Tenant == tenant && s.ID == id {
			s.Entries = append(s.Entries, entries...)
			b.size += entrySize(entries)
			return
		}
	}
	b.byBucket[bk] = append(b.byBucket[bk], StreamData{Tenant: tenant, ID: id, Key: key, Entries: append([]Entry(nil), entries...)})
	b.size += entrySize(entries) + len(tenant) + 8
}

func entrySize(es []Entry) int {
	n := 0
	for _, e := range es {
		n += len(e.Line) + len(e.Meta) + 8
	}
	return n
}

// Size is the approximate raw size of what has been added.
func (b *Builder) Size() int { return b.size }

// Empty reports whether nothing was added.
func (b *Builder) Empty() bool { return len(b.byBucket) == 0 }

// Finish encodes the object. The output is deterministic for a given input.
func (b *Builder) Finish() (*Object, error) {
	if !sharding.ValidKeyBucketBits(b.bits) {
		return nil, fmt.Errorf("staging: %d bucket bits", b.bits)
	}
	buckets := make([]int, 0, len(b.byBucket))
	for k := range b.byBucket {
		buckets = append(buckets, int(k))
	}
	sort.Ints(buckets)

	frames := make([][]byte, len(buckets))
	for i, bk := range buckets {
		f, err := encodeFrame(uint16(bk), b.byBucket[uint16(bk)])
		if err != nil {
			return nil, err
		}
		frames[i] = f
	}

	hdrLen := headerFixed + headerPerGrp*len(buckets)
	out := make([]byte, 0, hdrLen+totalLen(frames))
	out = append(out, magic...)
	out = append(out, byte(b.bits))
	out = binary.BigEndian.AppendUint32(out, uint32(len(buckets)))
	groups := make([]Group, len(buckets))
	off := int64(hdrLen)
	for i, bk := range buckets {
		groups[i] = Group{Bucket: uint16(bk), Offset: off, Length: int64(len(frames[i]))}
		out = binary.BigEndian.AppendUint16(out, uint16(bk))
		out = binary.BigEndian.AppendUint64(out, uint64(off))
		out = binary.BigEndian.AppendUint32(out, uint32(len(frames[i])))
		off += int64(len(frames[i]))
	}
	for _, f := range frames {
		out = append(out, f...)
	}
	return &Object{Data: out, Groups: groups, Bits: b.bits}, nil
}

func totalLen(fs [][]byte) int {
	n := 0
	for _, f := range fs {
		n += len(f)
	}
	return n
}

func encodeFrame(bucket uint16, streams []StreamData) ([]byte, error) {
	sort.SliceStable(streams, func(i, j int) bool {
		if streams[i].Tenant != streams[j].Tenant {
			return streams[i].Tenant < streams[j].Tenant
		}
		return streams[i].ID < streams[j].ID
	})
	var tenants []string
	tenantIdx := map[string]int{}
	for _, s := range streams {
		if _, ok := tenantIdx[s.Tenant]; !ok {
			tenantIdx[s.Tenant] = len(tenants)
			tenants = append(tenants, s.Tenant)
		}
	}

	var p []byte
	p = binary.AppendUvarint(p, uint64(len(tenants)))
	for _, t := range tenants {
		p = binary.AppendUvarint(p, uint64(len(t)))
		p = append(p, t...)
	}
	p = binary.AppendUvarint(p, uint64(len(streams)))
	enc := record.Get()
	defer record.Put(enc)
	for _, s := range streams {
		p = binary.AppendUvarint(p, uint64(tenantIdx[s.Tenant]))
		p = binary.BigEndian.AppendUint64(p, uint64(s.ID))
		p, _, _ = enc.Append(p, s.Entries)
	}
	if len(p) > maxFrameRaw {
		return nil, fmt.Errorf("staging: frame of %d bytes is too large", len(p))
	}
	f := make([]byte, 0, frameHeader+len(p))
	f = binary.BigEndian.AppendUint16(f, bucket)
	f = binary.BigEndian.AppendUint32(f, uint32(len(p)))
	f = append(f, p...)
	return f, nil
}

// BucketRanges is the object's index as the StagingService stores it: for each non-empty key
// bucket, where its frame is.
func (o *Object) BucketRanges() []*corepb.BucketRange {
	out := make([]*corepb.BucketRange, len(o.Groups))
	for i, g := range o.Groups {
		out[i] = &corepb.BucketRange{Bucket: uint32(g.Bucket), Offset: g.Offset, Length: g.Length}
	}
	return out
}

// GroupsOf converts a stored bucket index back to groups.
func GroupsOf(rs []*corepb.BucketRange) []Group {
	out := make([]Group, len(rs))
	for i, r := range rs {
		out[i] = Group{Bucket: uint16(r.Bucket), Offset: r.Offset, Length: r.Length}
	}
	return out
}

// Range is RangeOf over the object's own groups and bits.
func (o *Object) Range(lo, hi uint32) (off, length int64, keyLo, keyHi uint32, ok bool) {
	return RangeOf(o.Groups, o.Bits, lo, hi)
}

// RangeOf returns the byte range of the frames of the buckets that meet the key range [lo, hi], for an object
// whose buckets are bits wide, and the keys of the buckets that meet it as a whole: keyLo is the first key of the
// bucket of lo and keyHi the last key of the bucket of hi. The range need not be aligned to buckets: when the buckets
// are coarser than the range, the keys are wider than it and the caller keeps only what is in its range. ok is false
// when no bucket that meets the range has a frame; the keys are still the buckets' keys.
func RangeOf(groups []Group, bits int, lo, hi uint32) (off, length int64, keyLo, keyHi uint32, ok bool) {
	blo, bhi := sharding.KeyBucket(cluster.ShardKey(lo), bits), sharding.KeyBucket(cluster.ShardKey(hi), bits)
	keyLo, _ = sharding.BucketKeys(blo, bits)
	_, keyHi = sharding.BucketKeys(bhi, bits)
	first, last := -1, -1
	for i, g := range groups {
		if g.Bucket >= blo && g.Bucket <= bhi {
			if first < 0 {
				first = i
			}
			last = i
		}
	}
	if first < 0 {
		return 0, 0, keyLo, keyHi, false
	}
	return groups[first].Offset, groups[last].Offset + groups[last].Length - groups[first].Offset, keyLo, keyHi, true
}

// Decode decodes a byte range made of whole frames into the entries of its streams. A reader that only keeps the records, as an Ingester
// replica does, uses Walk.
func Decode(b []byte) ([]StreamData, error) {
	var out []StreamData
	err := Walk(b, func(tenant string, id ids.StreamID, rec []byte) error {
		r, _, err := record.Parse(rec)
		if err == nil {
			err = r.Check()
		}
		if err != nil {
			return err
		}
		es, err := r.Entries()
		if err != nil {
			return err
		}
		out = append(out, StreamData{Tenant: tenant, ID: id, Entries: es})
		return nil
	})
	return out, err
}

// Walk calls fn for every stream of a byte range made of whole frames, in the order they are in, with the record of its lines: bytes of b, which
// fn must copy if it keeps them (record.Parse reads them; localstore keeps them). The tenant is a string of its own.
func Walk(b []byte, fn func(tenant string, id ids.StreamID, rec []byte) error) error {
	for len(b) > 0 {
		if len(b) < frameHeader {
			return errors.New("staging: truncated frame header")
		}
		n := binary.BigEndian.Uint32(b[2:6])
		if n > maxFrameRaw || int64(n) > int64(len(b)-frameHeader) {
			return errors.New("staging: bad frame length")
		}
		if err := walkPayload(b[frameHeader:frameHeader+int(n)], fn); err != nil {
			return err
		}
		b = b[frameHeader+int(n):]
	}
	return nil
}

type reader struct {
	b   []byte
	err error
}

func (r *reader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.err = errors.New("staging: bad varint")
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *reader) bytes(n uint64) []byte {
	if r.err != nil {
		return nil
	}
	if n > uint64(len(r.b)) {
		r.err = errors.New("staging: truncated payload")
		return nil
	}
	v := r.b[:n]
	r.b = r.b[n:]
	return v
}

func walkPayload(p []byte, fn func(tenant string, id ids.StreamID, rec []byte) error) error {
	r := &reader{b: p}
	nt := r.uvarint()
	if nt > uint64(len(p)) {
		return errors.New("staging: bad tenant count")
	}
	tenants := make([]string, 0, nt)
	for i := uint64(0); i < nt; i++ {
		n := r.uvarint()
		tenants = append(tenants, string(r.bytes(n)))
	}
	ns := r.uvarint()
	if r.err != nil || ns > uint64(len(p)) {
		return errors.New("staging: bad stream count")
	}
	for i := uint64(0); i < ns; i++ {
		ti := r.uvarint()
		idb := r.bytes(8)
		if r.err != nil || ti >= uint64(len(tenants)) {
			return errors.New("staging: bad stream header")
		}
		_, n, err := record.Parse(r.b)
		if err != nil {
			return fmt.Errorf("staging: %w", err)
		}
		if err := fn(tenants[ti], ids.StreamID(binary.BigEndian.Uint64(idb)), r.b[:n]); err != nil {
			return err
		}
		r.b = r.b[n:]
	}
	if len(r.b) != 0 {
		return errors.New("staging: trailing bytes in frame")
	}
	return nil
}

// ReadHeader parses the header of a whole object, for tools and tests: the bucket bits and the groups.
func ReadHeader(data []byte) (bits int, groups []Group, err error) {
	if len(data) < headerFixed || !bytes.Equal(data[:4], []byte(magic)) {
		return 0, nil, errors.New("staging: bad magic")
	}
	bits = int(data[4])
	if !sharding.ValidKeyBucketBits(bits) {
		return 0, nil, fmt.Errorf("staging: %d bucket bits", bits)
	}
	n := int(binary.BigEndian.Uint32(data[5:9]))
	if n < 0 || len(data) < headerFixed+n*headerPerGrp {
		return 0, nil, errors.New("staging: truncated header")
	}
	gs := make([]Group, n)
	p := data[headerFixed:]
	for i := range gs {
		gs[i] = Group{Bucket: binary.BigEndian.Uint16(p), Offset: int64(binary.BigEndian.Uint64(p[2:])), Length: int64(binary.BigEndian.Uint32(p[10:]))}
		p = p[headerPerGrp:]
	}
	return bits, gs, nil
}
