// Package chunk is the final storage format of the prototype: the classic Loki chunk. A chunk holds the lines of one
// stream in time order, in Loki's own chunk encoding (`pkg/chunkenc`), and is stored as one object whose key is
// derived from the tenant, the stream and the chunk's time range and checksum (Key). See DESIGN.md, 5.7.
//
// Building is deterministic: the same lines always give the same bytes, hence the same checksum and the same key, so
// a flush that is repeated by a new leader writes the same objects again instead of new ones.
package chunk

import (
	"cmp"
	"context"
	"fmt"
	"hash/crc32"
	"math"
	"net/url"
	"slices"
	"time"

	"github.com/grafana/loki/v3/pkg/chunkenc"
	"github.com/grafana/loki/v3/pkg/compression"
	"github.com/grafana/loki/v3/pkg/logproto"
	"github.com/grafana/loki/v3/pkg/logql/log"
	"github.com/prometheus/prometheus/model/labels"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/record"
	"github.com/spiridonov/cowboy/pkg/structmeta"
)

const (
	// BlockBytes is the raw size at which a chunk closes a block (Loki's default, 256 KiB). The local store measures a run in units of
	// this size (EncodedSize).
	BlockBytes = 256 << 10
	// TargetBytes is the size of a chunk, 2.5 MiB compressed, that a run is cut at by default (DESIGN.md, 5.7). Loki's own target is
	// 1.5 MiB.
	TargetBytes = 2621440

	blockSize = BlockBytes

	// Encoding is the chunk's compression. Snappy is Loki's default.
	encoding = compression.Snappy
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Entry is one log line (package record): its time, the line, and its structured metadata in the packed form (package structmeta), empty for a
// line that has none. The metadata is stored with the line in the chunk (Loki's V4 format, which keeps it next to the line and out of the
// index), and is not part of a line's identity: two entries that have the same time and the same line are one, whatever their metadata
// (SortDedup).
type Entry = record.Entry

// logEntries makes the entries that Loki's chunk takes, from ours, one after another in the same one: its metadata slice is reused (a chunk
// copies what it keeps), which at a line a time is the difference of an allocation for each.
type logEntries struct {
	le    logproto.Entry
	pairs []structmeta.Pair
	ads   []logproto.LabelAdapter
}

// of fills the entry for e and returns it. The next call changes it.
func (l *logEntries) of(e Entry) (*logproto.Entry, error) {
	l.le.Timestamp = time.Unix(0, e.Ts)
	l.le.Line = e.Line
	l.le.StructuredMetadata = nil
	if e.Meta != "" {
		var err error
		if l.pairs, err = structmeta.AppendPairs(l.pairs[:0], e.Meta); err != nil {
			return nil, fmt.Errorf("chunk: %w", err)
		}
		l.ads = l.ads[:0]
		for _, p := range l.pairs {
			l.ads = append(l.ads, logproto.LabelAdapter{Name: p.Name, Value: p.Value})
		}
		l.le.StructuredMetadata = l.ads
	}
	return &l.le, nil
}

// SortDedup returns the entries ordered by timestamp, with entries that repeat a timestamp and a line dropped. The
// input is not changed (and is returned as it is when it needs nothing). Entries that are in order already, as the lines of one stream mostly are, are not sorted again (a stable sort
// of what is in order is what it was, so the result is the same), and the others are sorted with the generic stable sort, which does
// not swap its 24-byte entries through reflection: on a node at 2.4 GB/s of pushes the stable sort of sort.SliceStable was 16% of
// the CPU, from the size measure of every record block (localstore) and the flush.
func SortDedup(in []Entry) []Entry {
	// the lines of a stream are in order and have no two the same time, nearly always: then they are what they should be, and are not copied
	// (the callers do not change the entries either)
	strict := true
	for i := 1; i < len(in); i++ {
		if in[i].Ts <= in[i-1].Ts {
			strict = false
			break
		}
	}
	if strict {
		return in
	}
	es := append([]Entry(nil), in...)
	inOrder := true
	for i := 1; i < len(es); i++ {
		if es[i].Ts < es[i-1].Ts {
			inOrder = false
			break
		}
	}
	if !inOrder {
		slices.SortStableFunc(es, func(a, b Entry) int { return cmp.Compare(a.Ts, b.Ts) })
	}
	out := es[:0]
	for i := 0; i < len(es); i++ {
		dup := false
		for k := len(out) - 1; k >= 0 && out[k].Ts == es[i].Ts; k-- {
			if out[k].Line == es[i].Line {
				dup = true
				break
			}
		}
		if !dup {
			out = append(out, es[i])
		}
	}
	return out
}

// Chunk is one built chunk.
type Chunk struct {
	Data []byte
	// From and Through are the timestamps of the first and the last line, both included.
	From, Through int64
	Entries       int64
	// Checksum is the CRC-32C of Data.
	Checksum uint32
}

// Ref is the reference the Indexer keeps for the chunk.
func (c *Chunk) Ref() *corepb.ChunkRef {
	return &corepb.ChunkRef{From: c.From, Through: c.Through, Entries: c.Entries, Size: int64(len(c.Data)), Checksum: c.Checksum}
}

// Millis is the time range of a chunk in the milliseconds that Loki's chunk references carry: the start is rounded down and the end up
// (Loki's util.RoundToMilliseconds), so that a range that overlaps the chunk in nanoseconds overlaps it in milliseconds. The object key of a
// chunk is made of these, which is what lets Loki's chunk fetcher, which only has the millisecond reference, name the object.
func Millis(from, through int64) (fromMs, throughMs int64) {
	fromMs, throughMs = from/1e6, through/1e6
	if through%1e6 != 0 {
		throughMs++
	}
	return fromMs, throughMs
}

// Key is the object key of a chunk. The tenant is escaped, the stream ID is fixed width, and the time range (in milliseconds, Millis) and the
// checksum make the key unique to the content, as in Loki's own chunk keys.
func Key(tenant string, id ids.StreamID, ref *corepb.ChunkRef) string {
	fromMs, throughMs := Millis(ref.From, ref.Through)
	return KeyOfMillis(tenant, id, fromMs, throughMs, ref.Checksum)
}

// KeyOfMillis is Key for a chunk reference in milliseconds, as Loki's chunk fetcher has it.
func KeyOfMillis(tenant string, id ids.StreamID, fromMs, throughMs int64, checksum uint32) string {
	return fmt.Sprintf("chunks/%s/%016x/%x:%x:%x", url.PathEscape(tenant), uint64(id), uint64(fromMs), uint64(throughMs), checksum)
}

// EncodedSize is the size in bytes of the chunk that Build makes of the entries when they fit in one: the entries are sorted and
// deduplicated as Build does and nothing is cut by size. The local store measures a run by it (DESIGN.md, 5.7), so the size of a run
// is the size of its chunk. The same entries always give the same size.
func EncodedSize(entries []Entry) (int, error) {
	es := SortDedup(entries)
	if len(es) == 0 {
		return 0, nil
	}
	c := chunkenc.NewMemChunk(chunkenc.ChunkFormatV4, encoding, chunkenc.UnorderedWithStructuredMetadataHeadBlockFmt, blockSize, math.MaxInt32)
	var l logEntries
	for _, e := range es {
		le, err := l.of(e)
		if err != nil {
			return 0, err
		}
		if _, err := c.Append(le); err != nil {
			return 0, fmt.Errorf("chunk: append: %w", err)
		}
	}
	if err := c.Close(); err != nil {
		return 0, err
	}
	data, err := c.Bytes()
	if err != nil {
		return 0, err
	}
	return len(data), nil
}

// Build cuts the lines of one stream into chunks. The lines may come in any order and may repeat: they are sorted and
// deduplicated first. A chunk is closed when the next line does not fit under limit bytes (compressed; the usual limit is
// TargetBytes, and a flush passes a larger one, because a run is cut to the size of a chunk before it gets here and the limit is
// only a guard for a run that one huge record overshoots), so the chunks of a stream do not overlap and come in time order. No lines
// give no chunks.
func Build(entries []Entry, limit int) ([]Chunk, error) {
	es := SortDedup(entries)
	var out []Chunk
	var cur *chunkenc.MemChunk
	var from, through, n int64
	finish := func() error {
		if cur == nil {
			return nil
		}
		if err := cur.Close(); err != nil {
			return err
		}
		data, err := cur.Bytes()
		if err != nil {
			return err
		}
		out = append(out, Chunk{Data: data, From: from, Through: through, Entries: n, Checksum: crc32.Checksum(data, castagnoli)})
		cur = nil
		return nil
	}
	var l logEntries
	for _, e := range es {
		le, err := l.of(e)
		if err != nil {
			return nil, err
		}
		if cur != nil && !cur.SpaceFor(le) {
			if err := finish(); err != nil {
				return nil, err
			}
		}
		if cur == nil {
			cur = chunkenc.NewMemChunk(chunkenc.ChunkFormatV4, encoding, chunkenc.UnorderedWithStructuredMetadataHeadBlockFmt, blockSize, limit)
			from, n = e.Ts, 0
		}
		if _, err := cur.Append(le); err != nil {
			return nil, fmt.Errorf("chunk: append: %w", err)
		}
		through = e.Ts
		n++
	}
	if err := finish(); err != nil {
		return nil, err
	}
	return out, nil
}

// Verify checks the bytes of a chunk object against its reference: the size and the checksum. The decoder does
// not catch every flipped byte, so a reader verifies before it decodes.
func Verify(data []byte, ref *corepb.ChunkRef) error {
	if int64(len(data)) != ref.Size {
		return fmt.Errorf("chunk: %d bytes, the index says %d", len(data), ref.Size)
	}
	if got := crc32.Checksum(data, castagnoli); got != ref.Checksum {
		return fmt.Errorf("chunk: checksum %08x, the index says %08x", got, ref.Checksum)
	}
	return nil
}

// Mem makes a chunk in memory of entries that are in order and have no duplicates (what a replica's recent read returns), not compressed: Loki's
// iterators read it as they read a chunk of the bucket, so the lines that the Ingesters hold go through the same pipeline code, and give the
// same labels, as the ones that come from objects.
func Mem(entries []Entry) (*chunkenc.MemChunk, error) {
	mc := chunkenc.NewMemChunk(chunkenc.ChunkFormatV4, compression.None, chunkenc.UnorderedWithStructuredMetadataHeadBlockFmt, blockSize, 0)
	var l logEntries
	for _, e := range entries {
		le, err := l.of(e)
		if err != nil {
			return nil, err
		}
		if _, err := mc.Append(le); err != nil {
			return nil, fmt.Errorf("chunk: append: %w", err)
		}
	}
	return mc, nil
}

// VerifyChecksum checks the bytes of a chunk object against the checksum alone, which is all that Loki's chunk reference has.
func VerifyChecksum(data []byte, checksum uint32) error {
	if got := crc32.Checksum(data, castagnoli); got != checksum {
		return fmt.Errorf("chunk: checksum %08x, the reference says %08x", got, checksum)
	}
	return nil
}

// Read decodes a chunk and returns its lines with start <= ts < end, in time order.
func Read(ctx context.Context, data []byte, start, end int64) ([]Entry, error) {
	if end <= start {
		return nil, nil
	}
	c, err := chunkenc.NewByteChunk(data, blockSize, TargetBytes)
	if err != nil {
		return nil, fmt.Errorf("chunk: %w", err)
	}
	it, err := c.Iterator(ctx, time.Unix(0, start), time.Unix(0, end), logproto.FORWARD, log.NewNoopPipeline().ForStream(labels.EmptyLabels()))
	if err != nil {
		return nil, fmt.Errorf("chunk: %w", err)
	}
	var out []Entry
	for it.Next() {
		e := it.At()
		out = append(out, Entry{Ts: e.Timestamp.UnixNano(), Line: e.Line, Meta: packAdapters(e.StructuredMetadata)})
	}
	err = it.Err()
	if cerr := it.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, fmt.Errorf("chunk: %w", err)
	}
	return out, nil
}

// packAdapters is the packed form of the structured metadata of a line read from a chunk.
func packAdapters(ls []logproto.LabelAdapter) string {
	if len(ls) == 0 {
		return ""
	}
	ps := make([]structmeta.Pair, len(ls))
	for i, l := range ls {
		ps[i] = structmeta.Pair{Name: l.Name, Value: l.Value}
	}
	return structmeta.Pack(ps)
}
