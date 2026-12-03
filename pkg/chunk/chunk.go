// Package chunk is the final storage format of the prototype: the classic Loki chunk. A chunk holds the lines of one
// stream in time order, in Loki's own chunk encoding (`pkg/chunkenc`), and is stored as one object whose key is
// derived from the tenant, the stream and the chunk's time range and checksum (Key). See DESIGN.md, 5.7.
//
// Building is deterministic: the same lines always give the same bytes, hence the same checksum and the same key, so
// a flush that is repeated by a new leader writes the same objects again instead of new ones.
package chunk

import (
	"context"
	"fmt"
	"hash/crc32"
	"math"
	"net/url"
	"sort"
	"time"

	"github.com/grafana/loki/v3/pkg/chunkenc"
	"github.com/grafana/loki/v3/pkg/compression"
	"github.com/grafana/loki/v3/pkg/logproto"
	"github.com/grafana/loki/v3/pkg/logql/log"
	"github.com/prometheus/prometheus/model/labels"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
)

const (
	// BlockBytes is the raw size at which a chunk closes a block (Loki's default, 256 KiB). The local store measures a run in units of
	// this size (EncodedSize).
	BlockBytes = 256 << 10
	// TargetBytes is the size of a chunk, 2.5 MiB compressed, that a run is cut at by default (DESIGN.md, D35). Loki's own target is
	// 1.5 MiB.
	TargetBytes = 2621440

	blockSize = BlockBytes

	// Encoding is the chunk's compression. Snappy is Loki's default.
	encoding = compression.Snappy
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Entry is one log line.
type Entry struct {
	Ts   int64 // Unix nanoseconds
	Line string
}

// SortDedup returns the entries ordered by timestamp, with entries that repeat a timestamp and a line dropped. The
// input is not changed.
func SortDedup(in []Entry) []Entry {
	es := append([]Entry(nil), in...)
	sort.SliceStable(es, func(i, j int) bool { return es[i].Ts < es[j].Ts })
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

// Key is the object key of a chunk. The tenant is escaped, the stream ID is fixed width, and the time range and the
// checksum make the key unique to the content, as in Loki's own chunk keys.
func Key(tenant string, id ids.StreamID, ref *corepb.ChunkRef) string {
	return fmt.Sprintf("chunks/%s/%016x/%x:%x:%x", url.PathEscape(tenant), uint64(id), uint64(ref.From), uint64(ref.Through), ref.Checksum)
}

// EncodedSize is the size in bytes of the chunk that Build makes of the entries when they fit in one: the entries are sorted and
// deduplicated as Build does and nothing is cut by size. The local store measures a run by it (DESIGN.md, D35), so the size of a run
// is the size of its chunk. The same entries always give the same size.
func EncodedSize(entries []Entry) (int, error) {
	es := SortDedup(entries)
	if len(es) == 0 {
		return 0, nil
	}
	c := chunkenc.NewMemChunk(chunkenc.ChunkFormatV4, encoding, chunkenc.UnorderedWithStructuredMetadataHeadBlockFmt, blockSize, math.MaxInt32)
	for _, e := range es {
		if _, err := c.Append(&logproto.Entry{Timestamp: time.Unix(0, e.Ts), Line: e.Line}); err != nil {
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
	for _, e := range es {
		le := &logproto.Entry{Timestamp: time.Unix(0, e.Ts), Line: e.Line}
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
		out = append(out, Entry{Ts: e.Timestamp.UnixNano(), Line: e.Line})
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
