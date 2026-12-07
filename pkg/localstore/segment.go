package localstore

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/spiridonov/cowboy/pkg/ids"
	rcd "github.com/spiridonov/cowboy/pkg/record"
)

// Segments are how the store keeps the records of many streams on a disk that counts every write: not a file for each stream, which a
// stream of a line in a few seconds appends to once for each of its lines, but a few large files, written in one piece and then only read.
//
//	segment := block*
//	block   := tenantLen(uvarint) tenant id(u64, big endian) bodyLen(uvarint) records
//
// A block holds the records of one stream, in the order of their slices, and a segment holds blocks in order of (tenant, stream). A
// stream's recent records wait in memory (fileInfo.pend) until Seal writes everything that waits, of all the streams, as one segment of
// level 0, in one write. Merge then joins the oldest segments of a level into one of the next, a block of a stream with the blocks of that
// stream in the others, so that the records of a stream are in few blocks however many slices they came in: a stream that gets a line a
// second has a block each time a segment is sealed, and a flush that reads its run would read them all. A block is only ever copied
// whole, whatever is in it, and the records do not change. The index (which blocks a stream has, and where) is in memory, because the store
// is derived: it is cleared when it is opened and built again from the slices.
//
// What a stream's records cost the disk, in writes, is that of the segments: a seal and a merge of each level for the data that is
// written. Nothing is written for a record, or for a stream.

// level0 .. maxLevel are the levels of segments. A segment of a level below maxLevel is merged with the others of its level.
const defaultMaxLevel = 2

// segment is one file.
type segment struct {
	id    uint64
	level int
	path  string
	f     *os.File
	size  int64
	// first and last are the lowest and the highest slice that the blocks written to it hold, which orders the segments of a level.
	first, last uint64
	// live is how many blocks of the segments are still in the index of a stream. It is changed with the store's mu held. When it is 0
	// nothing refers to the file, and it is removed.
	live int
	// dead: the file is removed from the disk, and is closed when nobody is reading it. users is the readers that hold the file open:
	// they take it while the store's mu is held shared, and a segment is only removed with mu held for writing.
	dead   atomic.Bool
	closed atomic.Bool
	users  atomic.Int32
}

func (sg *segment) acquire() { sg.users.Add(1) }

func (sg *segment) release() {
	if sg.users.Add(-1) == 0 {
		sg.closeIfDead()
	}
}

// closeIfDead closes the file of a segment that was removed, once nobody reads it.
func (sg *segment) closeIfDead() {
	if sg.dead.Load() && sg.users.Load() == 0 && sg.closed.CompareAndSwap(false, true) {
		_ = sg.f.Close()
	}
}

// blockRef is where a block is: the records of a stream in a segment, off bytes in and n long, without the block's header. first and
// last are the slices of its first and last record.
type blockRef struct {
	seg         *segment
	off         int64
	n           int32
	first, last uint64
}

// blockHeader appends the header of a block.
func blockHeader(dst []byte, k Key, n int) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(k.Tenant)))
	dst = append(dst, k.Tenant...)
	dst = binary.BigEndian.AppendUint64(dst, uint64(k.ID))
	return binary.AppendUvarint(dst, uint64(n))
}

// ---------------------------------------------------------------- sealing

// SealDue seals what waits in memory when it has waited SealInterval or is SealBytes. It returns the bytes it wrote, 0 if it did nothing.
func (s *Store) SealDue() (int64, error) {
	s.mu.RLock()
	pend, since := s.pendBytes, time.Since(s.lastSeal)
	s.mu.RUnlock()
	if pend == 0 || (pend < s.params.SealBytes && since < s.params.SealInterval) {
		return 0, nil
	}
	return s.Seal()
}

// Seal writes the records that wait in memory, of every stream, as one segment, in one write. The records can be read all the time: they
// are in memory until the segment is in the index. An error leaves them in memory and nothing is lost.
func (s *Store) Seal() (int64, error) {
	s.sealMu.Lock()
	defer s.sealMu.Unlock()

	type item struct {
		k    Key
		fi   *fileInfo
		recs []waiting
	}
	s.mu.Lock()
	keys := s.dirty
	s.dirty = nil
	s.lastSeal = time.Now()
	items := make([]item, 0, len(keys))
	for _, k := range keys {
		fi := s.index[k.Tenant][k.ID]
		if fi == nil {
			continue
		}
		fi.dirty = false
		if len(fi.pend) == 0 {
			continue
		}
		fi.sealing = append(fi.sealing, fi.pend...)
		fi.pend = nil
		items = append(items, item{k, fi, fi.sealing})
	}
	s.pendBytes = 0
	id := s.nextSeg
	s.nextSeg++
	s.mu.Unlock()
	if len(items) == 0 {
		return 0, nil
	}
	sort.Slice(items, func(i, j int) bool {
		a, b := items[i].k, items[j].k
		if a.Tenant != b.Tenant {
			return a.Tenant < b.Tenant
		}
		return a.ID < b.ID
	})

	sg := &segment{id: id, level: 0, path: s.segPath(id)}
	refs := make([]blockRef, len(items))
	written, err := s.writeSegment(sg, func(w *bufio.Writer) (int64, error) {
		var pos int64
		var hdr []byte
		var seqb [8]byte
		for i, it := range items {
			n := 0
			for _, r := range it.recs {
				n += int(r.size())
			}
			hdr = blockHeader(hdr[:0], it.k, n)
			if _, err := w.Write(hdr); err != nil {
				return 0, err
			}
			pos += int64(len(hdr))
			refs[i] = blockRef{seg: sg, off: pos, n: int32(n), first: it.recs[0].seq, last: it.recs[len(it.recs)-1].seq}
			for _, r := range it.recs {
				binary.BigEndian.PutUint64(seqb[:], r.seq)
				if _, err := w.Write(seqb[:]); err != nil {
					return 0, err
				}
				if _, err := w.Write(r.rec); err != nil {
					return 0, err
				}
			}
			pos += int64(n)
		}
		return pos, nil
	})
	if err != nil {
		// the records go back to wait, ahead of what came since
		s.mu.Lock()
		for _, it := range items {
			it.fi.pend = append(append([]waiting(nil), it.recs...), it.fi.pend...)
			it.fi.sealing = nil
			s.markDirty(it.k, it.fi)
		}
		s.mu.Unlock()
		return 0, err
	}
	sg.first, sg.last = refs[0].first, refs[0].last
	for _, r := range refs {
		sg.first, sg.last = min(sg.first, r.first), max(sg.last, r.last)
	}

	s.mu.Lock()
	sg.live = 0
	for i, it := range items {
		fi := s.index[it.k.Tenant][it.k.ID]
		if fi != it.fi {
			continue // dropped while it was being written
		}
		fi.sealing = nil
		fi.blocks = append(fi.blocks, refs[i])
		sg.live++
	}
	if sg.live == 0 {
		s.removeSegment(sg)
	} else {
		s.segs = append(s.segs, sg)
	}
	s.mu.Unlock()
	segmentWrites.WithLabelValues("seal").Inc()
	segmentBytes.WithLabelValues("seal").Add(float64(written))
	return written, nil
}

func (s *Store) segPath(id uint64) string { return filepath.Join(s.root, fmt.Sprintf("%08d.seg", id)) }

// writers are the buffers that segments are written through: a segment is tens of MB, and a buffer of that size for each seal costs more to
// get from the system, and to clear, than the write does.
var writers = sync.Pool{New: func() any { return bufio.NewWriterSize(io.Discard, 4<<20) }}

// writeSegment makes the file of a segment with what fill writes to the writer, which is a few large writes, and opens it for reading. fill
// returns the length it wrote.
func (s *Store) writeSegment(sg *segment, fill func(w *bufio.Writer) (int64, error)) (int64, error) {
	f, err := os.OpenFile(sg.path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return 0, fmt.Errorf("localstore: %w", err)
	}
	w := writers.Get().(*bufio.Writer)
	w.Reset(f)
	n, err := fill(w)
	if err == nil {
		err = w.Flush()
	}
	w.Reset(io.Discard)
	writers.Put(w)
	if err != nil {
		_ = f.Close()
		_ = os.Remove(sg.path)
		return 0, fmt.Errorf("localstore: write %s: %w", sg.path, err)
	}
	sg.f, sg.size = f, n
	return n, nil
}

// removeSegment takes a segment off the disk. s.mu is held, or the segment is not in the index yet.
func (s *Store) removeSegment(sg *segment) {
	if !sg.dead.CompareAndSwap(false, true) {
		return
	}
	_ = os.Remove(sg.path)
	sg.closeIfDead()
	for i, o := range s.segs {
		if o == sg {
			s.segs = append(s.segs[:i], s.segs[i+1:]...)
			break
		}
	}
}

// unref says that a block of a segment is no longer in an index; the segment goes when it has none. s.mu is held.
func (s *Store) unref(sg *segment) {
	sg.live--
	if sg.live <= 0 {
		s.removeSegment(sg)
	}
}

// ---------------------------------------------------------------- merging

// Merge joins the oldest MergeFanIn segments of the lowest level that has that many into one segment of the next level, and says whether
// it did. It reads the inputs and writes the output in order, a block of a stream with the blocks of that stream that the others hold;
// blocks that are no longer in a stream's index (the stream was compacted) are not copied. It is for the caller to call it again while it
// returns true.
func (s *Store) Merge() (bool, error) { return s.MergeBelow(s.params.MaxLevel) }

// MergeBelow is Merge for the segments of the levels below `below` only: MergeBelow(1) joins segments of level 0 into level 1 and leaves the
// others, which is what a replica that does not flush does, so that the segments it hands to the leader it becomes are few (one of level 1
// for each MergeFanIn of level 0, not MergeFanIn of them) and are merged on from there.
func (s *Store) MergeBelow(below int) (bool, error) {
	s.mergeMu.Lock()
	defer s.mergeMu.Unlock()

	s.mu.RLock()
	var inputs []*segment
	for level := 0; level < min(below, s.params.MaxLevel) && inputs == nil; level++ {
		var at []*segment
		for _, sg := range s.segs {
			if sg.level == level && !sg.dead.Load() {
				at = append(at, sg)
			}
		}
		if len(at) >= s.params.MergeFanIn {
			sort.Slice(at, func(i, j int) bool { return at[i].first < at[j].first })
			inputs = at[:s.params.MergeFanIn]
		}
	}
	id := s.nextSeg
	if inputs != nil {
		s.nextSeg++
		for _, sg := range inputs {
			sg.acquire()
		}
	}
	s.mu.RUnlock()
	if inputs == nil {
		return false, nil
	}
	defer func() {
		for _, sg := range inputs {
			sg.release()
		}
	}()
	out := &segment{id: id, level: inputs[0].level + 1, path: s.segPath(id)}
	if err := s.mergeInto(out, inputs); err != nil {
		return false, err
	}
	return true, nil
}

// blockIter reads the blocks of a segment in order.
type blockIter struct {
	sg   *segment
	r    *bufio.Reader
	pos  int64 // where the next header is in the file
	cur  Key
	n    int   // the length of the current block's records
	off  int64 // where they are in the file
	done bool
}

func newBlockIter(sg *segment) (*blockIter, error) {
	it := &blockIter{sg: sg, r: bufio.NewReaderSize(io.NewSectionReader(sg.f, 0, sg.size), 1<<20)}
	return it, it.next()
}

// next reads the header of the next block, after the records of the current one have been read or skipped.
func (it *blockIter) next() error {
	if it.pos >= it.sg.size {
		it.done = true
		return nil
	}
	tl, err := binary.ReadUvarint(it.r)
	if err != nil {
		return fmt.Errorf("localstore: segment %s: %w", it.sg.path, err)
	}
	tenant := make([]byte, tl)
	if _, err := io.ReadFull(it.r, tenant); err != nil {
		return fmt.Errorf("localstore: segment %s: %w", it.sg.path, err)
	}
	var idb [8]byte
	if _, err := io.ReadFull(it.r, idb[:]); err != nil {
		return fmt.Errorf("localstore: segment %s: %w", it.sg.path, err)
	}
	n, err := binary.ReadUvarint(it.r)
	if err != nil {
		return fmt.Errorf("localstore: segment %s: %w", it.sg.path, err)
	}
	it.cur = Key{Tenant: string(tenant), ID: ids.StreamID(binary.BigEndian.Uint64(idb[:]))}
	it.n = int(n)
	it.off = it.pos + int64(uvarintLen(tl)) + int64(tl) + 8 + int64(uvarintLen(n))
	it.pos = it.off + int64(n)
	return nil
}

func keyLess(a, b Key) bool {
	if a.Tenant != b.Tenant {
		return a.Tenant < b.Tenant
	}
	return a.ID < b.ID
}

// mergeInto writes the merge of the inputs to out and puts it in the index in place of them.
func (s *Store) mergeInto(out *segment, inputs []*segment) (err error) {
	its := make([]*blockIter, 0, len(inputs))
	for _, sg := range inputs {
		it, err := newBlockIter(sg)
		if err != nil {
			return err
		}
		its = append(its, it)
	}
	f, err := os.OpenFile(out.path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("localstore: %w", err)
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(out.path)
		}
	}()
	w := bufio.NewWriterSize(f, 1<<20)

	type written struct {
		k           Key
		off         int64
		n           int32
		first, last uint64
	}
	var wrote []written
	var pos int64
	var hdr []byte
	type part struct {
		it   *blockIter
		live bool
	}
	var parts []part
	for {
		// the next key: the least that an input is at
		var min *blockIter
		for _, it := range its {
			if !it.done && (min == nil || keyLess(it.cur, min.cur)) {
				min = it
			}
		}
		if min == nil {
			break
		}
		k := min.cur
		// which of the blocks of this stream the stream still has (the others are not copied), and how long they are together
		parts = parts[:0]
		total := 0
		var first, last uint64
		have := false
		s.mu.RLock()
		fi := s.index[k.Tenant][k.ID]
		for _, it := range its { // in the order of the inputs, which is the order of their slices
			if it.done || it.cur != k {
				continue
			}
			live := false
			if fi != nil {
				for i := range fi.blocks {
					if b := &fi.blocks[i]; b.seg == it.sg && b.off == it.off {
						live = true
						total += it.n
						if !have {
							first, last, have = b.first, b.last, true
						} else {
							first, last = min2(first, b.first), max2(last, b.last)
						}
						break
					}
				}
			}
			parts = append(parts, part{it, live})
		}
		s.mu.RUnlock()
		if total > 0 {
			hdr = blockHeader(hdr[:0], k, total)
			if _, err := w.Write(hdr); err != nil {
				return fmt.Errorf("localstore: %w", err)
			}
			wrote = append(wrote, written{k, pos + int64(len(hdr)), int32(total), first, last})
			pos += int64(len(hdr)) + int64(total)
		}
		for _, p := range parts {
			var dst io.Writer = io.Discard
			if p.live {
				dst = w
			}
			if _, err := io.CopyN(dst, p.it.r, int64(p.it.n)); err != nil {
				return fmt.Errorf("localstore: segment %s: %w", p.it.sg.path, err)
			}
			if err := p.it.next(); err != nil {
				return err
			}
		}
	}
	if err := w.Flush(); err != nil {
		return fmt.Errorf("localstore: %w", err)
	}
	out.f, out.size = f, pos

	// put the output in the index in place of the blocks of the inputs
	isInput := make(map[*segment]bool, len(inputs))
	for _, sg := range inputs {
		isInput[sg] = true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out.first, out.last = ^uint64(0), 0
	for _, wr := range wrote {
		fi := s.index[wr.k.Tenant][wr.k.ID]
		if fi == nil {
			continue
		}
		kept := make([]blockRef, 0, len(fi.blocks)+1)
		inserted := false
		for _, b := range fi.blocks {
			if isInput[b.seg] {
				if !inserted {
					kept = append(kept, blockRef{seg: out, off: wr.off, n: wr.n, first: wr.first, last: wr.last})
					inserted = true
				}
				continue
			}
			kept = append(kept, b)
		}
		if !inserted {
			continue // the stream let go of every block it had in the inputs while they were being merged
		}
		fi.blocks = kept
		out.live++
		out.first, out.last = min2(out.first, wr.first), max2(out.last, wr.last)
	}
	for _, sg := range inputs {
		sg.live = 0
		s.removeSegment(sg)
	}
	if out.live == 0 {
		out.dead.Store(true)
		_ = os.Remove(out.path)
		out.closeIfDead()
		return nil
	}
	s.segs = append(s.segs, out)
	segmentWrites.WithLabelValues("merge").Inc()
	segmentBytes.WithLabelValues("merge").Add(float64(pos))
	return nil
}

func min2[T ~uint64](a, b T) T {
	if a < b {
		return a
	}
	return b
}

func max2[T ~uint64](a, b T) T {
	if a > b {
		return a
	}
	return b
}

// ---------------------------------------------------------------- reading

// streamData is what the store holds of a stream, for a read: the blocks, then the records that are being sealed, then the ones that wait. In
// the order of their slices.
type streamData struct {
	blocks        []blockRef
	sealing, pend []waiting
}

// snapshot takes what a stream holds, and holds the segments open until done is called. ok is false for a stream the store has no entry for.
func (s *Store) snapshot(k Key) (d streamData, done func(), ok bool) {
	s.mu.RLock()
	fi := s.index[k.Tenant][k.ID]
	if fi == nil {
		s.mu.RUnlock()
		return streamData{}, func() {}, false
	}
	d.blocks = append(d.blocks, fi.blocks...)
	d.sealing = append(d.sealing, fi.sealing...)
	d.pend = append(d.pend, fi.pend...)
	for _, b := range d.blocks {
		b.seg.acquire()
	}
	s.mu.RUnlock()
	return d, func() {
		for _, b := range d.blocks {
			b.seg.release()
		}
	}, true
}

// each calls fn for the records of a stream that overlap the slices from lo to hi, in order, and returns how many blocks it read from the disk.
// A record that is in a block is read from the disk with the rest of its block.
func (d streamData) each(lo, hi uint64, fn func(r record) error) (blocks int, err error) {
	for _, b := range d.blocks {
		if b.last < lo || b.first > hi {
			continue
		}
		buf := make([]byte, b.n)
		blocks++
		if _, err := b.seg.f.ReadAt(buf, b.off); err != nil {
			return blocks, fmt.Errorf("localstore: read %s: %w", b.seg.path, err)
		}
		if err := walk(buf, func(r record) error {
			if r.seq < lo || r.seq > hi {
				return nil
			}
			return fn(r)
		}); err != nil {
			return blocks, err
		}
	}
	for _, list := range [2][]waiting{d.sealing, d.pend} {
		for _, w := range list {
			if w.seq < lo || w.seq > hi {
				continue
			}
			rr, _, err := rcd.Parse(w.rec)
			if err != nil {
				return blocks, fmt.Errorf("localstore: %w", ErrCorrupt)
			}
			if rr.Check() != nil {
				return blocks, ErrCorrupt
			}
			if err := fn(record{seq: w.seq, form: rr.Form, count: rr.Count, plainLen: rr.PlainLen, body: rr.Body, sum: rr.Sum}); err != nil {
				return blocks, err
			}
		}
	}
	return blocks, nil
}

var errNoData = errors.New("no data")
