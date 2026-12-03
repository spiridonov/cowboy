// Package localstore is the Ingester replica's store of the lines it has downloaded and not yet flushed: one append-only
// file per tenant and stream on the local filesystem, so a replica can hold much more than fits in memory (DESIGN.md, 5.5).
//
// The store is derived state. It is cleared when it is opened and rebuilt from the slices the core lists, so it needs no
// fsync and no crash recovery: a record that was cut short by a crash is ignored, and the slice it belonged to is downloaded
// again.
//
// A record is the lines of one stream in one slice, with the slice's sequence number. A stream's records are cut into **runs**,
// and a run is what a flush turns into chunks. The cut depends on nothing but the stream's own records, the time the core says
// each slice was adopted, and the clock of the core, so every replica that holds the same slices cuts the same runs and builds
// the same chunks:
//
//   - a run starts at the first record of the stream that is in no earlier run and is above the stream's floor (below). The time
//     that record was adopted, a0, is the first moment the stream was seen: the run ends at end = min(a0 + MaxAge, the end of the
//     Window that a0 is in). The age counts from the stream's own first record, and the ends of two streams differ; but a run never
//     holds records of two windows, so a chunk never spans two Indexer units;
//   - a record adopted at end or later is not in the run: it closes the run before it, and starts the next one (with its own a0);
//   - a run is closed as soon as it is as big as a chunk should be, TargetBytes compressed, after the record that gets it there. The
//     size is measured, not guessed: the records of the run are taken in blocks of about BlockBytes, each complete block is cut into a
//     chunk's encoding to see how big it comes out (chunk.EncodedSize), and the records after the last complete block are counted at
//     the ratio of the blocks before them. It depends on the lines of the run and on nothing else, so a run of lines that compress
//     well is longer than one of lines that do not, and both make a chunk of the same size;
//   - the open run of a stream is closed when the clock of the core is at or past its end and the replica holds every slice that
//     was adopted before that end (CloseExpired), so that no record of the run can be missing.
//
// The first three rules look only at the records so far and the next one, the fourth is a decision that only the replicated clock
// can make. No rule looks at the replica's own clock or at what it has flushed. Which runs this replica has flushed is a cache of
// work done: a replica that has lost it flushes the closed runs again, to the same chunk keys.
//
// Each stream has a floor: the records up to it are flushed, by this replica or by another, and belong to no run. A replica that
// starts from the slices the core still lists cuts the same runs as the others if it is told where to start each stream, and that
// has to be the end of a run, a chain point: from the end of a run the next run starts at the next record, whoever cuts it. The
// core holds the end of the last flushed run of each stream (its progress), and the worker seeds the store with it (Seed) before it
// appends the first record of a stream. A seed that is not the end of a run would start the stream's next run in the middle of one,
// with another first record, another end and another size, and every later run would differ.
//
// Layout: <root>/<tenant, path-escaped>/<first two hex digits of the ID>/<ID, 16 hex digits>.
//
//	file   := record*
//	record := seq(u64, big endian) count(uvarint) bodyLen(uvarint) crc32c(body)(u32, big endian) body
//	body   := { tsDelta(zigzag varint) lineLen(uvarint) line }*count        tsDelta is from the previous entry, the first from 0
package localstore

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/ids"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt is returned by Read for a record that is complete but does not match its checksum or does not decode.
var ErrCorrupt = errors.New("localstore: corrupt record")

// Key names a stream of a tenant.
type Key struct {
	Tenant string
	ID     ids.StreamID
}

// Params are the rules that cut the records of a stream into runs. Every replica of a shard must use the same ones: with
// different values two replicas cut different runs, and write different chunks of the same lines.
type Params struct {
	// MaxAge: a run ends this long after its first record was adopted, the first moment the stream was seen...
	MaxAge time.Duration
	// Window: ...or at the end of the window its first record was adopted in, whichever comes first. The windows are the stretches
	// of this length from the Unix epoch on (ids.WindowSize is the length of the Indexer's), and no run holds records of two.
	Window time.Duration
	// TargetBytes closes a run once the chunk made of its lines is this big, compressed (the size of a run is measured in blocks, see
	// the package comment). A run that is closed this way makes one chunk of about this size.
	TargetBytes int64
	// BlockBytes is the size of the blocks a run is measured in: a block ends with the record that makes it this many bytes. Zero is
	// chunk.BlockBytes, the size of a block of a chunk. A run smaller than a block is counted at one byte a byte.
	BlockBytes int64
}

// runEnd is the time at which a run whose first record was adopted at a0 is over: a record adopted at this time or later is not in
// the run.
func (p Params) runEnd(a0 int64) int64 { return min(a0+int64(p.MaxAge), p.windowEnd(a0)) }

// windowEnd is the end of the window that t is in: the first instant of the next one.
func (p Params) windowEnd(t int64) int64 {
	w := int64(p.Window)
	q := t / w
	if t%w < 0 {
		q-- // the window of a time before the epoch, as ids.WindowOfNanos has it
	}
	return (q + 1) * w
}

// Run is a stretch of the records of one stream that is cut into chunks as one: the records of the slices First to Last.
type Run struct {
	Key         Key
	First, Last uint64
}

// Store is a directory of stream files. It is safe for concurrent use.
type Store struct {
	root   string
	params Params

	// wmu is held shared by Append and exclusively by Compact, so that a file is not replaced while a record is added to it: the
	// appends of different streams go on at once, each to a file of its own, and a compaction waits for the ones that are running.
	// stripes keep the appends of one stream one after another: a stream is on the stripe its key hashes to, and holds its lock
	// from the size it reads to the record it indexes. Reads take no lock: a file is only ever appended to or replaced by a rename,
	// so a read sees one version or the other, and a record cut short at the end is ignored.
	wmu     sync.RWMutex
	stripes [appendStripes]sync.Mutex

	mu    sync.RWMutex                          // guards the index
	index map[string]map[ids.StreamID]*fileInfo // tenant -> stream -> what is known about its file
	bytes int64
	// the streams with records that can be dropped from the disk, when the retain period is over
	candidates map[Key]struct{}
	// forgotten is the highest slice that the core has finalized (Forget). A stream's entry in the index is kept until it is past
	// everything the entry knows, however little is left on disk, because the entry's lastSeq is how a slice that is downloaded
	// again is told from a new one, and its floor is where the stream's next run may start.
	forgotten uint64
}

// appendStripes is how many locks the appends of the streams share. The appends of two streams on one stripe wait for each other, so
// it is a good deal more than the appends that run at once.
const appendStripes = 256

// stripe is the lock of the appends of a stream.
func (s *Store) stripe(k Key) *sync.Mutex {
	h := uint64(14695981039346656037)
	for i := 0; i < len(k.Tenant); i++ {
		h = (h ^ uint64(k.Tenant[i])) * 1099511628211
	}
	h = (h ^ uint64(k.ID)) * 1099511628211
	return &s.stripes[(h^h>>32)%appendStripes]
}

// span is a stretch of the records of a stream, by slice sequence number.
type span struct{ first, last uint64 }

// openRun is the run that is being filled.
type openRun struct {
	span
	// end is the time at which the run is over (Params.runEnd of the adoption time of its first record).
	end int64
	any bool
	// The size of the run (see Params.TargetBytes). Its records are in blocks, and the file holds them one after the other, so a block is
	// a stretch of the file. blockStart is where the block being filled starts and blockBytes how long it is so far; the blocks before
	// it are complete and measured: doneBytes is their length and done is the size of the chunk they make.
	blockStart, blockBytes int64
	doneBytes, done        int64
}

// size is the size of the chunk the run makes, compressed: the measured blocks, and the records after them at the ratio that the
// blocks have. Nothing is measured before the first block is complete, so until then a byte of a record is a byte of chunk.
func (o openRun) size() int64 {
	if o.doneBytes == 0 {
		return o.blockBytes
	}
	return o.done + o.blockBytes*o.done/o.doneBytes
}

// fileInfo is what the store knows about one stream file.
type fileInfo struct {
	size int64
	// lastSeq is the sequence number of the last record appended. A record with a number up to it is not appended again, so a
	// slice that is downloaded a second time after a failure adds nothing to a stream it already reached.
	lastSeq uint64
	// floor: the records of the stream with a sequence number up to it are flushed, by this replica or by another, and are in no
	// run. It only goes up: Seed sets it, Advance, MarkFlushed and Forget raise it. A record at or below it is written to the
	// file and starts no run.
	floor uint64
	// open is the run being filled and closed are the runs that are closed and not flushed, oldest first. A record that is in
	// neither is flushed, and is at or below the floor.
	open   openRun
	closed []span
	// freeThrough: the records up to this slice are in no run that is still to be flushed, so they can be removed from the disk
	// when the clock is retain past freeAt, the clock at which freeThrough last moved. droppedThrough: removed already.
	freeThrough, droppedThrough uint64
	freeAt                      int64
}

// closeOpen closes the open run: it is now a run to be flushed.
func (fi *fileInfo) closeOpen() {
	fi.closed = append(fi.closed, fi.open.span)
	fi.open = openRun{}
}

// advance says that the records of the stream up to through are flushed: the floor goes up to it, and the runs that end at or
// before it are dropped. A run that goes beyond through is left alone, closed or open: a record above through is not flushed.
func (fi *fileInfo) advance(through uint64) {
	fi.floor = max(fi.floor, through)
	kept := fi.closed[:0]
	for _, c := range fi.closed {
		if c.last > through {
			kept = append(kept, c)
		}
	}
	if len(kept) == 0 {
		kept = nil
	}
	fi.closed = kept
	if fi.open.any && fi.open.last <= through {
		fi.open = openRun{}
	}
}

// Open creates the store in dir. Whatever was in dir is removed: the store is rebuilt from the core, not recovered.
func Open(dir string, p Params) (*Store, error) {
	if dir == "" {
		return nil, errors.New("localstore: no directory")
	}
	if p.BlockBytes == 0 {
		p.BlockBytes = chunk.BlockBytes
	}
	if p.MaxAge <= 0 || p.Window <= 0 || p.TargetBytes <= 0 || p.BlockBytes < 0 {
		return nil, fmt.Errorf("localstore: bad parameters %+v", p)
	}
	if err := os.RemoveAll(dir); err != nil {
		return nil, fmt.Errorf("localstore: clear %s: %w", dir, err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("localstore: %w", err)
	}
	return &Store{root: dir, params: p, index: map[string]map[ids.StreamID]*fileInfo{}, candidates: map[Key]struct{}{}}, nil
}

// Close removes the store's directory.
func (s *Store) Close() error { return os.RemoveAll(s.root) }

// Dir is the store's directory.
func (s *Store) Dir() string { return s.root }

func (s *Store) path(k Key) string {
	id := fmt.Sprintf("%016x", uint64(k.ID))
	return filepath.Join(s.root, pathEscape(k.Tenant), id[:2], id)
}

// pathEscape makes a tenant name one safe path segment.
func pathEscape(tenant string) string {
	out := make([]byte, 0, len(tenant))
	for i := 0; i < len(tenant); i++ {
		c := tenant[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '_':
			out = append(out, c)
		default:
			out = append(out, '%', "0123456789abcdef"[c>>4], "0123456789abcdef"[c&15])
		}
	}
	if len(out) == 0 {
		return "%"
	}
	return string(out)
}

// Has says whether the store has an entry for the stream: it has appended a record of it, or was seeded with it, and the entry has
// not been dropped (see Forget). A stream that has none is one the worker seeds, with the progress the core holds, before it
// appends the first record of it.
func (s *Store) Has(k Key) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.index[k.Tenant][k.ID] != nil
}

// Seed creates the entry of a stream with the floor through: the records up to it are flushed, so the first run of the stream
// starts at the first record above it. It does nothing if the stream has an entry: what the store knows by then is more than the
// seed. through must be the end of a run, a chain point (see the package comment), or the stream's runs would differ from those
// of the replicas that cut it from the start.
func (s *Store) Seed(k Key, through uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.index[k.Tenant][k.ID] != nil {
		return
	}
	s.info(k).floor = through
}

// Append adds the lines of one slice to a stream's file, as one record, and cuts the stream's runs. adoptedAt is the time the core
// says the slice was adopted. Slices must be appended in the order of their sequence numbers; a slice that was appended
// already (the record of a stream that a failed download got to) is not appended again. A record at or below the stream's floor
// is written to the file, so that it can be read, and is in no run: it was flushed already. Appends to different streams run at once;
// the appends to one stream are one after another, and it is for the caller to make them in the order of the slices.
func (s *Store) Append(k Key, seq uint64, adoptedAt int64, es []chunk.Entry) error {
	if len(es) == 0 {
		return nil
	}
	rec := encode(seq, es)
	s.wmu.RLock()
	defer s.wmu.RUnlock()
	stripe := s.stripe(k)
	stripe.Lock()
	defer stripe.Unlock()
	s.mu.RLock()
	before := int64(0)
	if fi := s.index[k.Tenant][k.ID]; fi != nil {
		if seq <= fi.lastSeq {
			s.mu.RUnlock()
			return nil
		}
		before = fi.size
	}
	s.mu.RUnlock()
	p := s.path(k)
	f, err := os.OpenFile(p, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if errors.Is(err, os.ErrNotExist) {
		if err = os.MkdirAll(filepath.Dir(p), 0o700); err == nil {
			f, err = os.OpenFile(p, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		}
	}
	if err != nil {
		return fmt.Errorf("localstore: %w", err)
	}
	_, err = f.Write(rec)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		// a torn record in the middle of a file would swallow what is appended after it: cut the file back
		_ = os.Truncate(p, before)
		return fmt.Errorf("localstore: %w", err)
	}
	return s.join(k, p, before, seq, adoptedAt, int64(len(rec)))
}

// join puts the record that Append has just written, at offset off of the stream's file and n bytes long, in the stream's index and
// in its runs. A record that is not in a run (it is at or below the floor) only counts in the size of the file. The size of the run
// is measured first, which reads the file; if that fails the record is cut out of the file again and nothing changes, so that the same
// record can be appended again. The stream's stripe is held and wmu shared, so the file does not change meanwhile; what can change is
// the stream's runs and floor (a close, a flush), and then the work is done again from what they are now.
func (s *Store) join(k Key, path string, off int64, seq uint64, adoptedAt, n int64) error {
	for {
		s.mu.RLock()
		var floor uint64
		var open openRun
		if fi := s.index[k.Tenant][k.ID]; fi != nil {
			floor, open = fi.floor, fi.open
		}
		s.mu.RUnlock()

		next, closeFirst := open, false
		if seq > floor {
			// the rules of a run that look at the records only
			if next.any && adoptedAt >= next.end {
				closeFirst = true
				next = openRun{}
			}
			if !next.any {
				next = openRun{span: span{first: seq}, end: s.params.runEnd(adoptedAt), blockStart: off, any: true}
			}
			next.last = seq
			next.blockBytes += n
			if next.blockBytes >= s.params.BlockBytes {
				if err := measureBlock(path, &next); err != nil {
					_ = os.Truncate(path, off)
					return err
				}
			}
		}

		s.mu.Lock()
		fi := s.info(k)
		if fi.floor != floor || fi.open != open {
			s.mu.Unlock()
			continue
		}
		fi.size += n
		s.bytes += n
		fi.lastSeq = seq
		if seq > floor {
			if closeFirst {
				fi.closeOpen()
			}
			fi.open = next
			if next.size() >= s.params.TargetBytes {
				fi.closeOpen()
			}
		}
		s.mu.Unlock()
		return nil
	}
}

// measureBlock completes the block that the open run is filling: it reads its records from the file, sees how big the chunk of their
// lines is, and starts the next block.
func measureBlock(path string, o *openRun) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("localstore: measure: %w", err)
	}
	defer f.Close()
	data := make([]byte, o.blockBytes)
	if n, err := f.ReadAt(data, o.blockStart); n < len(data) {
		return fmt.Errorf("localstore: measure: read %d of %d bytes at %d: %w", n, len(data), o.blockStart, err)
	}
	var es []chunk.Entry
	for len(data) > 0 {
		r, n, err := decodeHeader(data)
		if err != nil {
			return fmt.Errorf("localstore: measure: %w", err)
		}
		rs, err := decodeBody(r)
		if err != nil {
			return fmt.Errorf("localstore: measure: %w", err)
		}
		es = append(es, rs...)
		data = data[n:]
	}
	size, err := chunk.EncodedSize(es)
	if err != nil {
		return fmt.Errorf("localstore: measure: %w", err)
	}
	o.done += int64(size)
	o.doneBytes += o.blockBytes
	o.blockStart += o.blockBytes
	o.blockBytes = 0
	return nil
}

// info returns the index entry of a stream, creating it. s.mu is held for writing.
func (s *Store) info(k Key) *fileInfo {
	m := s.index[k.Tenant]
	if m == nil {
		m = map[ids.StreamID]*fileInfo{}
		s.index[k.Tenant] = m
	}
	fi := m[k.ID]
	if fi == nil {
		fi = &fileInfo{}
		m[k.ID] = fi
	}
	return fi
}

// Read returns the lines of a stream with start <= ts < end that come from slices for which keep returns true, in the
// order they were appended. A stream without a file has no lines.
func (s *Store) Read(k Key, keep func(seq uint64) bool, start, end int64) ([]chunk.Entry, error) {
	data, err := os.ReadFile(s.path(k))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("localstore: %w", err)
	}
	var out []chunk.Entry
	for len(data) > 0 {
		r, n, err := decodeHeader(data)
		if errors.Is(err, errShort) {
			break // a record cut short at the end of the file
		}
		if err != nil {
			return out, err
		}
		if keep == nil || keep(r.seq) {
			es, err := decodeBody(r)
			if err != nil {
				return out, err
			}
			for _, e := range es {
				if e.Ts >= start && e.Ts < end {
					out = append(out, e)
				}
			}
		}
		data = data[n:]
	}
	return out, nil
}

// CloseExpired closes the open runs that are over: the clock is at or past the end of the run, and covered(end) says that this
// replica holds every slice that was adopted before that end. Every run is asked about its own end. The clock is the core's, and a
// slice adopted from then on is adopted at the clock or later, so once the replica has those slices no record adopted before the
// end can still be missing, and the run is the same one every other replica cuts. It returns how many runs it closed.
func (s *Store) CloseExpired(clock int64, covered func(end int64) bool) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, m := range s.index {
		for _, fi := range m {
			if fi.open.any && clock >= fi.open.end && covered(fi.open.end) {
				fi.closeOpen()
				n++
			}
		}
	}
	return n
}

// Closed returns, in ascending order of tenant, stream and slice, at most limit of the runs that are closed and not flushed (all
// of them if limit is 0).
func (s *Store) Closed(limit int) []Run {
	s.mu.RLock()
	var out []Run
	for tenant, m := range s.index {
		for id, fi := range m {
			for _, c := range fi.closed {
				out = append(out, Run{Key{tenant, id}, c.first, c.last})
			}
		}
	}
	s.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Key.Tenant != b.Key.Tenant {
			return a.Key.Tenant < b.Key.Tenant
		}
		if a.Key.ID != b.Key.ID {
			return a.Key.ID < b.Key.ID
		}
		return a.First < b.First
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

// ReadRun returns the lines of a run: the records of the stream with a slice number from First to Last.
func (s *Store) ReadRun(r Run) ([]chunk.Entry, error) {
	data, err := os.ReadFile(s.path(r.Key))
	if err != nil {
		return nil, fmt.Errorf("localstore: run %d..%d of stream %d: %w", r.First, r.Last, r.Key.ID, err)
	}
	var es []chunk.Entry
	for len(data) > 0 {
		rec, n, err := decodeHeader(data)
		if errors.Is(err, errShort) {
			break
		}
		if err != nil {
			return nil, err
		}
		if rec.seq >= r.First && rec.seq <= r.Last {
			rs, err := decodeBody(rec)
			if err != nil {
				return nil, err
			}
			es = append(es, rs...)
		}
		data = data[n:]
	}
	return es, nil
}

// MarkFlushed says that a run is flushed: its lines are in chunks and the Indexer knows the chunks. The floor of its stream goes
// up to its last record. clock is the clock of the core at that moment, from which the retain period of its records counts. A run
// that is not a closed run of the store is not moved: it may have been dropped by Advance or Forget already.
func (s *Store) MarkFlushed(r Run, clock int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fi := s.index[r.Key.Tenant][r.Key.ID]
	if fi == nil {
		return
	}
	for i, c := range fi.closed {
		if c.first == r.First && c.last == r.Last {
			fi.closed = append(fi.closed[:i], fi.closed[i+1:]...)
			fi.floor = max(fi.floor, c.last)
			break
		}
	}
	s.setFree(r.Key, fi, clock)
}

// Advance says that another replica, or an earlier leader, flushed the stream through slice `through` (the core holds it as the
// stream's progress): the floor goes up to it, and the runs of the stream that end at or before it are dropped, closed or open,
// as they are not to be flushed again. A run that goes beyond through is left alone: Advance never drops a record above it (with
// the same parameters on every replica a run does not straddle the progress of its stream). Nothing is done for a stream the
// store has no entry for. clock is the clock of the core now.
func (s *Store) Advance(k Key, through uint64, clock int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fi := s.index[k.Tenant][k.ID]
	if fi == nil {
		return
	}
	fi.advance(through)
	s.setFree(k, fi, clock)
}

// Forget says that the slices up to through are finalized: every record in them is flushed, by this replica or by another, so no
// run that ends at or before it is to be flushed here, and the floor of every stream goes up to it. clock is the clock of the core
// now. A stream's entry is dropped once it has no file and no run, and the core has finalized past everything the entry knows (its
// last slice and its floor): until then it is how a slice that is downloaded again is told from a new one.
func (s *Store) Forget(through uint64, clock int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.forgotten = max(s.forgotten, through)
	for tenant, m := range s.index {
		for id, fi := range m {
			k := Key{tenant, id}
			fi.advance(through)
			s.setFree(k, fi, clock)
			s.dropIfEmpty(k, fi)
		}
	}
}

// setFree works out how far the records of a stream are free to be dropped, after a run was flushed or forgotten. s.mu is held.
func (s *Store) setFree(k Key, fi *fileInfo, clock int64) {
	through := fi.lastSeq
	switch {
	case len(fi.closed) > 0:
		through = fi.closed[0].first - 1
	case fi.open.any:
		through = fi.open.first - 1
	}
	if through > fi.freeThrough {
		fi.freeThrough, fi.freeAt = through, clock
		s.candidates[k] = struct{}{}
	}
}

// FirstUnflushedSeq returns a lower bound of the sequence number of the oldest record that is in a run still to be flushed, in any
// stream: the slices below it hold nothing that is not flushed. It says false if there is no such run.
func (s *Store) FirstUnflushedSeq() (uint64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var first uint64
	found := false
	for _, m := range s.index {
		for _, fi := range m {
			f, ok := fi.firstLive()
			if ok && (!found || f < first) {
				first, found = f, true
			}
		}
	}
	return first, found
}

// FinalizableThrough returns the highest slice sequence number F, at most held, that the core may finalize: no stream has a run
// that is not flushed, closed or open, with a record at or below F. held is the highest slice of the prefix that this replica
// holds. It is held if there is no run that is not flushed, and 0 if the oldest one begins at slice 1 (or 0).
//
// Nothing more is asked of F: a replica that starts after it, from the slices the core lists and the progress of the streams
// (Seed), cuts the same runs as one that has held all of them, because each stream starts at the end of its last flushed run.
func (s *Store) FinalizableThrough(held uint64) uint64 {
	first, ok := s.FirstUnflushedSeq()
	if !ok {
		return held
	}
	if first < 1 {
		return 0
	}
	return min(held, first-1)
}

// firstLive is the first record of the oldest run of a stream that is not flushed.
func (fi *fileInfo) firstLive() (uint64, bool) {
	switch {
	case len(fi.closed) > 0:
		return fi.closed[0].first, true
	case fi.open.any:
		return fi.open.first, true
	}
	return 0, false
}

// Unflushed says whether any stream has a run that is not flushed, open or closed.
func (s *Store) Unflushed() bool {
	_, ok := s.FirstUnflushedSeq()
	return ok
}

// Streams returns the streams of a tenant that have a file, in ascending ID order.
func (s *Store) Streams(tenant string) []ids.StreamID {
	s.mu.RLock()
	m := s.index[tenant]
	out := make([]ids.StreamID, 0, len(m))
	for id, fi := range m {
		if fi.size > 0 {
			out = append(out, id)
		}
	}
	s.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// Stats says how much the store holds.
type Stats struct {
	Streams int
	Bytes   int64
}

// Stats returns the number of stream files and their total size.
func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := Stats{Bytes: s.bytes}
	for _, m := range s.index {
		for _, fi := range m {
			if fi.size > 0 {
				st.Streams++
			}
		}
	}
	return st
}

// Compact removes from the disk the records that are in no run still to be flushed, once the clock is retain past the moment they
// became free (they are in chunks, or were flushed by another replica, and have been readable long enough), from at most
// maxFiles stream files. A file that is left with no record is removed. It returns how many files it rewrote or removed, and
// whether more are due.
func (s *Store) Compact(clock, retain int64, maxFiles int) (changed int, more bool, err error) {
	for i := 0; i < maxFiles; i++ {
		k, ok := s.nextDue(clock, retain)
		if !ok {
			return changed, false, nil
		}
		did, err := s.compactOne(k)
		if err != nil {
			return changed, true, err
		}
		if did {
			changed++
		}
	}
	_, more = s.nextDue(clock, retain)
	return changed, more, nil
}

// nextDue picks a stream whose free records are due to be dropped, in the order of tenant and ID.
func (s *Store) nextDue(clock, retain int64) (Key, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var best Key
	found := false
	for k := range s.candidates {
		fi := s.index[k.Tenant][k.ID]
		if fi == nil || fi.freeThrough <= fi.droppedThrough || clock-fi.freeAt < retain {
			continue
		}
		if !found || k.Tenant < best.Tenant || (k.Tenant == best.Tenant && k.ID < best.ID) {
			best, found = k, true
		}
	}
	return best, found
}

func (s *Store) compactOne(k Key) (bool, error) {
	s.wmu.Lock() // no append is running while a file is rewritten
	defer s.wmu.Unlock()
	s.mu.RLock()
	fi := s.index[k.Tenant][k.ID]
	if fi == nil {
		s.mu.RUnlock()
		return false, nil
	}
	free, noFile := fi.freeThrough, fi.size == 0
	s.mu.RUnlock()
	if noFile {
		s.fileGone(k, free) // nothing on disk to drop
		return false, nil
	}

	p := s.path(k)
	data, err := os.ReadFile(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			s.forget(k)
			return false, nil
		}
		return false, fmt.Errorf("localstore: %w", err)
	}
	var kept []byte
	dropped := false
	removed := int64(0) // the bytes of the records that are dropped: all of them before the records of the open run
	rest := data
	for len(rest) > 0 {
		r, n, err := decodeHeader(rest)
		if errors.Is(err, errShort) {
			dropped = true // a record that was cut short is dropped with the free ones
			break
		}
		if err != nil {
			return false, err
		}
		if r.seq <= free {
			dropped = true
			removed += int64(n)
		} else {
			kept = append(kept, rest[:n]...)
		}
		rest = rest[n:]
	}
	if !dropped {
		s.mu.Lock()
		if fi := s.index[k.Tenant][k.ID]; fi != nil {
			fi.droppedThrough = free
			delete(s.candidates, k)
		}
		s.mu.Unlock()
		return false, nil
	}
	if len(kept) == 0 {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			return false, fmt.Errorf("localstore: %w", err)
		}
		s.fileGone(k, free)
		return true, nil
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, kept, 0o600); err != nil {
		return false, fmt.Errorf("localstore: %w", err)
	}
	if err := os.Rename(tmp, p); err != nil {
		_ = os.Remove(tmp)
		return false, fmt.Errorf("localstore: %w", err)
	}
	s.mu.Lock()
	if fi := s.index[k.Tenant][k.ID]; fi != nil {
		s.bytes += int64(len(kept)) - fi.size
		fi.size = int64(len(kept))
		if fi.open.any {
			fi.open.blockStart -= removed // the records of the open run are above free, so they are all kept, and move to the front
		}
		fi.droppedThrough = free
		if fi.freeThrough <= free {
			delete(s.candidates, k)
		}
	}
	s.mu.Unlock()
	return true, nil
}

// fileGone says that the file of a stream was removed, and with it the records up to free. The stream stays in the index until the
// core has finalized past all of it (dropIfEmpty): its last slice number is how a slice that is downloaded again is told from a
// new one, and without it the records would be appended, and cut into a run, a second time. Forget drops it.
func (s *Store) fileGone(k Key, free uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fi := s.index[k.Tenant][k.ID]
	if fi == nil {
		return
	}
	s.bytes -= fi.size
	fi.size = 0
	fi.droppedThrough = max(fi.droppedThrough, free)
	if fi.freeThrough <= fi.droppedThrough {
		delete(s.candidates, k)
	}
	s.dropIfEmpty(k, fi)
}

// dropIfEmpty removes a stream from the index when it has no file, no run, and nothing that the core's finalized prefix has not
// passed: neither its last slice nor its floor. s.mu is held for writing.
func (s *Store) dropIfEmpty(k Key, fi *fileInfo) {
	if fi.size > 0 || fi.open.any || len(fi.closed) > 0 || fi.lastSeq > s.forgotten || fi.floor > s.forgotten {
		return
	}
	s.remove(k)
}

// forget removes a stream from the index.
func (s *Store) forget(k Key) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.remove(k)
}

// remove removes a stream from the index. s.mu is held for writing.
func (s *Store) remove(k Key) {
	m := s.index[k.Tenant]
	if fi := m[k.ID]; fi != nil {
		s.bytes -= fi.size
	}
	delete(m, k.ID)
	delete(s.candidates, k)
	if len(m) == 0 {
		delete(s.index, k.Tenant)
	}
}

// ---------------------------------------------------------------- records

var errShort = errors.New("localstore: short record")

func encode(seq uint64, es []chunk.Entry) []byte {
	body := make([]byte, 0, len(es)*40)
	prev := int64(0)
	for _, e := range es {
		body = binary.AppendVarint(body, e.Ts-prev)
		prev = e.Ts
		body = binary.AppendUvarint(body, uint64(len(e.Line)))
		body = append(body, e.Line...)
	}
	rec := make([]byte, 8, 8+2*binary.MaxVarintLen64+4+len(body))
	binary.BigEndian.PutUint64(rec, seq)
	rec = binary.AppendUvarint(rec, uint64(len(es)))
	rec = binary.AppendUvarint(rec, uint64(len(body)))
	rec = binary.BigEndian.AppendUint32(rec, crc32.Checksum(body, castagnoli))
	return append(rec, body...)
}

// record is a decoded header and the undecoded body.
type record struct {
	seq   uint64
	count uint64
	body  []byte
}

// decodeHeader reads one record from the front of b and returns it with its length. errShort means b ends inside the
// record; a checksum that does not match is ErrCorrupt.
func decodeHeader(b []byte) (record, int, error) {
	if len(b) < 8 {
		return record{}, 0, errShort
	}
	r := record{seq: binary.BigEndian.Uint64(b)}
	off := 8
	count, n := binary.Uvarint(b[off:])
	if n <= 0 {
		return record{}, 0, errShort
	}
	off += n
	bodyLen, n := binary.Uvarint(b[off:])
	if n <= 0 {
		return record{}, 0, errShort
	}
	off += n
	if len(b)-off < 4 || uint64(len(b)-off-4) < bodyLen {
		return record{}, 0, errShort
	}
	sum := binary.BigEndian.Uint32(b[off:])
	off += 4
	r.count = count
	r.body = b[off : off+int(bodyLen)]
	if crc32.Checksum(r.body, castagnoli) != sum {
		return record{}, 0, ErrCorrupt
	}
	return r, off + int(bodyLen), nil
}

func decodeBody(r record) ([]chunk.Entry, error) {
	out := make([]chunk.Entry, 0, r.count)
	b := r.body
	ts := int64(0)
	for i := uint64(0); i < r.count; i++ {
		d, n := binary.Varint(b)
		if n <= 0 {
			return nil, ErrCorrupt
		}
		b = b[n:]
		l, n := binary.Uvarint(b)
		if n <= 0 || uint64(len(b)-n) < l {
			return nil, ErrCorrupt
		}
		b = b[n:]
		ts += d
		out = append(out, chunk.Entry{Ts: ts, Line: string(b[:l])})
		b = b[l:]
	}
	if len(b) != 0 {
		return nil, ErrCorrupt
	}
	return out, nil
}
