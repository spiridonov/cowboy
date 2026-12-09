// Package localstore is the Ingester replica's store of the lines it has downloaded and not yet flushed, on the local filesystem, so a
// replica can hold much more than fits in memory (DESIGN.md, 5.5).
//
// The store is derived state. It is cleared when it is opened and rebuilt from the slices the core lists, so it needs no
// fsync and no crash recovery.
//
// A record is the lines of one stream in one slice, with the slice's sequence number (record.go). A stream's records are cut into **runs**,
// and a run is what a flush turns into chunks. The cut depends on nothing but the stream's own records, the time the core says
// each slice was adopted, and the clock of the core, so every replica that holds the same slices cuts the same runs and builds
// the same chunks:
//
//   - a run starts at the first record of the stream that is in no earlier run and is above the stream's floor (below). The time
//     that record was adopted, a0, is the first moment the stream was seen: the run ends at end = min(a0 + MaxAge, the end of the
//     Window that a0 is in). The age counts from the stream's own first record, and the ends of two streams differ; but a run never
//     holds records of two windows, so a chunk never spans two Indexer units;
//   - a record adopted at end or later is not in the run: it closes the run before it, and starts the next one (with its own a0);
//   - a run is closed as soon as it is as big as a chunk should be, TargetBytes compressed, after the record that gets it there. A record
//     counts for the bytes its lines make in a chunk, which is worked out from the record alone (Record.Cost: what the body of the record
//     takes, which is about what a chunk's snappy takes of the same lines), so it depends on the lines of the run and on nothing else: a run of lines
//     that compress well is longer than one of lines that do not, and both make a chunk of about the same size;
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
// Where the records are: in memory first, a few seconds, and then in the blocks of segments, shared files that hold many streams (segment.go).
// An Append costs no write; Seal writes what waited, of all the streams, in one; Merge keeps the number of blocks of a stream low. A volume
// that counts its writes sees a few large ones a second, however many streams there are.
package localstore

import (
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/ids"
	rcd "github.com/spiridonov/cowboy/pkg/record"
)

// ErrCorrupt is returned by Read for a record that is complete but does not match its checksum or does not decode.
var ErrCorrupt = errors.New("localstore: corrupt record")

// Key names a stream of a tenant.
type Key struct {
	Tenant string
	ID     ids.StreamID
}

// Params are the rules that cut the records of a stream into runs. Every replica of a shard must use the same ones: with
// different values two replicas cut different runs, and write different chunks of the same lines. The last four only say how the store
// keeps its records, which no other replica sees.
type Params struct {
	// MaxAge: a run ends this long after its first record was adopted, the first moment the stream was seen...
	MaxAge time.Duration
	// Window: ...or at the end of the window its first record was adopted in, whichever comes first. The windows are the stretches
	// of this length from the Unix epoch on (ids.WindowSize is the length of the Indexer's), and no run holds records of two.
	Window time.Duration
	// TargetBytes closes a run once the chunk made of its lines is this big, compressed (the size of a run is worked out from the sizes of its
	// records, see the package comment). A run that is closed this way makes one chunk of about this size.
	TargetBytes int64

	// RateBucket, if it is above zero, makes the store measure the rate of every stream (DESIGN.md 5.9): the bytes of lines that the slices adopted
	// in each stretch of this length brought to it. It remembers the buckets of a stream that are at least RateFloor bytes, the last RateKeep of
	// them, so a stream that is not fast costs nothing but the one bucket it is filling. Nothing else depends on it: it decides no run.
	RateBucket time.Duration
	RateFloor  int64
	RateKeep   int

	// SealInterval is how long records wait in memory before they are written to a segment, and SealBytes how many bytes may wait (SealDue seals
	// when either is reached): 5 s and 32 MiB by default.
	SealInterval time.Duration
	SealBytes    int64
	// MergeFanIn is how many segments of a level Merge joins into one of the next (8), and MaxLevel the highest level there is (2: segments of
	// 5 s, 40 s and 5 min of data, with the defaults).
	MergeFanIn, MaxLevel int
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

// Store is a directory of segments. It is safe for concurrent use.
type Store struct {
	root   string
	params Params

	// hot is what the rate measure remembers of the streams that are fast (rate.go), under mu.
	hot map[Key]*hotStream

	// sealMu keeps one Seal at a time, mergeMu one Merge.
	sealMu, mergeMu sync.Mutex

	mu    sync.RWMutex                          // guards the index and everything below
	index map[string]map[ids.StreamID]*fileInfo // tenant -> stream -> what is known about it
	bytes int64                                 // the bytes of the records of all the streams
	// the streams with records that can be dropped from the disk, when the retain period is over, and the earliest clock any of them became
	// free at (a stream is due when the clock is retain past its own, so nothing is due before the clock is retain past this): a store with
	// hundreds of thousands of candidates does not look at them all every time it is asked whether any is due
	candidates map[Key]struct{}
	minFreeAt  int64
	// forgotten is the highest slice that the core has finalized (Forget). A stream's entry in the index is kept until it is past
	// everything the entry knows, however little is left, because the entry's lastSeq is how a slice that is downloaded
	// again is told from a new one, and its floor is where the stream's next run may start.
	forgotten uint64

	// what the reads of runs have cost since the store opened (Stats): runs read, blocks of segments read for them (a pread each), and the
	// time of reading them, not of decoding (Shape)
	readRuns, readBlocks, readNanos atomic.Int64

	segs      []*segment
	nextSeg   uint64
	dirty     []Key // the streams that have records waiting in memory
	pendBytes int64 // the bytes of those
	lastSeal  time.Time
}

// span is a stretch of the records of a stream, by slice sequence number.
type span struct{ first, last uint64 }

// openRun is the run that is being filled.
type openRun struct {
	span
	// end is the time at which the run is over (Params.runEnd of the adoption time of its first record).
	end int64
	any bool
	// size is the bytes of chunk that the records of the run make, as their costs add up (see the package comment).
	size int64
}

// fileInfo is what the store knows about one stream. (It was a file once.)
type fileInfo struct {
	// size is the bytes of the stream's records that the store holds: waiting, being sealed and in blocks. A stream with none has no data.
	size int64
	// lastSeq is the sequence number of the last record appended. A record with a number up to it is not appended again, so a
	// slice that is downloaded a second time after a failure adds nothing to a stream it already reached.
	lastSeq uint64
	// floor: the records of the stream with a sequence number up to it are flushed, by this replica or by another, and are in no
	// run. It only goes up: Seed sets it, Advance, MarkFlushed and Forget raise it. A record at or below it is stored and starts no run.
	floor uint64
	// open is the run being filled and closed are the runs that are closed and not flushed, oldest first. A record that is in
	// neither is flushed, and is at or below the floor.
	open   openRun
	closed []span
	// freeThrough: the records up to this slice are in no run that is still to be flushed, so they can be removed from the disk
	// when the clock is retain past freeAt, the clock at which freeThrough last moved. droppedThrough: removed already.
	freeThrough, droppedThrough uint64
	freeAt                      int64

	// rateBucket is the bucket (the time of adoption divided by Params.RateBucket) that rateBytes counts the lines of, for the stream that is
	// filling it. A bucket that has ended with at least Params.RateFloor bytes is remembered in Store.hot.
	rateBucket, rateBytes int64

	// The records: in blocks of segments, oldest first; then the ones that Seal is writing; then the ones that wait.
	blocks  []blockRef
	sealing []waiting
	pend    []waiting
	dirty   bool
}

// waiting is a record that is in memory, not in a segment yet: the number of its slice, and the record (package record) as it came in the
// staging object, a stretch of the buffer the slice was read into, which nobody changes. A block holds the record with the number in front of
// it, and the number is written there.
type waiting struct {
	seq uint64
	rec []byte
}

// size is the bytes of the record as it is stored: the number and the record.
func (w waiting) size() int64 { return int64(8 + len(w.rec)) }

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
	if p.SealInterval == 0 {
		p.SealInterval = 5 * time.Second
	}
	if p.SealBytes == 0 {
		p.SealBytes = 32 << 20
	}
	if p.MergeFanIn == 0 {
		p.MergeFanIn = 8
	}
	if p.MaxLevel == 0 {
		p.MaxLevel = defaultMaxLevel
	}
	if p.MaxAge <= 0 || p.Window <= 0 || p.TargetBytes <= 0 || p.SealInterval < 0 || p.SealBytes < 0 || p.MergeFanIn < 2 || p.MaxLevel < 0 {
		return nil, fmt.Errorf("localstore: bad parameters %+v", p)
	}
	if err := os.RemoveAll(dir); err != nil {
		return nil, fmt.Errorf("localstore: clear %s: %w", dir, err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("localstore: %w", err)
	}
	return &Store{root: dir, params: p, index: map[string]map[ids.StreamID]*fileInfo{}, candidates: map[Key]struct{}{}, nextSeg: 1, lastSeal: time.Now()}, nil
}

// Close removes the store's directory.
func (s *Store) Close() error {
	s.mu.Lock()
	for _, sg := range s.segs {
		if sg.dead.CompareAndSwap(false, true) {
			sg.closeIfDead()
		}
	}
	s.segs = nil
	s.mu.Unlock()
	return os.RemoveAll(s.root)
}

// Shape is what the segments of a store are, and what reading from them has cost, for the metrics of its worker. Unlike Stats it does not
// look at every stream: it is cheap enough to ask at every scrape.
type Shape struct {
	// Segments and SegmentBytes are the live segment files and their sizes, by level.
	Segments     []int
	SegmentBytes []int64
	// Waiting is the bytes of the records that are in memory, not in a segment yet.
	Waiting int64
	// ReadRuns is how many runs were read (ReadRun), ReadBlocks how many blocks of segments that took (one read each), and ReadSeconds
	// the time of those reads.
	ReadRuns, ReadBlocks int64
	ReadSeconds          float64
}

// Shape returns the segments the store holds now, and what its reads of runs have cost since it was opened.
func (s *Store) Shape() Shape {
	sh := Shape{Segments: make([]int, s.params.MaxLevel+1), SegmentBytes: make([]int64, s.params.MaxLevel+1)}
	s.mu.RLock()
	for _, sg := range s.segs {
		if sg.dead.Load() || sg.level >= len(sh.Segments) {
			continue
		}
		sh.Segments[sg.level]++
		sh.SegmentBytes[sg.level] += sg.size
	}
	sh.Waiting = s.pendBytes
	s.mu.RUnlock()
	sh.ReadRuns, sh.ReadBlocks = s.readRuns.Load(), s.readBlocks.Load()
	sh.ReadSeconds = float64(s.readNanos.Load()) / 1e9
	return sh
}

// Dir is the store's directory.
func (s *Store) Dir() string { return s.root }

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

// Append adds the lines of one slice to a stream, as one record, and cuts the stream's runs. adoptedAt is the time the core
// says the slice was adopted. Slices must be appended in the order of their sequence numbers; a slice that was appended
// already (the record of a stream that a failed download got to) is not appended again. A record at or below the stream's floor
// is stored, so that it can be read, and is in no run: it was flushed already. Appends to different streams run at once; it is for
// the caller to make the appends to one stream in the order of the slices. It writes nothing to the disk: the record waits in memory for Seal.
func (s *Store) Append(k Key, seq uint64, adoptedAt int64, es []chunk.Entry) error {
	if len(es) == 0 {
		return nil
	}
	s.mu.RLock()
	fi := s.index[k.Tenant][k.ID]
	dup := fi != nil && seq <= fi.lastSeq
	s.mu.RUnlock()
	if dup {
		return nil
	}
	rec, plain, cost := encodeRecord(es)
	appended.WithLabelValues("plain").Add(float64(plainSize(len(es), plain)))
	appended.WithLabelValues("stored").Add(float64(8 + len(rec)))
	s.join(k, waiting{seq, rec}, adoptedAt, cost, int64(plain))
	return nil
}

// AppendRecord is Append for the lines as a staging object carries them, already a record of the stream (package record): the store copies
// the bytes, with the number of the slice in front, and reads no line of them. The record is a stretch of a buffer that the caller keeps.
func (s *Store) AppendRecord(k Key, seq uint64, adoptedAt int64, rec []byte) error {
	s.mu.RLock()
	fi := s.index[k.Tenant][k.ID]
	dup := fi != nil && seq <= fi.lastSeq
	s.mu.RUnlock()
	if dup {
		return nil
	}
	r, n, err := rcd.Parse(rec)
	if err != nil || n != len(rec) {
		return fmt.Errorf("localstore: a record of stream %d: %w", k.ID, ErrCorrupt)
	}
	if r.Count == 0 {
		return nil
	}
	appended.WithLabelValues("plain").Add(float64(plainSize(int(r.Count), int(r.PlainLen))))
	appended.WithLabelValues("stored").Add(float64(8 + len(rec)))
	s.join(k, waiting{seq, rec}, adoptedAt, r.Cost(), int64(r.PlainLen))
	return nil
}

// join puts a record in the stream's index and in its runs: cost is what it counts for in the size of a run.
func (s *Store) join(k Key, w waiting, adoptedAt, cost, plain int64) {
	seq := w.seq
	s.mu.Lock()
	defer s.mu.Unlock()
	fi := s.info(k)
	if seq <= fi.lastSeq {
		return // another append of the same record got in first
	}
	fi.pend = append(fi.pend, w)
	fi.size += w.size()
	s.bytes += w.size()
	s.pendBytes += w.size()
	s.markDirty(k, fi)
	fi.lastSeq = seq
	s.rate(k, fi, adoptedAt, plain)
	if seq <= fi.floor {
		return
	}
	// the rules of a run that look at the records only
	if fi.open.any && adoptedAt >= fi.open.end {
		fi.closeOpen()
	}
	if !fi.open.any {
		fi.open = openRun{span: span{first: seq}, end: s.params.runEnd(adoptedAt), any: true}
	}
	fi.open.last = seq
	fi.open.size += cost
	if fi.open.size >= s.params.TargetBytes {
		fi.closeOpen()
	}
}

// markDirty notes that a stream has records waiting in memory. s.mu is held for writing.
func (s *Store) markDirty(k Key, fi *fileInfo) {
	if !fi.dirty {
		fi.dirty = true
		s.dirty = append(s.dirty, k)
	}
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
// order they were appended. A stream without data has no lines.
func (s *Store) Read(k Key, keep func(seq uint64) bool, start, end int64) ([]chunk.Entry, error) {
	d, done, ok := s.snapshot(k)
	defer done()
	if !ok {
		return nil, nil
	}
	var out []chunk.Entry
	_, err := d.each(0, ^uint64(0), func(r record) error {
		if keep != nil && !keep(r.seq) {
			return nil
		}
		es, err := decodeBody(r)
		if err != nil {
			return err
		}
		for _, e := range es {
			if e.Ts >= start && e.Ts < end {
				out = append(out, e)
			}
		}
		return nil
	})
	return out, err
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
	d, done, ok := s.snapshot(r.Key)
	defer done()
	if !ok || (len(d.blocks) == 0 && len(d.sealing) == 0 && len(d.pend) == 0) {
		return nil, fmt.Errorf("localstore: run %d..%d of stream %d: %w", r.First, r.Last, r.Key.ID, errNoData)
	}
	// the records of the run, then one buffer for the lines of all of them and one slice for their entries, so that reading a run costs a few
	// allocations whatever the number of records
	var recs []record
	plain, count := 0, 0
	began := time.Now()
	blocks, err := d.each(r.First, r.Last, func(rec record) error {
		if toRecord(rec).Valid() != nil {
			return ErrCorrupt
		}
		recs = append(recs, rec)
		plain += int(rec.plainLen)
		count += int(rec.count)
		return nil
	})
	s.readRuns.Add(1)
	s.readBlocks.Add(int64(blocks))
	s.readNanos.Add(int64(time.Since(began)))
	if err != nil {
		return nil, err
	}
	buf := make([]byte, plain)
	es := make([]chunk.Entry, 0, count)
	for _, rec := range recs {
		var err error
		if es, err = toRecord(rec).AppendEntries(es, buf); err != nil {
			return nil, ErrCorrupt
		}
		if toRecord(rec).Compressed() {
			buf = buf[rec.plainLen:]
		}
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
// now. A stream's entry is dropped once it has no data and no run, and the core has finalized past everything the entry knows (its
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
		if len(s.candidates) == 0 {
			s.minFreeAt = clock
		} else {
			s.minFreeAt = min(s.minFreeAt, clock)
		}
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

// Streams returns the streams of a tenant that have data, in ascending ID order.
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
	Streams  int   // the streams that have data
	Bytes    int64 // the bytes of their records
	Segments int   // the segment files
	Waiting  int64 // the bytes of records that are in memory and not in a segment yet
}

// Stats returns what the store holds.
func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := Stats{Bytes: s.bytes, Segments: len(s.segs), Waiting: s.pendBytes}
	for _, m := range s.index {
		for _, fi := range m {
			if fi.size > 0 {
				st.Streams++
			}
		}
	}
	return st
}

// Compact removes from the store the records that are in no run still to be flushed, once the clock is retain past the moment they
// became free (they are in chunks, or were flushed by another replica, and have been readable long enough), of at most
// maxFiles streams. A block is given up when every record in it is free, and a segment that has no block left is removed from the disk. It
// returns how many streams it freed something of, and whether more are due.
func (s *Store) Compact(clock, retain int64, maxFiles int) (changed int, more bool, err error) {
	due, more := s.dueKeys(clock, retain, maxFiles)
	for _, k := range due {
		if s.compactOne(k) {
			changed++
		}
	}
	return changed, more, nil
}

// dueKeys picks at most limit streams whose free records are due to be dropped, in the order of tenant and ID, and says whether more are
// due. It looks at the candidates once: a store of hundreds of thousands of streams does not scan them all for each stream it compacts.
func (s *Store) dueKeys(clock, retain int64, limit int) (keys []Key, more bool) {
	s.mu.RLock()
	if len(s.candidates) == 0 || clock-s.minFreeAt < retain {
		s.mu.RUnlock()
		return nil, false
	}
	least, any := int64(0), false
	for k := range s.candidates {
		fi := s.index[k.Tenant][k.ID]
		if fi == nil || fi.freeThrough <= fi.droppedThrough {
			continue
		}
		if clock-fi.freeAt < retain {
			if !any || fi.freeAt < least {
				least, any = fi.freeAt, true
			}
			continue
		}
		keys = append(keys, k)
	}
	s.mu.RUnlock()
	if len(keys) == 0 && any {
		// nothing is due: remember when the first will be (a stream that is added later has a clock at or past every one here)
		s.mu.Lock()
		s.minFreeAt = max(s.minFreeAt, least)
		s.mu.Unlock()
	}
	sort.Slice(keys, func(i, j int) bool { return keyLess(keys[i], keys[j]) })
	if limit >= 0 && len(keys) > limit {
		return keys[:limit], true
	}
	return keys, false
}

// compactOne gives up the free records of a stream: the leading blocks whose records are all free, and the records that wait in memory
// that are. It says whether it freed anything.
func (s *Store) compactOne(k Key) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	fi := s.index[k.Tenant][k.ID]
	if fi == nil {
		return false
	}
	free := fi.freeThrough
	freed := int64(0)
	n := 0
	for n < len(fi.blocks) && fi.blocks[n].last <= free {
		freed += int64(fi.blocks[n].n)
		s.unref(fi.blocks[n].seg)
		n++
	}
	if n > 0 {
		fi.blocks = append([]blockRef(nil), fi.blocks[n:]...)
		if len(fi.blocks) == 0 {
			fi.blocks = nil
		}
	}
	// records waiting in memory that are free: they are the oldest of the stream's, so only when no block is left ahead of them
	if len(fi.blocks) == 0 && len(fi.sealing) == 0 {
		kept := fi.pend[:0:0]
		for _, w := range fi.pend {
			if w.seq <= free {
				freed += w.size()
				s.pendBytes -= w.size()
			} else {
				kept = append(kept, w)
			}
		}
		fi.pend = kept
	}
	fi.size -= freed
	s.bytes -= freed
	if len(fi.sealing) == 0 {
		fi.droppedThrough = free
		if fi.freeThrough <= free {
			delete(s.candidates, k)
		}
	}
	s.dropIfEmpty(k, fi)
	return freed > 0
}

// dropIfEmpty removes a stream from the index when it has no data, no run, and nothing that the core's finalized prefix has not
// passed: neither its last slice nor its floor. s.mu is held for writing.
func (s *Store) dropIfEmpty(k Key, fi *fileInfo) {
	if fi.size > 0 || fi.open.any || len(fi.closed) > 0 || fi.lastSeq > s.forgotten || fi.floor > s.forgotten {
		return
	}
	s.remove(k)
}

// remove removes a stream from the index. s.mu is held for writing.
func (s *Store) remove(k Key) {
	m := s.index[k.Tenant]
	if fi := m[k.ID]; fi != nil {
		s.bytes -= fi.size
		s.pendBytes -= pendLen(fi.pend)
		for _, b := range fi.blocks {
			s.unref(b.seg)
		}
	}
	delete(m, k.ID)
	delete(s.candidates, k)
	if len(m) == 0 {
		delete(s.index, k.Tenant)
	}
}

func pendLen(recs []waiting) int64 {
	n := int64(0)
	for _, w := range recs {
		n += w.size()
	}
	return n
}
