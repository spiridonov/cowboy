package indexer

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"testing"

	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// The oracle of the Indexer: a few slices and loops that say what AddStreams, AddChunks and
// SelectChunks must answer, written from the specification and from nothing of the core. A
// world makes random requests, runs each of them on the cores it is given, and compares
// every answer with the oracle's and the answers of the cores with each other.

// modelStream is a stream of a unit in the oracle: the order of the streams of a unit is the
// order of their ordinals.
type modelStream struct {
	id        uint64
	labels    map[string]string
	canonical string
	// chunks are unique by (from, checksum), in the order they were registered.
	chunks []*corepb.ChunkRef
}

type modelUnit struct {
	ref     *corepb.UnitRef
	streams []*modelStream
}

func (u *modelUnit) stream(id uint64) *modelStream {
	for _, s := range u.streams {
		if s.id == id {
			return s
		}
	}
	return nil
}

func (s *modelStream) chunk(from int64, checksum uint32) *corepb.ChunkRef {
	for _, c := range s.chunks {
		if c.From == from && c.Checksum == checksum {
			return c
		}
	}
	return nil
}

func (s *modelStream) hasFrom(from int64) bool {
	for _, c := range s.chunks {
		if c.From == from {
			return true
		}
	}
	return false
}

// overlapping returns the chunks of the stream that overlap [start, end], closed on both
// ends, ordered by from and then by checksum.
func (s *modelStream) overlapping(start int64, end int64) []*corepb.ChunkRef {
	var out []*corepb.ChunkRef
	for _, c := range s.chunks {
		if c.From <= end && c.Through >= start {
			out = append(out, c)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].From != out[j].From {
			return out[i].From < out[j].From
		}
		return out[i].Checksum < out[j].Checksum
	})
	return out
}

// selectAll is the answer to a SelectChunks without paging: the streams that match, with
// their chunks in range, in the order of the ordinals, without those that have none.
func (u *modelUnit) selectAll(ms []*corepb.Matcher, start int64, end int64, tally map[string]int) []*corepb.SelectedStream {
	var out []*corepb.SelectedStream
	for _, s := range u.streams {
		if !modelMatch(s.labels, ms) {
			continue
		}
		chunks := s.overlapping(start, end)
		if len(chunks) == 0 {
			if len(s.chunks) > 0 {
				tally["select: a matching stream with no chunk in range"]++
			}
			continue
		}
		for _, c := range chunks {
			if c.Through == start {
				tally["select: a chunk that ends at start"]++
			}
			if c.From == end {
				tally["select: a chunk that starts at end"]++
			}
			if c.From < 0 {
				tally["select: a chunk that starts before 0"]++
			}
		}
		out = append(out, &corepb.SelectedStream{Id: s.id, Labels: s.canonical, Chunks: chunks})
	}
	return out
}

// splitPages cuts an answer into the pages the specification gives: a page ends after the
// stream that brings it to limit chunks (zero is 10000). An empty answer is one empty page.
func splitPages(all []*corepb.SelectedStream, limit int32) [][]*corepb.SelectedStream {
	if limit <= 0 {
		limit = 10000
	}
	var pages [][]*corepb.SelectedStream
	var page []*corepb.SelectedStream
	n := 0
	for _, s := range all {
		page = append(page, s)
		n += len(s.Chunks)
		if n >= int(limit) {
			pages = append(pages, page)
			page, n = nil, 0
		}
	}
	if len(page) > 0 || len(pages) == 0 {
		pages = append(pages, page)
	}
	return pages
}

// ordinalOfStream is the ordinal the unit gave the stream.
func (u *modelUnit) ordinalOfStream(id uint64) uint32 {
	for i, s := range u.streams {
		if s.id == id {
			return uint32(i + 1)
		}
	}
	panic("no such stream")
}

type world struct {
	rnd   *rand.Rand
	units []*modelUnit
	used  map[uint64]bool // membership only, never iterated
	tally map[string]int
}

func newWorld(rnd *rand.Rand, tally map[string]int) *world {
	refs := []*corepb.UnitRef{
		unitRef("t1", 1), unitRef("t1", 2), unitRef("t2", 1),
		{Tenant: "t1", Window: 1, Bucket: 1, Key: uint32(sharding.ByUnit("t1", 1, 1))},
	}
	w := &world{rnd: rnd, used: map[uint64]bool{}, tally: tally}
	for _, ref := range refs {
		w.units = append(w.units, &modelUnit{ref: ref})
	}
	return w
}

func (w *world) newID() uint64 {
	for {
		id := w.rnd.Uint64()
		if !w.used[id] {
			w.used[id] = true
			return id
		}
	}
}

// The kinds of operations and how often they are drawn.
var worldKinds = []string{
	"addStreams", "addStreams",
	"addChunks", "addChunks", "addChunks", "addChunks",
	"selectChunks", "selectChunks", "selectChunks", "selectChunks", "selectChunks",
	"selectBadCursor",
}

// step makes one random operation (of the given kind, or of a random kind if it is empty)
// and runs it on every core.
func (w *world) step(t *testing.T, kind string, cores ...*Core) {
	t.Helper()
	if kind == "" {
		kind = worldKinds[w.rnd.Intn(len(worldKinds))]
	}
	switch kind {
	case "addStreams":
		w.addStreams(t, cores)
	case "addChunks":
		w.addChunks(t, cores)
	case "selectChunks":
		w.selectChunks(t, cores)
	case "selectBadCursor":
		w.selectBadCursor(t, cores)
	default:
		t.Fatalf("no such kind %q", kind)
	}
}

// agree checks that every core gave the same answer, and returns it.
func agree(t *testing.T, what string, answers []string) string {
	t.Helper()
	for i := 1; i < len(answers); i++ {
		require.Equal(t, answers[0], answers[i], "%s: core %d diverged", what, i)
	}
	return answers[0]
}

func appErrString(e *mrpc.Error) string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("%v %q reason=%s id=%s", e.Code, e.Message, errContext(e, "reason"), errContext(e, "id"))
}

func (w *world) pickUnit() *modelUnit { return w.units[w.rnd.Intn(len(w.units))] }

func (w *world) addStreams(t *testing.T, cores []*Core) {
	t.Helper()
	unit := w.pickUnit()
	var defs []*corepb.StreamDef
	var fresh []*modelStream
	inRequest := map[uint64]bool{} // membership only
	for i, n := 0, 1+w.rnd.Intn(6); i < n; i++ {
		var id uint64
		labels := randomLabels(w.rnd)
		switch r := w.rnd.Intn(10); {
		case r < 2 && len(unit.streams) > 0:
			id = unit.streams[w.rnd.Intn(len(unit.streams))].id // known, with other labels
		case r == 2 && len(defs) > 0:
			id = defs[w.rnd.Intn(len(defs))].Id // again in this request, with other labels
		default:
			id = w.newID()
		}
		def := streamDef(id, labels)
		defs = append(defs, def)
		if unit.stream(id) == nil && !inRequest[id] {
			inRequest[id] = true
			fresh = append(fresh, &modelStream{id: id, labels: labels, canonical: def.Labels})
		}
	}
	var answers []string
	for _, core := range cores {
		resp, err := core.AddStreams(&coreapis.AddStreamsRequest{Payload: &corepb.AddStreamsRequest{Unit: unit.ref, Streams: defs}}, nil)
		require.NoError(t, err)
		require.Nil(t, resp.ApplicationError, "%v", resp.ApplicationError)
		answers = append(answers, fmt.Sprint(resp.Payload.Added))
	}
	require.Equal(t, fmt.Sprint(len(fresh)), agree(t, "AddStreams", answers))
	unit.streams = append(unit.streams, fresh...)
	w.tally["addStreams: new streams"] += len(fresh)
	if len(fresh) < len(defs) {
		w.tally["addStreams: a known stream"]++
	}
}

var checksumPool = []uint32{0, 1, 2, 3, 0x7fffffff, 0x80000000, 0xffffffff}

func (w *world) randomTime() int64 {
	switch r := w.rnd.Intn(10); {
	case r < 6:
		return int64(w.rnd.Intn(601)) - 300
	case r < 8:
		return int64(w.rnd.Intn(41)) - 20
	default:
		return []int64{math.MinInt64, math.MinInt64 + 1, -1, 0, 1, math.MaxInt64 - 1, math.MaxInt64}[w.rnd.Intn(7)]
	}
}

// randomChunk makes a chunk of the stream. It repeats the identity (from and checksum) of a
// chunk the stream has, or that the request has made already for it, a quarter of the time,
// sometimes with other numbers.
func (w *world) randomChunk(s *modelStream, madeNow []*corepb.ChunkRef) *corepb.ChunkRef {
	known := append(append([]*corepb.ChunkRef{}, s.chunks...), madeNow...)
	if len(known) > 0 && w.rnd.Intn(4) == 0 {
		old := known[w.rnd.Intn(len(known))]
		if w.rnd.Intn(2) == 0 {
			return &corepb.ChunkRef{From: old.From, Through: old.Through, Entries: old.Entries, Size: old.Size, Checksum: old.Checksum}
		}
		through := old.From + int64(w.rnd.Intn(500))
		if through < old.From {
			through = math.MaxInt64
		}
		return &corepb.ChunkRef{From: old.From, Through: through, Entries: 1 + int64(w.rnd.Intn(99)), Size: 1 + int64(w.rnd.Intn(9999)), Checksum: old.Checksum}
	}
	from := w.randomTime()
	delta := []int64{0, 0, 1, int64(w.rnd.Intn(30)), int64(w.rnd.Intn(300)), math.MaxInt64}[w.rnd.Intn(6)]
	through := from + delta
	if through < from {
		through = math.MaxInt64
	}
	checksum := checksumPool[w.rnd.Intn(len(checksumPool))]
	if w.rnd.Intn(5) == 0 {
		checksum = uint32(w.rnd.Uint64())
	}
	return &corepb.ChunkRef{From: from, Through: through, Entries: 1 + int64(w.rnd.Intn(99)), Size: 1 + int64(w.rnd.Intn(9999)), Checksum: checksum}
}

func (w *world) addChunks(t *testing.T, cores []*Core) {
	t.Helper()
	unit := w.pickUnit()
	var req []*corepb.StreamChunks
	for i, n := 0, 1+w.rnd.Intn(4); i < n; i++ {
		var s *modelStream
		id := w.rnd.Uint64() // an ID the unit does not know, unless it is one it does by chance
		if len(unit.streams) > 0 && w.rnd.Intn(8) != 0 {
			s = unit.streams[w.rnd.Intn(len(unit.streams))]
			id = s.id
		} else if other := w.pickUnit(); len(other.streams) > 0 && w.rnd.Intn(2) == 0 {
			id = other.streams[w.rnd.Intn(len(other.streams))].id // known to another unit
		}
		scratch := s
		if scratch == nil {
			scratch = &modelStream{}
		}
		var made []*corepb.ChunkRef
		for k, m := 0, 1+w.rnd.Intn(5); k < m; k++ {
			made = append(made, w.randomChunk(scratch, made))
		}
		req = append(req, &corepb.StreamChunks{Id: id, Chunks: made})
	}

	// the oracle
	var unknown *uint64
	for _, sc := range req {
		if unit.stream(sc.Id) == nil {
			id := sc.Id
			unknown = &id
			break
		}
	}
	want := ""
	if unknown != nil {
		want = appErrString(unknownStream(*unknown, true))
		w.tally["addChunks: an unknown stream"]++
	} else {
		added := 0
		for _, sc := range req {
			s := unit.stream(sc.Id)
			for _, c := range sc.Chunks {
				if old := s.chunk(c.From, c.Checksum); old != nil {
					w.tally["addChunks: a chunk that is there already"]++
					if old.Through != c.Through || old.Entries != c.Entries || old.Size != c.Size {
						w.tally["addChunks: a chunk that is there already, with other numbers"]++
					}
					continue
				}
				if s.hasFrom(c.From) {
					w.tally["addChunks: another checksum, same from"]++
				}
				if c.From < 0 {
					w.tally["addChunks: a chunk that starts before 0"]++
				}
				s.chunks = append(s.chunks, &corepb.ChunkRef{From: c.From, Through: c.Through, Entries: c.Entries, Size: c.Size, Checksum: c.Checksum})
				added++
			}
		}
		want = fmt.Sprint(added)
		w.tally["addChunks: chunks added"] += added
	}

	var answers []string
	for _, core := range cores {
		resp, err := core.AddChunks(&coreapis.AddChunksRequest{Payload: &corepb.AddChunksRequest{Unit: unit.ref, Streams: req}}, nil)
		require.NoError(t, err)
		if resp.ApplicationError != nil {
			require.Nil(t, resp.Payload)
			answers = append(answers, appErrString(resp.ApplicationError))
			continue
		}
		answers = append(answers, fmt.Sprint(resp.Payload.Added))
	}
	require.Equal(t, want, agree(t, "AddChunks", answers))
}

// interestingTimes are the times that the chunks of the unit start and end at, and their
// neighbours: the ends of a range are drawn from them often, to meet the boundaries.
func (u *modelUnit) interestingTimes() []int64 {
	var out []int64
	for _, s := range u.streams {
		for _, c := range s.chunks {
			out = append(out, c.From, c.Through, c.From-1, c.Through+1)
		}
	}
	return out
}

func (w *world) randomRange(u *modelUnit) (int64, int64) {
	var a, b int64
	switch r := w.rnd.Intn(10); {
	case r < 4:
		a, b = int64(w.rnd.Intn(701))-350, int64(w.rnd.Intn(701))-350
	case r < 8:
		times := u.interestingTimes()
		if len(times) == 0 {
			a, b = 0, 100
			break
		}
		a, b = times[w.rnd.Intn(len(times))], times[w.rnd.Intn(len(times))]
	case r == 8:
		a, b = math.MinInt64, math.MaxInt64
	default:
		a = w.randomTime()
		b = a
	}
	if b < a {
		a, b = b, a
	}
	return a, b
}

func (w *world) selectChunks(t *testing.T, cores []*Core) {
	t.Helper()
	unit := w.pickUnit()
	if w.rnd.Intn(20) == 0 {
		unit = &modelUnit{ref: unitRef("nobody", 7)}
		w.tally["select: an unknown unit"]++
	}
	ms := randomMatchers(w.rnd)
	invalid := w.rnd.Intn(30) == 0
	if invalid {
		ms = append(ms, re("app", "("))
	}
	start, end := w.randomRange(unit)
	limit := []int32{0, 1, 2, 3, 5, 8, 20, 100000}[w.rnd.Intn(8)]
	what := fmt.Sprintf("limit %d unit %v matchers %v range [%d, %d]", limit, unit.ref, ms, start, end)

	var answers []string
	for ci, core := range cores {
		// follow the cursor to the last page
		var pages [][]*corepb.SelectedStream
		var cursors [][]byte
		var cursor []byte
		answer := ""
		for n := 0; ; n++ {
			require.Less(t, n, 10000, what)
			resp, err := core.SelectChunks(&coreapis.SelectChunksRequest{Payload: &corepb.SelectChunksRequest{
				Unit: unit.ref, Matchers: ms, StartNs: start, EndNs: end, Limit: limit, Cursor: cursor,
			}}, nil)
			require.NoError(t, err)
			if resp.ApplicationError != nil {
				require.Nil(t, resp.Payload)
				require.Zero(t, n, "only the first page can fail")
				answer = appErrString(resp.ApplicationError)
				require.True(t, invalid, "%s: %v", what, resp.ApplicationError)
				require.Equal(t, mrpc.InvalidRequest, resp.ApplicationError.Code, "an invalid regexp")
				break
			}
			require.False(t, invalid, "an invalid regexp must be refused: %s", what)
			pages = append(pages, resp.Payload.Streams)
			cursors = append(cursors, resp.Payload.NextCursor)
			answer += fmt.Sprintf("%v|%x;", summarize(resp.Payload.Streams), resp.Payload.NextCursor)
			if len(resp.Payload.NextCursor) == 0 {
				break
			}
			cursor = resp.Payload.NextCursor
		}
		answers = append(answers, answer)
		if ci > 0 {
			continue
		}

		// the first core is compared with the oracle, page by page
		if invalid {
			w.tally["select: a bad regexp"]++
			continue
		}
		whole := unit.selectAll(ms, start, end, w.tally)
		want := splitPages(whole, limit)
		require.Len(t, pages, len(want), what)
		for i := range want {
			require.Equal(t, summarize(want[i]), summarize(pages[i]), "page %d: %s", i, what)
			if i == len(want)-1 {
				require.Empty(t, cursors[i], "the last page has no cursor: %s", what)
				continue
			}
			// the cursor is the ordinal of the first stream of the next page
			var nextOrdinal [4]byte
			binary.BigEndian.PutUint32(nextOrdinal[:], unit.ordinalOfStream(want[i+1][0].Id))
			require.Equal(t, nextOrdinal[:], cursors[i], "cursor of page %d: %s", i, what)
		}

		switch {
		case len(whole) == 0:
			w.tally["select: nothing"]++
		case len(want) > 1:
			w.tally["select: several pages"]++
		default:
			w.tally["select: one page"]++
		}
		if len(whole) > 0 {
			n := 0
			for _, s := range want[len(want)-1] {
				n += len(s.Chunks)
			}
			if limit > 0 && n >= int(limit) {
				w.tally["select: the last page is full"]++
			}
			for _, s := range whole {
				if limit > 0 && int(limit) < len(s.Chunks) {
					w.tally["select: a stream with more chunks than the limit"]++
				}
			}
		}
	}
	agree(t, "SelectChunks", answers)
}

func (w *world) selectBadCursor(t *testing.T, cores []*Core) {
	t.Helper()
	unit := w.pickUnit()
	cursor := make([]byte, []int{1, 2, 3, 5, 8, 9}[w.rnd.Intn(6)])
	w.rnd.Read(cursor)
	var answers []string
	for _, core := range cores {
		resp, err := core.SelectChunks(&coreapis.SelectChunksRequest{Payload: &corepb.SelectChunksRequest{
			Unit: unit.ref, Matchers: []*corepb.Matcher{re("app", ".*")}, EndNs: 10, Cursor: cursor,
		}}, nil)
		require.NoError(t, err)
		require.Nil(t, resp.Payload)
		require.NotNil(t, resp.ApplicationError)
		require.Equal(t, mrpc.InvalidRequest, resp.ApplicationError.Code)
		answers = append(answers, appErrString(resp.ApplicationError))
	}
	agree(t, "bad cursor", answers)
	w.tally["select: a bad cursor"]++
}

// worldCoverage lists what a run of random operations must have reached, or it proves
// less than it seems to.
var worldCoverage = []string{
	"addStreams: new streams", "addStreams: a known stream",
	"addChunks: chunks added", "addChunks: an unknown stream", "addChunks: a chunk that is there already",
	"addChunks: a chunk that is there already, with other numbers", "addChunks: another checksum, same from",
	"addChunks: a chunk that starts before 0",
	"select: nothing", "select: one page", "select: several pages", "select: the last page is full",
	"select: a stream with more chunks than the limit", "select: a matching stream with no chunk in range",
	"select: a chunk that ends at start", "select: a chunk that starts at end", "select: a chunk that starts before 0",
	"select: an unknown unit", "select: a bad regexp", "select: a bad cursor",
}

func requireCovered(t *testing.T, tally map[string]int) {
	t.Helper()
	t.Logf("outcomes: %v", tally)
	for _, outcome := range worldCoverage {
		require.Positive(t, tally[outcome], outcome)
	}
}

// Random requests against the oracle. The units are built from random label sets, the chunks
// from times around zero, where timestamps change sign, with checksums that sort differently
// as signed and as unsigned numbers, and ranges drawn from the very times the chunks start
// and end at. Every answer is compared with the oracle's, the pages included; at the end the
// same queries run on a core restored from a snapshot.
func TestCore_ChunksAgainstModel(t *testing.T) {
	tally := map[string]int{}
	for seed := int64(1); seed <= 8; seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			w := newWorld(rand.New(rand.NewSource(seed)), tally)
			core := newIndexerCore(t)
			for i := 0; i < 250; i++ {
				w.step(t, "", core)
			}
			restored := restoreInto(t, newIndexerCore(t), core)
			for i := 0; i < 60; i++ {
				w.step(t, "selectChunks", restored)
			}
		})
	}
	requireCovered(t, tally)
}
