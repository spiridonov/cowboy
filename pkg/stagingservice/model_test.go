package stagingservice

import (
	"bytes"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// This file holds a naive model of the service and the checks that read a core with it. The model
// keeps the marks as the raw ranges that were reported, and works everything out from them with
// plain interval arithmetic on uint64, one object at a time, with none of the incremental span
// lists, the pending index or the page tokens of the core. The core has to agree with it on every
// response and on the state it keeps.

// rng is a range of shard keys, both ends included.
type rng struct{ lo, hi uint32 }

func (r rng) String() string {
	if r.lo == r.hi {
		return fmt.Sprintf("%x", r.lo)
	}
	return fmt.Sprintf("%x-%x", r.lo, r.hi)
}

func rngsStr(rs []rng) string {
	parts := make([]string, len(rs))
	for i, r := range rs {
		parts[i] = r.String()
	}
	return strings.Join(parts, ",")
}

func rngsOf(list []*corepb.KeySpan) []rng {
	out := make([]rng, len(list))
	for i, s := range list {
		out[i] = rng{s.Lo, s.Hi}
	}
	return out
}

// naiveUnion is the canonical form of a set of ranges: sorted, and a range that overlaps or touches
// the one before is one with it.
func naiveUnion(rs []rng) []rng {
	sorted := append([]rng(nil), rs...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].lo < sorted[j].lo })
	var out []rng
	for _, r := range sorted {
		if n := len(out); n > 0 && uint64(r.lo) <= uint64(out[n-1].hi)+1 {
			out[n-1].hi = max(out[n-1].hi, r.hi)
			continue
		}
		out = append(out, r)
	}
	return out
}

// covered says whether every key of lo to hi is in the union, which is in canonical form.
func covered(union []rng, lo, hi uint32) bool {
	return len(uncovered(union, lo, hi)) == 0
}

// uncovered is the pieces of lo to hi that are not in the union, which is in canonical form.
func uncovered(union []rng, lo, hi uint32) []rng {
	var out []rng
	cur := uint64(lo)
	for _, r := range union {
		if uint64(r.hi) < cur {
			continue
		}
		if uint64(r.lo) > uint64(hi) {
			break
		}
		if uint64(r.lo) > cur {
			out = append(out, rng{uint32(cur), r.lo - 1})
		}
		cur = uint64(r.hi) + 1
		if cur > uint64(hi) {
			return out
		}
	}
	if cur <= uint64(hi) {
		out = append(out, rng{uint32(cur), hi})
	}
	return out
}

// neededRanges is the key range of each non-empty bucket of an object, one by one.
func neededRanges(o obj) []rng {
	var out []rng
	for _, b := range o.buckets {
		lo, hi := keysOf(o.bits, b)
		out = append(out, rng{lo, hi})
	}
	return out
}

// uncoveredNeeded is the pieces of the needed keys that the union does not cover.
func uncoveredNeeded(o obj, union []rng) []rng {
	var out []rng
	for _, r := range neededRanges(o) {
		out = append(out, uncovered(union, r.lo, r.hi)...)
	}
	return out
}

// pendingRow is a row of the pending index.
type pendingRow struct {
	block int
	path  string
}

func (r pendingRow) key() []byte { return pendingKey(uint8(r.block), r.path) }

func (r pendingRow) String() string { return fmt.Sprintf("%d/%s", r.block, r.path) }

// ---------------------------------------------------------------- the model

type modelObject struct {
	path    string
	obj     obj
	at      int64
	adopted []rng // everything reported adopted, flushed ranges included, as it was reported
	flushed []rng
}

// model is the service as the design says it: the live objects with the ranges reported for them,
// and the completed ones with the time they completed at.
type model struct {
	live map[string]*modelObject
	done map[string]int64
}

func newModel() *model { return &model{live: map[string]*modelObject{}, done: map[string]int64{}} }

// routeOf is the route of a path, worked out the naive way: the second element of a path with at least three
// elements, and the whole path otherwise.
func routeOf(path string) string {
	elements := strings.Split(path, "/")
	if len(elements) >= 3 {
		return elements[1]
	}
	return path
}

// validObject says whether a registration of the object can be one: the bits of a key bucket and a bucket
// index that is not empty (the buckets of the synthetic objects of the tests are within their bits).
func validObject(o obj) bool { return o.bits >= 6 && o.bits <= 16 && len(o.index) > 0 }

// registerBatch is what a batch of registrations has to do, as the design says it, and the reason of the
// error if it has to be refused (and then it changes nothing): at least one object and at most 64, no path
// twice, one route; then, in order, an object that is registered already, live or complete, is a duplicate
// whatever it carries, and one that is not and cannot be an object refuses the batch. Otherwise every object
// that is not a duplicate is registered at the time of the request.
func (m *model) registerBatch(at int64, entries []entry) (duplicates []bool, reason string) {
	if len(entries) == 0 || len(entries) > 64 {
		return nil, "bad_batch"
	}
	seen := map[string]bool{}
	for _, e := range entries {
		if seen[e.path] || routeOf(e.path) != routeOf(entries[0].path) {
			return nil, "bad_batch"
		}
		seen[e.path] = true
	}
	duplicates = make([]bool, len(entries))
	for i, e := range entries {
		_, live := m.live[e.path]
		_, done := m.done[e.path]
		switch {
		case live || done:
			duplicates[i] = true
		case !validObject(e.o):
			return nil, "bad_object"
		}
	}
	for i, e := range entries {
		if !duplicates[i] {
			m.live[e.path] = &modelObject{path: e.path, obj: e.o, at: at}
		}
	}
	return duplicates, ""
}

// markError is the error the core has to give for a malformed mark, or "".
func markError(adopted, flushed []*corepb.SliceMark) string {
	for _, list := range [][]*corepb.SliceMark{adopted, flushed} {
		for _, mk := range list {
			if mk.Path == "" {
				return "bad_path"
			}
			if mk.KeyLo > mk.KeyHi {
				return "bad_range"
			}
		}
	}
	return ""
}

// report applies a request whose marks are well formed, and returns how many objects completed.
func (m *model) report(now int64, adopted, flushed []*corepb.SliceMark) int32 {
	touched := map[string]bool{}
	for _, mk := range adopted {
		if o := m.live[mk.Path]; o != nil {
			o.adopted = append(o.adopted, rng{mk.KeyLo, mk.KeyHi})
			touched[mk.Path] = true
		}
	}
	for _, mk := range flushed {
		if o := m.live[mk.Path]; o != nil {
			o.adopted = append(o.adopted, rng{mk.KeyLo, mk.KeyHi})
			o.flushed = append(o.flushed, rng{mk.KeyLo, mk.KeyHi})
			touched[mk.Path] = true
		}
	}
	completed := int32(0)
	for path := range touched {
		o := m.live[path]
		if len(uncoveredNeeded(o.obj, naiveUnion(o.flushed))) == 0 {
			delete(m.live, path)
			m.done[path] = now
			completed++
		}
	}
	return completed
}

func (m *model) drop(paths []string) int32 {
	dropped := int32(0)
	for _, p := range paths {
		if _, ok := m.done[p]; ok {
			delete(m.done, p)
			dropped++
		}
	}
	return dropped
}

func (m *model) deletable(after string, limit int) []string {
	if limit <= 0 {
		limit = 1000
	}
	var all []string
	for p := range m.done {
		if p > after {
			all = append(all, p)
		}
	}
	sort.Strings(all)
	if len(all) > limit {
		all = all[:limit]
	}
	return all
}

func (m *model) livePaths() []string {
	out := []string{}
	for p := range m.live {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

// pendingRows is the pending index, row by row, in the order of the index: a row for every block
// in which an object has needed keys that nobody adopted.
func (m *model) pendingRows() []pendingRow {
	var rows []pendingRow
	for _, o := range m.live {
		seen := map[int]bool{}
		for _, piece := range uncoveredNeeded(o.obj, naiveUnion(o.adopted)) {
			for b := int(piece.lo / blockKeys); b <= int(piece.hi/blockKeys); b++ {
				if !seen[b] {
					seen[b] = true
					rows = append(rows, pendingRow{b, o.path})
				}
			}
		}
	}
	sort.Slice(rows, func(i, j int) bool { return bytes.Compare(rows[i].key(), rows[j].key()) < 0 })
	return rows
}

// listPending is what ListPending has to answer.
func (m *model) listPending(lo, hi uint32, after []byte, limit int) *corepb.ListPendingResponse {
	if limit <= 0 {
		limit = 100
	}
	var rows []pendingRow
	for _, r := range m.pendingRows() {
		if r.block < int(lo/blockKeys) || r.block > int(hi/blockKeys) {
			continue
		}
		if len(after) > 0 && bytes.Compare(r.key(), after) <= 0 {
			continue
		}
		rows = append(rows, r)
	}
	resp := &corepb.ListPendingResponse{}
	for i, r := range rows {
		if i == limit {
			resp.Next = rows[i-1].key()
			break
		}
		o := m.live[r.path]
		// the object is listed at the first block in which it has unadopted keys in the range
		first := -1
		for _, piece := range uncoveredNeeded(o.obj, naiveUnion(o.adopted)) {
			if clipped, ok := intersect(piece, lo, hi); ok && (first < 0 || int(clipped.lo/blockKeys) < first) {
				first = int(clipped.lo / blockKeys)
			}
		}
		if first != r.block {
			continue
		}
		if s := m.slice(o, lo, hi); s != nil {
			resp.Slices = append(resp.Slices, s)
		}
	}
	return resp
}

func intersect(r rng, lo, hi uint32) (rng, bool) {
	l, h := max(r.lo, lo), min(r.hi, hi)
	return rng{l, h}, l <= h
}

// slice is the slice of an object for a key range: the frames of the buckets that meet the range,
// and the keys of those buckets.
func (m *model) slice(o *modelObject, lo, hi uint32) *corepb.StagedSlice {
	shift := uint(32 - o.obj.bits)
	bLo, bHi := lo>>shift, hi>>shift
	var first, last *corepb.BucketRange
	for _, b := range o.obj.index {
		if b.Bucket >= bLo && b.Bucket <= bHi {
			if first == nil {
				first = b
			}
			last = b
		}
	}
	if first == nil {
		return nil
	}
	return &corepb.StagedSlice{
		Path:         o.path,
		Offset:       first.Offset,
		Length:       last.Offset + last.Length - first.Offset,
		KeyLo:        bLo << shift,
		KeyHi:        bHi<<shift | (1<<shift - 1),
		RegisteredAt: o.at,
	}
}

// ---------------------------------------------------------------- checking a core

// checkAgainstModel says that a core holds what the model says, row by row.
func checkAgainstModel(t *testing.T, c *Core, m *model, msg string) {
	t.Helper()
	require.Equal(t, m.livePaths(), livePaths(t, c), "%s: live objects", msg)

	var wantDeletable []string
	for p := range m.done {
		wantDeletable = append(wantDeletable, p)
	}
	sort.Strings(wantDeletable)
	rows := deletableRows(t, c)
	require.Len(t, rows, len(wantDeletable), "%s: deletable objects", msg)
	for i, row := range rows {
		require.Equal(t, wantDeletable[i], row.Path, msg)
		require.EqualValues(t, m.done[row.Path], row.CompletedAt, "%s: %s completed at", msg, row.Path)
	}

	for _, path := range m.livePaths() {
		o := m.live[path]
		marks := liveMarks(t, c, path)
		require.Equal(t, rngsStr(naiveUnion(neededRanges(o.obj))), spansStr(marks.Needed), "%s: %s needed", msg, path)
		require.Equal(t, rngsStr(naiveUnion(o.adopted)), spansStr(marks.Adopted), "%s: %s adopted", msg, path)
		require.Equal(t, rngsStr(naiveUnion(o.flushed)), spansStr(marks.Flushed), "%s: %s flushed", msg, path)

		row := objectRow(t, c, path)
		require.EqualValues(t, o.obj.size, row.Size, "%s: %s size", msg, path)
		require.EqualValues(t, o.at, row.RegisteredAt, "%s: %s registered at", msg, path)
		require.EqualValues(t, o.obj.bits, row.Bits, "%s: %s bits", msg, path)
		if len(uncoveredNeeded(o.obj, naiveUnion(o.adopted))) == 0 {
			require.Empty(t, row.Buckets, "%s: %s every needed key is adopted, the index is dropped", msg, path)
		} else {
			require.Equal(t, o.obj.index, row.Buckets, "%s: %s keeps its index while a needed key is not adopted", msg, path)
		}
	}

	var wantPending []string
	for _, r := range m.pendingRows() {
		wantPending = append(wantPending, r.String())
	}
	if wantPending == nil {
		wantPending = []string{}
	}
	require.Equal(t, wantPending, pendingRows(t, c), "%s: pending index", msg)
}

// audit checks the rows of a core against each other, with arithmetic of its own and not the
// core's: the keys of the rows are the paths and the rows are in order; the objects and the marks
// are the same objects; the spans are in canonical form, within what they have to be within, and
// the needed ones are the keys of the bucket index while there is one; the index is there exactly
// while a needed key is not adopted; no live object is complete; the pending index is exactly the
// blocks with needed keys that are not adopted; no object is both live and deletable; every path is
// the core's. The core's own check of a restored snapshot has to pass too.
func audit(t *testing.T, c *Core) {
	t.Helper()
	txn := c.badgerStore.View()
	defer txn.Discard()

	objects, err := c.objects.ListAll(txn)
	require.NoError(t, err)
	marks, err := c.marks.ListAll(txn)
	require.NoError(t, err)
	deletable, err := c.deletable.ListAll(txn)
	require.NoError(t, err)

	n := 0
	require.NoError(t, c.objects.EachEntity(txn, func(key []byte, value []byte) (bool, error) {
		require.Equal(t, objects[n].Path, string(key), "an object is keyed by its path")
		n++
		return true, nil
	}))
	require.Equal(t, len(objects), n)
	n = 0
	require.NoError(t, c.marks.EachEntity(txn, func(key []byte, value []byte) (bool, error) {
		require.Equal(t, marks[n].Path, string(key), "marks are keyed by the path")
		n++
		return true, nil
	}))
	require.Equal(t, len(marks), n)
	n = 0
	require.NoError(t, c.deletable.EachEntity(txn, func(key []byte, value []byte) (bool, error) {
		require.Equal(t, deletable[n].Path, string(key), "a deletable object is keyed by its path")
		n++
		return true, nil
	}))
	require.Equal(t, len(deletable), n)

	require.Len(t, marks, len(objects), "a marks row for every live object and for nothing else")
	live := map[string]bool{}
	var wantRows []pendingRow
	for i, o := range objects {
		m := marks[i]
		require.Equal(t, o.Path, m.Path, "objects and marks have the same paths, in the same order")
		if i > 0 {
			require.Less(t, objects[i-1].Path, o.Path, "objects are in order of path")
		}
		live[o.Path] = true
		require.True(t, c.owns(o.Path), "%s is not an object of this shard", o.Path)
		require.True(t, sharding.ValidKeyBucketBits(int(o.Bits)), "%s has %d bits", o.Path, o.Bits)

		needed, adopted, flushed := rngsOf(m.Needed), rngsOf(m.Adopted), rngsOf(m.Flushed)
		for name, list := range map[string][]rng{"needed": needed, "adopted": adopted, "flushed": flushed} {
			require.Equal(t, rngsStr(naiveUnion(list)), rngsStr(list), "%s: the %s spans are canonical", o.Path, name)
		}
		require.NotEmpty(t, needed, "%s: an object has data", o.Path)
		for _, r := range flushed {
			require.True(t, covered(adopted, r.lo, r.hi), "%s: flushed %s is not adopted", o.Path, r)
		}
		require.False(t, allCovered(flushed, needed), "%s is complete and still live", o.Path)

		if len(o.Buckets) > 0 {
			var want []rng
			last := int64(-1)
			for _, b := range o.Buckets {
				require.Greater(t, int64(b.Bucket), last, "%s: buckets are strictly increasing", o.Path)
				require.Less(t, int64(b.Bucket), int64(1)<<o.Bits, "%s: bucket %d beyond %d bits", o.Path, b.Bucket, o.Bits)
				last = int64(b.Bucket)
				lo, hi := keysOf(int(o.Bits), b.Bucket)
				want = append(want, rng{lo, hi})
			}
			require.Equal(t, rngsStr(naiveUnion(want)), rngsStr(needed), "%s: needed is the keys of the buckets", o.Path)
		}
		require.Equal(t, allCovered(adopted, needed), len(o.Buckets) == 0, "%s: the index is dropped exactly when every needed key is adopted", o.Path)

		seen := map[int]bool{}
		for _, r := range needed {
			for _, piece := range uncovered(adopted, r.lo, r.hi) {
				for b := int(piece.lo / blockKeys); b <= int(piece.hi/blockKeys); b++ {
					if !seen[b] {
						seen[b] = true
						wantRows = append(wantRows, pendingRow{b, o.Path})
					}
				}
			}
		}
	}
	sort.Slice(wantRows, func(i, j int) bool { return bytes.Compare(wantRows[i].key(), wantRows[j].key()) < 0 })
	want := []string{}
	for _, r := range wantRows {
		want = append(want, r.String())
	}
	require.Equal(t, want, pendingRows(t, c), "the pending index has a row for every block with a needed key that is not adopted, and no other")

	for i, d := range deletable {
		if i > 0 {
			require.Less(t, deletable[i-1].Path, d.Path, "deletable objects are in order of path")
		}
		require.False(t, live[d.Path], "%s is both live and deletable", d.Path)
		require.True(t, c.owns(d.Path), "%s is not an object of this shard", d.Path)
	}
	require.NoError(t, c.verifyRestored())
}

// allCovered says whether every range of inner is in the union outer.
func allCovered(outer, inner []rng) bool {
	for _, r := range inner {
		if !covered(outer, r.lo, r.hi) {
			return false
		}
	}
	return true
}
