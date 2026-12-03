package stagingservice

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// A random world: the same random operations run on several cores, a naive model and, from some
// point on, copies of a core that were restored from a snapshot. Every response has to be the
// model's, and the same on every core, and so does every state: the rows against the model, and
// the snapshot bytes of the cores against each other. The objects have random bits, the marks come
// from random layouts, aligned and not, narrower and wider than buckets, in any order, repeated,
// and in requests of any size.

// out is a response as the world compares it: a payload or the reason of an error.
func out(v any, e *mrpc.Error) string {
	if e != nil {
		return "err:" + e.Code.String() + ":" + errReason(e)
	}
	b, _ := json.Marshal(v)
	return string(b)
}

type world struct {
	t     *testing.T
	rnd   *rand.Rand
	model *model
	cores []*Core
	clock int64
	pool  []string
	step  int
	seen  map[string]int
	// the paths that were dropped at least once, so that a registration can be told from a re-registration
	dropped map[string]bool
}

// routes and routeObjects are the routes of the pool of paths of a world, and the objects of each.
const routes, routeObjects = 6, 4

func newWorld(t *testing.T, seed int64, seen map[string]int) *world {
	w := &world{t: t, rnd: rand.New(rand.NewSource(seed)), model: newModel(), clock: 1_000_000, seen: seen, dropped: map[string]bool{}}
	for i := 0; i < 24; i++ { // few paths, so that retries, completions and re-registrations happen
		w.pool = append(w.pool, fmt.Sprint("obj-", i)) // each is its own route
	}
	for r := 0; r < routes; r++ { // and a few routes of a few objects each, for the batches
		for n := 0; n < routeObjects; n++ {
			w.pool = append(w.pool, routePath(fmt.Sprint("route-", r), n))
		}
	}
	return w
}

func (w *world) path() string { return w.pool[w.rnd.Intn(len(w.pool))] }

// livePath is a path the model has live, or any path if it has none.
func (w *world) livePath() string {
	live := w.model.livePaths()
	if len(live) == 0 || w.rnd.Intn(10) == 0 {
		return w.path()
	}
	return live[w.rnd.Intn(len(live))]
}

func (w *world) randomObject() obj {
	bits := []int{6, 6, 7, 10, 10, 10, 12, 16}[w.rnd.Intn(8)]
	n := uint32(1) << uint(bits)
	var buckets []uint32
	for i := 0; i < 1+w.rnd.Intn(6); i++ {
		switch w.rnd.Intn(6) {
		case 0:
			buckets = append(buckets, 0)
		case 1:
			buckets = append(buckets, n-1)
		case 2: // a run of adjacent buckets
			b := uint32(w.rnd.Intn(int(n)))
			for j := uint32(0); j < 1+uint32(w.rnd.Intn(4)) && b+j < n; j++ {
				buckets = append(buckets, b+j)
			}
		case 3: // the edge of a block, where the bucket before is in the block before
			per := max(n/64, 1)
			b := uint32(w.rnd.Intn(64)) * per
			buckets = append(buckets, b)
			if b > 0 {
				buckets = append(buckets, b-1)
			}
		default:
			buckets = append(buckets, uint32(w.rnd.Intn(int(n))))
		}
	}
	return synthetic(bits, buckets...)
}

// randomRange is a key range for a mark or a listing: a shard of a layout, a part of a bucket of the
// object, a few buckets, anything, or the ends of the key space.
func (w *world) randomRange(path string) (lo, hi uint32) {
	o := w.model.live[path]
	switch w.rnd.Intn(7) {
	case 0, 1: // a shard of a layout, a layout of up to 65536 shards
		n := 1 << uint(w.rnd.Intn(17))
		size := uint64(1) << 32 / uint64(n)
		i := uint64(w.rnd.Intn(n))
		return uint32(i * size), uint32((i+1)*size - 1)
	case 2, 3: // inside, or around, a needed bucket
		if o == nil {
			break
		}
		b := o.obj.buckets[w.rnd.Intn(len(o.obj.buckets))]
		l, h := keysOf(o.obj.bits, b)
		switch w.rnd.Intn(4) {
		case 0:
			return l, h
		case 1: // a part of it
			lo = l + uint32(w.rnd.Int63n(int64(h-l)+1))
			return lo, lo + uint32(w.rnd.Int63n(int64(h-lo)+1))
		case 2: // it and some of the next one
			return l, uint32(min(uint64(h)+uint64(w.rnd.Intn(1<<20)), 0xffffffff))
		default: // the keys before it, and its first
			return l - min(l, uint32(w.rnd.Intn(1<<20))), l
		}
	case 4: // anything
		lo = w.rnd.Uint32() >> uint(w.rnd.Intn(24))
		return lo, lo + uint32(w.rnd.Int63n(int64(0xffffffff-lo)+1)>>uint(w.rnd.Intn(30)))
	case 5: // the ends
		switch w.rnd.Intn(4) {
		case 0:
			return 0, 0
		case 1:
			return 0xffffffff, 0xffffffff
		case 2:
			return 0xffffffff - uint32(w.rnd.Intn(1<<24)), 0xffffffff
		default:
			return 0, uint32(w.rnd.Intn(1 << 24))
		}
	}
	return 0, 0xffffffff
}

// each runs the operation on every core and returns the responses, which have to agree.
func (w *world) agree(what string, f func(c *Core) string) string {
	w.t.Helper()
	var first string
	for i, c := range w.cores {
		got := f(c)
		if i == 0 {
			first = got
			continue
		}
		if got != first {
			w.t.Fatalf("step %d, %s: core %d answers differently from core 0:\n  0: %.600s\n  %d: %.600s", w.step, what, i, first, i, got)
		}
	}
	return first
}

func (w *world) expect(what, got, want string) {
	w.t.Helper()
	if got != want {
		w.t.Fatalf("step %d, %s: the core and the model disagree:\n  core:  %.800s\n  model: %.800s", w.step, what, got, want)
	}
}

func (w *world) op() {
	w.t.Helper()
	w.step++
	w.clock += int64(w.rnd.Intn(30)) * 1_000_000_000
	switch k := w.rnd.Intn(100); {
	case k < 12:
		w.register()
	case k < 20:
		w.registerBatch()
	case k < 45:
		w.report()
	case k < 58:
		w.sweep()
	case k < 78:
		w.list()
	case k < 83:
		w.walk()
	case k < 88:
		w.deletable()
	case k < 93:
		w.drop()
	case k < 96:
		w.badReport()
	default:
		w.wildBatch()
	}
	checkAgainstModel(w.t, w.cores[0], w.model, fmt.Sprint("step ", w.step))
	if w.step%10 == 0 {
		for _, c := range w.cores {
			audit(w.t, c)
		}
	}
}

// registerEntries sends a batch to every core and returns the answer, which has to be the same on all.
func (w *world) registerEntries(what string, entries []entry) string {
	w.t.Helper()
	return w.agree(what, func(c *Core) string {
		r, err := registerRequests(c, w.clock, requests(entries)...)
		require.NoError(w.t, err)
		return out(r.Payload, r.ApplicationError)
	})
}

func (w *world) register() {
	path, o := w.path(), w.randomObject()
	_, live := w.model.live[path]
	_, done := w.model.done[path]
	entries := []entry{{path, o}}
	got := w.registerEntries("register", entries)
	duplicates, reason := w.model.registerBatch(w.clock, entries)
	require.Empty(w.t, reason)
	w.expect("register", got, out(&corepb.RegisterObjectsResponse{Duplicate: duplicates}, nil))
	switch {
	case live:
		w.seen["register duplicate of a live object"]++
	case done:
		w.seen["register duplicate of a deletable object"]++
	case w.dropped[path]:
		w.seen["register after a drop"]++
	default:
		w.seen["register new"]++
	}
}

// registerBatch registers some objects of one route, in any order, some of which may be registered already.
func (w *world) registerBatch() {
	route := fmt.Sprint("route-", w.rnd.Intn(routes))
	var entries []entry
	for _, n := range w.rnd.Perm(routeObjects)[:1+w.rnd.Intn(routeObjects)] {
		entries = append(entries, entry{routePath(route, n), w.randomObject()})
	}
	got := w.registerEntries("register batch", entries)
	duplicates, reason := w.model.registerBatch(w.clock, entries)
	require.Empty(w.t, reason)
	w.expect("register batch", got, out(&corepb.RegisterObjectsResponse{Duplicate: duplicates}, nil))
	n := 0
	for _, dup := range duplicates {
		if dup {
			n++
		}
	}
	switch n {
	case 0:
		w.seen["register batch new"]++
	case len(duplicates):
		w.seen["register batch duplicate"]++
	default:
		w.seen["register batch mixed"]++
	}
}

// wildBatch registers a batch that is often not one that can be registered: objects of different routes, a path twice,
// an object that cannot be one, anywhere in it. The model says whether it is refused and why, and a refused batch has to
// change nothing.
func (w *world) wildBatch() {
	route := fmt.Sprint("route-", w.rnd.Intn(routes))
	candidates := make([]string, 0, routeObjects)
	for _, n := range w.rnd.Perm(routeObjects) {
		candidates = append(candidates, routePath(route, n))
	}
	if w.rnd.Intn(2) == 0 { // the paths that are free first: the objects that are registered already hide what is wrong with them
		free := func(path string) bool {
			_, live := w.model.live[path]
			_, done := w.model.done[path]
			return !live && !done
		}
		sort.SliceStable(candidates, func(i, j int) bool { return free(candidates[i]) && !free(candidates[j]) })
	}
	var entries []entry
	for i, n := 0, 1+w.rnd.Intn(routeObjects); i < n; i++ {
		path := candidates[i]
		switch w.rnd.Intn(10) {
		case 0:
			path = w.path() // maybe another route
		case 1:
			if i > 0 {
				path = entries[w.rnd.Intn(i)].path // a path twice
			}
		}
		o := w.randomObject()
		switch w.rnd.Intn(6) {
		case 0:
			o = synthetic(5, 1) // 5 bits
		case 1:
			o = synthetic(10) // no buckets
		}
		entries = append(entries, entry{path, o})
	}
	before := snapshotBytes(w.t, w.cores[0])
	got := w.registerEntries("wild batch", entries)
	duplicates, reason := w.model.registerBatch(w.clock, entries)
	if reason != "" {
		w.expect("wild batch", got, "err:"+mrpc.InvalidRequest.String()+":"+reason)
		require.Equal(w.t, before, snapshotBytes(w.t, w.cores[0]), "step %d: a refused batch changed something", w.step)
		w.seen["register batch refused: "+reason]++
		return
	}
	w.expect("wild batch", got, out(&corepb.RegisterObjectsResponse{Duplicate: duplicates}, nil))
	w.seen["wild batch registered"]++
}

func (w *world) markFor(path string) *corepb.SliceMark {
	lo, hi := w.randomRange(path)
	return mark(path, lo, hi)
}

func (w *world) apply(what string, adopted, flushed []*corepb.SliceMark) {
	w.t.Helper()
	got := w.agree(what, func(c *Core) string {
		r, err := c.ReportSlices(&coreapis.ReportSlicesRequest{Now: w.clock, Payload: &corepb.ReportSlicesRequest{Adopted: adopted, Flushed: flushed}}, nil)
		require.NoError(w.t, err)
		return out(r.Payload, r.ApplicationError)
	})
	liveBefore := len(w.model.live)
	want := w.model.report(w.clock, adopted, flushed)
	w.expect(what, got, out(&corepb.ReportSlicesResponse{Completed: want}, nil))
	if want > 0 {
		w.seen["report completes"]++
	} else if len(w.model.live) == liveBefore {
		w.seen["report completes nothing"]++
	}
}

func (w *world) report() {
	var adopted, flushed []*corepb.SliceMark
	for i := 0; i < 1+w.rnd.Intn(4); i++ {
		path := w.livePath()
		m := w.markFor(path)
		switch w.rnd.Intn(5) {
		case 0, 1:
			adopted = append(adopted, m)
		case 2, 3:
			flushed = append(flushed, m)
		default: // the same range both ways, as a shard that is done reports it
			adopted, flushed = append(adopted, m), append(flushed, m)
		}
	}
	w.apply("report", adopted, flushed)
}

// sweep reports all the shards of a layout for an object, in a random order, in a few requests, and
// sometimes leaves a shard out.
func (w *world) sweep() {
	path := w.livePath()
	n := []int{1, 2, 4, 8, 16, 64, 256, 1024}[w.rnd.Intn(8)]
	order := w.rnd.Perm(n)
	if w.rnd.Intn(3) == 0 {
		order = order[1:]
	}
	ranges := shardRanges(n)
	var marks []*corepb.SliceMark
	for _, i := range order {
		marks = append(marks, mark(path, ranges[i][0], ranges[i][1]))
	}
	kind := w.rnd.Intn(3)
	batches := 1 + w.rnd.Intn(3)
	per := (len(marks) + batches - 1) / batches
	for i := 0; i < len(marks); i += per {
		part := marks[i:min(i+per, len(marks))]
		switch kind {
		case 0:
			w.apply("sweep flushed", nil, part)
		case 1:
			w.apply("sweep adopted and flushed", part, part)
		default:
			w.apply("sweep adopted", part, nil)
		}
	}
	if kind == 2 { // the flushed marks come after
		for i := 0; i < len(marks); i += per {
			w.apply("sweep flushed after", nil, marks[i:min(i+per, len(marks))])
		}
	}
}

func (w *world) token() []byte {
	switch w.rnd.Intn(5) {
	case 0, 1, 2:
		return nil
	case 3:
		return pendingKey(uint8(w.rnd.Intn(64)), w.path())
	default:
		return pendingKey(uint8(w.rnd.Intn(64)), "")
	}
}

func (w *world) list() {
	lo, hi := w.randomRange(w.livePath())
	after := w.token()
	limit := []int32{0, 1, 2, 3, 5, 50}[w.rnd.Intn(6)]
	got := w.agree("list", func(c *Core) string {
		r, err := c.ListPending(&coreapis.ListPendingRequest{Now: w.clock, Payload: &corepb.ListPendingRequest{KeyLo: lo, KeyHi: hi, After: after, Limit: limit}}, nil)
		require.NoError(w.t, err)
		return out(r.Payload, r.ApplicationError)
	})
	want := w.model.listPending(lo, hi, after, int(limit))
	w.expect(fmt.Sprintf("list %x-%x after %q limit %d", lo, hi, after, limit), got, out(want, nil))
	switch {
	case len(want.Slices) > 0 && len(want.Next) > 0:
		w.seen["list with slices and a next"]++
	case len(want.Slices) > 0:
		w.seen["list with slices"]++
	case len(want.Next) > 0:
		w.seen["list without slices and a next"]++
	default:
		w.seen["list empty"]++
	}
}

// walk pages through a listing to the end with a limit, and compares with the model's pages.
func (w *world) walk() {
	lo, hi := w.randomRange(w.livePath())
	limit := int32(1 + w.rnd.Intn(4))
	var after []byte
	for page := 0; ; page++ {
		got := w.agree("walk", func(c *Core) string {
			r, err := c.ListPending(&coreapis.ListPendingRequest{Now: w.clock, Payload: &corepb.ListPendingRequest{KeyLo: lo, KeyHi: hi, After: after, Limit: limit}}, nil)
			require.NoError(w.t, err)
			return out(r.Payload, r.ApplicationError)
		})
		want := w.model.listPending(lo, hi, after, int(limit))
		w.expect(fmt.Sprintf("walk %x-%x page %d", lo, hi, page), got, out(want, nil))
		if len(want.Next) == 0 {
			if page > 0 {
				w.seen["walk of several pages"]++
			}
			return
		}
		after = want.Next
		if page > 500 {
			w.t.Fatal("the pages do not end")
		}
	}
}

func (w *world) deletable() {
	after := []string{"", "", w.path()}[w.rnd.Intn(3)]
	limit := int32(w.rnd.Intn(5))
	got := w.agree("deletable", func(c *Core) string {
		r, err := c.ListDeletableObjects(&coreapis.ListDeletableObjectsRequest{Now: w.clock, Payload: &corepb.ListDeletableObjectsRequest{After: after, Limit: limit}}, nil)
		require.NoError(w.t, err)
		return out(r.Payload, r.ApplicationError)
	})
	want := w.model.deletable(after, int(limit))
	w.expect("deletable", got, out(&corepb.ListDeletableObjectsResponse{Paths: want}, nil))
	if len(want) > 0 {
		w.seen["deletable listed"]++
	} else {
		w.seen["deletable empty"]++
	}
}

func (w *world) drop() {
	var paths []string
	for i := 0; i < 1+w.rnd.Intn(4); i++ {
		if len(w.model.done) > 0 && w.rnd.Intn(2) == 0 { // a deletable one
			var done []string
			for p := range w.model.done {
				done = append(done, p)
			}
			sort.Strings(done)
			paths = append(paths, done[w.rnd.Intn(len(done))])
		} else {
			paths = append(paths, w.path())
		}
	}
	got := w.agree("drop", func(c *Core) string {
		r, err := c.DropObjects(&coreapis.DropObjectsRequest{Now: w.clock, Payload: &corepb.DropObjectsRequest{Paths: paths}}, nil)
		require.NoError(w.t, err)
		return out(r.Payload, r.ApplicationError)
	})
	for _, p := range paths {
		if _, ok := w.model.done[p]; ok {
			w.dropped[p] = true
		}
	}
	want := w.model.drop(paths)
	w.expect("drop", got, out(&corepb.DropObjectsResponse{Dropped: want}, nil))
	if want > 0 {
		w.seen["drop some"]++
	} else {
		w.seen["drop none"]++
	}
}

// badReport sends a request with a mark that is not well formed among good ones: it is refused whole.
func (w *world) badReport() {
	var adopted, flushed []*corepb.SliceMark
	for i := 0; i < 1+w.rnd.Intn(4); i++ {
		path := w.livePath()
		if w.rnd.Intn(2) == 0 {
			adopted = append(adopted, w.markFor(path))
		} else {
			flushed = append(flushed, w.markFor(path))
		}
	}
	bad := mark(w.path(), 9, 3)
	if w.rnd.Intn(2) == 0 {
		bad = &corepb.SliceMark{KeyLo: 1, KeyHi: 2}
	}
	if w.rnd.Intn(2) == 0 {
		adopted = append(adopted, bad)
	} else {
		flushed = append([]*corepb.SliceMark{bad}, flushed...)
	}
	before := snapshotBytes(w.t, w.cores[0])
	got := w.agree("bad report", func(c *Core) string {
		r, err := c.ReportSlices(&coreapis.ReportSlicesRequest{Now: w.clock, Payload: &corepb.ReportSlicesRequest{Adopted: adopted, Flushed: flushed}}, nil)
		require.NoError(w.t, err)
		return out(r.Payload, r.ApplicationError)
	})
	w.expect("bad report", got, "err:"+mrpc.InvalidRequest.String()+":"+markError(adopted, flushed))
	require.Equal(w.t, before, snapshotBytes(w.t, w.cores[0]), "step %d: a refused request changed something", w.step)
	w.seen["report refused"]++
}

// mustSee are the kinds of response every run has to have had, so that the property is not vacuous.
var mustSee = []string{
	"register new", "register duplicate of a live object", "register duplicate of a deletable object", "register after a drop",
	"register batch new", "register batch duplicate", "register batch mixed", "wild batch registered",
	"register batch refused: bad_object", "register batch refused: bad_batch",
	"report completes", "report completes nothing", "report refused",
	"list with slices and a next", "list with slices", "list without slices and a next", "list empty", "walk of several pages",
	"deletable listed", "deletable empty", "drop some", "drop none",
}

func TestModel_RandomOperationsAndRestoredCopies(t *testing.T) {
	seen := map[string]int{}
	for seed := int64(1); seed <= 14; seed++ {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			w := newWorld(t, seed, seen)
			store := newStore(t)
			a := newCoreOn(t, store, []byte{0x1d, 0x36, 0x00, 0x01}, 0, full)
			w.cores = []*Core{a}

			for i, n := 0, 40+w.rnd.Intn(80); i < n; i++ {
				w.op()
			}
			// a copy restored from a snapshot, on the same store under another prefix, and a copy of the copy
			b := newCoreOn(t, store, []byte{0x1d, 0x36, 0x00, 0x02}, 0, full)
			snapshotInto(t, a, b)
			audit(t, b)
			require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, b), "a restored copy has the same snapshot")
			require.Equal(t, dumpAll(t, a), dumpAll(t, b), "and reads the same")
			w.cores = []*Core{a, b}

			for i := 0; i < 120; i++ {
				w.op()
				if i == 60 {
					c := newCoreOn(t, store, []byte{0x1d, 0x36, 0x00, 0x03}, 0, full)
					snapshotInto(t, b, c)
					require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, c))
					w.cores = append(w.cores, c)
				}
			}
			for _, c := range w.cores {
				audit(t, c)
				require.Equal(t, snapshotBytes(t, a), snapshotBytes(t, c), "after the same operations the snapshots are the same")
			}
			require.Equal(t, dumpAll(t, a), dumpAll(t, w.cores[len(w.cores)-1]))
		})
	}
	for _, class := range mustSee {
		require.Positive(t, seen[class], "no operation of the class %q happened", class)
	}
	t.Log(seen)
}

// A split of the service by hash range, and a merge, at any cut points, at any moment of the random
// world: the rows go to the half that owns them, nothing is lost or counted twice, the pending index of
// every half is what its marks say, and the halves read between them what the whole read.
func TestModel_SplitAndMergeAtAnyMoment(t *testing.T) {
	for seed := int64(1); seed <= 6; seed++ {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			w := newWorld(t, seed+100, map[string]int{})
			store := newStore(t)
			whole := newCoreOn(t, store, []byte{0x2d, 0x00, 0x00, 0x00}, 0, full)
			w.cores = []*Core{whole}
			for round := 0; round < 4; round++ {
				for i := 0; i < 50; i++ {
					w.op()
				}
				// cut points: the middle, a random one, and the very edges
				cuts := []uint32{0x7fffffff, w.rnd.Uint32() &^ 1, 0, 0xfffffffe}
				for k, cut := range cuts {
					prefix := []byte{0x2d, byte(round), byte(k), 0x01}
					low := newCoreOn(t, store, prefix, 0, cluster.ShardKey(cut))
					high := newCoreOn(t, store, append(append([]byte(nil), prefix[:3]...), 0x02), cluster.ShardKey(cut+1), full)
					snapshotInto(t, whole, low)
					snapshotInto(t, whole, high)
					audit(t, low)
					audit(t, high)

					// the objects of a route, live or complete, are all on one half: the key of an object is the hash of its route
					sides := map[string]map[string]bool{}
					for name, c := range map[string]*Core{"low": low, "high": high} {
						for _, p := range append(livePaths(t, c), deletablePaths(t, c)...) {
							if sides[routeOf(p)] == nil {
								sides[routeOf(p)] = map[string]bool{}
							}
							sides[routeOf(p)][name] = true
						}
					}
					for route, on := range sides {
						require.Len(t, on, 1, "cut %#x: the objects of the route %s are on both halves", cut, route)
					}

					// the rows are the whole's, once each, in the half whose range holds the hash of the path
					for _, p := range livePaths(t, low) {
						require.LessOrEqual(t, uint32(sharding.ByObject(p)), cut)
					}
					for _, p := range livePaths(t, high) {
						require.Greater(t, uint32(sharding.ByObject(p)), cut)
					}
					require.Equal(t, countRows(t, whole), countRows(t, low)+countRows(t, high), "cut %#x: the rows of the halves add up", cut)
					require.Equal(t, fmt.Sprint(mergedPaths(livePaths(t, low), livePaths(t, high))), fmt.Sprint(livePaths(t, whole)))
					require.Equal(t, fmt.Sprint(mergedPaths(deletablePaths(t, low), deletablePaths(t, high))), fmt.Sprint(deletablePaths(t, whole)))
					require.Equal(t, fmt.Sprint(mergedPaths(pendingRows(t, low), pendingRows(t, high))), fmt.Sprint(sortedRows(pendingRows(t, whole))))

					// what the halves list between them is what the whole lists
					for i := 0; i < 5; i++ {
						lo, hi := w.randomRange(w.livePath())
						wantSet := sliceSet(t, whole, lo, hi)
						gotSet := sliceSet(t, low, lo, hi)
						for p, s := range sliceSet(t, high, lo, hi) {
							require.NotContains(t, gotSet, p, "an object is on one half only")
							gotSet[p] = s
						}
						require.Equal(t, wantSet, gotSet, "cut %#x, range %x-%x", cut, lo, hi)
					}

					// and a merge, in either order, is the whole again
					merged := newCoreOn(t, store, append(append([]byte(nil), prefix[:3]...), 0x03), 0, full)
					require.NoError(t, restoreFrom(t, merged, low, high))
					audit(t, merged)
					require.Equal(t, snapshotBytes(t, whole), snapshotBytes(t, merged), "cut %#x: a merge of the halves", cut)
					require.NoError(t, restoreFrom(t, merged, high, low))
					require.Equal(t, snapshotBytes(t, whole), snapshotBytes(t, merged), "cut %#x: in the other order", cut)
					require.Equal(t, dumpAll(t, whole), dumpAll(t, merged))
					// a half restored from the merge of both is the half again
					again := newCoreOn(t, store, append(append([]byte(nil), prefix[:3]...), 0x04), 0, cluster.ShardKey(cut))
					snapshotInto(t, merged, again)
					require.Equal(t, snapshotBytes(t, low), snapshotBytes(t, again))
				}
			}
		})
	}
}

// sliceSet is everything a range lists, by path.
func sliceSet(t *testing.T, c *Core, lo, hi uint32) map[string]*corepb.StagedSlice {
	t.Helper()
	all, _ := listAll(t, c, lo, hi, 4)
	out := map[string]*corepb.StagedSlice{}
	for _, s := range all {
		require.NotContains(t, out, s.Path, "an object is listed once")
		out[s.Path] = s
	}
	return out
}

// mergedPaths is the sorted union of two lists that have nothing in common.
func mergedPaths(a, b []string) []string {
	out := append(append([]string(nil), a...), b...)
	sort.Strings(out)
	if len(out) == 0 {
		return []string{}
	}
	return out
}
