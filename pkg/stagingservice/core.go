// Package stagingservice holds the StagingService application core. The core is replicated,
// persisted state only: the index of the live staging objects (their paths and key-bucket
// indexes), what the Ingester shards have reported about each (which key ranges they adopted and
// which they flushed), a pending index of the objects that still have keys to adopt, and the
// objects that are completely flushed and wait to be deleted. It never holds log lines. It
// follows Monstera's rules: deterministic, no side effects, time only from req.Now, ordered
// iteration, and domain errors in the response. See DESIGN.md, 5.4.
//
// The service is sharded by the hash of the route of the object path (sharding.ByObject, the second
// element of staging/<route>/<n>.cpb): a core owns the objects whose route hashes into its bounds, so
// the objects of one route, which a Distributor registers in one call (RegisterObjects), are on one
// core. Every row it has is keyed by path, so splitting or merging the service moves whole routes
// (see Restore). It does not know how many Ingester shards there are or which are alive. An object is deletable when the key ranges reported flushed cover
// every key that holds data, however many shards reported them, whatever bits the object was
// written with and however the key space was split among them.
package stagingservice

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"slices"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/evrblk/monstera/store"
	"github.com/evrblk/yellowstone-common/honey"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/internal/boundedrestore"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/staging"
)

const (
	// defaultListPendingLimit is how many pending rows ListPending examines when the request
	// sets no limit.
	defaultListPendingLimit = 100
	// defaultListDeletableLimit is how many objects ListDeletableObjects returns when the
	// request sets no limit.
	defaultListDeletableLimit = 1000
)

// Core implements the StagingService state machine on top of a Badger store. It owns the staged
// objects, the marks of each live object (which keys hold data and which of them the shards
// reported adopted and flushed) with the pending index derived from them, and the deletable
// objects.
//
// An object is in one of three places: live (a row in objects and one in marks, and a pending row
// for each block it has keys to adopt in), deletable (a row in deletable only) or gone. It moves
// on when the flushed keys of its marks cover the keys it needs, and when the collector drops it.
type Core struct {
	badgerStore *honey.AppliedStore

	replicaPrefix   []byte
	shardLowerBound cluster.ShardKey
	shardUpperBound cluster.ShardKey

	objects   *objectsTable
	marks     *marksTable
	deletable *deletableTable
}

var _ coreapis.CowboyStagingServiceCoreApi = &Core{}

// NewCore constructs a Core bound to a shard of the StagingService keyspace. replicaPrefix is a
// replica-unique prefix (assigned by honey.ReplicaPrefixRegistry) nested under every table id; the
// lower and upper bounds delimit the shard's key range, which is a range of hashes of routes of object
// paths (sharding.ByObject), and drive the bounds-filtered portable Restore.
func NewCore(badgerStore *store.BadgerStore, replicaPrefix []byte, shardLowerBound cluster.ShardKey, shardUpperBound cluster.ShardKey) *Core {
	return &Core{
		badgerStore: honey.NewAppliedStore(badgerStore, replicaPrefix),

		replicaPrefix:   replicaPrefix,
		shardLowerBound: shardLowerBound,
		shardUpperBound: shardUpperBound,

		objects:   newObjectsTable(replicaPrefix),
		marks:     newMarksTable(replicaPrefix),
		deletable: newDeletableTable(replicaPrefix),
	}
}

// AppliedIndex returns the Raft log index of the last update this core committed, which Monstera reads when
// the replica starts, to skip the entries that Raft replays into a core that already holds them (DESIGN.md 9.8).
// The index is written by the same Badger transaction as the update's rows (honey.AppliedStore), so it is exact.
func (c *Core) AppliedIndex() (uint64, error) {
	return c.badgerStore.AppliedIndex()
}

// Close releases any Core-owned resources. The underlying Badger store is shared across cores and
// is not closed here.
func (c *Core) Close() {

}

// owns says whether the object with this path belongs to this core's shard.
func (c *Core) owns(path string) bool {
	return ownsPath(c.shardLowerBound, c.shardUpperBound, path)
}

// snapshotSections lists the primary tables in restore order: the objects first, then the rows
// that refer to them. The pending index is no section: it is derived from the marks.
func (c *Core) snapshotSections() []honey.Section {
	return []honey.Section{
		{Name: "Objects", Table: c.objects},
		{Name: "Marks", Table: c.marks},
		{Name: "Deletable", Table: c.deletable},
	}
}

// Snapshot returns a consistent, portable snapshot of this core's primary entities (a pinned view;
// Write streams from it concurrently with subsequent updates).
func (c *Core) Snapshot() monstera.ApplicationCoreSnapshot {
	return honey.NewSnapshot(c.badgerStore.Store(), "CowboyStagingService", c.snapshotSections())
}

// Restore replaces this core's state with the entities from the given streams. Every row is keyed
// by the path of its object, so the core keeps the rows whose path has a route that hashes
// (sharding.ByObject) into its bounds and drops the others: a split keeps one half of the routes, with
// all their objects, in each child, a merge takes the union of the two parents, and neither renumbers
// anything. The pending index is
// rebuilt as the marks are inserted. A snapshot that contradicts itself is refused: see
// verifyRestored for what it checks once everything is in.
// The rows are inserted in transactions that fit the store, however much each object takes (boundedrestore).
func (c *Core) Restore(readers ...io.ReadCloser) error {
	sections, restorer := boundedrestore.Wrap(c.badgerStore.Store(), c.snapshotSections())
	err := honey.RestoreSnapshot(c.badgerStore.Store(), sections,
		honey.ShardRange{Lower: c.shardLowerBound, Upper: c.shardUpperBound}, readers...)
	if err != nil {
		return err
	}
	if err := restorer.Flush(); err != nil {
		return err
	}
	return c.verifyRestored()
}

// rangeMismatch is the error for a path that this core's shard does not own: the caller's idea
// of the StagingService layout is old.
func rangeMismatch(path string) *mrpc.Error {
	return mrpc.NewErrorWithContext(mrpc.InvalidRequest, "the object does not belong to this shard: "+path, map[string]string{"reason": "range_mismatch"})
}

// badRequest is an InvalidRequest application error with a reason.
func badRequest(message, reason string) *mrpc.Error {
	return mrpc.NewErrorWithContext(mrpc.InvalidRequest, message, map[string]string{"reason": reason})
}

// ---------------------------------------------------------------- objects

// RegisterObjects records a batch of staging objects, all of one route, with the time of the request,
// their bits and their bucket indexes, and makes their marks: the keys of the non-empty buckets of an
// object are what has to be flushed before it can be deleted, as spans of consecutive keys, and the
// blocks of the key space that they meet each get a pending row, because none of it is adopted yet. A
// Distributor registers the objects of a cut in one call: they are on one shard, so the call is one Raft
// entry, one transaction, and the push that waits for them waits for one commit.
//
// It answers one flag per object, in the order of the request: duplicate if the path was registered
// already, live or complete and not dropped yet. The registration is idempotent by path: an object that
// is a duplicate changes nothing, whatever size, bits and buckets it carries, and a retry of a whole
// batch is answered with every flag set. The flags of a batch can be mixed: a retry that comes after
// the collector dropped some of the objects registers those again and flags the others. (After
// DropObjects a path is forgotten: a late retry registers it again.)
//
// The batch is applied whole or not at all. Everything is checked before anything is written, and the
// writes are one transaction, so an object that cannot be registered leaves nothing of the others
// behind. A request is refused, applying nothing, with an InvalidRequest application error whose context
// has the reason:
//
//   - bad_batch: no objects or more than corepb.MaxObjectsPerRegistration, a path twice, or paths of
//     different routes (sharding.RouteOf). The validating wrapper checks this already, and the core
//     does not rely on it: a batch with two routes would put its objects on shards that a split or a
//     merge of the service could part;
//   - range_mismatch: a path whose shard key is not in this core's bounds (the caller's idea of the
//     layout is old). It comes before the objects are looked at, so a path of another shard is no
//     duplicate, it is an error;
//   - bad_object: an object that cannot be one: a nil object, a path that is too long, bits out of
//     range, no buckets, buckets beyond the bits or out of order. An object that is a duplicate is
//     not examined: it is answered as one whatever it carries. The first object of the request that
//     is at fault gives the message.
func (c *Core) RegisterObjects(req *coreapis.RegisterObjectsRequest, log *slog.Logger) (*coreapis.RegisterObjectsResponse, error) {
	objects := req.Payload.Objects
	if err := c.checkBatch(objects); err != nil {
		return &coreapis.RegisterObjectsResponse{ApplicationError: err}, nil
	}

	txn := c.badgerStore.Update(req.Index)
	defer txn.Discard()

	// look at every object before writing any: the duplicates are found, and the rest are checked
	duplicate := make([]bool, len(objects))
	fresh := make([]*corepb.StagedObject, 0, len(objects))
	for i, o := range objects {
		object, err := c.objects.Find(txn, o.Path)
		if err != nil {
			return nil, err
		}
		complete, err := c.deletable.Find(txn, o.Path)
		if err != nil {
			return nil, err
		}
		if object != nil || complete != nil {
			duplicate[i] = true
			continue
		}

		row := &corepb.StagedObject{
			Path:         o.Path,
			Size:         o.Size,
			RegisteredAt: req.Now,
			Buckets:      o.Buckets,
			Bits:         o.Bits,
		}
		if err := checkObject(row); err != nil {
			return &coreapis.RegisterObjectsResponse{ApplicationError: badObject(i, o.Path, err.Error())}, nil
		}
		if len(o.Buckets) == 0 {
			return &coreapis.RegisterObjectsResponse{ApplicationError: badObject(i, o.Path, "an object has data")}, nil
		}
		fresh = append(fresh, row)
	}

	for _, row := range fresh {
		if err := c.objects.Put(txn, row); err != nil {
			return nil, err
		}
		if err := c.marks.Put(txn, nil, &corepb.ObjectMarks{Path: row.Path, Needed: neededSpans(int(row.Bits), row.Buckets)}); err != nil {
			return nil, err
		}
	}
	if len(fresh) > 0 {
		if err := txn.Commit(); err != nil {
			return nil, err
		}
	}

	return &coreapis.RegisterObjectsResponse{Payload: &corepb.RegisterObjectsResponse{Duplicate: duplicate}}, nil
}

// checkBatch is why a batch of registrations is refused before any object is looked at, or nil if it is
// not: its size, a nil object, a path twice, paths of different routes, and a path that this core's shard
// does not own, in that order. All the paths of a batch of one route have one shard key, so they are all
// in the bounds or none is; the paths are checked one by one all the same.
func (c *Core) checkBatch(objects []*corepb.ObjectRegistration) *mrpc.Error {
	if len(objects) == 0 || len(objects) > corepb.MaxObjectsPerRegistration {
		return badRequest(fmt.Sprintf("a batch has 1 to %d objects, not %d", corepb.MaxObjectsPerRegistration, len(objects)), "bad_batch")
	}
	for i, o := range objects {
		if o == nil {
			return badObject(i, "", "an object is missing")
		}
	}
	seen := make(map[string]struct{}, len(objects))
	route := sharding.RouteOf(objects[0].Path)
	for i, o := range objects {
		if _, ok := seen[o.Path]; ok {
			return badRequest(fmt.Sprintf("object %d: the path is in the batch twice: %s", i, o.Path), "bad_batch")
		}
		seen[o.Path] = struct{}{}
		if sharding.RouteOf(o.Path) != route {
			return badRequest(fmt.Sprintf("object %d: the route of %s is not the route of the first object, %s", i, o.Path, route), "bad_batch")
		}
	}
	for _, o := range objects {
		if !c.owns(o.Path) {
			return rangeMismatch(o.Path)
		}
	}
	return nil
}

// badObject is the error for an object of a batch that cannot be one: its place in the request, its path
// and why.
func badObject(index int, path, why string) *mrpc.Error {
	return badRequest(fmt.Sprintf("object %d (%s): %s", index, path, why), "bad_object")
}

// ListPending returns the objects that have data in the key range [key_lo, key_hi] that nobody has
// adopted: one slice for each, the byte range of the frames of the buckets that meet the key range,
// with the keys of those buckets, which are wider than the range when the buckets are coarser. The
// range need not be aligned to anything.
//
// It reads the pending rows of the blocks that meet the range, in order of block and then of
// path, from the token after, at most limit of them (zero means 100); a row is examined whether it
// gives a slice or not. For each row it reads the marks of the object, which are small, and works
// out the keys it needs in the range that are not adopted; an object with none is skipped, and so
// is a row that is not the first one of its object that has such keys, so that an object that has
// data in several blocks is listed once, at its first block. Only for an object that has something
// to adopt does it read the record, with the bucket index.
//
// next is the token of the last row examined, or empty when the scan came to the end: the token is
// a page cursor with nothing else to it, and it is stable, because rows only leave the index and
// new ones are ordered by their path. A repeat of a call gives the same answer; the call changes
// nothing.
func (c *Core) ListPending(req *coreapis.ListPendingRequest, log *slog.Logger) (*coreapis.ListPendingResponse, error) {
	p := req.Payload
	if p.KeyLo > p.KeyHi {
		return &coreapis.ListPendingResponse{ApplicationError: badRequest("key_lo must not exceed key_hi", "bad_range")}, nil
	}
	limit := int(p.Limit)
	if limit <= 0 {
		limit = defaultListPendingLimit
	}

	// the scan starts at the first block of the range, or after the token if that is later
	from := []byte{sharding.PendingBlock(p.KeyLo)}
	if len(p.After) > 0 {
		if after := append(bytes.Clone(p.After), 0); bytes.Compare(after, from) > 0 {
			from = after
		}
	}

	txn := c.badgerStore.View()
	defer txn.Discard()

	resp := &corepb.ListPendingResponse{}
	var last []byte
	examined := 0
	more := false
	err := c.marks.EachPending(txn, from, sharding.PendingBlock(p.KeyHi), func(block uint8, path string, key []byte) (bool, error) {
		if examined == limit {
			more = true
			return false, nil
		}
		examined++
		last = key

		marks, err := c.marks.Find(txn, path)
		if err != nil {
			return false, err
		}
		if marks == nil {
			return true, nil
		}
		unadopted := clip(subtract(marks.Needed, marks.Adopted), p.KeyLo, p.KeyHi)
		if len(unadopted) == 0 || sharding.PendingBlock(unadopted[0].Lo) != block {
			return true, nil
		}

		object, err := c.objects.Find(txn, path)
		if err != nil {
			return false, err
		}
		if object == nil {
			return true, nil
		}
		offset, length, keyLo, keyHi, ok := staging.RangeOf(staging.GroupsOf(object.Buckets), int(object.Bits), p.KeyLo, p.KeyHi)
		if ok {
			resp.Slices = append(resp.Slices, &corepb.StagedSlice{
				Path:         path,
				Offset:       offset,
				Length:       length,
				KeyLo:        keyLo,
				KeyHi:        keyHi,
				RegisteredAt: object.RegisteredAt,
			})
		}
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	if more {
		resp.Next = last
	}

	return &coreapis.ListPendingResponse{Payload: resp}, nil
}

// ---------------------------------------------------------------- marks

// keyRange is the keys lo to hi (both included) of a mark.
type keyRange struct{ lo, hi uint32 }

// objectMarks is what one request reports of one object.
type objectMarks struct {
	adopted []keyRange
	flushed []keyRange
}

// ReportSlices applies the marks of the shards: which key ranges of which objects they adopted and
// which they flushed. A mark is the key range of the slice a shard holds, narrowed to its own
// range; any range, aligned to nothing.
//
// The whole request is checked before anything is applied. A mark with no path or a path that is
// too long (reason bad_path), with key_lo above key_hi (reason bad_range) or whose path does not
// belong to this core's shard (reason range_mismatch: the caller's layout is old) makes the
// response an InvalidRequest application error and changes nothing. A mark of an object that has
// no marks (it is not registered, or it has completed and been collected) is ignored.
//
// Marks are merged into the spans of the object: they are idempotent, and they give the same
// result in any order, in any number of requests, from any number of shards, whatever the bits of
// the object and the layout the marks came from. A flushed mark is adopted too. Each touched
// object is read and written once per request, in ascending order of path. After that, for each
// object:
//
//   - the pending rows of the blocks in which every needed key is adopted now are deleted;
//   - when every needed key is adopted, the bucket index is dropped from the record of the object:
//     nobody lists it again, and the index is most of the state of the service;
//   - when every needed key is flushed, the object is complete: in the same transaction its record,
//     marks and pending rows are deleted, and a deletable row with the time of the request takes
//     their place. The response counts the objects that completed.
func (c *Core) ReportSlices(req *coreapis.ReportSlicesRequest, log *slog.Logger) (*coreapis.ReportSlicesResponse, error) {
	p := req.Payload

	// the marks of each object, so that an object is read and written once
	byPath := map[string]*objectMarks{}
	for _, list := range []struct {
		marks   []*corepb.SliceMark
		flushed bool
	}{{p.Adopted, false}, {p.Flushed, true}} {
		for _, m := range list.marks {
			switch {
			case m.GetPath() == "" || len(m.Path) > corepb.MaxPathLen:
				return &coreapis.ReportSlicesResponse{ApplicationError: badRequest("a mark needs a path of a sensible length", "bad_path")}, nil
			case m.KeyLo > m.KeyHi:
				return &coreapis.ReportSlicesResponse{ApplicationError: badRequest("key_lo must not exceed key_hi", "bad_range")}, nil
			}
			o := byPath[m.Path]
			if o == nil {
				if !c.owns(m.Path) {
					return &coreapis.ReportSlicesResponse{ApplicationError: rangeMismatch(m.Path)}, nil
				}
				o = &objectMarks{}
				byPath[m.Path] = o
			}
			if list.flushed {
				o.flushed = append(o.flushed, keyRange{m.KeyLo, m.KeyHi})
			} else {
				o.adopted = append(o.adopted, keyRange{m.KeyLo, m.KeyHi})
			}
		}
	}
	// the order of the map is not used: the objects are visited in order of path
	paths := make([]string, 0, len(byPath))
	for path := range byPath {
		paths = append(paths, path)
	}
	slices.Sort(paths)

	txn := c.badgerStore.Update(req.Index)
	defer txn.Discard()

	completed := int32(0)
	for _, path := range paths {
		prev, err := c.marks.Find(txn, path)
		if err != nil {
			return nil, err
		}
		if prev == nil {
			continue
		}

		next := &corepb.ObjectMarks{Path: path, Needed: prev.Needed, Adopted: prev.Adopted, Flushed: prev.Flushed}
		changed := false
		for _, r := range byPath[path].adopted {
			var ch bool
			next.Adopted, ch = addSpan(next.Adopted, r.lo, r.hi)
			changed = changed || ch
		}
		for _, r := range byPath[path].flushed {
			var ch bool
			next.Adopted, ch = addSpan(next.Adopted, r.lo, r.hi)
			changed = changed || ch
			next.Flushed, ch = addSpan(next.Flushed, r.lo, r.hi)
			changed = changed || ch
		}
		if !changed {
			continue
		}

		if covers(next.Flushed, next.Needed) {
			if err := c.complete(txn, prev, req.Now); err != nil {
				return nil, err
			}
			completed++
			continue
		}
		if !covers(prev.Adopted, next.Needed) && covers(next.Adopted, next.Needed) {
			if err := c.dropIndex(txn, path); err != nil {
				return nil, err
			}
		}
		if err := c.marks.Put(txn, prev, next); err != nil {
			return nil, err
		}
	}

	if err := txn.Commit(); err != nil {
		return nil, err
	}

	return &coreapis.ReportSlicesResponse{Payload: &corepb.ReportSlicesResponse{Completed: completed}}, nil
}

// dropIndex deletes the bucket index from the record of an object, which every needed key of is
// adopted now: nobody lists it again.
func (c *Core) dropIndex(txn *store.Txn, path string) error {
	object, err := c.objects.Find(txn, path)
	if err != nil {
		return err
	}
	if object == nil || len(object.Buckets) == 0 {
		return nil
	}
	object.Buckets = nil
	return c.objects.Put(txn, object)
}

// complete moves an object to deletable: its objects row, its marks and its pending rows are
// deleted, and a deletable row with the time of completion takes their place.
func (c *Core) complete(txn *store.Txn, marks *corepb.ObjectMarks, now int64) error {
	if err := c.objects.Delete(txn, marks.Path); err != nil {
		return err
	}
	if err := c.marks.Delete(txn, marks); err != nil {
		return err
	}
	return c.deletable.Set(txn, &corepb.DeletableObject{Path: marks.Path, CompletedAt: now})
}

// ---------------------------------------------------------------- deletable

// ListDeletableObjects returns the paths of the objects that are completely flushed after a path,
// in order of path, at most limit of them (zero means 1000).
func (c *Core) ListDeletableObjects(req *coreapis.ListDeletableObjectsRequest, log *slog.Logger) (*coreapis.ListDeletableObjectsResponse, error) {
	p := req.Payload
	limit := int(p.Limit)
	if limit <= 0 {
		limit = defaultListDeletableLimit
	}

	txn := c.badgerStore.View()
	defer txn.Discard()

	resp := &corepb.ListDeletableObjectsResponse{}
	err := c.deletable.EachAfter(txn, p.After, func(row *corepb.DeletableObject) (bool, error) {
		resp.Paths = append(resp.Paths, row.Path)
		return len(resp.Paths) < limit, nil
	})
	if err != nil {
		return nil, err
	}

	return &coreapis.ListDeletableObjectsResponse{Payload: resp}, nil
}

// DropObjects forgets the deletable objects with the given paths, after the collector has deleted
// their staging objects, and returns how many it dropped. A path that is not a deletable object is
// left alone and not counted: an object that is unknown, or not complete, or dropped already, which
// makes the call safe to repeat. It does everything in one transaction; the validator bounds the
// number of objects.
func (c *Core) DropObjects(req *coreapis.DropObjectsRequest, log *slog.Logger) (*coreapis.DropObjectsResponse, error) {
	txn := c.badgerStore.Update(req.Index)
	defer txn.Discard()

	dropped := int32(0)
	for _, path := range req.Payload.Paths {
		row, err := c.deletable.Find(txn, path)
		if err != nil {
			return nil, err
		}
		if row == nil {
			continue
		}
		if err := c.deletable.Delete(txn, path); err != nil {
			return nil, err
		}
		dropped++
	}

	if err := txn.Commit(); err != nil {
		return nil, err
	}

	return &coreapis.DropObjectsResponse{
		Payload: &corepb.DropObjectsResponse{Dropped: dropped},
	}, nil
}
