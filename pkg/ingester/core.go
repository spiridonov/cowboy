// Package ingester holds the Ingester application core. The core is replicated, persisted
// state only: the slice pointers, the number of the next slice, the clock, the outbox of
// adopted and flushed marks owed to the StagingService, and one progress row for each stream
// that has a run flushed beyond the slices the core has finalized. It never holds log lines,
// labels or a table of tenants: what is flushed, and when, is the worker's business, and the core
// is only told how far the slices are done and how far each stream is. A progress row is a stream
// (tenant and ID) and one number, the slice that holds the last record of the last run of the
// stream that was flushed; it is what lets a replica that starts late, or a new leader, cut the
// same runs as the replica that was there from the start. FinalizeThrough deletes the rows the
// finalized slices have reached, so the core holds a row only for a stream that is ahead of them.
// It follows Monstera's rules: deterministic, no side effects, time only
// from req.Now, ordered iteration, and domain errors in the response.
//
// Adoption is a set: the worker lists the objects of its key range that nobody has adopted, and
// the core adopts the ones whose path it does not have, giving each the next number. The numbers
// are the order the slices were adopted in, the same on every replica, and the core is the only
// one that numbers them.
//
// Time is a replicated clock, not the request time. Every update first moves the clock to the
// time of its request if that is later (clock = max(clock, req.Now)), in the same transaction,
// and every time the core records (adopted_at, finalized_at, the cutoff of GC) is a value of that
// clock. Request times come from whichever replica proposed the request, so they can go back
// when the leader changes or a wall clock is off; the clock cannot. Every replica of the shard
// sees the same clock at the same log index, which makes it the only time a worker can use to
// decide when to flush a stream's data without reading its own wall clock. ListSlices reports it,
// and Tick moves it when nothing else would.
package ingester

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/evrblk/monstera/store"
	"github.com/evrblk/yellowstone-common/honey"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/internal/boundedrestore"
)

// defaultListLimit is how many slices ListSlices returns when the request sets no limit.
const defaultListLimit = 1000

// Core implements the per-shard Ingester state machine on top of a Badger store. It owns
// the slices, the counters (the next slice number and the clock), the reports (the adopted
// and flushed marks owed to the StagingService, until they are acknowledged) and the stream
// progress (one number for each stream that is flushed beyond the finalized slices), together
// with every index over them.
//
// The clock is the replicated, monotone time of the core, in Unix nanoseconds: the largest
// request time any accepted update has carried (0 before the first). An update that the core
// rejects with an application error changes nothing, the clock included. See the package
// comment.
type Core struct {
	badgerStore *honey.AppliedStore

	replicaPrefix   []byte
	shardLowerBound cluster.ShardKey
	shardUpperBound cluster.ShardKey

	slices   *slicesTable
	counters *countersTable
	reports  *reportsTable
	streams  *streamsTable
	shards   *shardsTable

	// replica is the replica-local state next to the core (see Attach); it is not part of the replicated state
	replica atomic.Pointer[replicaRef]
}

var _ coreapis.CowboyIngesterCoreApi = &Core{}

// NewCore constructs a Core bound to a single shard of the Ingester keyspace.
// replicaPrefix is a replica-unique prefix (assigned by honey.ReplicaPrefixRegistry)
// nested under every table id; the lower and upper bounds delimit the shard's key range
// and drive both the range checks of requests and the bounds-filtered portable Restore.
func NewCore(badgerStore *store.BadgerStore, replicaPrefix []byte, shardLowerBound cluster.ShardKey, shardUpperBound cluster.ShardKey) *Core {
	return &Core{
		badgerStore: honey.NewAppliedStore(badgerStore, replicaPrefix),

		replicaPrefix:   replicaPrefix,
		shardLowerBound: shardLowerBound,
		shardUpperBound: shardUpperBound,

		slices:   newSlicesTable(replicaPrefix),
		counters: newCountersTable(replicaPrefix),
		reports:  newReportsTable(replicaPrefix),
		streams:  newStreamsTable(replicaPrefix),
		shards:   newShardsTable(replicaPrefix),
	}
}

// AppliedIndex returns the Raft log index of the last update this core committed, which Monstera reads when
// the replica starts, to skip the entries that Raft replays into a core that already holds them (DESIGN.md 9.8).
// The index is written by the same Badger transaction as the update's rows (honey.AppliedStore), so it is exact.
func (c *Core) AppliedIndex() (uint64, error) {
	return c.badgerStore.AppliedIndex()
}

// Close releases any Core-owned resources, and stops the replica-local work attached to it. The
// underlying Badger store is shared across cores and is not closed here.
func (c *Core) Close() {
	if ref := c.replica.Swap(nil); ref != nil && ref.r != nil {
		ref.r.Close()
	}
}

// snapshotSections lists the primary tables in restore order. The four do not depend on
// each other; the reports and the stream progress are reconciled with the slices once they are
// all in (see Restore).
func (c *Core) snapshotSections() []honey.Section {
	return []honey.Section{
		{Name: "Slices", Table: c.slices},
		{Name: "Counters", Table: c.counters},
		{Name: "Reports", Table: c.reports},
		{Name: "StreamProgress", Table: c.streams},
		{Name: "StreamShards", Table: c.shards},
	}
}

// Snapshot returns a consistent, portable snapshot of this core's primary entities (a
// pinned view; Write streams from it concurrently with subsequent updates).
func (c *Core) Snapshot() monstera.ApplicationCoreSnapshot {
	return honey.NewSnapshot(c.badgerStore.Store(), "CowboyIngester", c.snapshotSections())
}

// Restore replaces this core's state with the union of the entities from the given
// streams that belong to this core's shard bounds (one stream for a Raft restore or split
// seed, two for a merge seed), inserting them through the tables' own methods (which
// rebuild all secondary indexes under this core's prefix, among them the path index and the
// unfinalized set that ListSlices walks). Slices are kept if their key range intersects the
// bounds, reports (the marks owed to the StagingService) if their key range intersects the
// bounds, whole and not clipped, and the counters always (the larger next number wins, and
// the larger clock: a restored core never reads a time earlier than any snapshot had). The
// stream progress is kept whole, every row of every stream: the core holds no labels and cannot
// tell which shard a stream is of, so a child of a split keeps all the rows of its parent, and
// a row of a stream that is not its own is deleted when the finalized prefix reaches it, as any
// row is; a stream that comes in twice (a merge) keeps the larger number. The index of the rows
// by number is rebuilt. A snapshot with any other section, as one written by an earlier design of
// this core is, is refused, and so is one that contradicts itself: two slices with one path, one
// number for two slices, a report that does not fit its slice, a slice or a report above the next
// number, a progress row of no tenant or of number 0, or above the last slice adopted. A progress
// row that the finalized prefix has reached is not a contradiction and is deleted (see
// streamsTable.reconcile): a child of a split can get one from a snapshot that is right.
//
// A merge seed (two streams) is the one case where the reports and the slices of a slice
// that both halves hold can disagree, because the later slice replaces the earlier and the
// reports of both are united; the flushed marks the surviving slice does not support are
// dropped (see reportsTable.reconcile). The halves of a split number what they adopt on their
// own, so a merge of halves that both went on can find one number for two slices, or one
// object as two slices: it is refused, and what a merge should do then is open (DESIGN.md,
// Q16).
func (c *Core) Restore(readers ...io.ReadCloser) error {
	merge := len(readers) > 1
	sections, restorer := boundedrestore.Wrap(c.badgerStore.Store(), c.snapshotSections())
	if err := honey.RestoreSnapshot(c.badgerStore.Store(), sections, c.bounds(), readers...); err != nil {
		return err
	}
	if err := restorer.Flush(); err != nil {
		return err
	}

	// not updates of the log: they record no index. The reports are reconciled in transactions of their own (a restore of a shard that owes
	// thousands of marks of slices that are gone makes a row for each), and the rest in one, which writes a few rows.
	txn := c.badgerStore.Store().Update()
	defer txn.Discard()
	counters, err := c.counters.Get(txn)
	if err != nil {
		return err
	}
	next := nextSeq(counters)
	if err := c.slices.CheckNumbered(txn, next); err != nil {
		return err
	}
	txn.Discard()
	if err := c.reports.reconcile(c.badgerStore.Store(), c.slices, next, merge); err != nil {
		return err
	}
	txn = c.badgerStore.Store().Update()
	defer txn.Discard()
	prefix, err := c.slices.FinalizedPrefix(txn, next-1)
	if err != nil {
		return err
	}
	if err := c.streams.reconcile(txn, prefix, next-1); err != nil {
		return err
	}
	return txn.Commit()
}

// bounds is the shard's key range in the form the portable tables take.
func (c *Core) bounds() honey.ShardRange {
	return honey.ShardRange{Lower: c.shardLowerBound, Upper: c.shardUpperBound}
}

func rangeMismatch() *mrpc.Error {
	return mrpc.NewErrorWithContext(mrpc.InvalidRequest, "key range is outside this shard", map[string]string{"reason": "range_mismatch"})
}

// ReasonBadThrough is the reason of the InvalidRequest error with which AdvanceStreams rejects a request that has
// a `through` of 0, or above the number of the last slice the core adopted.
const ReasonBadThrough = "bad_through"

func badThrough(through uint64, last uint64) *mrpc.Error {
	return mrpc.NewErrorWithContext(mrpc.InvalidRequest, fmt.Sprintf("through %d is not a slice number from 1 to %d", through, last), map[string]string{"reason": ReasonBadThrough})
}

// sliceInfo is the view of a slice that workers get.
func sliceInfo(s *corepb.Slice) *corepb.SliceInfo {
	return &corepb.SliceInfo{
		Seq:        s.Seq,
		ObjectPath: s.ObjectPath,
		Offset:     s.Offset,
		Length:     s.Length,
		KeyLo:      s.KeyLo,
		KeyHi:      s.KeyHi,
		AdoptedAt:  s.AdoptedAt,
	}
}

// ---------------------------------------------------------------- adoption

// AdoptSlices takes slices of staging objects into the core. It first moves the clock to
// req.Now if that is later, as every update does. It is idempotent by object path: a slice
// whose path the core has already (as a slice that is adopted, or finalized and not purged
// yet, or purged while a mark for it is still owed) is skipped, so two pollers that overlap, a poll that repeats, a StagingService shard
// that lists an object twice, and the same path twice in one request adopt it once. Every
// other slice becomes a new slice with the next number, from 1, in the order of the request
// (adopted_at = the clock, which is req.Now unless the clock is ahead of it, so adoption
// times do not go back with the numbers), and the core owes an adopted mark for it. A path
// that was purged, and has no mark owed any more, is adopted again, as a new slice. A request that adopts nothing still moves
// the clock, like any update that is applied. The response says how many slices were new.
//
// Returns an InvalidRequest application error (reason range_mismatch) if the key range of
// a slice does not intersect this shard, and InvalidRequest if a slice is missing, has no
// path or has a bad range; nothing is applied, the clock included.
func (c *Core) AdoptSlices(req *coreapis.AdoptSlicesRequest, log *slog.Logger) (*coreapis.AdoptSlicesResponse, error) {
	p := req.Payload

	for _, s := range p.Slices {
		switch {
		case s == nil:
			return &coreapis.AdoptSlicesResponse{ApplicationError: mrpc.NewError(mrpc.InvalidRequest, "slice is required")}, nil
		case s.Path == "":
			return &coreapis.AdoptSlicesResponse{ApplicationError: mrpc.NewError(mrpc.InvalidRequest, "slice path is required")}, nil
		case s.KeyLo > s.KeyHi:
			return &coreapis.AdoptSlicesResponse{ApplicationError: mrpc.NewError(mrpc.InvalidRequest, "key_lo exceeds key_hi")}, nil
		case !rangeIntersects(s.KeyLo, s.KeyHi, c.bounds()):
			return &coreapis.AdoptSlicesResponse{ApplicationError: rangeMismatch()}, nil
		}
	}

	txn := c.badgerStore.Update(req.Index)
	defer txn.Discard()

	counters, err := c.counters.Advance(txn, req.Now)
	if err != nil {
		return nil, err
	}

	next := nextSeq(counters)
	adopted := int32(0)
	for _, s := range p.Slices {
		_, known, err := c.slices.SeqByPath(txn, s.Path)
		if err != nil {
			return nil, err
		}
		if known {
			continue
		}
		if next > maxSeq {
			return nil, fmt.Errorf("slice numbers are used up at %d", maxSeq)
		}
		slice := &corepb.Slice{
			Seq:        next,
			ObjectPath: s.Path,
			Offset:     s.Offset,
			Length:     s.Length,
			KeyLo:      s.KeyLo,
			KeyHi:      s.KeyHi,
			AdoptedAt:  counters.Clock,
		}
		if err := c.slices.Create(txn, slice); err != nil {
			return nil, err
		}
		if err := c.reports.OweAdopted(txn, slice); err != nil {
			return nil, err
		}
		next++
		adopted++
	}

	if adopted > 0 {
		counters.NextSeq = next
		if err := c.counters.Set(txn, counters); err != nil {
			return nil, err
		}
	}

	if err := txn.Commit(); err != nil {
		return nil, err
	}

	return &coreapis.AdoptSlicesResponse{
		Payload: &corepb.AdoptSlicesResponse{Adopted: adopted},
	}, nil
}

// FinalizeThrough says that everything in the slices up to and including seq is flushed:
// the caller, a worker replica, holds the lines of those slices and has written the lines of
// every stream in them to chunks, and the Indexer knows the chunks. It first moves the clock
// to req.Now if that is later, then finalizes the unfinalized slices with a number up to
// seq, in order, at the clock, and the shard owes the StagingService the flushed mark of each
// one (see ListReports). The core cannot tell which replica holds what, so the caller
// must name only slices it holds and has flushed. The response says how many slices were
// finalized.
//
// It is idempotent and monotone: a slice that is finalized is not in the unfinalized set, so
// a repeated seq, or a smaller one, finalizes nothing and owes nothing, and moves nothing but
// the clock. A seq above every slice is fine.
//
// It also deletes the progress rows of the streams that the finalized slices have reached: the
// rows whose number is at most the finalized prefix (see FinalizedPrefix), which say nothing the
// prefix does not. It does so on every call, whether or not the call finalized a slice, the lowest
// numbers first and at most corepb.MaxRowsDeleted in a call, because an update is one transaction of
// the store and a shard that was behind can have more rows than one takes. The response says how many
// it deleted: when that is the most, a call with the same seq deletes the next rows, and the rows at or
// below the prefix are gone when a call deletes fewer. It finalizes at most corepb.MaxFinalized slices, the first ones: the response says
// how many, and when that is the most, a call with the same seq finalizes the next ones.
func (c *Core) FinalizeThrough(req *coreapis.FinalizeThroughRequest, log *slog.Logger) (*coreapis.FinalizeThroughResponse, error) {
	txn := c.badgerStore.Update(req.Index)
	defer txn.Discard()

	counters, err := c.counters.Advance(txn, req.Now)
	if err != nil {
		return nil, err
	}
	due, err := c.slices.UnfinalizedThrough(txn, req.Payload.Seq, corepb.MaxFinalized)
	if err != nil {
		return nil, err
	}
	for _, slice := range due {
		if err := c.slices.Finalize(txn, slice, counters.Clock); err != nil {
			return nil, err
		}
		if err := c.reports.OweFlushed(txn, slice); err != nil {
			return nil, err
		}
	}
	prefix, err := c.slices.FinalizedPrefix(txn, nextSeq(counters)-1)
	if err != nil {
		return nil, err
	}
	deleted, err := c.streams.DeleteThrough(txn, prefix, corepb.MaxRowsDeleted)
	if err != nil {
		return nil, err
	}

	if err := txn.Commit(); err != nil {
		return nil, err
	}

	return &coreapis.FinalizeThroughResponse{
		Payload: &corepb.FinalizeThroughResponse{Finalized: int32(len(due)), RowsDeleted: int32(deleted)},
	}, nil
}

// GetProgress reports how far the numbering of slices has gone: the number of the last slice
// adopted, which is 0 if there is none. A purged slice's number is not given again, so it
// does not go back.
func (c *Core) GetProgress(req *coreapis.GetProgressRequest, log *slog.Logger) (*coreapis.GetProgressResponse, error) {
	txn := c.badgerStore.View()
	defer txn.Discard()

	counters, err := c.counters.Get(txn)
	if err != nil {
		return nil, err
	}

	return &coreapis.GetProgressResponse{
		Payload: &corepb.GetProgressResponse{LastSeq: nextSeq(counters) - 1},
	}, nil
}

// ---------------------------------------------------------------- stream progress

// AdvanceStreams records how far streams have been flushed: the slice that holds the last record of
// the last run of each that a worker has flushed. For each stream of the request, if its number is
// above the stored one (or it has none) and above the finalized prefix, the core stores it; otherwise
// the entry is ignored. A stream that is named twice is the larger of its numbers. So it is monotone,
// idempotent and commutative: the rows depend on the set of entries and not on their order, a retry
// changes nothing, and a number is never moved back. It moves the clock to req.Now if that is later,
// as every update that is applied does. The response says how many rows moved forward, a row that
// was set or raised and not the entries that asked for it.
//
// The whole request is rejected, and nothing is applied, the clock included, if a number is 0 or
// above the number of the last slice adopted: InvalidRequest with the reason bad_through. A caller
// that names a slice the core has not adopted is not talking to the core it thinks it is. A missing
// stream or one of no tenant is InvalidRequest too.
func (c *Core) AdvanceStreams(req *coreapis.AdvanceStreamsRequest, log *slog.Logger) (*coreapis.AdvanceStreamsResponse, error) {
	p := req.Payload

	for _, s := range p.Streams {
		switch {
		case s == nil:
			return &coreapis.AdvanceStreamsResponse{ApplicationError: mrpc.NewError(mrpc.InvalidRequest, "stream is required")}, nil
		case s.Tenant == "":
			return &coreapis.AdvanceStreamsResponse{ApplicationError: mrpc.NewError(mrpc.InvalidRequest, "tenant is required")}, nil
		}
	}

	txn := c.badgerStore.Update(req.Index)
	defer txn.Discard()

	counters, err := c.counters.Get(txn)
	if err != nil {
		return nil, err
	}
	last := nextSeq(counters) - 1
	for _, s := range p.Streams {
		if s.Through == 0 || s.Through > last {
			return &coreapis.AdvanceStreamsResponse{ApplicationError: badThrough(s.Through, last)}, nil
		}
	}

	if _, err := c.counters.Advance(txn, req.Now); err != nil {
		return nil, err
	}
	prefix, err := c.slices.FinalizedPrefix(txn, last)
	if err != nil {
		return nil, err
	}

	// the largest number of each stream, in the order the streams first come in the request
	type stream struct {
		tenant string
		id     uint64
	}
	largest := make(map[stream]uint64, len(p.Streams))
	var order []stream
	for _, s := range p.Streams {
		k := stream{s.Tenant, s.Id}
		if held, named := largest[k]; !named {
			order = append(order, k)
			largest[k] = s.Through
		} else if s.Through > held {
			largest[k] = s.Through
		}
	}

	advanced := int32(0)
	for _, k := range order {
		through := largest[k]
		if through <= prefix {
			continue
		}
		moved, err := c.streams.Raise(txn, k.tenant, k.id, through)
		if err != nil {
			return nil, err
		}
		if moved {
			advanced++
		}
	}

	if err := txn.Commit(); err != nil {
		return nil, err
	}

	return &coreapis.AdvanceStreamsResponse{
		Payload: &corepb.AdvanceStreamsResponse{Advanced: advanced},
	}, nil
}

// GetStreamProgress returns the number each stream is flushed through, in the order of the request:
// 0 for a stream that has no row, which is every stream that has not been flushed beyond the finalized
// slices, or whose row the finalized prefix has reached (FinalizeThrough deletes it). With them it returns
// the finalized prefix (see FinalizedPrefix), read in the same transaction, so the two are one state of
// the core: a row that a finalize deleted between two reads is covered by the prefix of the later one,
// and a caller that takes the larger of a stream's number and the prefix loses nothing to the deletion.
// It is a read of the leader (see monstera.yaml), because a worker acts on the numbers: it does not cut
// again the runs that are flushed, and a replica that is behind would give it smaller ones.
func (c *Core) GetStreamProgress(req *coreapis.GetStreamProgressRequest, log *slog.Logger) (*coreapis.GetStreamProgressResponse, error) {
	p := req.Payload

	txn := c.badgerStore.View()
	defer txn.Discard()

	counters, err := c.counters.Get(txn)
	if err != nil {
		return nil, err
	}
	prefix, err := c.slices.FinalizedPrefix(txn, nextSeq(counters)-1)
	if err != nil {
		return nil, err
	}

	through := make([]uint64, len(p.Streams))
	shards := make([]uint32, len(p.Streams))
	since := make([]uint64, len(p.Streams))
	for i, ref := range p.Streams {
		n, _, err := c.streams.Get(txn, ref.GetTenant(), ref.GetId())
		if err != nil {
			return nil, err
		}
		through[i] = n
		row, err := c.shards.Get(txn, ref.GetTenant(), ref.GetId())
		if err != nil {
			return nil, err
		}
		if row != nil {
			shards[i], since[i] = row.Count, row.Since
		}
	}

	return &coreapis.GetStreamProgressResponse{
		Payload: &corepb.GetStreamProgressResponse{Through: through, Finalized: prefix, Shards: shards, ShardsSince: since},
	}, nil
}

// SetStreamShards says how many shards streams are split into (DESIGN.md 5.9). The count applies to the runs that start at the next slice the core
// adopts or after it, which is the number every replica reads the same, so the runs cut from a stream's records are the same on every
// replica. A count of 1 or 0 deletes the row, and the count a stream has already changes nothing. A stream named twice has its last count. It
// moves the clock to req.Now if that is later, as every update does.
func (c *Core) SetStreamShards(req *coreapis.SetStreamShardsRequest, log *slog.Logger) (*coreapis.SetStreamShardsResponse, error) {
	p := req.Payload

	txn := c.badgerStore.Update(req.Index)
	defer txn.Discard()

	counters, err := c.counters.Advance(txn, req.Now)
	if err != nil {
		return nil, err
	}
	since := nextSeq(counters)

	type stream struct {
		tenant string
		id     uint64
	}
	last := make(map[stream]uint32, len(p.Streams))
	var order []stream
	for _, s := range p.Streams {
		k := stream{s.Tenant, s.Id}
		if _, named := last[k]; !named {
			order = append(order, k)
		}
		last[k] = s.Count
	}
	changed := int32(0)
	for _, k := range order {
		moved, err := c.shards.Set(txn, k.tenant, k.id, last[k], since)
		if err != nil {
			return nil, err
		}
		if moved {
			changed++
		}
	}

	if err := txn.Commit(); err != nil {
		return nil, err
	}
	return &coreapis.SetStreamShardsResponse{Payload: &corepb.SetStreamShardsResponse{Changed: changed}}, nil
}

// ---------------------------------------------------------------- reports

// ListReports returns the marks the shard owes the StagingService and has not had
// acknowledged, an adopted one for each slice adopted and a flushed one for each slice
// finalized, in ascending order of id: the order the slices were adopted in, the adopted mark
// of a slice before its flushed one. Only the reports with an id above after_id are returned
// (0 is all of them), so a worker that cannot deliver some marks pages past them instead of
// reading them again, and the page starts where it says rather than at the start of the outbox.
// A limit of zero means 1000. A report carries the object path and the key range of the slice as
// adopted, not narrowed to this shard. It is a read: a worker that has delivered the marks tells
// the core with AckReports.
func (c *Core) ListReports(req *coreapis.ListReportsRequest, log *slog.Logger) (*coreapis.ListReportsResponse, error) {
	limit := int(req.Payload.Limit)
	if limit <= 0 {
		limit = defaultListLimit
	}

	txn := c.badgerStore.View()
	defer txn.Discard()

	reports, err := c.reports.ListAfter(txn, req.Payload.AfterId, limit)
	if err != nil {
		return nil, err
	}

	return &coreapis.ListReportsResponse{
		Payload: &corepb.ListReportsResponse{Reports: reports},
	}, nil
}

// AckReports deletes the reports with the named ids: the StagingService has taken those
// marks. It clears only the ids it names, so acknowledging the adopted mark of a slice leaves
// its flushed one. It is idempotent: an id that has no report (acknowledged already, or never
// owed, or not yet) is ignored, so a retry is harmless, and the same one twice in a request is
// the same as once. It moves the clock to req.Now if that is later, as every update does.
//
// The last mark of a slice that is purged to be acknowledged lets its object go: from then on it
// is new again, and is adopted as a new slice if it is listed (see RunGC).
func (c *Core) AckReports(req *coreapis.AckReportsRequest, log *slog.Logger) (*coreapis.AckReportsResponse, error) {
	txn := c.badgerStore.Update(req.Index)
	defer txn.Discard()

	if _, err := c.counters.Advance(txn, req.Now); err != nil {
		return nil, err
	}
	for _, id := range req.Payload.Ids {
		if err := c.ack(txn, id); err != nil {
			return nil, err
		}
	}

	if err := txn.Commit(); err != nil {
		return nil, err
	}

	return &coreapis.AckReportsResponse{Payload: &corepb.AckReportsResponse{}}, nil
}

// ack deletes the report with this id, if there is one, and if that was the last mark owed for a
// slice that is purged, forgets the path of its object.
func (c *Core) ack(txn *store.Txn, id uint64) error {
	report, err := c.reports.Get(txn, id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		return err
	}
	if err := c.reports.Ack(txn, id); err != nil {
		return err
	}
	seq := reportSeq(id)
	if _, err := c.slices.Get(txn, seq); err == nil {
		return nil // the slice is there, and so is its object
	} else if !errors.Is(err, store.ErrNotFound) {
		return err
	}
	owed, err := c.reports.AnyOwed(txn, seq)
	if err != nil || owed {
		return err
	}
	return c.slices.ForgetPath(txn, report.Path, seq)
}

// ---------------------------------------------------------------- slices

// ListSlices returns the slices after a sequence number that are not finalized, in
// ascending order of sequence number, and the clock of the core. A limit of zero means 1000.
// The slices, the clock and the finalized prefix are read in one transaction, so they are one consistent state: the
// clock is at least the adopted_at of every slice listed, and the slices not finalized are all the slices above the prefix. A caller that pages gets the clock
// of each read with its page, and the clock of a later page is not smaller than an earlier one.
func (c *Core) ListSlices(req *coreapis.ListSlicesRequest, log *slog.Logger) (*coreapis.ListSlicesResponse, error) {
	p := req.Payload
	limit := int(p.Limit)
	if limit <= 0 {
		limit = defaultListLimit
	}

	txn := c.badgerStore.View()
	defer txn.Discard()

	counters, err := c.counters.Get(txn)
	if err != nil {
		return nil, err
	}
	slices, err := c.slices.ListAfter(txn, p.AfterSeq, limit)
	if err != nil {
		return nil, err
	}

	infos := make([]*corepb.SliceInfo, len(slices))
	for i, s := range slices {
		infos[i] = sliceInfo(s)
	}
	prefix, err := c.slices.FinalizedPrefix(txn, nextSeq(counters)-1)
	if err != nil {
		return nil, err
	}

	return &coreapis.ListSlicesResponse{
		Payload: &corepb.ListSlicesResponse{Slices: infos, Clock: counters.Clock, Finalized: prefix},
	}, nil
}

// RunGC purges the finalized slices older than the retain period, as of the clock: the clock
// after it has moved to req.Now if that is later, so a request time that went back purges
// nothing the clock would not. A purged slice leaves the path index with it only if neither of
// its marks is owed; if one is, the StagingService has not heard of the slice yet and still lists
// its object, which must not be adopted again as a new slice (it could never be downloaded once
// the old marks let the object be deleted), so the path stays until the last mark is
// acknowledged (see AckReports). With no mark owed, an object that is listed again is adopted
// again as a new slice. The reports are not touched: they are a table of their own, and the
// marks of a purged slice are owed until they are acknowledged. It purges the oldest first and at most
// corepb.MaxPurged in a call (an update is one transaction of the store, and a shard that was behind has
// more finalized slices than one takes at once): the response says how many it purged, and when that is the
// most, another call purges the next ones.
func (c *Core) RunGC(req *coreapis.RunGCRequest, log *slog.Logger) (*coreapis.RunGCResponse, error) {
	retain := req.Payload.RetainNanos

	txn := c.badgerStore.Update(req.Index)
	defer txn.Discard()

	counters, err := c.counters.Advance(txn, req.Now)
	if err != nil {
		return nil, err
	}

	result := &corepb.RunGCResponse{}

	// The finalized index is ordered by finalized_at, so the slices that are past the
	// retain period are a prefix of it.
	var purge []uint64
	err = c.slices.EachFinalized(txn, func(finalizedAt int64, seq uint64) (bool, error) {
		if counters.Clock-finalizedAt < retain || len(purge) >= corepb.MaxPurged {
			return false, nil
		}
		purge = append(purge, seq)
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	for _, seq := range purge {
		s, err := c.slices.Get(txn, seq)
		if err != nil {
			return nil, fmt.Errorf("finalized slice %d is missing: %w", seq, err)
		}
		if err := c.slices.Delete(txn, s); err != nil {
			return nil, err
		}
		owed, err := c.reports.AnyOwed(txn, seq)
		if err != nil {
			return nil, err
		}
		if !owed {
			if err := c.slices.ForgetPath(txn, s.ObjectPath, seq); err != nil {
				return nil, err
			}
		}
		result.PurgedSlices++
	}

	if err := txn.Commit(); err != nil {
		return nil, err
	}

	return &coreapis.RunGCResponse{Payload: result}, nil
}

// ---------------------------------------------------------------- clock

// Tick moves the clock to req.Now if that is later and changes nothing else. A worker sends it
// regularly so that the clock moves when no slice arrives (every other update moves it too). It
// is idempotent and monotone like the clock: a repeated time, or an earlier one, moves nothing.
// The response is the clock after the call.
func (c *Core) Tick(req *coreapis.TickRequest, log *slog.Logger) (*coreapis.TickResponse, error) {
	txn := c.badgerStore.Update(req.Index)
	defer txn.Discard()

	counters, err := c.counters.Advance(txn, req.Now)
	if err != nil {
		return nil, err
	}

	if err := txn.Commit(); err != nil {
		return nil, err
	}

	return &coreapis.TickResponse{Payload: &corepb.TickResponse{Clock: counters.Clock}}, nil
}
