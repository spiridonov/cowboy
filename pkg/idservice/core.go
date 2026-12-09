// Package idservice holds the IdService application core: the registry of streams. It
// gives every (tenant, labels) a 64-bit ID, keeps the labels behind the ID, tracks when a
// stream was last seen, and enforces the tenant's limit of active streams. The
// core is replicated, persisted state only. It follows Monstera's rules: deterministic, no
// side effects, time only from req.Now, ordered iteration, and domain errors in the
// response.
//
// The core does two jobs that need different time scales, so a stored stream is in one of
// two states. A stream is ACTIVE while it was seen within the active window, and only
// active streams count against the tenant's limit. A stream that is not seen for the
// active window is demoted to INACTIVE: it is still STORED, with its ID and its labels, so
// that the ID stays stable and the labels stay resolvable (the flush needs the labels of
// streams that went idle), but it no longer takes a slot of the limit. A stored stream that
// is not seen for the much longer eviction window is deleted and its ID and labels are
// forgotten. Only EvictStreams moves a stream down (it is given both windows); a stream
// that is seen again is made active again if the tenant has room.
//
// The core is one shard of the IdService, which is sharded by tenant partition (DESIGN.md 5.3). A tenant
// has P partitions, P following from its limit (limits.Limits); a stream is in the partition given by the
// low bits of its ID; and the limit is enforced per partition, on a counter of its own, each partition
// admitting its share (sharding.PartitionQuota). The shard holds the partitions whose key
// (sharding.ByPartition) is in its range. LookupStreams, ResolveStreams and GetStreams name the partition
// of their streams and the partition count the caller assumes, and the core refuses a request that assumes
// another count or names the wrong partition for a stream. TouchStreams and EvictStreams are addressed
// to the shard and work over every partition it holds.
//
// See DESIGN.md, 5.3.
package idservice

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"strconv"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/evrblk/monstera/store"
	"github.com/evrblk/yellowstone-common/honey"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/internal/boundedrestore"
	"github.com/spiridonov/cowboy/pkg/limits"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// defaultEvictLimit is how many streams each job of EvictStreams (the eviction and the
// demotion) handles when the request sets no limit, and the most it handles whatever the request says: an
// update is one transaction of the store (corepb.MaxEvictLimit).
const defaultEvictLimit = corepb.MaxEvictLimit

// The reasons of the application errors the core answers with.
const (
	// ReasonPartitionsMismatch says that the request assumes another number of partitions than the tenant has by the core's limits; the
	// error's context has the number the core expects, under "partitions".
	ReasonPartitionsMismatch = "partitions_mismatch"
	// ReasonWrongPartition says that a stream of the request is not in the partition the request names.
	ReasonWrongPartition = "wrong_partition"
)

// Config is the core's static configuration. The limits must be the same in every process that computes a tenant's partitions (the cores,
// the Distributors and the workers), because a request carries the partition count its sender assumes and the core refuses another.
type Config struct {
	// MaxStreamsPerTenant is the limit L of active streams of a tenant that has none of its own. Zero means no limit.
	// Inactive streams, which are only stored, do not count.
	MaxStreamsPerTenant int
	// TenantLimits are the limits of the tenants that have one of their own; a tenant with a limit larger than PartitionStreams has
	// several partitions. A limit of zero is no limit. The map is only read.
	TenantLimits map[string]int
	// PartitionStreams is the active streams one partition is for; zero means sharding.DefaultPartitionStreams.
	PartitionStreams int
}

// Limits are the limits of the config.
func (c Config) Limits() limits.Limits {
	return limits.Limits{Default: c.MaxStreamsPerTenant, Tenants: c.TenantLimits, PartitionStreams: c.PartitionStreams}
}

// Core implements the IdService state machine on top of a Badger store. It owns the
// streams and every index over them.
//
// # Active and stored streams
//
// Every stored stream is active or inactive (see the package comment). The tenant's
// counter and the limit are about the active streams. Everything else is about the stored
// ones: an inactive stream still has its ID, GetStreams still resolves its labels, it still
// holds its slot in its chain, and it is evicted when it is old enough. LookupStreams
// reports an inactive stream as unknown, because only ResolveStreams may bring it back
// (when the tenant has room).
//
// # IDs and collisions
//
// The ID of a stream is the hash of its canonical labels, its home slot. If the home slot
// is held by another label set, the stream takes the next free slot of its chain, which
// has maxSlots slots (see slotID), and COLLISION is reported only when all of them are
// held by other label sets. A stream is found wherever it lives. Evicting a stream can
// leave a hole in a chain, so "the first free slot ends the search" is only true while no
// stream of the tenant lives away from home; the tenant's displaced counter on this shard says so (see
// streamsTable and locate). A stream holds its slot while it is stored, active or not.
type Core struct {
	badgerStore *honey.AppliedStore

	replicaPrefix   []byte
	shardLowerBound cluster.ShardKey
	shardUpperBound cluster.ShardKey

	cfg Config
	lim limits.Limits

	// hash is the home slot of a canonical label string. It is a field so that tests can
	// force collisions; it must never change after the core has stored a stream.
	hash func(canonical string) uint64

	streams *streamsTable
}

var _ coreapis.CowboyIdServiceCoreApi = &Core{}

// NewCore constructs a Core. replicaPrefix is a replica-unique prefix (assigned by
// honey.ReplicaPrefixRegistry) nested under every table id; the lower and upper bounds
// delimit the shard's key range and drive the bounds-filtered portable Restore: a stream is
// kept if the key of its partition (sharding.ByPartition) is in the range.
func NewCore(badgerStore *store.BadgerStore, replicaPrefix []byte, shardLowerBound cluster.ShardKey, shardUpperBound cluster.ShardKey, cfg Config) *Core {
	c := &Core{
		badgerStore: honey.NewAppliedStore(badgerStore, replicaPrefix),

		replicaPrefix:   replicaPrefix,
		shardLowerBound: shardLowerBound,
		shardUpperBound: shardUpperBound,

		cfg: cfg,
		lim: cfg.Limits(),

		hash: func(canonical string) uint64 { return uint64(ids.Hash(canonical)) },
	}
	// The table reads c.hash on every call, so a test that replaces it sees it everywhere.
	c.streams = newStreamsTable(replicaPrefix, func(labels string) uint64 { return c.hash(labels) })
	return c
}

// AppliedIndex returns the Raft log index of the last update this core committed, which Monstera reads when
// the replica starts, to skip the entries that Raft replays into a core that already holds them (DESIGN.md 9.8).
// The index is written by the same Badger transaction as the update's rows (honey.AppliedStore), so it is exact.
func (c *Core) AppliedIndex() (uint64, error) {
	return c.badgerStore.AppliedIndex()
}

// Close releases any Core-owned resources. The underlying Badger store is shared across
// cores and is not closed here.
func (c *Core) Close() {

}

// snapshotSections lists the primary tables in restore order. There is one: every index
// is derived from the streams.
func (c *Core) snapshotSections() []honey.Section {
	return []honey.Section{
		{Name: "Streams", Table: c.streams},
	}
}

// Snapshot returns a consistent, portable snapshot of this core's primary entities (a
// pinned view; Write streams from it concurrently with subsequent updates).
func (c *Core) Snapshot() monstera.ApplicationCoreSnapshot {
	return honey.NewSnapshot(c.badgerStore.Store(), "CowboyIdService", c.snapshotSections())
}

// Restore replaces this core's state with the union of the entities from the given
// streams (one stream for a Raft restore, two for a merge seed), inserting them through the
// table's own methods (which rebuild every index under this core's prefix from the rows: the
// tenants' counts of active streams, the displaced counts, the last_seen index of every
// stream and the active-seen index of the active ones; a row says whether its stream is
// inactive and which partition it is counted in). A stream is kept if its partition's key
// (sharding.ByPartition) is in the core's bounds, and dropped otherwise.
//
// The streams are inserted in transactions that fit the store, however much each of them takes (boundedrestore).
func (c *Core) Restore(readers ...io.ReadCloser) error {
	sections, restorer := boundedrestore.Wrap(c.badgerStore.Store(), c.snapshotSections())
	if err := honey.RestoreSnapshot(c.badgerStore.Store(), sections,
		honey.ShardRange{Lower: c.shardLowerBound, Upper: c.shardUpperBound}, readers...); err != nil {
		return err
	}
	return restorer.Flush()
}

// location is where a label set is, or would go, in its chain.
type location struct {
	// id is the ID of the stream if it exists, else the ID of the first free slot if there
	// is one.
	id uint64
	// stream is the stored stream, nil if the label set is not registered.
	stream *corepb.Stream
	// free is set when the label set is not registered and slot id is free for it. If the
	// label set is not registered and free is not set, every slot of the chain is held by
	// another label set (a collision), or the search stopped before it needed a free slot
	// (needFree was not set).
	free bool
}

// locate finds a label set of a tenant in its chain. If it is not registered it also
// finds the slot a new stream would take, when needFree is set.
//
// The search order is the chain order, so it is the same on every replica. In the common
// case (no stream of the tenant is displaced) it reads one stream row: the home slot is
// either the stream, or free (the stream is not registered and goes there), or held by
// another stream, and since no stream is away from home the stream is not registered.
// Only when the tenant has displaced streams, or when the home slot is taken and the
// caller wants a free slot, does it read on. Then it reads all the slots until it finds
// the stream, never stopping at a free slot: eviction may have left a hole before the
// stream.
func (c *Core) locate(txn *store.Txn, tenant string, labels string, needFree bool) (location, error) {
	home := c.hash(labels)
	var loc location

	s, err := c.streams.Get(txn, tenant, home)
	switch {
	case err == nil:
		if s.Labels == labels {
			return location{id: home, stream: s}, nil
		}
	case errors.Is(err, store.ErrNotFound):
		loc = location{id: home, free: true}
	default:
		return location{}, err
	}

	displaced, err := c.streams.Displaced(txn, tenant)
	if err != nil {
		return location{}, err
	}
	if displaced == 0 && (loc.free || !needFree) {
		return loc, nil
	}

	for i := 1; i < maxSlots; i++ {
		if displaced == 0 && loc.free {
			// nothing is away from home, so the stream is not registered and only the
			// first free slot was left to find
			break
		}
		id := slotID(home, i)
		s, err := c.streams.Get(txn, tenant, id)
		switch {
		case err == nil:
			if s.Labels == labels {
				return location{id: id, stream: s}, nil
			}
		case errors.Is(err, store.ErrNotFound):
			if !loc.free {
				loc = location{id: id, free: true}
			}
		default:
			return location{}, err
		}
	}
	return loc, nil
}

// partitionsMismatch is the error for a request that assumes another number of partitions of a tenant than its limits give: the caller's
// limits differ from the core's. The context has the number the core expects.
func partitionsMismatch(tenant string, assumed, expected int) *mrpc.Error {
	return mrpc.NewErrorWithContext(mrpc.InvalidRequest,
		fmt.Sprintf("tenant %q has %d partitions, the request assumes %d", tenant, expected, assumed),
		map[string]string{"reason": ReasonPartitionsMismatch, "partitions": strconv.Itoa(expected)})
}

// wrongPartition is the error for a request that names a partition that a stream of it is not in.
func wrongPartition(tenant string, partition uint32, what string) *mrpc.Error {
	return mrpc.NewErrorWithContext(mrpc.InvalidRequest,
		fmt.Sprintf("%s of tenant %q is not in partition %d", what, tenant, partition),
		map[string]string{"reason": ReasonWrongPartition})
}

// checkPartitions checks the partition a request names, and the partition count it assumes (zero is one), against the tenant's limits. It
// returns the count the tenant has, or the error to answer with.
func (c *Core) checkPartitions(tenant string, partition, partitions uint32) (int, *mrpc.Error) {
	want := c.lim.Partitions(tenant)
	if assumed := int(max(partitions, 1)); assumed != want {
		return want, partitionsMismatch(tenant, assumed, want)
	}
	if int(partition) >= want {
		return want, wrongPartition(tenant, partition, "the partition")
	}
	return want, nil
}

// LookupStreams finds streams by their exact labels and changes nothing. Every stream gets
// a status: exists (with its ID), unknown or invalid (the label string does not parse).
// Only an existing stream has an ID.
//
// A stream that is stored but inactive is reported as unknown, not as existing. A lookup is
// read-only (a follower may serve it), so it can neither check the tenant's limit nor
// reactivate the stream, and an "exists" would let the caller use the ID of a stream that
// does not count against the limit and whose last_seen does not move. "Unknown" sends the
// caller to ResolveStreams, the one call that enforces the limit and brings the stream back
// (with the same ID) if the tenant has room. The ID is derived as for any stream; only the
// status of an inactive one differs.
func (c *Core) LookupStreams(req *coreapis.LookupStreamsRequest, log *slog.Logger) (*coreapis.LookupStreamsResponse, error) {
	p := req.Payload
	partitions, appErr := c.checkPartitions(p.Tenant, p.Partition, p.Partitions)
	if appErr != nil {
		return &coreapis.LookupStreamsResponse{ApplicationError: appErr}, nil
	}

	txn := c.badgerStore.View()
	defer txn.Discard()

	results := make([]*corepb.StreamRegResult, len(p.Streams))
	for i, s := range p.Streams {
		result := &corepb.StreamRegResult{}
		results[i] = result

		if _, err := ids.ParseCanonical(s.GetLabels()); err != nil {
			result.Status = corepb.StreamStatus_STREAM_STATUS_INVALID
			continue
		}
		if sharding.PartitionOf(ids.StreamID(c.hash(s.Labels)), partitions) != p.Partition {
			return &coreapis.LookupStreamsResponse{ApplicationError: wrongPartition(p.Tenant, p.Partition, "the stream "+s.Labels)}, nil
		}
		loc, err := c.locate(txn, p.Tenant, s.Labels, false)
		if err != nil {
			return nil, err
		}
		if loc.stream == nil || loc.stream.Inactive {
			result.Status = corepb.StreamStatus_STREAM_STATUS_UNKNOWN
			continue
		}
		result.Id = loc.id
		result.Status = corepb.StreamStatus_STREAM_STATUS_EXISTS
	}

	return &coreapis.LookupStreamsResponse{
		Payload: &corepb.LookupStreamsResponse{Results: results},
	}, nil
}

// atLimit reports whether a partition of a tenant has used up its share of the tenant's limit of active
// streams (a tenant with a limit of 0 has no limit).
func (c *Core) atLimit(txn *store.Txn, tenant string, partition uint32) (bool, error) {
	quota := c.lim.Quota(tenant)
	if quota <= 0 {
		return false, nil
	}
	count, err := c.streams.Count(txn, tenant, partition)
	if err != nil {
		return false, err
	}
	return count >= quota, nil
}

// ResolveStreams gives every stream an ID, in request order. A stream that is active is
// marked as seen now (last_seen only moves forward) and returned as exists. A stream that
// is stored but inactive is brought back: if the tenant's limit of active streams has room
// it becomes active again, is marked as seen now and returned as exists with the ID it
// always had; if the limit is used up the result is limit, with no ID, and the stream is
// left as it was (still inactive, last_seen not moved). A stream that is not stored is
// created, as an active stream, if the limit allows it. The statuses are created, exists,
// limit (the tenant's active streams are at the limit), collision (every slot of the chain
// is held by another label set) and invalid (the label string does not parse). Only
// created and exists streams have an ID. A stream that is not stored is checked against the limit first and against
// the collision after, so a tenant at its limit hears limit whatever the state of the
// chain. The same labels twice in one request resolve to the same stream, and the second
// sees what the first did: the first creates (or reactivates) it and the second finds it,
// or, if the first was refused, is refused again.
func (c *Core) ResolveStreams(req *coreapis.ResolveStreamsRequest, log *slog.Logger) (*coreapis.ResolveStreamsResponse, error) {
	p := req.Payload
	partitions, appErr := c.checkPartitions(p.Tenant, p.Partition, p.Partitions)
	if appErr != nil {
		return &coreapis.ResolveStreamsResponse{ApplicationError: appErr}, nil
	}

	txn := c.badgerStore.Update(req.Index)
	defer txn.Discard()

	results := make([]*corepb.StreamRegResult, len(p.Streams))
	for i, s := range p.Streams {
		result := &corepb.StreamRegResult{}
		results[i] = result

		// Reject a bad label string now: it would only fail later, at flush.
		parsed, err := ids.ParseCanonical(s.GetLabels())
		if err != nil || (p.Derived && !hasLabel(parsed, ids.StreamShardLabel)) {
			result.Status = corepb.StreamStatus_STREAM_STATUS_INVALID
			continue
		}
		if sharding.PartitionOf(ids.StreamID(c.hash(s.Labels)), partitions) != p.Partition {
			return &coreapis.ResolveStreamsResponse{ApplicationError: wrongPartition(p.Tenant, p.Partition, "the stream "+s.Labels)}, nil
		}

		loc, err := c.locate(txn, p.Tenant, s.Labels, true)
		if err != nil {
			return nil, err
		}

		if loc.stream != nil {
			seen := max(loc.stream.LastSeen, req.Now)
			if p.Derived {
				// a shard of a hot stream is not counted, so it is neither refused nor reactivated: it is found, and it is seen
				if err := c.streams.SetLastSeen(txn, p.Tenant, loc.id, loc.stream, seen); err != nil {
					return nil, err
				}
			} else if loc.stream.Inactive {
				full, err := c.atLimit(txn, p.Tenant, p.Partition)
				if err != nil {
					return nil, err
				}
				if full {
					result.Status = corepb.StreamStatus_STREAM_STATUS_LIMIT
					continue
				}
				if err := c.streams.Reactivate(txn, p.Tenant, loc.id, loc.stream, seen, p.Partition); err != nil {
					return nil, err
				}
			} else if err := c.streams.SetLastSeen(txn, p.Tenant, loc.id, loc.stream, seen); err != nil {
				return nil, err
			}
			result.Id = loc.id
			result.Status = corepb.StreamStatus_STREAM_STATUS_EXISTS
			continue
		}

		if !p.Derived {
			full, err := c.atLimit(txn, p.Tenant, p.Partition)
			if err != nil {
				return nil, err
			}
			if full {
				result.Status = corepb.StreamStatus_STREAM_STATUS_LIMIT
				continue
			}
		}
		if !loc.free {
			result.Status = corepb.StreamStatus_STREAM_STATUS_COLLISION
			continue
		}

		err = c.streams.Insert(txn, p.Tenant, loc.id, &corepb.Stream{
			Labels:    s.Labels,
			CreatedAt: req.Now,
			LastSeen:  req.Now,
			Partition: p.Partition,
			Inactive:  p.Derived, // stored, with its ID and labels, but never counted
		})
		if err != nil {
			return nil, err
		}
		result.Id = loc.id
		result.Status = corepb.StreamStatus_STREAM_STATUS_CREATED
	}

	if err := txn.Commit(); err != nil {
		return nil, err
	}

	return &coreapis.ResolveStreamsResponse{
		Payload: &corepb.ResolveStreamsResponse{Results: results},
	}, nil
}

// GetStreams resolves stream references to label strings. The result has one entry per
// reference, and the entry of an unknown reference is empty. It resolves every stored stream, active or inactive: the flush needs the
// labels of streams that went idle.
func (c *Core) GetStreams(req *coreapis.GetStreamsRequest, log *slog.Logger) (*coreapis.GetStreamsResponse, error) {
	p := req.Payload
	partitions, appErr := c.checkPartitions(p.Tenant, p.Partition, p.Partitions)
	if appErr != nil {
		return &coreapis.GetStreamsResponse{ApplicationError: appErr}, nil
	}

	txn := c.badgerStore.View()
	defer txn.Discard()

	labels := make([]string, len(p.Streams))
	for i, ref := range p.Streams {
		if sharding.PartitionOf(ids.StreamID(ref.GetId()), partitions) != p.Partition {
			return &coreapis.GetStreamsResponse{ApplicationError: wrongPartition(p.Tenant, p.Partition, fmt.Sprintf("the stream %d", ref.GetId()))}, nil
		}
		stream, err := c.streams.Get(txn, p.Tenant, ref.GetId())
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				continue
			}
			return nil, err
		}
		labels[i] = stream.Labels
	}

	return &coreapis.GetStreamsResponse{
		Payload: &corepb.GetStreamsResponse{Labels: labels},
	}, nil
}

// TouchStreams moves the last_seen of the listed streams forward, to the time the
// reporter saw them but never past the core's own clock (req.Now), so a reporter whose
// clock runs ahead cannot make a stream immortal. It never moves last_seen back and never
// creates a stream. The response has one entry per stream: true if the stream is
// registered and the reporter may keep it, false if it is unknown (evicted, never
// created, or in a partition this shard does not hold) or it is inactive and its partition has no room
// to reactivate it, so the reporter must forget it.
//
// A touch of an inactive stream reactivates it, like ResolveStreams does, if its partition's share of the
// tenant's limit of active streams has room (known is true). If the limit is used up the stream is
// left as it was, still inactive and with its last_seen, and known is false: the
// reporter forgets the stream and its next push goes through ResolveStreams, which answers
// limit.
func (c *Core) TouchStreams(req *coreapis.TouchStreamsRequest, log *slog.Logger) (*coreapis.TouchStreamsResponse, error) {
	p := req.Payload

	txn := c.badgerStore.Update(req.Index)
	defer txn.Discard()

	known := make([]bool, len(p.Streams))
	for i, ts := range p.Streams {
		stream, err := c.streams.Get(txn, ts.GetTenant(), ts.GetId())
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				continue
			}
			return nil, err
		}
		seen := max(stream.LastSeen, min(ts.GetLastSeen(), req.Now))
		if stream.Inactive {
			// it comes back to the partition it is in by the tenant's limit now
			partition := sharding.PartitionOf(ids.StreamID(ts.GetId()), c.lim.Partitions(ts.GetTenant()))
			full, err := c.atLimit(txn, ts.GetTenant(), partition)
			if err != nil {
				return nil, err
			}
			if full {
				continue
			}
			if err := c.streams.Reactivate(txn, ts.GetTenant(), ts.GetId(), stream, seen, partition); err != nil {
				return nil, err
			}
			known[i] = true
			continue
		}
		known[i] = true
		if err := c.streams.SetLastSeen(txn, ts.GetTenant(), ts.GetId(), stream, seen); err != nil {
			return nil, err
		}
	}

	if err := txn.Commit(); err != nil {
		return nil, err
	}

	return &coreapis.TouchStreamsResponse{
		Payload: &corepb.TouchStreamsResponse{Known: known},
	}, nil
}

// EvictStreams does the two time-driven jobs of the core in one transaction, the eviction
// first and the demotion second, each for at most limit streams (0 means corepb.MaxEvictLimit, and so does a limit above it).
//
// The eviction deletes the stored streams, active or inactive, whose last_seen is older than
// evict_after_nanos before req.Now (a stream seen exactly evict_after ago stays), the oldest
// first, and forgets their IDs and labels. Deleting an active stream lowers its tenant's
// count of active streams, deleting an inactive one does not. It reads the last_seen index
// from the old end, so it never scans the streams that stay.
//
// The demotion, only if active_after_nanos is positive (zero means no demotion), makes the
// active streams whose last_seen is older than active_after_nanos before req.Now (a stream
// seen exactly active_after ago stays active) inactive, the oldest first. A demoted stream
// stays stored with its ID, labels and last_seen, and its tenant's count of active streams
// goes down by one. It reads the active-seen index, so it never scans the inactive streams,
// and only the demoted streams' rows.
//
// A stream old enough to be evicted is evicted, never demoted first: the demotion looks
// only at the streams that the eviction does not want, that is, those not older than
// evict_after. So it cannot take a stream the eviction deleted a moment ago, and it leaves
// the streams that the eviction's limit left for the next call, which will evict them.
// more is set if either job stopped at the limit with eligible streams left, and demoted is
// the number of streams the demotion handled.
func (c *Core) EvictStreams(req *coreapis.EvictStreamsRequest, log *slog.Logger) (*coreapis.EvictStreamsResponse, error) {
	p := req.Payload
	limit := int(p.Limit)
	if limit <= 0 || limit > corepb.MaxEvictLimit {
		limit = defaultEvictLimit
	}
	evictCutoff := subSaturated(req.Now, p.EvictAfterNanos)

	txn := c.badgerStore.Update(req.Index)
	defer txn.Discard()

	// Both jobs collect first and change the tables after: a table is never modified under
	// its own iterator.
	type streamRef struct {
		tenant string
		id     uint64
	}

	// Job 1: eviction.
	var victims []streamRef
	more := false
	err := c.streams.EachOldest(txn, func(lastSeen int64, tenant string, id uint64) (bool, error) {
		if lastSeen >= evictCutoff {
			return false, nil
		}
		if len(victims) == limit {
			more = true
			return false, nil
		}
		victims = append(victims, streamRef{tenant, id})
		return true, nil
	})
	if err != nil {
		return nil, err
	}

	for _, v := range victims {
		stream, err := c.streams.Get(txn, v.tenant, v.id)
		if err != nil {
			return nil, err // an index entry without a stream is corruption
		}
		if err := c.streams.Delete(txn, v.tenant, v.id, stream); err != nil {
			return nil, err
		}
	}

	// Job 2: demotion. It starts at the evict cutoff, so it sees none of the streams just
	// deleted, nor any that the limit kept from being deleted: those are evicted next.
	var demotions []streamRef
	if p.ActiveAfterNanos > 0 {
		activeCutoff := subSaturated(req.Now, p.ActiveAfterNanos)
		err := c.streams.EachActiveFrom(txn, evictCutoff, func(lastSeen int64, tenant string, id uint64) (bool, error) {
			if lastSeen >= activeCutoff {
				return false, nil
			}
			if len(demotions) == limit {
				more = true
				return false, nil
			}
			demotions = append(demotions, streamRef{tenant, id})
			return true, nil
		})
		if err != nil {
			return nil, err
		}

		for _, d := range demotions {
			stream, err := c.streams.Get(txn, d.tenant, d.id)
			if err != nil {
				return nil, err // an index entry without a stream is corruption
			}
			if err := c.streams.Demote(txn, d.tenant, d.id, stream); err != nil {
				return nil, err
			}
		}
	}

	if err := txn.Commit(); err != nil {
		return nil, err
	}

	return &coreapis.EvictStreamsResponse{
		Payload: &corepb.EvictStreamsResponse{Evicted: int32(len(victims)), More: more, Demoted: int32(len(demotions))},
	}, nil
}

// subSaturated is a - b, limited to the range of int64.
func subSaturated(a, b int64) int64 {
	if b > 0 && a < math.MinInt64+b {
		return math.MinInt64
	}
	return a - b
}

// hasLabel reports whether a parsed label set has a label.
func hasLabel(ls []ids.Label, name string) bool {
	for _, l := range ls {
		if l.Name == name {
			return true
		}
	}
	return false
}
