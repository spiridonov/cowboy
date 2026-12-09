// Package indexer is the Indexer application core. Its unit of work is a (tenant,
// window, bucket). A unit knows streams by their IdService ID, gives each a dense
// ordinal that only the unit uses (roaring postings need it), keeps label postings as
// roaring bitmaps, and lists the chunks of its streams: a chunk holds the lines of one
// stream and is one object in the object store, whose key is derived from the chunk's
// identity (tenant, stream ID, from, through, checksum), so a chunk reference carries no
// path. Everything the core takes in or returns refers to streams by ID; the ordinals
// never leave it. The core allocates and validates no identities: the IdService
// guarantees that one ID is one stream.
//
// The core is persistent: its state lives in the rows of a Badger store, in tables of
// honey, under a replica-unique prefix. It follows Monstera's rules: it is deterministic
// (no clocks, no randomness, ordered scans only), has no side effects, and reports domain
// errors in the response.
package indexer

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/evrblk/yellowstone-common/honey"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/internal/boundedrestore"
)

// Core implements the per-shard Indexer state machine on top of a Badger store. It owns
// the units, their streams with the ordinals, ID index and label postings, and the
// chunks registered in them.
type Core struct {
	badgerStore *honey.AppliedStore

	replicaPrefix   []byte
	shardLowerBound cluster.ShardKey
	shardUpperBound cluster.ShardKey

	units   *unitsTable
	streams *streamsTable
	chunks  *chunksTable
}

var _ coreapis.CowboyIndexerCoreApi = &Core{}

// NewCore constructs a Core bound to a single shard of the Indexer keyspace.
// replicaPrefix is a replica-unique prefix (a node-local prefix assigned by
// honey.ReplicaPrefixRegistry) nested under every table id; the lower/upper bounds
// delimit the shard's key range: they decide which requests the core accepts and drive
// the bounds-filtered portable Restore.
func NewCore(badgerStore *store.BadgerStore, replicaPrefix []byte, shardLowerBound cluster.ShardKey, shardUpperBound cluster.ShardKey) *Core {
	units := newUnitsTable(replicaPrefix)
	streams := newStreamsTable(replicaPrefix, units)
	return &Core{
		badgerStore: honey.NewAppliedStore(badgerStore, replicaPrefix),

		replicaPrefix:   replicaPrefix,
		shardLowerBound: shardLowerBound,
		shardUpperBound: shardUpperBound,

		units:   units,
		streams: streams,
		chunks:  newChunksTable(replicaPrefix, units, streams),
	}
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

// snapshotSections lists the primary tables of the core. The order matters: the streams
// of a unit are kept by a restore only if the unit itself was restored (and is owned),
// and its chunks only if the streams they belong to were restored too, so the units come
// first and the streams second. The names are part of the snapshot stream compatibility
// contract.
func (c *Core) snapshotSections() []honey.Section {
	return []honey.Section{
		{Name: "Units", Table: c.units},
		{Name: "Streams", Table: c.streams},
		{Name: "Chunks", Table: c.chunks},
	}
}

// Snapshot returns a consistent, portable snapshot of this core's primary entities (a
// pinned view; Write streams from it concurrently with subsequent updates). Postings and
// indexes are not part of it.
func (c *Core) Snapshot() monstera.ApplicationCoreSnapshot {
	return honey.NewSnapshot(c.badgerStore.Store(), "CowboyIndexer", c.snapshotSections())
}

// Restore replaces this core's state with the union of the entities from the given
// streams that belong to this core's shard bounds, inserting them through the tables' own
// write paths (which rebuild the ID index, the postings and all other derived rows
// under this core's prefix). A unit is owned iff its shard key is within the bounds.
//
// The entities are inserted in transactions that fit the store, however much each of them takes (boundedrestore).
func (c *Core) Restore(readers ...io.ReadCloser) error {
	sections, restorer := boundedrestore.Wrap(c.badgerStore.Store(), c.snapshotSections())
	if err := honey.RestoreSnapshot(c.badgerStore.Store(), sections,
		honey.ShardRange{Lower: c.shardLowerBound, Upper: c.shardUpperBound}, readers...); err != nil {
		return err
	}
	return restorer.Flush()
}

// checkUnit validates the unit of a request: it must be present and its shard key must
// belong to this shard. It returns the application error to respond with, if any.
func (c *Core) checkUnit(unit *corepb.UnitRef) *mrpc.Error {
	if unit == nil {
		return mrpc.NewError(mrpc.InvalidRequest, "unit is required")
	}
	if key := cluster.ShardKey(unit.Key); key < c.shardLowerBound || key > c.shardUpperBound {
		return mrpc.NewErrorWithContext(mrpc.InvalidRequest, "unit key is outside this shard",
			map[string]string{"reason": "range_mismatch"})
	}
	return nil
}

// AddStreams makes the unit know streams, creating the unit on first use. It is
// idempotent: a stream whose ID the unit already has is left as it is, with its ordinal,
// labels and postings, whatever labels the request carries for it (one ID is one stream
// by the IdService's contract, so this is not a collision). Streams the unit lacks get
// the next ordinals, which are dense, start at 1 in a unit, and follow the request order;
// an ID that is repeated in the request counts once, at its first place. The response
// says how many streams were new. The whole request is validated before anything is
// written, so a failed request leaves no partial state: InvalidRequest if the labels of
// any stream do not parse.
func (c *Core) AddStreams(req *coreapis.AddStreamsRequest, log *slog.Logger) (*coreapis.AddStreamsResponse, error) {
	p := req.Payload
	if appErr := c.checkUnit(p.GetUnit()); appErr != nil {
		return &coreapis.AddStreamsResponse{ApplicationError: appErr}, nil
	}
	parsed, appErr := parseStreamDefs(p.Streams)
	if appErr != nil {
		return &coreapis.AddStreamsResponse{ApplicationError: appErr}, nil
	}

	txn := c.badgerStore.Update(req.Index)
	defer txn.Discard()

	added, err := c.addStreams(txn, p.Unit, p.Streams, parsed, corepb.NewBudget())
	if errors.Is(err, errTooBig) {
		return &coreapis.AddStreamsResponse{ApplicationError: tooBig()}, nil
	}
	if err != nil {
		return nil, err
	}
	if err := txn.Commit(); err != nil {
		return nil, err
	}

	return &coreapis.AddStreamsResponse{
		Payload: &corepb.AddStreamsResponse{Added: int32(added)},
	}, nil
}

// parseStreamDefs parses the labels of the streams of a request first, so that a bad stream leaves no partial state.
func parseStreamDefs(streams []*corepb.StreamDef) ([][]ids.Label, *mrpc.Error) {
	parsed := make([][]ids.Label, len(streams))
	for i, s := range streams {
		labels, err := ids.ParseCanonical(s.GetLabels())
		if err != nil {
			return nil, mrpc.NewError(mrpc.InvalidRequest, fmt.Sprintf("stream %d: %v", i, err))
		}
		parsed[i] = labels
	}
	return parsed, nil
}

// tooBig is the application error of an update whose request, applied to the state it meets, would write more than the budget of an update
// (corepb.UpdateBudgetEntries and UpdateBudgetBytes: an update is one transaction of the store, and the bitmaps of the postings that a new stream
// is added to are as large as the unit makes them). Nothing was changed; the caller sends the request in two parts.
func tooBig() *mrpc.Error {
	return mrpc.NewErrorWithContext(mrpc.InvalidRequest, "the update would write more than a transaction of the store takes: send it in two parts",
		map[string]string{"reason": corepb.ReasonTooBig})
}

// addStreams makes the unit know the streams, in txn, creating the unit on first use, and says how many were new (AddStreams). The labels are
// parsed. It charges what it writes to the budget, and returns errTooBig, having written nothing of its own, if that does not fit.
func (c *Core) addStreams(txn *store.Txn, ref *corepb.UnitRef, streams []*corepb.StreamDef, parsed [][]ids.Label, budget *corepb.Budget) (int, error) {
	unit := unitID(ref)
	meta, err := c.units.Get(txn, unit)
	created := false
	if err != nil {
		if !errors.Is(err, store.ErrNotFound) {
			return 0, err
		}
		meta = &corepb.UnitMeta{NextOrdinal: 1, Key: ref.Key}
		created = true
	}

	// Pick the streams the unit does not have and give them ordinals. Nothing is written in this loop.
	seen := make(map[uint64]struct{}, len(streams))
	var fresh []*newStream
	next := meta.NextOrdinal
	for i, s := range streams {
		id := s.GetId()
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		if !created {
			ordinal, err := c.streams.LookupID(txn, unit, id)
			if err != nil {
				return 0, err
			}
			if ordinal != 0 {
				continue
			}
		}
		fresh = append(fresh, &newStream{ordinal: next, id: id, labels: s.GetLabels(), parsed: parsed[i]})
		next++
	}

	if len(fresh) > 0 {
		// the streams first: they are charged before anything is written, the unit's row after them, which is small
		if !budget.Take(1, corepb.Write(len(c.units.table.TableId())+len(unit), 32)) {
			return 0, errTooBig
		}
		if err := c.streams.Add(txn, unit, fresh, budget); err != nil {
			return 0, err
		}
	} else if created && !budget.Take(1, corepb.Write(len(c.units.table.TableId())+len(unit), 32)) {
		return 0, errTooBig
	}
	if created || len(fresh) > 0 {
		meta.NextOrdinal = next
		if err := c.units.Set(txn, unit, meta); err != nil {
			return 0, err
		}
	}
	return len(fresh), nil
}

// KnownStreams says, for each ID in the request and in its order, whether the unit has
// the stream. An unknown unit has no streams.
func (c *Core) KnownStreams(req *coreapis.KnownStreamsRequest, log *slog.Logger) (*coreapis.KnownStreamsResponse, error) {
	p := req.Payload
	if appErr := c.checkUnit(p.GetUnit()); appErr != nil {
		return &coreapis.KnownStreamsResponse{ApplicationError: appErr}, nil
	}

	txn := c.badgerStore.View()
	defer txn.Discard()

	known := make([]bool, len(p.Ids))
	unit := unitID(p.Unit)
	if _, err := c.units.Get(txn, unit); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return &coreapis.KnownStreamsResponse{Payload: &corepb.KnownStreamsResponse{Known: known}}, nil
		}
		return nil, err
	}
	for i, id := range p.Ids {
		ordinal, err := c.streams.LookupID(txn, unit, id)
		if err != nil {
			return nil, err
		}
		known[i] = ordinal != 0
	}

	return &coreapis.KnownStreamsResponse{
		Payload: &corepb.KnownStreamsResponse{Known: known},
	}, nil
}

// defaultSelectLimit is the number of chunks a SelectChunks page holds when the request
// does not say.
const defaultSelectLimit = 10000

// unknownStream is the application error for a chunk of a stream the unit does not have
// (or for a unit that does not exist). id is the first unknown ID; it is left out of the
// context if the request lists no streams.
func unknownStream(id uint64, named bool) *mrpc.Error {
	context := map[string]string{"reason": "unknown_stream"}
	if named {
		context["id"] = strconv.FormatUint(id, 10)
	}
	return mrpc.NewErrorWithContext(mrpc.InvalidRequest, "chunk references a stream the unit does not know", context)
}

// AddChunks registers chunks of streams of the unit. A chunk is identified by its stream,
// its from and its checksum; a chunk the unit already has is left as it is and is not
// counted, and the same chunk twice in one request counts once. A chunk with the same
// stream and from but another checksum is another chunk. Every stream ID of the request
// must be known to the unit (see AddStreams), or the request is an InvalidRequest with
// reason unknown_stream that names the first unknown ID, and nothing is written. A unit
// that does not exist knows no streams, so the same error answers a request for it;
// AddChunks never creates a unit. A chunk whose through is before its from, or that has no
// entries or no bytes, is an InvalidRequest too (the wrapper checks that already; the core
// does not rely on it, because it must never store a row that its own restore refuses).
// That check comes first. The response says how many chunks were new.
func (c *Core) AddChunks(req *coreapis.AddChunksRequest, log *slog.Logger) (*coreapis.AddChunksResponse, error) {
	p := req.Payload
	if appErr := c.checkUnit(p.GetUnit()); appErr != nil {
		return &coreapis.AddChunksResponse{ApplicationError: appErr}, nil
	}
	if appErr := checkChunks(p.Streams); appErr != nil {
		return &coreapis.AddChunksResponse{ApplicationError: appErr}, nil
	}

	txn := c.badgerStore.Update(req.Index)
	defer txn.Discard()

	added, appErr, err := c.addChunks(txn, p.Unit, p.Streams, corepb.NewBudget())
	if errors.Is(err, errTooBig) {
		return &coreapis.AddChunksResponse{ApplicationError: tooBig()}, nil
	}
	if err != nil {
		return nil, err
	}
	if appErr != nil {
		return &coreapis.AddChunksResponse{ApplicationError: appErr}, nil
	}
	if err := txn.Commit(); err != nil {
		return nil, err
	}

	return &coreapis.AddChunksResponse{Payload: &corepb.AddChunksResponse{Added: added}}, nil
}

// checkChunks refuses a chunk whose through is before its from, or that has no entries or no bytes.
func checkChunks(streams []*corepb.StreamChunks) *mrpc.Error {
	for i, s := range streams {
		for _, chunk := range s.GetChunks() {
			if chunk == nil || chunk.From > chunk.Through || chunk.Entries <= 0 || chunk.Size <= 0 {
				return mrpc.NewError(mrpc.InvalidRequest, fmt.Sprintf("stream %d: bad chunk", i))
			}
		}
	}
	return nil
}

// addChunks registers the chunks of the streams in txn and says how many were new (AddChunks). A stream the unit does not know, or a unit
// that does not exist, is an application error, and nothing is to be committed. Each chunk is charged to the budget before it is written, and
// errTooBig is returned when one does not fit.
func (c *Core) addChunks(txn *store.Txn, ref *corepb.UnitRef, streams []*corepb.StreamChunks, budget *corepb.Budget) (int32, *mrpc.Error, error) {
	unit := unitID(ref)
	if _, err := c.units.Get(txn, unit); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			var first uint64
			if len(streams) > 0 {
				first = streams[0].GetId()
			}
			return 0, unknownStream(first, len(streams) > 0), nil
		}
		return 0, nil, err
	}

	// Translate the IDs to the unit's ordinals, which are what the stored chunks are keyed
	// by. Nothing is written until every stream is known.
	ordinals := make([]uint32, len(streams))
	for i, s := range streams {
		ordinal, err := c.streams.LookupID(txn, unit, s.GetId())
		if err != nil {
			return 0, nil, err
		}
		if ordinal == 0 {
			return 0, unknownStream(s.GetId(), true), nil
		}
		ordinals[i] = ordinal
	}

	// The transaction sees its own writes, so a chunk that comes twice in the request is
	// found the second time.
	added := int32(0)
	for i, s := range streams {
		for _, chunk := range s.GetChunks() {
			exists, err := c.chunks.Has(txn, unit, ordinals[i], chunk.From, chunk.Checksum)
			if err != nil {
				return 0, nil, err
			}
			if exists {
				continue
			}
			if !budget.Take(1, corepb.Write(len(c.chunks.table.TableId())+len(unit)+chunkKeySuffixSize, 24)) {
				return 0, nil, errTooBig
			}
			if err := c.chunks.Add(txn, unit, ordinals[i], chunk); err != nil {
				return 0, nil, err
			}
			added++
		}
	}
	return added, nil, nil
}

// AddUnits adds the streams and the chunks of many units of this shard in one update (AddStreams, then AddChunks, for each unit): what a
// flush of a few thousand runs registers is one commit, not one or two for each unit. It is applied whole or not at all: a unit that is not
// this shard's, a stream whose labels do not parse, a bad chunk, or a chunk of a stream that neither the unit nor its batch defines is an
// application error, and nothing is written. The response says how many streams and how many chunks were new.
func (c *Core) AddUnits(req *coreapis.AddUnitsRequest, log *slog.Logger) (*coreapis.AddUnitsResponse, error) {
	p := req.Payload
	fail := func(appErr *mrpc.Error) (*coreapis.AddUnitsResponse, error) {
		return &coreapis.AddUnitsResponse{ApplicationError: appErr}, nil
	}
	parsed := make([][][]ids.Label, len(p.Units))
	for i, u := range p.Units {
		if appErr := c.checkUnit(u.GetUnit()); appErr != nil {
			return fail(appErr)
		}
		var appErr *mrpc.Error
		if parsed[i], appErr = parseStreamDefs(u.Streams); appErr != nil {
			return fail(appErr)
		}
		if appErr := checkChunks(u.Chunks); appErr != nil {
			return fail(appErr)
		}
	}

	txn := c.badgerStore.Update(req.Index)
	defer txn.Discard()

	budget := corepb.NewBudget() // the whole request is one transaction
	var streamsAdded, chunksAdded int32
	for i, u := range p.Units {
		if len(u.Streams) > 0 {
			n, err := c.addStreams(txn, u.Unit, u.Streams, parsed[i], budget)
			if errors.Is(err, errTooBig) {
				return fail(tooBig())
			}
			if err != nil {
				return nil, err
			}
			streamsAdded += int32(n)
		}
		if len(u.Chunks) > 0 {
			n, appErr, err := c.addChunks(txn, u.Unit, u.Chunks, budget)
			if errors.Is(err, errTooBig) {
				return fail(tooBig())
			}
			if err != nil {
				return nil, err
			}
			if appErr != nil {
				return fail(appErr)
			}
			chunksAdded += n
		}
	}
	if err := txn.Commit(); err != nil {
		return nil, err
	}
	return &coreapis.AddUnitsResponse{Payload: &corepb.AddUnitsResponse{StreamsAdded: streamsAdded, ChunksAdded: chunksAdded}}, nil
}

// SelectChunks returns, for every stream of the unit that matches all matchers, the chunks
// that overlap [StartNs, EndNs] (closed on both ends: from <= EndNs and through >= StartNs),
// ordered by (from, checksum). A stream without an overlapping chunk is left out. Streams
// come in ascending ordinal order, the order in which the unit got to know them. Matchers
// have Prometheus semantics. An invalid regular expression or a malformed cursor is an
// InvalidRequest application error; an unknown unit has no chunks.
//
// The answer comes in pages. A page ends after the stream that brings it to Limit chunks
// (zero means defaultSelectLimit), so a page can hold more than Limit chunks, but the
// chunks of a stream are never split across pages. NextCursor is empty on the last page,
// that is, when no stream after the page has an overlapping chunk; otherwise it holds the
// ordinal of the first stream the next page starts with, as 4 big-endian bytes, and the
// request for the next page passes it back as Cursor with the same other fields.
func (c *Core) SelectChunks(req *coreapis.SelectChunksRequest, log *slog.Logger) (*coreapis.SelectChunksResponse, error) {
	p := req.Payload
	if appErr := c.checkUnit(p.GetUnit()); appErr != nil {
		return &coreapis.SelectChunksResponse{ApplicationError: appErr}, nil
	}

	matchers, err := compileMatchers(p.Matchers)
	if err != nil {
		return &coreapis.SelectChunksResponse{
			ApplicationError: mrpc.NewError(mrpc.InvalidRequest, err.Error()),
		}, nil
	}

	var firstOrdinal uint32
	if len(p.Cursor) > 0 {
		if len(p.Cursor) != 4 {
			return &coreapis.SelectChunksResponse{
				ApplicationError: mrpc.NewError(mrpc.InvalidRequest, "malformed cursor"),
			}, nil
		}
		firstOrdinal = utils.BytesToUint32(p.Cursor)
	}

	limit := int(p.Limit)
	if limit <= 0 {
		limit = defaultSelectLimit
	}

	txn := c.badgerStore.View()
	defer txn.Discard()

	unit := unitID(p.Unit)
	if _, err := c.units.Get(txn, unit); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return &coreapis.SelectChunksResponse{Payload: &corepb.SelectChunksResponse{}}, nil
		}
		return nil, err
	}

	matched, err := newUnitIndex(c.streams.postings, txn, unit).match(matchers)
	if err != nil {
		return nil, err
	}

	var selected []*corepb.SelectedStream
	var nextCursor []byte
	count := 0
	it := matched.Iterator()
	it.AdvanceIfNeeded(firstOrdinal)
	bounded := p.MinId != 0 || p.MaxId != 0
	for it.HasNext() {
		ordinal := it.Next()

		// the stream's row first when the request names a range of IDs (a shard of Loki's query frontend): a stream outside it is not looked
		// at for chunks
		var row *corepb.IndexedStream
		if bounded {
			var err error
			if row, err = c.streams.Get(txn, unit, ordinal); err != nil {
				return nil, fmt.Errorf("indexer: stream %d of a unit: %w", ordinal, err)
			}
			if row.Id < p.MinId || row.Id > p.MaxId {
				continue
			}
		}

		var chunks []*corepb.ChunkRef
		err := c.chunks.Each(txn, unit, ordinal, p.StartNs, p.EndNs, func(chunk *corepb.ChunkRef) (bool, error) {
			chunks = append(chunks, chunk)
			return true, nil
		})
		if err != nil {
			return nil, err
		}
		if len(chunks) == 0 {
			continue
		}

		if row == nil {
			var err error
			if row, err = c.streams.Get(txn, unit, ordinal); err != nil {
				return nil, fmt.Errorf("indexer: stream %d of a unit: %w", ordinal, err)
			}
		}
		selected = append(selected, &corepb.SelectedStream{Id: row.Id, Labels: row.Labels, Chunks: chunks})
		count += len(chunks)
		if count < limit {
			continue
		}

		// The page is full. There is a next page iff a later stream has a chunk in range;
		// the cursor names the first such stream, so that the next page does not have to
		// look at the ones in between again.
		for it.HasNext() {
			next := it.Next()
			found, err := c.chunks.Any(txn, unit, next, p.StartNs, p.EndNs)
			if err != nil {
				return nil, err
			}
			if found {
				nextCursor = utils.ConcatBytes(next)
				break
			}
		}
		break
	}

	return &coreapis.SelectChunksResponse{
		Payload: &corepb.SelectChunksResponse{Streams: selected, NextCursor: nextCursor},
	}, nil
}
