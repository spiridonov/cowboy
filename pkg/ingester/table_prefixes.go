package ingester

// Table prefixes for the Ingester core. Each is a one-byte id for one table, following
// this core's node-local replica prefix (assigned by honey.ReplicaPrefixRegistry) in
// every key: [replica prefix][table prefix][record]. They only need to be unique WITHIN
// this core: every Ingester core instance owns a distinct replica prefix, so rows of
// different cores never collide even when they reuse the same table prefix byte.
//
// Only the primary tables (slices, counters, reports, stream progress) are snapshot sections. Every other
// table here is a secondary index, rebuilt by the write path of its primary table when a
// snapshot is restored.
//
// 0x00, 0x01 and 0x03 were the stream registry, its per-tenant counts and the slice ID
// index of an earlier design. 0x04, 0x06, 0x07 and 0x08 were the pending index per
// (tenant, window) pair, the flush leases, the index of leases by pair and the flush
// records of the design before this one. 0x0b held the flushed marks, one row per slice
// number, before a mark had a kind and an id of its own. They are not reused, so a store
// that still holds rows of an earlier design cannot be mistaken for one of this design.
//
// Treat these as constants; never mutate the returned slices.
var (
	// tablePrefixSlices holds the slices (primary).
	tablePrefixSlices = []byte{0x02}
	// tablePrefixFinalized orders the finalized slices by (finalized_at, seq) (index).
	tablePrefixFinalized = []byte{0x05}
	// tablePrefixCounters holds the singleton row with the number of the next slice and the
	// clock (primary).
	tablePrefixCounters = []byte{0x09}
	// tablePrefixUnfinalized holds the sequence numbers of the slices that are not
	// finalized (index). ListSlices and FinalizeThrough walk it.
	tablePrefixUnfinalized = []byte{0x0a}
	// tablePrefixReports holds the marks owed to the StagingService, an adopted and a flushed
	// one for each slice, keyed by report id (primary). It is independent of the slices
	// table: a row outlives the slice it was made for, until the mark is acknowledged.
	tablePrefixReports = []byte{0x0c}
	// tablePrefixPaths maps an object path to the number of its slice, or of the purged
	// slice that has a mark still owed (index). It is what makes AdoptSlices idempotent by
	// path, and is rebuilt from the slices and the reports of slices that are gone.
	tablePrefixPaths = []byte{0x0d}
	// tablePrefixStreamProgress holds one row for each stream that has a run flushed beyond the
	// finalized prefix, keyed by (tenant, stream ID) (primary).
	tablePrefixStreamProgress = []byte{0x0e}
	// tablePrefixStreamProgressByThrough orders the progress rows by (through, tenant, stream ID)
	// (index). FinalizeThrough walks it to delete the rows the finalized prefix has reached.
	tablePrefixStreamProgressByThrough = []byte{0x0f}
)

// tablePrefixStreamShards holds the shard counts of the streams that are split (primary, a snapshot section).
var tablePrefixStreamShards = []byte{0x10}
