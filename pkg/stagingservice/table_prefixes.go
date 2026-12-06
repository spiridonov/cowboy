package stagingservice

// Table prefixes for the StagingService core. Each is a one-byte id for one table, following
// this core's node-local replica prefix (assigned by honey.ReplicaPrefixRegistry) in every
// key: [replica prefix][table prefix][record]. They only need to be unique WITHIN this core:
// every core instance owns a distinct replica prefix, so rows of different cores never
// collide even when they reuse the same table prefix byte.
//
// Only the primary tables (objects, marks, deletable) are snapshot sections. The pending
// index and its heads are secondary, rebuilt by the write path of the marks table when a snapshot is
// restored.
//
// 0x00 to 0x05 are not in use and are not to be reused: the layout that numbered the objects
// kept rows under them, keyed by sequence number, and a store that still has such rows would
// read them as the rows of whatever table took the byte over.
//
// Treat these as constants; never mutate the returned slices.
var (
	// tablePrefixObjects holds the staged objects by path (primary).
	tablePrefixObjects = []byte{0x06}
	// tablePrefixMarks holds the marks of the live objects by path (primary).
	tablePrefixMarks = []byte{0x07}
	// tablePrefixDeletable holds the objects that are completely flushed and wait for the
	// collector, by path (primary).
	tablePrefixDeletable = []byte{0x08}
	// tablePrefixPending is the pending index: a row (block, path) for every block of the key
	// space in which an object has needed keys that are not adopted (index).
	tablePrefixPending = []byte{0x09}
	// tablePrefixPendingHeads holds, for each block, where the live rows of the pending index start (derived, with the index: see
	// pendingHead).
	tablePrefixPendingHeads = []byte{0x0a}
)
