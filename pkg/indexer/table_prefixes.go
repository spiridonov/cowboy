package indexer

// Table prefixes for the Indexer core. Each is a one-byte id for one table, following
// this core's node-local replica prefix (assigned by honey.ReplicaPrefixRegistry) in
// every key: [replica prefix][table prefix][record]. They only need to be unique
// WITHIN this core: every Indexer core instance owns a distinct replica prefix, so rows
// of different cores never collide even when they reuse the same table prefix byte.
//
// 0x02, 0x07 and 0x08 were the objects of the previous design, their path index and their
// sequence counters. They are not reused, so a store that still holds rows of that design
// cannot be mistaken for one of this design.
//
// Treat these as constants; never mutate the returned slices.
var (
	// Primary tables (the sections of a snapshot).
	tablePrefixUnits   = []byte{0x00}
	tablePrefixStreams = []byte{0x01}
	tablePrefixChunks  = []byte{0x09}

	// Derived rows of the streams section: rebuilt from the streams on restore.
	tablePrefixStreamsIDIndex = []byte{0x03}
	tablePrefixPostingsAll    = []byte{0x04}
	tablePrefixPostingsNames  = []byte{0x05}
	tablePrefixPostingsValues = []byte{0x06}
)
