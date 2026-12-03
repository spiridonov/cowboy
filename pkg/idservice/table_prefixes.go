package idservice

// Table prefixes for the IdService core. Each is a one-byte id for one table, following
// this core's node-local replica prefix (assigned by honey.ReplicaPrefixRegistry) in
// every key: [replica prefix][table prefix][record]. They only need to be unique WITHIN
// this core: every IdService core instance owns a distinct replica prefix, so rows of
// different cores never collide even when they reuse the same table prefix byte.
//
// Only the streams table is a snapshot section. Every other table here is a secondary
// index, rebuilt by the write path of the streams table when a snapshot is restored.
//
// Treat these as constants; never mutate the returned slices.
var (
	// tablePrefixStreams holds the registered streams (primary).
	tablePrefixStreams = []byte{0x00}
	// tablePrefixStreamCounts holds the number of active streams per tenant (index). It is
	// what the tenant's limit is checked against.
	tablePrefixStreamCounts = []byte{0x01}
	// tablePrefixDisplaced holds the number of streams per tenant that live away from
	// their home slot (index).
	tablePrefixDisplaced = []byte{0x02}
	// tablePrefixLastSeen orders every stored stream by (last_seen, tenant, id) (index).
	tablePrefixLastSeen = []byte{0x03}
	// tablePrefixActiveSeen orders the active streams only by (last_seen, tenant, id), with
	// the same keys as the last_seen index (index).
	tablePrefixActiveSeen = []byte{0x04}
)
