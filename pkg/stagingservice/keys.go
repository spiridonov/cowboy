package stagingservice

// Key layouts shared by the tables of this core.
//
// Objects, their marks and the deletable objects are keyed by the bare path of the staging
// object. Each table holds one kind of key and nothing is appended to it, so a key is
// unambiguous without a length prefix, and a scan of a table is a scan in order of path.
//
// The pending index is keyed by (block, path): one byte, the block of the key space (the top
// PendingBlockBits bits, see sharding.PendingBlock), then the bare path. A scan of it is a scan
// in order of block and then of path. A page token of ListPending is the key of the last row
// examined, in the same layout: its first byte is the block and the rest is the path.

// pathKey is the key of an object path in the tables keyed by path.
func pathKey(path string) []byte { return []byte(path) }

// afterPathKey is the lowest key above the path, to start a scan after it. The empty path is
// the start of the table.
func afterPathKey(path string) []byte {
	if path == "" {
		return nil
	}
	return append([]byte(path), 0)
}

// pendingKey is the key of the row of an object in a block of the pending index. It is also the
// page token of ListPending.
func pendingKey(block uint8, path string) []byte {
	key := make([]byte, 0, 1+len(path))
	key = append(key, block)
	return append(key, path...)
}
