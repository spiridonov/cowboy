package ingester

import (
	"encoding/binary"
	"fmt"

	"github.com/evrblk/monstera/utils"
)

// Key layouts shared by the tables of this core.
//
// Slices are keyed by their number, which the core gave them, and reports by their id, both
// as 8 big-endian bytes, so a scan of a table is a scan in order and every key has the same
// length. The path index is keyed by the bare string (an object path). It holds one kind of
// key and nothing is ever appended to it, so the key is unambiguous without a length prefix.
//
// A tenant is a free-form string, so a key that holds one (the tables of the stream progress) writes it
// with a 4-byte length in front. That keeps every key built from it unambiguous: the tenants "a" and
// "ab" cannot run into the stream ID after them, and the rows of one tenant are contiguous, ordered by
// the length of the tenant first and by the tenant after it. A number in a key is 8 big-endian bytes,
// so the order of the keys is the numeric order.

// maxSeq is the highest slice number. The report ids are 2 * the number and 2 * the number + 1,
// and must not wrap around.
const maxSeq = uint64(1)<<63 - 1

// seqKey is the key of a slice, in the slices table.
func seqKey(seq uint64) []byte { return utils.Uint64ToBytes(seq) }

// reportKey is the key of a report, in the reports table.
func reportKey(id uint64) []byte { return utils.Uint64ToBytes(id) }

// pathKey is the key of an object path in the path index.
func pathKey(path string) []byte { return []byte(path) }

// adoptedReportID is the id of the adopted mark of the slice with this number.
func adoptedReportID(seq uint64) uint64 { return 2 * seq }

// flushedReportID is the id of the flushed mark of the slice with this number.
func flushedReportID(seq uint64) uint64 { return 2*seq + 1 }

// reportSeq is the number of the slice a report is for.
func reportSeq(id uint64) uint64 { return id / 2 }

// signFlip maps an int64 to a uint64 that sorts like the int64 does, byte by byte.
func signFlip(v int64) uint64 { return uint64(v) ^ (1 << 63) }

// unflip is the inverse of signFlip.
func unflip(u uint64) int64 { return int64(u ^ (1 << 63)) }

// tenantKey is the length-prefixed tenant: <4-byte length><tenant>.
func tenantKey(tenant string) []byte {
	return utils.ConcatBytes(uint32(len(tenant)), tenant)
}

// splitTenantKey is the inverse of tenantKey: it returns the tenant and the rest of b.
func splitTenantKey(b []byte) (tenant string, rest []byte, err error) {
	if len(b) < 4 {
		return "", nil, fmt.Errorf("key has %d bytes, want at least 4", len(b))
	}
	n := uint64(binary.BigEndian.Uint32(b))
	if uint64(len(b)-4) < n {
		return "", nil, fmt.Errorf("key has a %d-byte tenant but only %d bytes after the length", n, len(b)-4)
	}
	return string(b[4 : 4+n]), b[4+n:], nil
}

// streamKey is the key of a stream in the table of its progress: <length-prefixed tenant><8-byte id>.
func streamKey(tenant string, id uint64) []byte {
	return utils.ConcatBytes(tenantKey(tenant), id)
}

// splitStreamKey is the inverse of streamKey.
func splitStreamKey(key []byte) (tenant string, id uint64, err error) {
	tenant, rest, err := splitTenantKey(key)
	if err != nil {
		return "", 0, err
	}
	if len(rest) != 8 {
		return "", 0, fmt.Errorf("key has %d bytes after the tenant, want 8", len(rest))
	}
	return tenant, binary.BigEndian.Uint64(rest), nil
}

// throughKey is the key of a stream in the index of the progress rows by `through`:
// <through><length-prefixed tenant><8-byte id>. The index lists the rows in the order of `through`,
// ties broken by the tenant and then by the ID, so the order is a function of the rows alone.
func throughKey(through uint64, tenant string, id uint64) []byte {
	return utils.ConcatBytes(through, tenantKey(tenant), id)
}

// splitThroughKey is the inverse of throughKey.
func splitThroughKey(key []byte) (through uint64, tenant string, id uint64, err error) {
	if len(key) < 8 {
		return 0, "", 0, fmt.Errorf("key has %d bytes, want at least 8", len(key))
	}
	tenant, id, err = splitStreamKey(key[8:])
	if err != nil {
		return 0, "", 0, err
	}
	return binary.BigEndian.Uint64(key), tenant, id, nil
}
