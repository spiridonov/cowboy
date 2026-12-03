package idservice

import (
	"encoding/binary"
	"fmt"

	"github.com/evrblk/monstera/utils"
)

// Key layouts shared by the tables of this core.
//
// A tenant is a free-form string, so it is always written with a 4-byte length in front.
// That keeps every key built from it unambiguous and prefix-free: a key of one tenant
// is never a prefix of a key of another, which is what makes the decoding of the
// indexes safe.

// tenantKey is the length-prefixed tenant: <4-byte length><tenant>.
func tenantKey(tenant string) []byte {
	return utils.ConcatBytes(uint32(len(tenant)), tenant)
}

// splitTenantKey is the inverse of tenantKey; it returns the tenant and the rest of b.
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

// partitionKey is the key of a counter of a partition of a tenant: <length-prefixed tenant><4-byte partition>.
func partitionKey(tenant string, partition uint32) []byte {
	return utils.ConcatBytes(tenantKey(tenant), partition)
}

// streamKey is the primary key of a stream: <length-prefixed tenant><8-byte id>.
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

// signFlip maps an int64 to a uint64 that sorts like the int64 does, byte by byte.
func signFlip(v int64) uint64 { return uint64(v) ^ (1 << 63) }

// unflip is the inverse of signFlip.
func unflip(u uint64) int64 { return int64(u ^ (1 << 63)) }

// lastSeenKey is the key of a stream in the last_seen index:
// <last_seen, sign-flipped><length-prefixed tenant><8-byte id>. The index lists the
// streams oldest first, ties broken by tenant and then by ID, so the order is a function
// of the rows alone.
func lastSeenKey(lastSeen int64, tenant string, id uint64) []byte {
	return utils.ConcatBytes(signFlip(lastSeen), tenantKey(tenant), id)
}

// splitLastSeenKey is the inverse of lastSeenKey.
func splitLastSeenKey(key []byte) (lastSeen int64, tenant string, id uint64, err error) {
	if len(key) < 8 {
		return 0, "", 0, fmt.Errorf("last_seen key has %d bytes, want at least 8", len(key))
	}
	tenant, id, err = splitStreamKey(key[8:])
	if err != nil {
		return 0, "", 0, err
	}
	return unflip(binary.BigEndian.Uint64(key)), tenant, id, nil
}
