// Package limits holds the active-stream limits of the tenants and what follows from them: how many IdService partitions a tenant has and
// how many streams each admits (DESIGN.md 5.3, 6). The cores, the Distributors and the workers all compute these from the same limits, so
// a caller routes a request to the partition the core expects, and a core refuses a request that assumes another count.
package limits

import (
	"fmt"

	"github.com/spiridonov/cowboy/pkg/sharding"
)

// Limits are the limits of the tenants. A tenant of the default limit is one partition; a tenant with a limit of its own, larger than
// PartitionStreams, has more.
type Limits struct {
	// Default is the active-stream limit of a tenant that has none of its own; zero means unlimited.
	Default int
	// Tenants are the tenants that have a limit of their own; a limit of zero is unlimited. The map is only read.
	Tenants map[string]int
	// PartitionStreams is the active streams one partition is for; zero means sharding.DefaultPartitionStreams. Every process must use
	// the same, because the partition count of a tenant follows from it.
	PartitionStreams int
}

// Of is the active-stream limit of a tenant (zero is no limit).
func (l Limits) Of(tenant string) int {
	if n, ok := l.Tenants[tenant]; ok {
		return n
	}
	return l.Default
}

// Partitions is the number of partitions of a tenant.
func (l Limits) Partitions(tenant string) int {
	return sharding.Partitions(l.Of(tenant), l.PartitionStreams)
}

// Quota is the most active streams one partition of a tenant admits (zero: no limit).
func (l Limits) Quota(tenant string) int {
	return sharding.PartitionQuota(l.Of(tenant), l.Partitions(tenant))
}

// Validate refuses limits that mean nothing.
func (l Limits) Validate() error {
	if l.Default < 0 {
		return fmt.Errorf("limits: the default limit is %d, it must not be negative", l.Default)
	}
	if l.PartitionStreams < 0 {
		return fmt.Errorf("limits: %d active streams to a partition, it must not be negative", l.PartitionStreams)
	}
	for tenant, n := range l.Tenants {
		if tenant == "" {
			return fmt.Errorf("limits: a limit needs a tenant")
		}
		if n < 0 {
			return fmt.Errorf("limits: the limit of tenant %q is %d, it must not be negative", tenant, n)
		}
	}
	return nil
}
