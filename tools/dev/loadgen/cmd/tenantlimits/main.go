// Command tenantlimits prints the --tenant-stream-limit pairs (and the TENANT_STREAM_LIMITS of config.yaml) that give the big tenants of the
// realistic load test the IdService partitions their streams need: the IdService gives a tenant the smallest power of two of partitions that
// holds its limit, a partition being PARTITION_STREAMS (100k) active streams, and a tenant with no limit of its own has one. A limit of 1.5
// times the tenant's streams leaves room for the streams that are replaced.
//
//	go run ./cmd/tenantlimits -streams 2000000
package main

import (
	"flag"
	"fmt"
	"strings"

	"github.com/spiridonov/cowboy/tools/dev/loadgen"
)

func main() {
	streams := flag.Int("streams", 2_000_000, "active streams of all tenants")
	tenants := flag.Int("tenants", 3702, "tenants")
	over := flag.Int("over", 80_000, "tenants with more streams than this get a limit")
	flag.Parse()
	ids, n, err := loadgen.TenantStreams(loadgen.Config{Streams: *streams, Tenants: *tenants})
	if err != nil {
		fmt.Println(err)
		return
	}
	var pairs []string
	for i := range ids {
		if n[i] > *over {
			pairs = append(pairs, fmt.Sprintf("%s=%d", ids[i], n[i]*3/2))
		}
	}
	fmt.Println(strings.Join(pairs, ","))
}
