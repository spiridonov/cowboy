// Command tenantlimits prints the --tenant-stream-limit pairs (and the TENANT_STREAM_LIMITS of config.yaml) that give the big tenants of the
// realistic load test the IdService partitions their streams need: the IdService gives a tenant the smallest power of two of partitions that
// holds its limit, a partition being PARTITION_STREAMS (100k) active streams, and a tenant with no limit of its own has one. A stream counts
// against its tenant's limit for --active-after (2 h) after it was last seen, and the load replaces the pod of every stream about every 2 h (LIFETIME),
// under new labels: a tenant has its streams and the ones they replaced in the last 2 h, about twice as many in the steady state, and a limit of 1.5
// times its streams (the default, enough for the first hour) refuses its pushes after that. -factor 3 is the limit for a run of hours.
//
//	go run ./cmd/tenantlimits -streams 2000000 -factor 3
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
	factor := flag.Float64("factor", 1.5, "the limit, in times the streams of the tenant")
	flag.Parse()
	ids, n, err := loadgen.TenantStreams(loadgen.Config{Streams: *streams, Tenants: *tenants})
	if err != nil {
		fmt.Println(err)
		return
	}
	var pairs []string
	for i := range ids {
		if n[i] > *over {
			pairs = append(pairs, fmt.Sprintf("%s=%d", ids[i], int(float64(n[i])**factor)))
		}
	}
	fmt.Println(strings.Join(pairs, ","))
}
