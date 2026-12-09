package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"time"
)

// cmdLag measures how long a line takes to show up in a query after the gateway acknowledged it: it pushes one line, asks for it every 100 ms
// until it is there, and does that again. Recent reads have no read-your-writes guarantee (DESIGN.md, 2.3), so this is how far behind they are.
func cmdLag(args []string) int {
	fs := flag.NewFlagSet("lag", flag.ExitOnError)
	t := addTarget(fs, "lag")
	n := fs.Int("n", 20, "lines to try")
	maxWait := fs.Duration("max-wait", 2*time.Minute, "give up on a line after this")
	_ = fs.Parse(args)
	var seen, acks []time.Duration
	for i := 0; i < *n; i++ {
		ts := time.Now().UnixNano()
		line := fmt.Sprintf("lag %d %d", i, ts)
		code, msg, err := t.push([]pushStream{{Stream: map[string]string{"app": "lag", "instance": "i0"}, Values: [][]any{{strconv.FormatInt(ts, 10), line}}}})
		if err != nil || code != 204 {
			fmt.Println("push failed:", code, msg, err)
			return 1
		}
		acked := time.Now()
		acks = append(acks, acked.Sub(time.Unix(0, ts)))
		found := false
		for time.Since(acked) < *maxWait {
			rp, err := t.get("/loki/api/v1/query_range", url.Values{"query": {`{app="lag"} |= "` + line + `"`}, "start": {strconv.FormatInt(ts-1, 10)}, "end": {strconv.FormatInt(ts+1000, 10)}, "limit": {"5"}})
			if err == nil && rp.status == 200 {
				var a answer
				if json.Unmarshal(rp.body, &a) == nil && len(a.Data.Result) > 0 {
					found = true
					break
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		if !found {
			fmt.Printf("line %d was not visible %v after its push was acknowledged\n", i, *maxWait)
			seen = append(seen, *maxWait)
		} else {
			seen = append(seen, time.Since(acked))
		}
		time.Sleep(time.Duration(300+i*37%700) * time.Millisecond) // do not always push at the same moment of a sync tick
	}
	sort.Slice(seen, func(a, b int) bool { return seen[a] < seen[b] })
	sort.Slice(acks, func(a, b int) bool { return acks[a] < acks[b] })
	p := func(d []time.Duration, f float64) time.Duration {
		return d[min(len(d)-1, int(float64(len(d))*f))].Round(time.Millisecond)
	}
	fmt.Printf("push acknowledged after: p50 %v, max %v\n", p(acks, 0.5), p(acks, 1))
	fmt.Printf("visible to a query after the acknowledgement: min %v, p50 %v, p90 %v, max %v\n", p(seen, 0), p(seen, 0.5), p(seen, 0.9), p(seen, 1))
	return 0
}
