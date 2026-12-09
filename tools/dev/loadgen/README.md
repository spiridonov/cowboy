# loadgen: the generator of the realistic load test

A k6 extension (`k6/x/cowboyload`) that makes push requests for Cowboy's gateway (Loki's native push, protobuf in snappy): log lines of the
kinds real services write, from thousands of tenants of every size, over many streams, thick and thin, whose labels change as pods are
replaced. It sends nothing: it returns a request body and k6 sends it, so k6's own metrics are the ones of the run. The script that uses
it is `../compose/load-realistic.js`; `../k8s/load.sh` runs it as an indexed Job (`LOAD=realistic`). The first load tests used xk6-loki
(`../compose/load.js`), whose lines are 150 B of repetitive access logs in a few thousand streams: it measures Cowboy's ceilings, and a cost
per GB/s that is too good for real traffic (README of `../k8s`, "What 1 GB/s of pushes takes").

It is a module of its own (`go.mod`), built into k6 next to xk6-loki by `../compose/build-k6.sh` and the k6 stage of `../compose/Dockerfile`.

```
go test ./...                                  # the shape of the traffic is checked, not only that it runs
go test -run xxx -bench Next ./...             # what a pod pays to make the requests: about 380 MB/s of lines a core
go run ./cmd/tenantlimits -streams 1000000     # --tenant-stream-limit pairs that give the big tenants IdService partitions
go build ./cmd/queryload                      # the read path's test: matrix, seed, verify, seam, lag, load (../compose/README.md, "Query load test")
```

## What it models, and where the numbers come from

The numbers are those of the largest production Loki cell of the day the test was made (Grafana Ops, one-day averages of
`loki_distributor_*` and `loki_ingester_*`): 1.89 GB/s, 3,702 tenants, 1.92M lines a second, 30k pushes a second, 2.4M streams in the
ingesters (counted once for each of the two zones that hold them), 350 new streams a second, chunks that compress 3.5x to 5x with snappy.

| | the cell | the generator |
|---|---|---|
| mean line | 770 B of lines, and 196 B of structured metadata | 790 B of lines, and 193 B of structured metadata on 85% of the streams' lines (`STRUCTURED=0`: none) |
| tenants and their bytes | the biggest has 20%, the top 10 have 74%, the top 100 have 98%, the other 3,600 have 2% | the same: a cumulative share that is linear in the logarithm of the rank between those points (`pool.go`) |
| tenants and their streams | the top 10 have 45%, the top 100 85% | the same; the tail has 15% of the streams and 2% of the bytes, so it is thin |
| push | 61 KB (with metadata), 63 lines, 30k a second | a tenant that sends more sends bigger pushes: 48 KiB at 20 MB/s, 1.5 KiB at the smallest, a lognormal size around that; 55 KiB and 74 lines on average |
| compression | 3.5x (chunks, snappy) | 3.2x snappy, 5.5x zstd, in blocks of one thick stream |
| streams | 1.2M per GB/s (counted per zone: 0.6M if once) | `TOTAL_STREAMS`, spread by the shares above; the rate of a tenant's streams is lognormal (`SIGMA`, 2: the busiest tenth has three quarters of the bytes) |
| new streams | 350 a second at 2.4M | a stream's pod is replaced after 0.5 to 1.5 times `LIFETIME` (two hours), each with its own phase |

What is **assumed**, not measured: the spread of the rates of the streams (a lognormal with sigma 2), the size of a tenant's push as a function
of its rate, how the streams are divided into apps, the families of lines and their shares (nine kinds: logfmt, JSON, nginx access, a
proxy sidecar's JSON access log, Kubernetes components, Java with stack traces, Python with tracebacks, the database's own log, and large
JSON payloads), and the vocabulary. None of the text is a real log line: the production logs of a cell hold other people's data and are not
copied into a test. What the families share with real logs is what compression and the stores see: a template with random fields, a stream
that repeats its own users, addresses, paths and messages (a set of them, drawn with a skew, derived from the stream's seed), a trace id that
the lines of one moment share, timestamps with microseconds, and a fresh random token now and then.

## The streams

A stream is `(tenant, g)`: its labels are a function of the tenant's seed, `g` and the time (a pod is replaced after its life, so `pod`
changes and the stream is a new one). Pod `p` of `P` makes the streams with `g mod P == p`, so the pods never push the same stream. The
labels are `app, cluster, container, job, namespace, pod, stream`, about 230 B. One stream in five is the `istio-proxy` container of its
app, with the proxy's lines. The streams a pod owns are cached once in the process and shared by its virtual users (`Open` makes one pool).

The **seeding pass** (`SEED_RATE`, `SEED_STREAMS`) makes every stream known to the cluster before the load starts, at a rate: one line per
stream, in requests of 200 streams of one tenant. A cluster that has run for a while knows its streams; one that is filled from empty
creates them, and what that costs is a result of its own (README of `../k8s`).

## What it does not model

OTLP, the limits and rate-limits of tenants (an empty `--tenant-stream-limit` is no limit), the daily rhythm of a cell,
bursts of one tenant, and queries. The lines are not a recording: a test that must be repeatable gets the same lines from the same `SEED`.
