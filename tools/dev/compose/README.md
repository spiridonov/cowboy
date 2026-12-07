# Docker Compose cluster

A real Cowboy cluster on one machine, as separate processes that talk over gRPC and Raft instead of one process with stubs
(`run single-node`) or several nodes in one process (`debug-cluster`):

* three Monstera nodes, `node-1` to `node-3`, in zones `zone-a` to `zone-c`, each with a data volume of its own; every shard is
  replicated on all three (2 IdService, 2 StagingService, 4 Ingester and 2 Indexer shards by default);
* the HTTP gateway (Distributor, Querier and the collectors) on `localhost:3100`;
* one object store, a volume that the gateway and the nodes share (`--object-dir`; an S3 bucket works too, `--object-s3-bucket`, as in [../k8s](../k8s));
* two one-shot services: `config` makes the cluster config once, and `bootstrap` provisions the nodes with it.

## Run

You need Docker with Compose, and nothing else. The image builds `cowboy` and the Monstera admin CLI from the sources, inside Docker, for the
engine's own architecture. The first build downloads the dependencies (the module imports Loki, with a large tree of them) and takes a
minute or so; they stay in a BuildKit cache, so a later build compiles only what changed, in seconds.

```bash
cd tools/dev/compose
docker compose up -d --build
./smoke.sh                  # push, read back live, read back from chunks, wait for the collector
```

The cluster is ready when `gateway` is healthy (`docker compose ps`). Push and query as in the main README, on port 3100:

```bash
curl -s -H 'X-Scope-OrgID: demo' localhost:3100/loki/api/v1/push \
  -d '{"streams":[{"stream":{"app":"web"},"values":[["'$(date +%s)000000000'","hello"]]}]}'
curl -s -G -H 'X-Scope-OrgID: demo' localhost:3100/loki/api/v1/query_range --data-urlencode 'query={app="web"}'
```

`smoke.sh` takes `STREAMS`, `LINES` (at most 5000 together, the most one query returns), `URL` and `TENANT`. It passes with a node
stopped (`docker compose stop node-2`).

## Load test

The load generator is the one the Loki project uses for its own write and read tests: [k6](https://k6.io) with the
[xk6-loki](https://github.com/grafana/xk6-loki) extension, which generates log lines in seven formats (Apache, syslog, JSON, logfmt)
with `flog`, under label sets of a configurable cardinality, and pushes them to `/loki/api/v1/push`. It is not part of Loki's repository, so it
is built with `xk6` at pinned versions. It runs inside the compose network, from the `k6` service (its image is built from the Dockerfile, so
this too needs only Docker), or on the host, with a `bin/k6` that `build-k6.sh` builds (it needs Go; about a minute):

The same k6 also has `load-realistic.js`, for a load that looks like a production cell's (lines of nine kinds of services, thousands of tenants of every
size, many streams, thick and thin): it uses the extension in `../loadgen` and is meant for the cluster (`../k8s`, "The realistic load"), though
`k6 run load-realistic.js` with `TOTAL_STREAMS=20000 TENANTS=300 MBPS=5` pushes it to a single node. xk6-loki's lines are 150 B of repetitive access logs, which
is what makes its numbers the best case.

### What the cluster costs per GB/s: `bench.sh`

`./bench.sh` makes a cluster from nothing, pushes the realistic load (`load-realistic.js`, with structured metadata) at a rate for a few
minutes, and reports, over a window in the middle of the push, what the processes used per GB/s of what was received (lines and metadata, as
Loki's distributors count it): CPU of the nodes and the gateway, resident memory, the bytes the processes write, the writes the virtual
machine's disk completes (what a cloud volume would count as IOPS; it includes the object store, which is a directory here), what the local
store wrote (segments, MB/s) and how many Raft commits there were. Each run keeps its snapshots and 30 s CPU profiles of the three nodes and
the gateway in `.bench/<label>/`. It is the measure the work on the cost per GB/s goes by (DESIGN.md, 8):

```bash
./bench.sh                                            # 80 MB/s of lines and 96,000 streams, 4 minutes (the streams are 1.2M for each GB/s, a production cell's)
MBPS=60 TOTAL_STREAMS=72000 VUS=500 LABEL=mine ./bench.sh
COWBOY_IMAGE=cowboy:base K6_IMAGE=cowboy-k6:base STRUCTURED=0 ./bench.sh   # the images of an older tree, which has no structured metadata
```

Do not build or test in the middle of a run: the CPU of the machine is what it measures. The machine is one Docker VM (14 CPUs and 7.7 GB on the
laptop it was made on), so the rate it can take is limited by its disk, about 280 MB/s of writes, and by its memory, and the figures per GB/s are
those of a few hundred cores' worth of idle control loops spread over little traffic: they are the same for two builds, and that is what they are for.


What each change took, measured with it (60 MB/s of lines asked for, 72,000 streams, 90 s of flush age, cores for each GB/s of lines and metadata received; the first rows have four
shards of the Ingester, the last ones two, which is a rate for each shard nearer a cell's):

| change | received MB/s | cores / GB/s (nodes + gateway) | what it was |
|---|---|---|---|
| the tree before this work (no structured metadata, 22 MB/s: all the machine's disk takes) | 22.5 | 85 (75 + 10) | a file for each stream, a write for each slice of it: 16,000 writes a second of 12 KiB |
| segments, records of snappy made on the node, structured metadata | 66 | 40 (31 + 9) | a few writes a second; the lines are compressed again on every replica |
| the records made once by the Distributor, copied by the replicas | 67 | 30 (22 + 8) | no line is read, or compressed again, on a replica until a flush |
| a push read without a copy of its lines, labels found by the string a client sent | 69 | 23 (17 + 6) | a fifth of the gateway's CPU was the generated decoder and its allocations |
| leaders only merge, no HEAD for a chunk, no copy of a run that is in order, a flush every 5 s, a sync every 250 ms | 69 | 22 (16 + 5) | |
| two Ingester shards, one Indexer and one StagingService shard, not four, two, two | 70 | 20 (15 + 5) | fewer shards that are busier: less idle work for each GB/s |
| one Indexer commit for each shard of a flush, not for each tenant (`AddUnits`) | 73 | 18 (13 + 5) | the Indexer was 72% of the commits of the cluster |
| records kept as they came, a run read into one buffer, the Loki entry of a chunk reused | 72 | 17.0 (12 + 5) | |
| the same, 14.5 minutes (`SAMPLE=30`, `PROFILE=0`) | 68 | 17.5 (12 + 5) | no failure; the memory is flat |
| the gateway with `GOGC=400` (and a limit), the same load | 75 | 16 (12 + 5) | p99 of a push 410 ms; no failure |
| the same with a flush age of an hour (no chunk is built in the window: what receiving and keeping the records costs) | 75 | 11 (7 + 5) | `FLUSH_MAX_AGE=1h` |
| the same, two nodes stopped and started one after the other under the load | 56 | 12 (8 + 5) | 5 failed pushes of 269,000 |

```bash
./load.sh                                          # 40 push requests a second for a minute; no queries
VUS=64 RATE=200 APPS=1 PODS=1 DURATION=5m ./load.sh
IN_NETWORK=1 VUS=800 RATE=1600 INSTANCES=64 ./load.sh   # the same, with k6 as a container on the cluster's network
```

In the network, `load.sh` runs `docker compose --profile load run --rm --build k6`: the service is not started by `up`, it starts the cluster if
it is not up, waits for the gateway, takes the same settings from the environment and passes any other argument to k6, and its exit code is
k6's. The host's port forward is not in the way of the pushes then, which it is for a run on the host (below).

`load.js` pushes at a fixed `RATE` (an open model: requests start whether or not the last ones were answered, so a slow gateway shows
as latency and `dropped_iterations`, not as a lower rate). By default it only pushes; `READ_RATE=N` adds N queries a second for
`{app, format}` selectors over the last `RANGE` (see below for why they are off). The settings are at the top of `load.js`. The run ends with exit code 99 when the gateway refuses a push or a query (the log says why:
`push: 400 bad push body: ...`), and with 107 when it is not ready at the start. To read the result:

* `http_req_duration{scenario:write}` is the ack latency of a push. It is spread over 0 to 250 ms by design: a push waits for the
  Distributor's buffer, which is cut every `--distributor-flush-interval` (D33).
* `loki_client_lines` and `loki_client_uncompressed_bytes` are what was pushed. The gateway's `cowboy_push_lines_total`
  (`localhost:2120/metrics`) must equal the sum over the runs.
* `loki_*_processed_*` are zero: they come from the `stats` of a Loki query response, which the gateway does not send.

Things to know before you read the numbers:

* Reads are off (`READ_RATE=0`) because a query costs the gateway several times what a push does: it asks every Ingester shard for its
  recent lines, then the chunks, and merges them. A run with queries is no longer a measure of ingestion. To check the data, query
  after the run has ended (`smoke.sh` does, on a cluster nobody is loading).
* The pushes are in Loki's native format, protobuf in snappy, which is what promtail, Alloy and the canary send (`PROTOBUF=0` makes them
  JSON; xk6-loki sends 90% protobuf by default, `load.js` 100%). Measured on this cluster (k6 in the network, 1600 requests a second for
  30 s, about 2.4 GB of log lines, the cluster up for all four runs): JSON puts 2.9 GB on the wire and protobuf in snappy 1.1 GB (2.6
  times less), and the gateway spends 12.3 core-seconds per GB of lines on JSON and 5.3 on protobuf (2.3 times less; decoding alone is
  about 7 times cheaper, `BenchmarkDecodePush`, but a push is also hashed, batched and sent to the cores). The nodes spend the same
  on both, 19 to 25 core-seconds per GB, which varies from run to run more than it differs between the formats. The numbers below
  were measured with JSON, as they say. The gateway has `query_range` only, so the label, series and instant queries of xk6-loki are
  not used.
* The number of streams is the product of the VUs (the `instance` label), 7 formats, 3 operating systems and the cardinality
  settings: 64 VUs and `APPS=1 PODS=1` make 64 x 21 = 1344. More streams cost more in the IdService, in the Ingesters (a run per stream)
  and in the number of chunks.
* `FLUSH_MAX_AGE` defaults to 10 s here, so every stream cuts a chunk every 10 s and the chunks are tiny (about 25 KB, where the design
  makes them 2.5 MiB). That exercises flush, staging collection and the object store far more than the design would. For a run that
  looks like production, `down -v` and `FLUSH_MAX_AGE=10m docker compose up -d`; the staging objects are then collected only after
  their runs close.
* The generator, Docker's VM and the cluster share the machine. A number from it is a floor for the cluster, not its capacity. Where the
  floor is, measured on a 14-core laptop, in the order a run meets it:
  * Docker Desktop's port forward from the host to the gateway carries about 90 MB/s of pushes. Past that the pushes queue on the way in
    (the gateway's goroutines wait for request bodies, its CPU falls) and the delivered rate falls with the offered one. The host is not the
    place to measure more: use `IN_NETWORK=1`.
  * The VM's one disk takes what three nodes write (each node stores every line of every shard it holds, about 1.3 times the raw bytes,
    plus the objects and the Raft logs: 3.5 to 5 times in all). At 120 MB/s of pushes it writes about 400 MB/s; at 150 MB/s, 530 MB/s,
    fsync p99 goes from 1 ms to 28 ms and every Raft group's commit with it. A real node has a disk of its own.
  * The VM's CPU: k6 takes 4 to 6 of its 14 cores at 150 MB/s, the gateway 2 (a third of it decoding the JSON bodies, measured with JSON pushes), the nodes about 1
    each. Past about 150 MB/s the VM is at 11 to 12 busy cores and the generator cannot make more.
* A run with `INSTANCES` unset makes streams of its own for every VU, so a short run at a high rate is mostly the IdService creating them
  (a tenant of several partitions sends one lookup and one resolve for each partition of a push on a cache miss). Set `INSTANCES=64`
  (1,344 streams) to measure the steady state.

## Settings

Set these in the environment (or an `.env` file next to `compose.yaml`):

| Variable | Default | |
|----------|---------|---|
| `FLUSH_MAX_AGE` | `10s` | How long a stream's run lasts. Short, so that a flush shows within seconds; the design is hours (D32). Must be the same on the nodes and the gateway, which it is. |
| `LOCAL_RETAIN` | `10s` | How long a node answers for flushed lines from its disk before the chunks do. |
| `INGESTER_SHARDS`, `STAGING_SHARDS`, `INDEXER_SHARDS`, `IDSERVICE_SHARDS` | `4`, `2`, `2`, `2` | Shard counts (powers of two). They go into the cluster config, which is made once per volume: `docker compose down -v` first. |
| `MAX_STREAMS_PER_TENANT` | `0` | The active-stream limit of a tenant that has none of its own (0 is unlimited). |
| `TENANT_STREAM_LIMITS` | empty | Limits of tenants of their own, `tenant=limit` pairs separated by commas. A tenant with a limit above `PARTITION_STREAMS` has several IdService partitions, spread over the IdService shards (DESIGN.md 5.3): `TENANT_STREAM_LIMITS=load=40000 PARTITION_STREAMS=10000` makes the tenant of the load test four partitions. |
| `PARTITION_STREAMS` | `100000` | Active streams one IdService partition is for. The limits and this are the same on every node and the gateway, because a request carries the partition count its sender assumes and the IdService refuses another. |

Metrics (Prometheus): gateway `localhost:2120`, nodes `localhost:2121` to `2123`. Logs are JSON: `docker compose logs -f node-1`.

The Go profiler is on too, `--pprof-listen-addr=:6060` in each container: gateway `localhost:6060`, nodes `localhost:6061` to `6063`. What a
process spends its CPU on: `go tool pprof -top http://localhost:6061/debug/pprof/profile?seconds=30` (or `-http=:8080` for a graph), and
the goroutines with `curl localhost:6061/debug/pprof/goroutine?debug=1`. To see the CPU a node keeps using after a load is over (DESIGN.md
R26), run `IN_NETWORK=1 VUS=800 RATE=1600 INSTANCES=64 DURATION=5m ./load.sh`, wait, and profile the node that leads the Ingester shards
(`docker stats` shows which one stays busy): on a laptop it went from 13% of a core when fresh to a flat 47%.

## Start over

```bash
docker compose down -v      # removes the containers and every volume: the config, the object store and the nodes' data
```

## Restarting a node

A node can be restarted (`docker compose restart node-2`) or killed (`docker kill cowboy-node-2-1`, then `docker compose start node-2`;
this was tried with load on too). Raft replays the node's log into cores that already hold most of it, and Monstera skips the entries each core recorded as
applied (DESIGN.md M8): `monstera_raft_replayed_updates_skipped_total` of the node's replicas counts them. Here a restarted node was
ready again after about half a minute, and in a run of 200 pushes a second with a node killed, no push failed (a few hundred were late,
the shards it led electing new leaders). Do it to one node at a time: with two of the three down, every shard is without a quorum.

### What a change of leader costs: `failover.sh`

`./failover.sh` makes a cluster from nothing, pushes the realistic load (`load-realistic.js`) until the nodes hold a full window of records (flush age plus
retain), kills the node that leads the most Ingester shards (`MODE=stop` for a SIGTERM and the grace the nodes have), starts it again a minute later, and
prints for each shard that lost its leader how long the new leader's worker took to start, poll, tick and flush (`cowboy_ingester_leader_phase_timestamp_seconds`),
the gaps in what the shard adopted and flushed, how far the finalized slices fell behind, the segments the new leader inherited and how long it took to
merge them, what its flush read in the meantime, the pushes that failed, and whether every staging object was released after the load. The metrics
of the nodes are in `../../../.bench/<label>/metrics-*.log` (a sample a second) and `REPORT=1 LABEL=<label> ./failover.sh` prints the report again.

```bash
./failover.sh                                   # 30 MB/s, 5 min of flush age and 1 min of retain: about 20 minutes with the drain after the load
FLUSH_MAX_AGE=10m MODE=stop VICTIM=node-2 ./failover.sh
FOLLOWER_MERGE_LEVELS=1 ./failover.sh           # followers merge level 0, so the new leader finds few segments (a third more volume writes)
```

The cluster is the three nodes of the machine, and the machine's memory is small (7.7 GB): a longer window or a faster load stops k6 (exit 137), and then the report
measures the machine. The cluster in Kubernetes has the same script, `../k8s/failover.sh`.

## What it is not

It is a way to run the system and to put load on it, not a measurement of a deployment: the object store is a local volume, and the
generator and the three nodes share one machine. The load test checks that every push is acknowledged and that the pipeline behind it
drains; the throughput and latency constants of the model (`cmd/cowboy-model`) are not calibrated from it. The only benchmarks in the
repository are `BenchmarkAppend` (`pkg/localstore`) and `BenchmarkEncodedSize` (`pkg/chunk`).
