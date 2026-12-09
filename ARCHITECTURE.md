# Cowboy architecture

Cowboy is an experimental Loki on [Monstera](https://github.com/evrblk/monstera). The design, the decisions, the open
questions and what the prototype does and does not do yet are all in [DESIGN.md](DESIGN.md). This file is the map of the
code, laid out like [Grackle](https://github.com/evrblk/grackle), the reference Monstera application.

## Request flow

```
write:  HTTP push -> pkg/server/loki -> distributor
          resolve IDs   (cache, else IdService.LookupStreams / ResolveStreams, one request for each partition of the tenant, DESIGN.md 5.3)
          buffer, sort by shard key; on size or deadline:
            PUT staging object ------------------------------> object store
            StagingService.RegisterObjects([(path, bits, bucket index)])   ONE write for the objects of a cut, routed by the hash of the route in the path; the push is
                                                              acked when it commits
          report last_seen (coarse, batched per IdService shard) -> IdService.TouchStreams

ingest: pkg/workers.IngesterWorker, one next to every Ingester replica, on the replica's node (pkg/cowboy.ReplicaWorkers);
        the download and the recent reads run on every replica, on a local store of its own: the replica's part (RunReplica), run
        by the shard worker "replica" that Monstera starts on every replica once it has caught up, which reads the replica's own
        core and changes nothing; the poll, the tick, the flush, the reports and the GC are the leader's parts (RunLeader), run
        by the shard worker "leader" that Monstera starts on the replica that leads the shard and stops when it stops leading
        (DESIGN.md 9.2; the nonclustered stub runs both from its Start)
          PollOnce:   StagingService.ListPending(shard range) on every StagingService shard the client lists -> the objects that
                      nobody has adopted yet -> Ingester.AdoptSlices (idempotent by path; the core numbers the new slices)
          SyncOnce:   list the slices after the last one it has (Ingester.ListSlices: the new slices and the finalized prefix),
                      download each adopted slice (one range GET; up to DownloadConcurrency slices are fetched at once and appended in
                      the order of the slices, the streams of a slice at once), resolve labels (IdService.GetStreams), read the progress of
                      the streams it has not seen (Ingester.GetStreamProgress), keep the records of its streams
                      (made by the Distributor, copied as they are) in the local store, which writes them to a segment every few seconds
          tick:       Ingester.Tick (moves the replicated clock when no slices do)
          flush:      the lines of a stream are cut into runs by rules that read only the slices, their adopted_at, the
                      core's clock and the stream's progress (a run starts at the stream's first unflushed record and ends
                      FlushMaxAge later, at the end of its 12 h window, or when its chunk is ChunkTargetBytes), so every replica cuts the same
                      runs; per closed run: one Loki chunk per window (more if it is large; the key comes from the content)
                      -> PUT (unless it is there, after a failure or a takeover) -> Indexer.AddUnits (one request for each Indexer shard) -> Ingester.AdvanceStreams
                      (the stream's progress) -> count the run as flushed; then Ingester.FinalizeThrough(F), F = the highest
                      slice that no unflushed run holds a record of
          report:     Ingester.ListReports -> StagingService.ReportSlices(adopted, flushed; batched, one call per StagingService
                      shard, grouped by the shard of the route in the path) -> Ingester.AckReports

collect: StagingGC   ListDeletableObjects (flushed marks cover all data buckets) -> delete from the bucket, in batches, the shards at once -> DropObjects
         IdServiceGC demotes streams not seen for 2 h (they stop counting against the tenant limit) and evicts those not seen for 2 days (more than the flush age plus the touch granularity, checked at start)

read:   HTTP query_range -> pkg/lokiquery: Loki's query frontend (split, shard) -> Loki's querier (LogQL engine) -> Loki's store ->
          Ingester.QueryRecent (recent) + Indexer.SelectChunks (chunk references) -> chunks of the bucket
          QueryRecent is a read method of the Ingester core that answers from the local store of the worker next to it, not
          from the replicated state; any replica of a shard can answer, so the store asks every shard the client lists,
          in pages. A replica answers with what it has (eventually consistent). It never calls the StagingService, so a pushed
          line is visible after the next sync tick (SyncInterval plus the download), not at the ack
```

Raft carries small records: stream IDs and labels, staging object indexes, slice pointers,
chunk references. Log bytes never go through Raft; the object store is the durability layer (section 5.5 in DESIGN.md). DESIGN.md has the
reasoning, the numbers and the open questions.

## Layers

| Layer | Package | Notes |
|-------|---------|-------|
| Commands | `cmd/cowboy/commands` | cobra: `run single-node`, `run node`, `run gateway`. Node discovery flags, JSON logging. |
| Cluster config | `cmd/cowboy-cluster-config` | Writes the Monstera cluster config (the nodes, the applications and their shard counts) with the replicas of the shards spread evenly over the nodes (`monstera config add-application` does it at random) and the first replica of a shard, which bootstraps its Raft group and so leads it, going round the three nodes of a triple, so that the leaders go round all the nodes. `tools/dev/k8s/up.sh` runs it. |
| Capacity model | `cmd/cowboy-model` | A separate runnable, no part of the system: arithmetic over the design for a cell given as inputs (traffic, topology, flush parameters). Prints object-store requests and objects, Raft traffic per shard, polls, and disk and memory at the peak; `sweep` reruns a profile with one thing changed (`sweep.go`). The shape of the traffic is a production cell's (`workload.go`); every constant is in `constants.go` with where it came from, every profile in `inputs.go`. |
| HTTP server | `pkg/server/loki` | `server.go` routes, `decode.go` wire format, `validators.go` request validation, `handler.go` orchestration, `middleware.go`, `metrics.go`. |
| Wiring | `pkg/cowboy`, `pkg/nodestore` | `NewNonclustered`, `NewGateway`, `NewClustered` (in-process Raft cluster), `ApplicationDescriptors`; `nodestore` is a node's Badger store with its replica prefix registry. One place builds the cores for every mode. |
| Front-end logic | `pkg/distributor`, `pkg/lokiquery` | Distributor resolves IDs, batches pushes into staging objects and registers each with one write; `lokiquery` runs Loki's own query frontend, querier and store in the gateway, over an index reader (the Indexer), a chunk client (the bucket) and the recent reads of the Ingesters (DESIGN.md 5.8). |
| Workers | `pkg/workers` | `IngesterWorker` (on every replica, as `RunReplica`: download to the local store, from the replica's own core, and recent reads from disk; on the leader only, as `RunLeader`: poll and adopt, tick, per-stream flush that builds chunks from disk, slice-mark reports, GC), one per Ingester replica; `StagingGC`; `IdServiceGC`. A stream faster than `--stream-shard-rate` is flushed as shards (`pkg/workers/shards.go`, DESIGN.md 5.9). `pkg/cowboy.ReplicaWorkers` starts a worker for each Ingester core a process hosts and the core closes it. |
| Local store | `pkg/localstore` | The records of the streams of a replica (the bytes the Distributor made, with the number of their slice in front), in memory for a few seconds and then in the blocks of shared segment files, merged by level so that a stream has few blocks; compacted when slices die; a record is never read until a flush or a recent read. Derived state, never replicated. |
| Records | `pkg/record`, `pkg/structmeta` | The lines of one stream, packed and compressed once (zstd) by the Distributor, which every later stage copies; the packed form of a line's structured metadata. |
| Client seam | `pkg/coreapis` | Generated from `monstera.yaml`: core APIs, adapters, validating wrappers, `...NonclusteredStub` and `...MonsteraStub`. |
| Cores | `pkg/idservice`, `pkg/stagingservice`, `pkg/ingester`, `pkg/indexer` | Deterministic state machines on `honey` tables. `core.go`, `table_prefixes.go`, tables. |
| Types | `pkg/corepb` | `*.proto` -> `*.pb.go` + vtproto + `marshal_gen.go` (genmarshal). Hand-written `sharding.go` (`ShardKey()`), `validators.go` (`Validate()`). |
| Support | `pkg/sharding`, `pkg/limits`, `pkg/ids`, `pkg/staging`, `pkg/chunk`, `pkg/objstore`, `pkg/match`, `pkg/topology` | Key functions with golden tests (the IdService partitions among them), the tenants' stream limits and the partitions that follow from them, stream hashing, the staging object format, the Loki chunk wrapper, the object store, label matchers, the live shard layout. |

## Cores

Four Monstera applications. Sharded ones use hand-written `ShardKey()` functions pinned by golden tests.

* **CowboyIdService**, sharded by tenant partition (DESIGN.md 5.3; requests that name a partition are routed by `sharding.ByPartition`, `TouchStreams` and
  `EvictStreams` name their shard): `(tenant, labels) -> 64-bit ID`, the labels,
  `last_seen`, and the tenant's limit of active streams, a counter and a share of the limit for each partition (exact for a tenant of one partition). The ID is the hash of the labels; a collision moves it only in
  bits 32 to 34, so the Ingester shard key and the Indexer bucket derived from an ID never change. A stream counts against
  the limit while it was seen in the last 2 h (active), and is stored with its ID and labels until it was not seen for 2 days
  (evicted).
  `GetStreams` is a leader read; `LookupStreams` may be served by a follower.
* **CowboyStagingService**, sharded by the hash of the route of the object path (`staging/<route>/<n>.cpb`, `sharding.ByObject`; two shards by default in the
  prototype): the index of live staging objects (path, bucket bits and the offset of each key bucket) and, per object, the key
  ranges that hold data, the ones Ingester shards adopted and the ones they flushed, plus a pending index by 64 blocks of the
  key space. A shard lists the objects with unadopted keys in its range (no cursor, no order); an object is deletable when the
  flushed ranges cover the ranges with data, so the service never needs to know how many Ingester shards there are or how
  many bucket bits the object has. `RegisterObjects` is routed by key; every other method names its shard.
* **CowboyIngester**: slice pointers (numbered by the core when it adopts them; `ADOPTED`, then `FINALIZED` by
  `FinalizeThrough`), and an outbox of the `adopted` and `flushed` marks it still owes the StagingService. It holds no labels or lines, and for flushing one row per stream (its progress: the last slice of its last flushed
  run); the worker flushes streams on their own and tells the core how far the streams and the slices are flushed.
* **CowboyIndexer** keyed by unit (tenant, window, bucket): the streams seen (by IdService ID, with a dense ordinal inside the
  unit for the roaring postings), the postings, and the chunks of each stream.

Rules every core follows (see `AGENTS.md`):

* Time comes from `req.Now`. Expiry is evaluated at read time against the request time, never by a background mutation. The
  Ingester core keeps a replicated clock from it, `max(clock, req.Now)`, and everything it stamps or purges goes by that clock.
* Rows are protobuf messages in `honey` tables under the replica prefix from `nodestore.Store`. `Snapshot` and `Restore` are
  portable: `Restore` keeps only rows inside the new shard bounds.
* A core holds its Badger store as a `honey.AppliedStore`, and an update opens its write transaction with `req.Index`, the Raft log
  index of its entry (`c.badgerStore.Update(req.Index)`): the index is committed with the rows, in the one transaction an update
  makes, and `AppliedIndex()` reports it. After a restart Raft replays the log from its last snapshot into a persisted core that
  already holds most of it, and Monstera skips the entries at or below the core's `AppliedIndex()` (DESIGN.md 9.8). `Snapshot` and
  `Restore` write through to the disk (honey syncs the store). What is not an update of the log, such as the fix-up after a
  `Restore`, uses `AppliedStore.Store()` and records nothing. `pkg/*/applied_test.go` checks that every update records its index.
* Physical deletes are done by a worker calling `RunGC` or `EvictStreams`. The cores never do it on their own.
* Every update a worker sends is idempotent or conditional (adoption by path, monotone `FinalizeThrough`, chunk keys from content, marks by union), because a
  leader-only worker can briefly overlap with another one.

## Live shard layout

Nothing receives a frozen shard list. Callers ask a `topology.Layout` each time:
`topology.Capture` (nonclustered, recorded from the stub's factory callbacks) or `topology.ClientLayout`
(`monstera.Client.ListShards`, which follows the live cluster config). The Ingester layout is read by the Querier (recent reads), and the StagingService layout by the Ingester workers and StagingGC. A worker gets its own shard from the core factory that builds it. The Distributor
needs no Ingester layout: the IdService requests that name a partition are routed by its key, and the Distributor reads the IdService layout to group its touches by shard (a Distributor without one takes an IdService of one shard, `topology.Sole`), `RegisterObjects` is routed by the hash of the route in the path, and a staging object is laid out by key bucket. The workers that fan out over the StagingService shards (the Ingester worker's poll and reports, StagingGC) ask the same kind of layout, and IdServiceGC walks the IdService shards.

## Run modes

* `run single-node`: nonclustered stubs, one process, one Badger store, no Raft. `tools/dev/compose` runs `run node` three times and `run gateway` once in Docker Compose, over a shared object-store volume, and drives it with Loki's load generator (k6 with xk6-loki, `load.sh`, on the host or, with `IN_NETWORK=1`, as a container on the cluster's network). `tools/dev/k8s` runs the same on Kubernetes: a StatefulSet of three nodes, the gateway, a SeaweedFS for the S3 bucket, and the k6 load test as a Job. `tools/dev/loadgen` is a k6 extension (a Go module of its own) that makes the realistic load of `load-realistic.js`: lines of real kinds, with structured metadata, thousands of tenants, many streams. `tools/dev/compose/bench.sh` runs it on a fresh compose cluster and reports what the cluster spent per GB/s. `tools/dev/loadgen/cmd/queryload` is the read path's test (standard library only): which queries the gateway answers, 20 queries checked against the answer computed from a deterministic data set, a live probe of the seam between recent and stored lines, and a query mix at a concurrency (`tools/dev/compose/README.md`, "Query load test").
* `run node`: a Monstera node with persisted exclusive cores, serving gRPC. Each Ingester core has a worker next to it
  (`cowboy.Config.Workers()`), so a node is also a client of the cluster (`--monstera-nodes`) and needs the object store
  (`--object-dir`, or an S3 bucket: `--object-s3-bucket`; `pkg/objstore` has a filesystem, an in-memory and an S3 `Bucket`; a bucket on Amazon S3 needs `--object-s3-prefix`, and `cowboy objstore check` and `purge` work on what is under it).
* `run gateway`: HTTP API on a `monstera.Client` with a polling config provider. The Distributor, the Querier and the two
  collectors run here; the Ingester workers run on the nodes. `--zone` gives a gateway or a node the zone of its Monstera
  client, so the reads that any replica can answer go to the replicas in that zone first (DESIGN.md 9.1). The collectors are not shard
  workers yet: they need the layout of the StagingService and the IdService from outside the shard.
* `tools/dev/debug-cluster`: several nodes in one process over the local or gRPC transport.
* `pkg/cowboy.NewClustered`: the same, for tests.

## Codegen

`make generate` runs protoc (+ vtproto), the Monstera code generator over `pkg/coreapis/monstera.yaml`, and genmarshal
over `pkg/corepb`. Generated files carry a header and are never edited.

## Testing

* Cores: table-driven and property tests. A random sequence of requests, then `Snapshot`, `Restore` into a fresh core,
  then identical responses. Mutation-check new property tests.
* Golden tests pin the stream hash and the shard, unit and tenant keys.
* `pkg/cowboy/e2e_test.go` runs the same scenarios against nonclustered and clustered systems.
* `pkg/server/loki` has black-box tests over the HTTP handler.
