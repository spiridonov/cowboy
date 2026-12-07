# Cowboy design

This is the one design document. It describes the current design only. When a decision changes, edit this file in place:
no side notes, no proposals elsewhere. [ARCHITECTURE.md](ARCHITECTURE.md) is the map of the code; this file says what
the system is meant to be and what is decided.

Tags: **D#** decision, **R#** risk, **Q#** open question, **M#** change needed in Monstera. A decision is *confirmed*
(the owner decided it) or *assumed* (a working default that the code builds on and that can change).

Numbers are back-of-envelope estimates from stated assumptions, not measurements, unless a sentence says it was
measured. Cloud prices are AWS list prices from memory.

## 1. Goals and decisions

Cowboy is an experimental implementation of Grafana Loki. The small, strongly consistent state (stream IDs, the index of
staging objects, slice pointers, the index of chunks) lives in Monstera applications. The log bytes
live in an object store. There is no Kafka.

### 1.1 Targets

Per cell (a cell is an independent deployment with its own Distributors, Monstera clusters, bucket prefix and Queriers;
nothing is shared across cells):

| Target | Value |
|--------|-------|
| Ingest | 10+ GB/s (the largest cell today is 5 "Gb/s", Q1) |
| Active streams | 50M+ as a cardinality target: the cell must not collapse on write or read at that cardinality. Today's largest cell has 2M. Thick streams stay as thick as today; the extra streams come on top. |
| Tenants | up to 16k in a mixed cell (from tiny to large), or 1 to 2 giant tenants in a giant-tenant cell |
| Replication | 3 AZs, replication factor 3 |
| Default tenant | 5k active streams, rate far below the point where a tenant needs more than one shard |
| Push ack latency | no more than today's: a mean of 0.51 s at the Distributor of the reference cell (a large mixed-tenant cell), 99.99% of pushes within 1 s (D33) |

The two cell regimes use the same mechanisms and differ in defaults:

| | Mixed-tenant cell | Giant-tenant cell |
|---|---|---|
| Tenant spread over shards | by tenant rate (4.5; the prototype uses the whole keyspace) | the whole keyspace |
| Indexer buckets per window | by distinct streams, mostly 1 | about 256 at 50M streams, at most 1024 |
| Flushes | big tenants by size, small tenants by age | all by size |
| Dominant costs | small-tenant tail objects | slice GETs, Indexer unit size, hot shards |
| Isolation | spread and per-tenant limits | the cell itself |

### 1.2 Decisions

| # | Decision | Status |
|---|----------|--------|
| D1 | Scale per cell as in 1.1. | confirmed |
| D2 | Cells are independent. | confirmed |
| D3 | No Kafka. Stateful parts are Monstera applications. 3 AZs, replication factor 3. Reads that any replica can answer, the Querier's recent reads, prefer a replica in the client's zone (M1). | confirmed |
| D4 | Raft carries pointers and small state. The object store carries log data. | confirmed |
| D5 | The Loki v1 query engine is reused as a library where possible. No Query Frontend, scheduler or queue. | confirmed |
| D6 | A Distributor accumulates push requests into a staging object, flushes it by deadline or maximum size, PUTs it to the object store, and then registers it **once** (the objects of a cut, when it is several, D34, with one call) with the StagingService. It acks the pushes when that registration commits. | confirmed |
| D7 | Stream IDs are 64-bit and allocated by the IdService. A Distributor looks streams up there before it registers them, caches the IDs, and reports `last_seen` periodically so the IdService can evict idle streams. | confirmed |
| D8 | Ingester shards pull their slice of each staging object from the StagingService by key range. The StagingService keeps, per object, the key ranges that hold data, the ones a shard has **adopted** and the ones a shard has **flushed**. A shard lists the objects that have data in its range that nobody has adopted yet: adoption is a set, with no cursor and no order. A shard reports an `adopted` and a `flushed` mark per slice, in batches. The StagingService deletes an object when the flushed marks cover all its data. No component needs to know how many Ingester shards there are. | confirmed |
| D9 | Every replica of an Ingester shard runs a worker next to its core. On **every replica** it downloads the shard's slices into a local store of its own and serves recent reads (D29). The download is a Monstera shard worker that runs on every replica, the leader's too, and only reads (M2). On the **shard leader only** it polls and adopts slices, flushes and finalizes, sends the slice marks, and runs GC; these parts are another shard worker, which runs on the leader of the shard for as long as it leads (M2). | confirmed |
| D10 | Ingester shards measure stream rates and shard hot streams dynamically, by registering sub-streams that carry a `__stream_shard__` label with the IdService (5.9). | confirmed; thresholds assumed (Q9) |
| D11 | Indexers keep only the streams and the object references of a tenant per 12 h window. The IdService is the only stream registry. | confirmed |
| D12 | Recent reads are served by the Ingesters alone. A small lag is accepted. There is no read-your-writes guarantee. | confirmed |
| D13 | Data waits unflushed for at most 12 h. A stream counts as active for 2 h after it was last seen. A stream is stored, with its ID and labels, for 2 days after it was last seen. | confirmed |
| D14 | The IdService has two jobs: enforcing the active-stream limit, and keeping stream identity stable. They use different windows (D13). | confirmed |
| D15 | Indexer reads are leader-only. Follower reads are a later optimisation. | confirmed |
| D16 | A tenant's stream limit is never below what it was promised, and a calculation error cannot seriously endanger downstream components (6). The limit is exact for a tenant of one IdService partition (up to 100k active streams); a larger tenant has it as a share per partition, and it holds to within 1% of `L`: a tenant under 0.99 `L` is not refused in practice, and none is admitted above 1.01 `L` (D28, 6). | confirmed |
| D17 | The default limit for small tenants is 5k active streams. | confirmed |
| D18 | The distinct streams in a 12 h window are 3 to 5 times the active streams of a 2 h period. This cannot be measured today. | confirmed assumption |
| D19 | The final storage format is the classic Loki chunk: the lines of one stream in Loki's chunk encoding, one object per chunk. The prototype builds only chunks, because Loki's v1 engine supports them fully. DataObjects (multi-stream objects of one tenant and window) remain the intended future format, so the shard key and the tenant spread (4.5) are kept: streams of a tenant stay collocated for them. | confirmed |
| D20 | Staging objects are grouped by key bucket, the top `bits` bits of the shard key (default 10, from 6 to 16), so a shard reads its data with one range GET. The bits are a property of each object (D31). | assumed |
| D21 | Staging data is durable once it is in the object store. A lost replica is rebuilt from the object store, within its AZ. | assumed |
| D22 | A line identical to another in stream, timestamp and text is a duplicate and is dropped. | assumed |
| D23 | The object store is AWS S3 Standard. | assumed |
| D24 | Windows are 12 h UTC. The Indexer indexes chunks per (tenant, window, bucket); a chunk never crosses a window. | assumed |
| D25 | Loki is imported as a Go module from a checkout next to this repository: `chunkenc` and `logproto` for chunks now, the `logql` engine next. A fork is considered only if something must change that cannot be imported. | assumed |
| D26 | An Ingester replica keeps the lines it downloads on local disk, in segments that hold many streams (5.5), and answers recent reads from disk, so it can hold more than fits in memory. Disk is cheaper than memory, and it lets a thin stream gather more lines before it is cut into a chunk. Thick streams are flushed often; very thick streams are sharded (5.9). | confirmed |
| D27 | The flush is a function of the replicated state. A stream's lines are cut into runs by rules that read only the slices, the times the core adopted them at, the core's clock and the stream's progress (D32); a run becomes the same chunks on every replica, whoever flushes it and whenever. A worker decides nothing from its own clock or memory, so a flush can be repeated or taken over without overlap. A staging object is released when every run that has lines in it is flushed, so it waits for its thinnest stream. | confirmed |
| D28 | The IdService is sharded by tenant partition (5.3). A tenant has `P = clamp(pow2ceil(L / 100k), 1, 4096)` partitions, `L` being its active-stream limit; a stream is in partition `id & (P - 1)`; a request names one partition and is routed by a hash of (tenant, partition), a point, so a split of a physical shard never divides a partition. Each partition enforces its share of the limit, `L` for one partition and `ceil(1.01 L / P)` for more, on a counter of its own: a tenant of up to 100k streams has an exact limit and a larger one is within 1% of it. No counter and no request crosses shards, so throughput scales with the shards, and the outage of a shard touches only its partitions. | confirmed; 100k and 1% chosen, not measured (Q20) |
| D29 | Recent reads are a read method of the Ingester core, `QueryRecent`. It answers from the replica-local store of the worker next to the core, not from the replicated state, so any replica of a shard, a follower included, can answer. The Querier lists the shards with the Monstera client, as the GC workers do, and needs no other topology. | confirmed |
| D30 | The StagingService is sharded by the hash of the route of an object's path. The path of a staging object is `staging/<route>/<n>.cpb`, and the Distributor chooses the route: all the objects of one cut of its buffer (D34) have the same one, and so are on the same shard, and routes of different cuts spread over the shards. `RegisterObjects`, a batch of objects of one route that is applied as one, is routed by that key, so no Distributor needs the layout; every other method names its shard, and workers fan out over the shards the Monstera client lists. Every row is keyed by path, and the shard of a path is a function of the path, so a worker finds the shard of a mark without asking, and splitting or merging the service moves whole routes and renumbers nothing. A poll that misses a shard, or sees an object on both sides of a split, only delays or repeats; it never loses an object. | confirmed |
| D31 | Key bucket bits are per object. A bucket is a prefix of the shard key, so more bits refine buckets exactly. Marks are key ranges, not bucket numbers, so an object completes whatever mix of bits and Ingester layouts reported. Grow the bits before the Ingester layout needs more shards than buckets; a shard narrower than a bucket still works, by reading the whole frame and keeping its streams. | confirmed |
| D32 | A run starts at the first moment its stream is seen and ends `FlushMaxAge` later, at the end of the 12 h Indexer window, or when the chunk it makes is `ChunkTargetBytes` (D35), whichever is first: the age is the stream's own, with no grid, and a chunk never spans two Indexer units. The Ingester core keeps one number per stream, how far its runs are flushed (its progress): the place where any replica starts cutting the stream's runs and gets the same ones. | confirmed |
| D33 | A push is acknowledged no later than it is today. Today a push takes 0.51 s on average at the reference cell, which is a Kafka produce of 0.38 s (the WarpStream agent's batch timeout of 250 ms, the client's 50 ms linger, the object-store write and the commit) and the Distributor's own work of 0.13 s, and 99.99% of pushes take less than 1 s. So the Distributor cuts its buffer every 250 ms, not every second: a push waits for the cut (half the interval on average) and for its own object to be encoded, PUT and registered, and a staging object is as big as that allows, no bigger. The number of staging objects, and with it the slice GETs and the marks, follows from the latency and not from the cost. | confirmed |
| D34 | A Distributor can cut each buffer into several staging objects, by key range (a power of two, one by default), and write them in parallel. Each is that many times smaller, so each is written faster and the push is acknowledged sooner. It costs PUTs and deletes, and it does not cost slice GETs: an object covers a part of the key space, a shard reads the objects that overlap its range, and with at most as many objects as shards the reads of a cut are those of one whole object. The objects of a cut have one route (D30), so they are registered with one call to one StagingService shard, as one: a push depends on one shard, and is acknowledged when that call commits. | confirmed |
| D35 | A run is closed when the chunk made of it is `ChunkTargetBytes` big, compressed (2.5 MiB by default; Loki cuts at 1.5 MiB), and not when it holds a number of raw bytes. Lines compress from 2x to 15x, so a raw cut makes chunks of any size: one that gives a chunk of the target for average lines makes chunks a third of it for lines that compress well and several times it for those that do not. The size of a run is worked out from its records, each of which counts for what its lines take in a chunk, which is the size of its body: snappy, as the chunk is, made by the Distributor (5.2). The sum depends on the run's lines and nothing else, so every replica cuts the same runs (D27), and a run closed by size is one chunk of about the target size: within a third of it for lines of a log (a record compressed on its own is a little bigger than the same lines in a block of a chunk, and the chunk adds its own index). A target above Loki's makes fewer chunks (the model, on the reference cell: 33M a day at 2.5 MiB, 39M at 1.5 MiB, 32M at 3 MiB and 29M at 5 MiB: about 24M of them are cut by age, by the window or are short-lived streams, whatever the target) for more local disk and memory (263 GB and 1.3 GB a replica at 2.5 MiB, 219 GB and 1.1 GB at 1.5 MiB), and a reader fetches a bigger object per chunk (R24). It costs no pass over the lines on a replica (R23). | confirmed |

## 2. Architecture

### 2.1 Components

| Component | Kind | State | Role |
|-----------|------|-------|------|
| Distributor | stateless | buffers, an ID cache | Parse and validate pushes, resolve stream IDs, build staging objects, PUT, register once, ack. |
| IdService | Monstera app, sharded by tenant partition (D28) | one row per stored stream | Stream IDs and labels, `last_seen`, active-stream limits, eviction. |
| StagingService | Monstera app, sharded by the hash of the route of the object path | the staging objects, their marks and the pending index | Registry of live staging objects, the objects not yet adopted by key range, slice marks, deletable objects. |
| Ingester | Monstera app, sharded by stream key, plus a worker on every replica | in Raft: slice pointers, owed marks. On each replica's disk or memory: the downloaded slices. | Adopt slices, download them, serve recent reads, flush into chunks. |
| Indexer | Monstera app, sharded by (tenant, window, bucket) | streams, postings and chunk references per unit | Resolve a selector and a time range to chunks. |
| Querier | stateless | none | Parse queries, plan, read, merge. Embeds the Loki v1 engine. |
| Collectors | stateless workers | none | StagingGC, IdServiceGC, retention (not built). |

Deployment: the Ingester and the other applications run as separate Monstera clusters where load differs (Ingester
nodes are disk and network heavy, Indexer nodes memory and CPU heavy), so they roll out independently.

### 2.2 The write path

```
Push (HTTP)
  |
Distributor ── Lookup / Resolve ────────▶ IdService     (only for streams not in its cache)
  | buffer, sort by shard key
  | flush on size or deadline:
  |   PUT staging object ───────────────▶ object store
  |   RegisterObjects([(path, bits, bucket index)]) ▶ the StagingService shard of the route   (one write for the objects of the cut; the push is acked when it commits)
  | TouchStreams(id, last_seen), batched and coarse ▶ IdService
  |
Ingester shard s  (a Raft group with key range [lo, hi])
  leader worker  : ListPending(lo, hi) ◀── every StagingService shard    (objects with data in [lo, hi] that nobody has adopted)
                   AdoptSlices(slices) ──▶ core    (the core numbers the new ones; idempotent by path)
  every replica  : range GET of each adopted slice ──▶ its own local store; labels from the IdService, progress of a new stream from the core
  leader worker  : Tick ──▶ core (the clock); per closed run: build chunks from its own store ▶ PUT ▶ Indexer.AddChunks ▶ AdvanceStreams ──▶ core;  then FinalizeThrough(F) ──▶ core
                   ListReports ▶ ReportSlices(adopted, flushed) ──▶ the StagingService shard of each object, then AckReports ──▶ core
StagingGC: ListDeletableObjects ▶ DELETE the staging objects ▶ DropObjects
```

### 2.3 The read path

A Querier parses the query, turns the time range into windows, and for each window:

1. reads **the Ingesters first**: from one replica of every shard, any replica, its local data (recent, unflushed or just flushed);
2. then asks the **Indexer** (`SelectChunks`: the selected streams, with their labels, and their chunks in the time range);
3. then reads those chunks from the object store and checks each against its checksum;
4. merges, removes duplicates, applies filters, orders and limits.

The order is what makes a concurrent flush safe (7.1). Recent reads never call the StagingService. A replica that has not caught up says so, and the Querier asks again (5.5).

### 2.4 Where state lives

| | Replicated (Raft, Badger) | Replica-local | Object store |
|---|---|---|---|
| Changed by | Raft updates only | the replica's worker, on its own schedule | Distributors and flush workers |
| In snapshots | yes | no | n/a |
| Examples | stream rows, staging index and marks, slice pointers, owed marks, stream progress, Indexer units | downloaded slices, the labels cache | staging objects, chunks, flush manifests |

Rules: a core's state machine never reads replica-local state (its one read method that does, `QueryRecent`, is not part of the state
machine: it changes nothing and promises no freshness); a worker changes core data only by sending an update; replica-local
state is derived from replicated state and the object store, so it can always be rebuilt.

## 3. Platforms

### 3.1 Monstera

Monstera is pinned in `go.mod`. What it gives: Raft groups per shard, each replicated three times; updates applied
sequentially, so a unit of work is a serializable transaction; reads that bypass Raft and run concurrently with updates;
`uint32` shard keys with online shard split and move (split children stay on the parent's nodes); several applications
per cluster, each with its own keyspace; nonclustered stubs that run the same cores in one process.

What constrains the design:

* **Cores are deterministic and side-effect free**: no clock (time arrives as `req.Now`), no randomness, no goroutines, no
  external calls, no TTLs, no map-iteration order in anything that reaches state or a response. Time-driven work is an
  update sent by a worker. The one exception is a read method that answers from replica-local state next to the core, which
  changes nothing: the Ingester's `QueryRecent` (5.5).
* **Updates are at-least-once**, so every update is idempotent or conditional.
* Reads default to the leader. A follower may serve a read only where a stale answer is harmless.
* **Zones are a label.** A node carries a zone in its metadata (`zone`), and a Monstera client given its own zone
  (`ClientConfig.Zone`) tries the replicas in that zone first for the reads that allow followers, and the others if those fail.
  Placement does not look at zones: it only requires distinct nodes, and nothing keeps two replicas of a shard, or the leaders,
  from landing in one zone. Cowboy's own cluster builder refuses a layout that puts two replicas of a shard in one zone
  (`CheckReplicaZones`).
* Client request payloads default to 1 MiB for reads and updates; a response may be up to the 16 MiB message cap of the gRPC transport. Raft election and heartbeat timeouts are 2 s each and
  hard-coded, so a failover takes seconds. gRPC is insecure (no TLS). The Events bus is unimplemented.
* The generated stubs take shard IDs for unsharded methods and route sharded methods by the request's `ShardKey()`, a routing
  key the caller computes with the functions in `pkg/sharding`. The IdService routes by the hash of (tenant, partition) (D28, 4.3).
  The StagingService routes `RegisterObjects` by the hash of the route of the path and takes shard IDs for everything else (D30).
* The nonclustered stubs skip serialization and validation. The cores are therefore also tested behind the validating
  wrapper and in an in-process cluster of real nodes.
* **Shard workers.** A core registers named workers, and Monstera runs them under a context that is cancelled when the shard
  leaves `ACTIVE` (a split), the replica is removed or the node stops. By default one instance runs on the leader of every
  shard, and also stops when the replica stops leading or the term changes: it starts after a Raft barrier, so its first local
  read is not older than the log, it reads the replica's own core and proposes updates through the shard's Raft group, and
  every proposal is checked against the term the worker started in. The framework guarantees no mutual exclusion, only that a
  worker that has lost its place cannot write and that two instances may overlap for a moment, so every update a worker sends
  must be conditional or idempotent. A worker registered `OnEveryReplica` runs on every replica, the leader's too, follows no
  leadership, starts once the replica has caught up with what the shard has committed, and cannot propose (its updater fails
  with `ErrWorkerReadOnly`): it reads its replica's core, which on a follower trails the leader. A worker that ignores its
  context is abandoned after a timeout, and a node asks Raft to hand the leadership over when too many leader workers are.
  There is no wake-up when the log advances, so a worker polls its core, and no directory kept for a worker: Cowboy's local
  store has a directory of its own. The collectors, which need a view of every shard, stay stateless processes in the gateway,
  calling the cluster through the client.

### 3.2 Loki

* Importable: push parsing (`pkg/loghttp/push`), OTLP attribute mapping (`otlplabels`), `pkg/push`, `pkg/dataobj` and its
  `sections`, `logsobj`, the LogQL parser, pipeline and engine (`pkg/logql`). The `distributor` package is not reusable.
  `internal/dataset` is not importable, so a new DataObject section type cannot be written outside Loki.
* `logql.Querier` (`SelectLogs`, `SelectSamples`) plus a five-method `logql.Limits` plus a tenant in the context is the
  whole plug-in surface of the v1 engine. `logql.ShardMapper`, `RangeMapper`, `DownstreamEngine`, `Downstreamer` and
  `Accumulator` are exported and are the seam for splitting and parallelism without the frontend. The frontend middleware
  (time splitting, sharding, parallelism caps, retries, bytes limits) is where those live; the engine has none.
* The classic chunk (`pkg/chunkenc`) is supported end to end by the v1 engine: the encoder and decoder, the iterators and
  the pipeline stages. Loki's data-object read path serves only stream-first sample queries, so log queries over DataObjects
  would need new work.
* Loki identifies a stream by `labels.StableHash` over canonically sorted labels and splits hot streams with a
  `__stream_shard__` label. Defaults worth keeping: line 256 KB, 15 labels per series, reject samples older than 7 days,
  creation grace 10 min, structured metadata 64 KB and 128 entries per line.

| Piece | Source | Plan |
|-------|--------|------|
| Push parsing, OTLP mapping, log record model | `pkg/loghttp/push`, `otlplabels`, `pkg/push` | import |
| Limits and validation | `pkg/validation` | import what is useful |
| Automatic stream sharding | `pkg/distributor/shardstreams` | copy |
| Object writer and readers | `pkg/dataobj/logsobj`, `sections/*` | import, or fork if a section must change (D25) |
| LogQL parse, pipeline, engine, mappers | `pkg/logql`, `logql/syntax`, `logql/log`, `pkg/iter` | import |
| Index, table of contents, metastore | `pkg/dataobj/metastore` | not used: the Indexer replaces it |
| Frontend, scheduler, queue | `pkg/querier/queryrange`, `pkg/scheduler`, `pkg/queue` | not used |

## 4. Identity and keys

### 4.1 Windows

A window is `floor(unix_ts / 12 h)` in UTC.

### 4.2 Stream identity

* **ID** = `xxhash64` of the canonical label string (labels sorted by name, `{a="b",c="d"}`). The Distributor
  canonicalizes before asking; the IdService hashes the string it is given and checks that it parses.
* **Collisions.** A label set whose home slot is taken by another label set takes the next free slot of its chain:
  `slot_i = home XOR (i << 32)` for `i = 0..7`. The slots differ only in bits 32 to 34, so the shard key (low 32 bits) and
  the Indexer bucket (top bits) are those of the home slot for every slot, and the shard key of a displaced stream can
  still be computed from its ID. If all eight slots are taken the IdService answers COLLISION. A per-tenant counter of
  displaced streams keeps lookups cheap (while it is zero, one read decides) and correct after an eviction leaves a hole
  in a chain (when it is not zero, a lookup reads the whole chain before it concludes a stream is missing). The odds of
  any 64-bit collision in one tenant are about 7e-5 at 50M streams.
* The ID is stable across eviction and demotion: it is a function of the labels, except for a stream displaced by a
  collision.

What each component calls a stream:

| Component | Refers to a stream by | Holds the labels? |
|-----------|-----------------------|-------------------|
| Distributor | tenant and canonical labels in its cache, the 64-bit ID on the wire | yes, as the cache key |
| IdService | tenant and ID | yes, for as long as the stream is stored |
| StagingService | nothing: it indexes key buckets | no |
| Ingester core | nothing: slices only | no |
| Ingester replica | the ID | a cache resolved from the IdService |
| Indexer | the ID outside the unit, a dense ordinal inside it (for roaring bitmaps) | yes, once per stream per unit |
| Chunk | the object key carries the tenant and the ID | no: labels are in the Indexer |

### 4.3 Shard keys

All routing functions live in `pkg/sharding`, are pinned by golden tests, and must never change once data exists.

* **Ingester shard key** of a stream: `ByStream(tenant, id, keyBits)`. With `keyBits = 32` it is the low 32 bits of the ID.
  With a smaller `keyBits` the tenant owns an aligned slice of `2^keyBits` keys: its base key (`hash32(tenant)` with the low
  bits cleared) plus the low bits of the ID. The IdService does not use it (next).
* **IdService key** of a request: `ByPartition(tenant, partition)`, a hash of the two. It is a point, not a range: the partitions of a
  tenant land wherever the hash puts them, so a tenant and a large tenant's partitions spread over all the shards, and a split of a
  shard divides no partition (5.3). `TouchStreams` and `EvictStreams` are addressed to a physical shard: they name its ID, as the
  StagingService's methods do, and the caller takes the shards and their ranges from the layout.
* **Indexer unit key**: `ByUnit(tenant, window, bucket)`, a hash of the three. The bucket of a stream is the top
  `log2(B)` bits of its ID, so it is independent of the shard key.

### 4.4 Key buckets

A key bucket is a prefix of a shard key. With `bits` bits there are `2^bits` buckets of `2^(32-bits)` keys; the default is 10 (1,024
buckets of 2²² keys) and `bits` is from 6 to 16. A staging object is laid out in bucket order, so the keys of a run of whole
buckets are one contiguous byte range. `bits` is written in the object and registered with it, and it can change while the system
runs (D31):

* **A bucket refines exactly.** Going from 10 to 12 bits splits every bucket into four (`bucket10 = bucket12 >> 2`). Nothing moves, and
  objects written with different bits live side by side: each describes itself.
* **Everything the StagingService keeps is in keys.** `needed`, `adopted` and `flushed` are lists of key ranges, so an object
  completes when the flushed ranges cover the needed ones, whatever bits it was written with and whatever layouts reported. The
  pending index (5.4) is by the top 6 bits of the key, so it works for any `bits` of 6 or more.
* **Buckets should be at least as many as shards.** A shard range is then a run of whole buckets and a bucket belongs to
  **exactly one shard at any time**: the layouts are powers of two, with at most `2^bits` Ingester shards. To grow past
  that, raise `bits` on the Distributors first and split Ingester shards after; to shrink, merge shards first. The StagingService
  does not know the Ingester layout, so the check belongs where a layout is made. It is a matter of cost, not of correctness: a shard
  narrower than an object's bucket reads the whole frame, keeps the streams in its range (the worker filters by key
  already) and marks only its own range, so up to `2^(shard bits - object bits)` shards read the same frame. Such objects
  live for minutes.
* **Why not start with many.** The bucket index of an object grows with its non-empty buckets, and it is most of the
  StagingService's state (R10). 1,024 buckets cost about a quarter of 4,096.

### 4.5 Tenant spread and Indexer buckets (designed, not built)

* **Spread.** A tenant owns an aligned slice of the keyspace of width `2^w`, where `w` comes from its volume class, so it
  touches only the shards that overlap the slice. With S = 128 shards a shard spans 2²⁵ keys: `w = 25` pins a tenant to
  one shard and `w = 32` spreads it over all. `shards_t = clamp(pow2ceil(max(rate_t / (0.25 x shard capacity), streams_t /
  400k)), 1, S)`, with shard capacity = ingest / S (about 78 MB/s). New tenants start at one shard.
* **Why spread exists.** A stream lives on exactly one shard whatever the spread, so spread does not change how a single stream
  is cut into objects. It changes how many shards a tenant's streams are on, which matters for two reasons:
  1. **Object count, with DataObjects.** A DataObject holds many streams of one tenant, written by one shard's flush (5.7), so a
     tenant on `k` shards produces at least `k` objects per flush period. 16k tenants on all 128 shards at a 2 h age cap are
     24.6M small objects a day, against 384k at a spread of 2 (section 8). With classic chunks, the format of the prototype,
     there is one object per stream and the shard count does not change it, so the prototype uses the whole keyspace
     (`keyBits = 32`). The shard-key function keeps the spread mechanism so that streams of a tenant can be collocated when
     DataObjects arrive (D19). The alternative to spread for this reason is multi-tenant objects (Q15).
  2. **Fan-out and blast radius.** A recent read goes only to the tenant's shards, and a shard failure or election stalls only
     the tenants on it.
* **Changing the spread.** It may widen at any time and narrow only at a window boundary. Slices are aligned and nested, so
  data already written stays inside a wider slice. A query uses the union of the slices of every schedule entry that
  overlaps the window and the query's time range. Widening moves part of the tenant's streams to other shards.
* **Who sets it.** A stateless classifier measures each tenant's rate and stream count and publishes a schedule that
  Distributors and Queriers read (Q3).
* **Indexer buckets.** `B_t = clamp(pow2ceil(distinct_t / 1M), 1, 1024)`, with `distinct_t` the tenant's distinct streams
  per window (D18). `B` is fixed for a (tenant, window) and is 1 for most tenants. A unit should stay under about 1M
  distinct streams.

## 5. Components

### 5.1 Distributor

* Parse Loki push, validate (line size, label limits, age), canonicalize labels. A push is in one of the two formats that Loki clients
  send: Loki's native one, a `logproto.PushRequest` in protobuf, compressed in one block of snappy (promtail, Alloy and the canary send it;
  it is a push whose `Content-Type` is `application/x-protobuf` or whose `Content-Encoding` is `snappy`), or JSON, which may be gzipped. A
  push that says neither is read as JSON, where Loki reads it as protobuf. The protobuf one is far cheaper to read (the gateway's CPU is
  mostly reading pushes) and, for real logs, about 4 times smaller on the wire (the capacity model's 1.14 GB/s in for 5 GB/s of lines); the body is refused if it
  would decode to more than 64 MiB, before anything is allocated for it. The structured metadata of an entry (Loki's push: a third element of a JSON value, `structuredMetadata` of a protobuf entry) is kept with the line: names and values, at most 128 pairs and 64 KiB a line, the names not empty (Loki's defaults). It is not part of the stream and is not indexed; it is packed into one string (package `structmeta`: sorted by name, a name once, so the same metadata is the same bytes whatever order a client sent it in, and a line without any is the empty string), which is all the Distributor, the staging object, the local store and the chunk see of it. OTLP is not built.
* **Resolve IDs** through a cache of `(tenant, canonical labels) -> ID`. On a miss: `IdService.LookupStreams`
  (a read; followers allowed); for streams it does not know, `ResolveStreams` (an update, where limits are enforced and
  hash collisions are resolved). A cached stream needs no IdService call. The streams of a miss are grouped by partition (5.3) and each group is one request, sent in parallel. A stream the limit refuses makes the push fail
  with 429 and leaves nothing behind.
* **Buffer** entries sorted by shard key. Cut the buffer when it holds `FlushBytes` or is `FlushInterval` old (250 ms, D33). The cut does
  not wait for the one before it: up to `MaxInFlight` (4) cuts are written at a time, so a slow PUT delays the pushes in its own cut
  and no others. A cut is `ObjectsPerFlush` objects (D34), each with the streams whose keys are in a part of the key space (the top
  bits of the key), built, PUT and registered in parallel. Cap the unflushed bytes and refuse further pushes beyond the cap (429 or 503).
* **Flush**: build the staging objects of the cut (5.2), PUT them in parallel under paths `staging/<route>/<n>.cpb` with one route for the cut
  (the Distributor's ID, the time and the cut's number), send **one** `RegisterObjects` for the ones that were PUT (retried; idempotent by
  path; one shard, applied as one), ack every push in the buffer when it commits. If an object could not be PUT, the pushes that have a
  stream in it fail and the others are acknowledged (a retried push writes the lines that did reach an object again, and the duplicates
  are dropped, D22); if the registration fails, delete the orphans and fail every push of the cut. 503 if the object store or the
  StagingService cannot commit within the deadline.
* **Touch**: every `TouchInterval` (default 1 min), send `TouchStreams` for the streams seen since the last report, in
  batches, one batch per IdService shard (the shard that holds the stream's partition). A stream is reported at most once per `TouchGranularity` (default 30 min), so the load is about
  `active streams / granularity` from each Distributor, and every Distributor reports every stream it sees (Q23). A stream the
  IdService answers as unknown is dropped from the cache.
* **Cache rule.** A cached stream is idle-evicted after `CacheIdleTTL` (default 1 h). The IdService last heard of it up to
  `TouchGranularity` plus `TouchInterval` before its last push, so the cache time plus the touch granularity plus the touch
  interval must stay below the active window (2 h), which is not after the eviction time: a stream the IdService stopped counting is
  resolved again, and a returning stream passes the limit check. With the defaults that is 1 h 31 min against 2 h. The prototype refuses
  a configuration that breaks it. The eviction time (2 days) is not what bounds the granularity.
* The Distributor needs no Ingester layout: `RegisterObjects` is routed by the hash of the route in the path, and a staging object is laid out
  by key bucket (`bits` from its configuration, 4.4), whatever the Ingester layout is. It needs a tenant's limit, to know its partitions, and
  the IdService layout, to group the touches by shard (5.3); both come from its configuration and the client.

### 5.2 Staging object format

Requirement: a shard reads exactly its data with one range GET and takes in the lines of its streams without reading them.

```
object  := header frame*
header  := "CPB4" bits(u8) nGroups(u32) { bucket(u16) offset(u64) length(u32) }*
frame   := bucket(u16) payloadLen(u32) payload                one per non-empty key bucket, in bucket order
payload := tenants  streams { tenantIdx id(u64) record }*
record  := form(u8) count(uv) plainLen(uv) bodyLen(uv) crc32c(body)(u32) body
plain   := { tsDelta(zigzag) lineLen(uv) line [metaLen(uv) meta] }*count      body := plain, or snappy(plain) when that is smaller
```

* **The lines are compressed once, by the Distributor, one record for each stream** (package `record`, snappy, which is also the compression of
  the chunk the lines end up in). The frame is not compressed. Everything after the Distributor copies the record's bytes: an Ingester replica
  keeps it as it is (5.5), and only a flush, which builds a chunk, reads the lines out of it. That is what keeps the cost of a line at the
  replicas, of which there are three for every shard, to a copy of its bytes: the staging object of the first design was a zstd frame, which
  every replica decompressed and compressed again to store.
* Bit 2 of `form` says that the entries carry structured metadata (`meta`, packed, after the line; empty for a line that has none). A
  stream whose lines have none pays nothing for it.
* Frames are self-contained, so a run of consecutive frames reads on its own.
* An entry carries the 8-byte stream ID and no labels. Labels live in the IdService. A stream that has one line in an object costs the 8-byte
  ID, a tenant index and about 12 bytes of record header besides the line.
* The number of records in an object is about the number of lines in it, not the number of streams in the cell (R1, Q18).
* `bits` and the bucket index (offset and length of each non-empty bucket) are registered with the StagingService, so no replica
  reads the header.
* Records are independent, so a frame is encoded in parallel with the others; the Distributor's encoding is one pass over the lines, snappy at
  about 500 MB/s a core. The object is bigger than a zstd frame of the same lines would be (snappy makes 3x of them, zstd 5x, and a record of a
  thin stream less than either), which the object store holds for the few minutes a staging object lives.

### 5.3 IdService (`CowboyIdService`, `pkg/idservice`)

Sharded by tenant partition (D28). The prototype has two shards by default.

**Partitions.** A tenant's streams are divided among `P` partitions, `P = clamp(pow2ceil(L / 100k), 1, 4096)` for a tenant whose
active-stream limit is `L`: a tenant of up to 100k streams, the default 5k included, is one partition. A stream is in partition
`id & (P - 1)`, the low bits of its ID. The ID is a function of the labels, so every caller finds the same partition for a stream, and
a collision chain (4.2) never leaves it, its slots differing only in bits 32 to 34. A request names one partition and is routed by
`ByPartition(tenant, partition)` (4.3), a point: the tenants of a cell spread over all the shards, the partitions of a large tenant
do too, and a split of a physical shard divides no partition, so the core needs no knowledge of how many shards there are.

**State.** Per stored stream: `(tenant, id) -> {labels, created_at, last_seen, inactive, partition}`, `partition` being the one it is
counted in; per `(tenant, partition)`: a counter of **active** streams; per tenant on the shard: a counter of displaced streams, which
only says whether a chain of the tenant on this shard may have a hole in it, so a tenant whose partition count changed needs no more
than one; two indexes by `last_seen` over the shard's rows, one over every stored stream (for eviction) and one over the active streams (for demotion, so it never walks
the inactive majority).

**The limit** is enforced per partition, on that partition's counter: it admits at most `L` active streams if the tenant has one
partition and `ceil(1.01 L / P)` otherwise. Streams are spread by hash, so the count of a partition deviates from `L / P` by about
`sqrt(L / P)`, 316 streams (0.3%) at 100k, and the busiest of 512 partitions by about 3.5 times that, a little over 1%. The slack of 1%
covers it: a tenant is not refused below about `0.99 L`, and none is admitted above `1.01 L` (plus a stream per partition of
rounding). Nothing is shared between partitions, so no request crosses shards and no shard waits for another.

**Callers** take `L` from the tenant's limits (the default limit unless the tenant has its own, 6), compute `P`, the partition of each
stream and the shard of each partition, and send one request per partition. A tenant larger than the default limit has a limit of
its own, so per-tenant limits (6) belong to this. A request carries the partition and the partition count it assumes. The core derives
the count from its own limits and refuses a request that assumes another, answering with its own: a limit that differs between a caller
and a core is an error, not a stream in the wrong place.

**Active and stored (D13, D14).** A stream is *active* while it was seen in the last `active_after` (2 h) and *stored* until
it was not seen for `evict_after` (2 days). Only active streams count against the tenant's limit. A stored inactive stream
keeps its ID and labels, so a flush that needs them, and a stream that comes back, are served.

Methods:

| Method | Kind | Behaviour |
|--------|------|-----------|
| `LookupStreams(tenant, [labels])` | read, followers allowed | For each stream: EXISTS with the ID, or UNKNOWN. An inactive stream is UNKNOWN, so the caller goes through `ResolveStreams`, where the limit is enforced. |
| `GetStreams(tenant, [id])` | **leader read** | The labels of each stored stream, active or not. Empty for an unknown stream. Its caller holds an ID created a moment ago, which a lagging follower would not know. |
| `ResolveStreams(tenant, [labels])` | update | Per stream: EXISTS (moves `last_seen` forward), CREATED, LIMIT (the partition's active streams are at its share of the limit; no ID), COLLISION (all eight slots taken), INVALID (the labels do not parse). The limit is checked before the collision. An inactive stream is reactivated with its same ID if the partition has room, and answers LIMIT, unchanged, if not. |
| `TouchStreams([(tenant, id, last_seen)])` | update | Moves `last_seen` forward (never past the core's own clock, never back). Answers whether the stream is known. An inactive stream is reactivated, or at the limit answered as unknown, which makes the Distributor forget it and resolve it with its next push. |
| `EvictStreams(active_after, evict_after, limit)` | update | One call, two phases: delete the stored streams not seen for `evict_after`, then demote the active streams not seen for `active_after`. A stream old enough to be evicted is evicted, never demoted first. Demotion starts at the eviction cutoff, so a backlog the first phase left behind stays active until a later call evicts it. |

`LookupStreams`, `ResolveStreams` and `GetStreams` each name one partition of one tenant. `TouchStreams` and `EvictStreams` are
addressed to a physical shard: a touch carries streams of any tenants, the core finds each row by `(tenant, id)` and its counter by the
row's partition, and answers as unknown a stream the shard does not hold; an eviction works over every partition of the shard, and the
collector calls every shard of the layout (5.10). A stream that comes back into a partition other than the one its row is counted in (the
tenant's partition count changed) moves to it, and the counters of both follow.

A core refuses a request that assumes another partition count than its limits give, or that has a stream outside the partition it names,
with an application error (`partitions_mismatch`, whose context carries the count the core expects, or `wrong_partition`), and does nothing.

The IdService hears of a stream up to `TouchGranularity` late (5.1), so a stream that went quiet is demoted between
`active_after - granularity` and `active_after` after its last push: 1.5 to 2 h with the defaults, an active window up to a quarter
shorter than 2 h, which makes the limit a little more permissive for streams that churn.

**Invariant.** `evict_after > max_pending_age + touch granularity`, because a flush needs the labels of every stream in its
data. With 12 h of unflushed data and 2 days of eviction the margin is 36 h. The prototype refuses a configuration that
breaks it, and defaults `evict_after` to `max(48 h, flush age + touch granularity + 1 h)`.

**Limits.** The tenant's active-stream limit (6), enforced per partition in `ResolveStreams` and `TouchStreams`. LIMIT becomes HTTP 429.

### 5.4 StagingService (`CowboyStagingService`, `pkg/stagingservice`)

Several Monstera shards, sharded by the hash of the route of the object path (`sharding.ByObject`, D30): the route is the second element of
`staging/<route>/<n>.cpb` (`sharding.RouteOf`; a path of another form is its own route). A shard owns the objects whose route hashes into
its key range, and every row it has is keyed by path, so a split or a merge of the service moves whole routes, which are whole cuts. It knows nothing
about Ingester shards: not how many there are, which are alive, or how they are laid out.

State per object:

* the **object record**, written once: `path`, `size`, `registered_at`, `bits` (4.4) and the **bucket index** (the offset and length
  of each non-empty bucket). Once every needed key is adopted nobody lists the object again, and the bucket index, the bulk of
  the row, is dropped (R10);
* the **marks row**, small and mutable (kept apart so a mark does not rewrite the index): three lists of **key ranges**, each sorted,
  disjoint and merged: `needed` (the keys of the non-empty buckets), `adopted` and `flushed`. A `flushed` mark counts as `adopted`
  too, so the two arriving in either order, or one of them lost, cannot leave an object that is flushed and still listed;
* the **pending index**, a row `(block, path)` for each block of the key space (the top 6 bits: 64 blocks) in which the object
  has needed keys that are not adopted yet. A row is deleted when `adopted` covers the needed keys of its block. It is a
  secondary index, rebuilt when a snapshot is restored. Each block also has a **head**, a bound that every live row of the block is at
  or after (a path, or "empty"), written in the transaction of the rows: a row below it lowers it, deleting the row it names moves it
  to the next live row, and `ListPending` scans a block from its head, not from its start, because rows are deleted from wherever
  they are and Badger keeps the tombstones, which a scan from the start would walk (R26).

Methods:

| Method | Kind | Behaviour |
|--------|------|-----------|
| `RegisterObjects(objects[(path, size, bits, buckets)])` | update, routed by the hash of the route of the first path | A batch of 1 to 64 objects of one route, applied as one: all of them or, if any is not valid or not in the shard's range (`bad_object`, `range_mismatch`), none. Each is idempotent by path and answers whether it was registered already. For each new one it writes the record, the marks row (`needed` from the buckets and `bits`) and one pending row for each block that has data. |
| `ListPending(key_lo, key_hi, after, limit)` | read, one shard | The objects with needed keys in the range that are not adopted there: for each, the slice `(path, offset, length, key_lo, key_hi)` covering the buckets that meet the range, so its range can be wider than the one asked for. It reads the pending rows of the blocks that meet the range, in order of (block, path), and the marks row of each; the object record only for an object that has something to give. `after` is where the last page ended, `next` says where the next one starts or that there is none. The range need not be aligned. |
| `ReportSlices(adopted[], flushed[])` | update, one shard | A mark is `(path, key_lo, key_hi)`, any range. Idempotent and commutative; a mark for an object that is not registered is ignored. The whole request is rejected, applying nothing, if a mark is malformed or its path does not belong to the shard (`range_mismatch`: the caller's layout is old, and it asks for the layout again). When an object's `flushed` covers its `needed`, the object is complete: its record, marks and pending rows are removed in the same transaction and it becomes deletable. |
| `ListDeletableObjects(after, limit)` | read, one shard | The completed objects in order of path, for the collector. |
| `DropObjects(paths)` | update, one shard | Forgets deletable objects after their staging objects were deleted. A path that is not deletable is left alone. |

**Details of the methods.** `ListPending` lists an object once, at the first block in the range where it has unadopted keys (its other
pending rows count as examined and give no slice); the `after` and `next` token is one byte, the block, then the path. A request
that fails is an `InvalidRequest` application error with a `reason` in its context: `range_mismatch` (a path that is not in the
shard: the caller's layout is old, and it asks for the layout again), `bad_range` and `bad_path` (a malformed mark: a bug of the
caller, not a reason to ask again) and `bad_object` (an object of a registration that is not valid: bits, buckets, path) and `bad_batch` (a registration that is not a batch of one route: none, more than 64, a path twice, or paths of different routes). The snapshot has the
sections `Objects`, `Marks` and `Deletable`, in that order; a restore refuses a snapshot that contradicts itself (marks without an
object, a bucket index that is there when `adopted` covers `needed` or missing when it does not, a pending row that the marks
do not imply).

**Adoption is a set (D8, D30).** An Ingester shard asks every StagingService shard for the objects in its range that nobody has
adopted, adopts them in its core (idempotent by path), and the `adopted` mark it owes takes them off the list. There is no cursor and
no order to agree on, so:

* a poll that misses a StagingService shard, or sees an object on both sides of a split, only delays or repeats the adoption: what is
  not adopted stays listed, and the core adopts a path once;
* nothing has to be recovered. A new leader lists again; what the core holds is the truth, and a mark that was lost is sent again
  from the core's outbox;
* the order the Ingester numbers its slices in is its own (5.5), and it is the same on every replica of the shard.

What it costs is writes: an `adopted` mark for each (object, Ingester shard) next to the `flushed` one, so twice the mark volume
(R11), spread over the StagingService shards. The pending index is by block, not by bucket, because an object has data in most
of its buckets: a row per bucket would be about a thousand rows per object, and a row per block is at most 64. Shards that share a
block share its rows, and one that is behind makes the others read them again: the rows are small, and the object record is read
only for an object that a shard has something to adopt of.

**Marks (D8).**

* An object is done when the union of the flushed marks covers every key that holds data. Marks are key ranges, so this holds
  whatever the shards are, whatever the object's `bits`, and even if the layouts changed meanwhile.
* **A mark never claims more than the shard holds.** A shard sends the key range of the slice it adopted, narrowed to its own
  range. After a split a child inherits a slice wider than itself and speaks only for its part, and so does a shard that is narrower
  than a bucket of an object. A slice with nothing for the shard is adopted and flushed at once and still reported.
* **Delivery is durable.** The Ingester core keeps an outbox of owed marks, both kinds; a mark leaves it only after the
  StagingService shard took it (5.5). A repeated mark changes nothing.
* **Volume.** A shard sends one `ReportSlices` per StagingService shard per report interval (default 2 s) with every owed mark, up to
  5,000 at a time. At 100 objects/s and 128 shards that is about 25,600 marks/s in all (12,800 `adopted` and 12,800 `flushed`), each
  a read-modify-write of a row of tens of bytes, shared among the StagingService shards (R11).
* **A slice keeps its path until its marks are delivered.** The core adopts an object path once. A purged slice forgets its path only
  when neither of its marks is owed any more, so an object whose `adopted` mark is stuck behind an unreachable StagingService shard
  is never adopted a second time, however long the shard is away, and the collector cannot delete an object that a new slice still
  has to download.
* An object that is never completed (a shard whose `flushed` mark never arrives) is **kept**, never deleted early. The failure
  is a leak, visible as the age of the oldest registered object, with the bucket lifecycle rule as the backstop (R12).

**Resharding.** A split or a merge of the StagingService moves objects by the hash of their path, with their marks and deletable
rows; the pending index is derived and rebuilt. A split or a merge of the Ingester changes only which blocks a shard lists: the
`adopted` and `flushed` marks are by key range and need no translation.

### 5.5 Ingester (`CowboyIngester`, `pkg/ingester`)

The core keeps no labels and no log lines. State: the slices, the clock, the owed marks, and one number for each stream that has been
flushed lately (its progress). It does not plan or fence flushes: which streams are flushed is the worker's business, and the core is
only told how far the streams and the slices are done.

**Slices.** A slice is the part of one staging object that this shard's range covers, one for each object path. The core gives it a
number when it adopts it, the next one, from 1: the numbers are the order the slices were adopted in, which is not the order the objects
were registered in, and every replica of the shard sees the same. Runs, finalization and the local store all go by these numbers.
A slice is ADOPTED (a pointer), then FINALIZED (everything in it is flushed). A finalized slice is purged after the retain period; its path is forgotten when its marks have been delivered.

| Method | Kind | Behaviour |
|--------|------|-----------|
| `AdoptSlices(slices)` | update | Adopts the slices it does not have: idempotent by object path, so two pollers that overlap, a poll that repeats and a StagingService shard that lists an object twice adopt it once. Each new slice gets the next number and the clock as `adopted_at`, and owes an `adopted` mark for the part of the object that this shard's range covers. A slice whose range does not meet the shard is rejected, and nothing is applied. |
| `FinalizeThrough(seq)` | update | Everything in the slices up to `seq` is flushed, as the replica that calls it holds them. Finalizes the slices up to it, in order. The core cannot tell which replica holds what, so the caller must name only slices it holds. Owes a `flushed` mark for each, and deletes the progress rows that the finalized prefix now says (`through` at or below it). Idempotent and monotone: a repeated or smaller `seq` finalizes nothing. |
| `AdvanceStreams(streams)` | update | Moves the progress of each `(tenant, stream ID)` forward to `through`, the number of the last slice of a run that was flushed. Monotone and idempotent: a `through` at or below the row, or at or below the finalized prefix, changes nothing. The whole request is rejected, applying nothing, if a `through` is zero or beyond the last slice adopted (`bad_through`). |
| `GetStreamProgress(streams)` | **leader read** | The progress of each stream, zero if it has no row, and the finalized prefix as of the same read. A leader read for a client, so that a caller that has just listed the slices does not read a state older than its listing; a replica's own worker reads it from its own core, after it listed the slices from that core, which only goes forward, so the number is not older than its listing either. A replica starts a stream at the larger of the two: a row is deleted once the prefix has reached it, and the prefix, which every record below it is flushed under, is a place where no run of the stream crosses. |
| `Tick` | update | Moves the clock to the time of the request, if that is later, and changes nothing else. |
| `ListSlices`, `GetProgress` | reads | `ListSlices`: the slices after a number that are not finalized, each with its `adopted_at`, and the clock and the finalized prefix as of the same read. The slices that are not finalized are all the slices above the prefix (`FinalizeThrough` finalizes from the front), so a worker that has listed the slices up to a number needs only the ones after it, and the prefix. `GetProgress`: the number of the last slice adopted. |
| `QueryRecent(tenant, matchers, range, cursor, max_bytes)` | read, followers allowed | One page of the lines that match, from the replica-local store (see Recent reads). Not a read of the replicated state. |
| `RunGC` | update | Purges the finalized slices that are older than the retain period. |
| `ListReports(limit, after_id)`, `AckReports(ids)` | read, update | The outbox of owed `adopted` and `flushed` marks, in order of id (twice the slice number, plus one for a `flushed` mark), after `after_id` so that a StagingService shard that does not answer cannot hold back the marks for the others. |

**The clock.** The core keeps a clock in its state: the largest request time any update has carried (`max(clock, req.Now)`, applied by
every update that the core applies, so it never goes back even if the leader's clock does; a request that the core rejects changes nothing, the clock included). A slice's `adopted_at` and `finalized_at` are values of it, and
`RunGC` purges by it. It is the only time a worker goes by. Every replica reads the same value at the same log index, and a slice
adopted from then on is adopted at the clock or later, which is what lets a replica know that nothing more can arrive for a time
bucket that is over. A worker sends `Tick` regularly so that the clock moves in a shard that gets no slices. Timers decide only
when a worker looks, never what it finds.

**Owed marks.** A small table keyed by a report number the core gives: adopting a slice owes one `adopted` mark and finalizing it owes
one `flushed` mark. A row has the object path and the key range, and exists until `AckReports` names its number. Purging a finalized
slice does not touch its reports. After a split a child inherits the slices and the marks still owed (restore keeps an owed mark whose range meets the
child, whole); the worker narrows each mark to its own range.

**Progress.** A table `(tenant, stream ID) -> through`, with an index by `through`: for a stream, the number of the last slice of its
last flushed run. Records of the stream in slices up to `through` are flushed. A run ends at a record, and the next run starts at the
stream's next one, so `through` is a place where any replica can start cutting the stream's runs and get the same ones (D32). A row
at or below the finalized prefix says nothing the prefix does not say, so `FinalizeThrough` deletes it, and a restore does not keep it: there is a row for each stream
that has had a run flushed since the prefix, about 100 B each (67,000 rows, 7 MB, per replica at the reference cell; 580,000 rows,
58 MB, at 50M streams, arithmetic). It carries no label and no line. A split child keeps the parent's rows; rows of streams outside
its range age out with the prefix, and two halves would merge by the larger `through` of each row.

**Workers.** Every replica runs one worker next to its core, on its node (D9). It has two kinds of parts:

| Part | Runs on | Does |
|------|---------|------|
| Download | every replica (a replica worker, from its own core) | Lists the slices that are new, from the core of its own replica, the ones after the last it has listed, and learns from the finalized prefix which of the slices it knows are done (it keeps the list of the others, and the answer of a replica that is behind moves nothing back); fetches up to `DownloadConcurrency` (16) adopted slices at once (the range GET, the decoding, the labels, the progress of the streams that are new) and appends them one slice after another, in the order of the slices, the streams of a slice at once (`AppendConcurrency`, up to 8, each to a file of its own), drops the streams outside the shard's range (a slice can be wider than the shard after a split), resolves labels from the IdService, reads the progress of a stream it has not seen before (`GetStreamProgress`, before its first record is appended), writes the lines to its local store on disk, purges local data after the retain period |
| Recent reads | every replica | Answers the core's `QueryRecent` from the local store |
| Poll | the shard leader | `ListPending` on every StagingService shard the client lists, all at once and each bounded by `PollTimeout` (2 s), so that a shard that is electing holds up its own objects only; then `AdoptSlices` with the objects the core does not have |
| Flush | the shard leader | Flushes the streams that are due, from its own local store, records their progress (`AdvanceStreams`) and calls `FinalizeThrough`; later the rate measurement (5.9) |
| Report | the shard leader | `ListReports`, then one `ReportSlices` for each StagingService shard that owns some of the objects (grouped by the shard of the route of the path), then `AckReports`; `RunGC` |

**Every replica holds the data.** Each replica downloads the shard's slices into a local store of its own, so any replica can answer
a Querier, and a replica that is in the Querier's zone does when the Querier has one (M1), and so that a new leader already has the lines it must flush. The
core does not know which replica holds which slice, so the leader finalizes through the slices **it holds**, and flushes the lines it
holds, on its own progress: a leader that is behind can never release a staging object whose lines it has not flushed. Replicas are
eventually consistent: nothing makes a replica wait for every slice its core lists before it answers a read (Q21).

The leader's parts are idempotent or conditional, because the shard workers of two leaders may overlap for a moment (3.1). The poll load on the
StagingService is `Ingester shards x StagingService shards / interval` regardless of the query rate (R9).

**Local store.** What a replica downloads is the records of the staging object, the bytes the Distributor made (5.2), and it keeps them as they
are: the number of the slice in front, and nothing read out of them. Every replica writes every line it holds (R28), and the volume of a
node counts its writes, so the records of the thousands of streams that a slice holds are not written as they come, each to a place of its
own (the first design did, a file for each tenant and stream, and a volume of 4,000 IOPS was the limit at 120,000 streams, R29). They wait in
memory, a few seconds (`SealInterval`, 5 s, or `SealBytes`, 32 MiB; a download seals as it goes, so a replica that has minutes of slices to read holds `SealBytes` of them, not all), and are then written as one **segment**, in one write, the records of each stream
together in a block, the blocks in order of (tenant, stream). A segment is read and never changed. The segments of a level are **merged**,
`MergeFanIn` (8) of the oldest into one of the next level, copying a stream's blocks next to one another with no record read: a stream that has a
line in every seal then has a few blocks for a run of an hour, not one for each of its lines, and a flush that reads the run reads a few places
(levels 0 to 2, segments of 5 s, 40 s and 5 min of data; each byte is written once for each level). The writes of the volume are
the segments, a few a second and tens of MB each, whatever the number of streams. In memory the store keeps the index (for each stream its
runs, its blocks and where they are) and the parsed labels of the streams are the worker's (below). The leader of the shard merges every level, because it flushes; a follower merges none by
default, and with `FollowerMergeLevels` 1 the lowest (level 0 into level 1), so that the leader it becomes inherits one segment of level 1 for each 8 of level 0 and not one for each seal of the window, for a read and a write of every byte
of that level on every replica (the volume takes a third as much again).

* **The store is derived.** It is cleared when the worker starts and rebuilt from the slices the core lists, by downloading them
  again (D21). So it needs no fsync and no crash recovery.
* **Which data counts.** A read says which slices count: those the worker holds, until the core has stopped listing them for the
  retain period, measured on the core's clock. A slice that does not count disappears from reads at once. The disk is given back
  later by a compaction that gives up the blocks whose records are all in no run still to be flushed, once the retain period has passed on the
  core's clock since they were flushed or since the core finalized their slices, a bounded number of streams per sync; a segment that has no
  block left is removed. A record is appended once: a slice that is downloaded again after a failure adds nothing to a stream it already reached.
* **A record costs what its lines make in a chunk.** The size of a run (D35) is the sum of the costs of its records, a record's cost being the
  bytes of its body, which is snappy as a chunk is, so it is worked out from the record alone, the same on every replica, and nothing is read back.
* **Not built:** sorted local blocks and a local label index, so a recent read evaluates the matchers over the labels of every
  stream of the tenant that has data, and reads the records of each in full.

**Flush (D27, D32).** A flush is a function of the replicated state. Every replica cuts the lines of a stream into the same *runs*,
by rules that read only the slices, the times the core adopted them at (`adopted_at`), the core's clock and the stream's progress, and
a run becomes the same chunks on every replica, whoever flushes it and whenever. A worker's own clock and memory decide nothing about
what a chunk holds or when a run closes.

The records of a stream, its lines in each slice in the order of the slices, that come after its progress are cut into runs:

* **A first line.** A run starts at the first record that is in no earlier run. The time the core adopted that record's slice, `a0`, is
  the first moment the stream is seen, and the run's age counts from it.
* **An age.** The run takes the records adopted before `a0 + FlushMaxAge`. A record adopted at or after that starts the next run.
* **A window.** The run ends at the end of the 12 h window of `a0` at the latest (the window of the Indexer, 4.1). A run never holds
  records of two windows, so a chunk does not span two Indexer units; `FlushMaxAge` need not divide the window. (The window is that of
  the adoption time. A line whose own timestamp is in another window is split off when the chunks are built, as ever.)
* **A size.** A run is closed after the record that makes the chunk it would be `ChunkTargetBytes` big, compressed (D35), so a thick
  stream flushes often, whatever its lines compress to. The store measures the run in blocks, as the chunk does: it keeps the
  position of the block being filled in the stream's file, and when the records since it make 256 KiB it reads them back, cuts them
  into a chunk's encoding and adds the size to the run's; the records after the last complete block count at the ratio of the blocks
  before them (or one byte for a byte until there is a block, which a run of a few lines never gets). The measure depends on the
  run's records alone, and a run is measured from its first record, so a replica that starts at a stream's progress measures the
  same. A record that cannot be measured (the file cannot be read back) is not appended, and the slice is downloaded again.
* **The clock.** An open run is closed when the core's clock is at or past its end (the age or the window, whichever is first) and the
  replica holds every slice that was adopted before that end: no slice adopted from now on can belong to it, so no record of it is
  still to come.

The first four rules look at the records so far and the next one; the last is a decision only the replicated clock can make. A thin
stream flushes one chunk for each run, at most `FlushMaxAge` after its first line; a line waits about half of that on average, and a
stream that lives for less makes one chunk whenever it started. Because the rules are fixed, the run that ends at a log index is the
same on every replica that has applied that index and holds the slices, wherever its cutting started, as long as that was a place
where a run had ended: a stream's progress.

A flush cycle takes the closed runs:

```
 1 close the runs that are over on the core's clock and whose slices this replica holds
 2 read the progress of the streams of the closed runs from the core, and drop the runs that another replica already flushed
 3 per closed run, in order of stream: read its records from the file, split them by window, and for each window sort and
   deduplicate them and cut them into chunks (a run closed by size is one chunk of `ChunkTargetBytes`, and is cut again only at four times that, 5.7)
 4 start the PUT of each chunk as it is built (a bounded number at a time); unless the flush is the first since this worker became the leader, or the one before it failed, it does not ask whether the object is there (a HEAD for every chunk), because it cannot be
 5 when all are up: Indexer AddUnits, the streams the worker has not told it about with their labels and the chunks of every (tenant, window) of the cycle, one request for each Indexer shard (at most 20,000 streams and chunks and about 512 KiB per request)
 6 record the progress of the runs in the core (AdvanceStreams, for each stream the last slice of its last run), and then count the
   runs as flushed (replica-local, in the store's index)
 7 FinalizeThrough(F): F is the highest slice such that every slice up to it is downloaded by this replica and no stream has an
   unflushed record (a record of a run that is open or closed and not flushed) in a slice up to it. The core finalizes those slices,
   and a staging object is released when its slice is.
   The worker reads which slices it holds before it reads what is not flushed: a slice enters the held set after its lines are in
   the store, so in this order a slice that finishes downloading in between cannot be finalized with its lines unflushed.
```

* **Progress is the checkpoint.** A replica that has lost its memory, a replica that takes over as the leader, a replica that starts
  from the slices the core still lists, and the old leader for the moment that its worker overlaps the new one's, read the progress of the streams they see before
  they cut their runs (`GetStreamProgress`, from the replica's own core, in batches), and start each stream at its next record after the larger of its
  progress and the finalized prefix that the same read returns. The core's
  numbers only move forward and always stand at the end of a run, so a replica that reads an older number only cuts runs that were
  flushed already, and finds their chunks up. Everything below the first slice the core lists is finalized, so it is flushed too.
  A new leader repeats nothing but the reads of the lines of runs that were closed and not flushed, and a `HEAD` per chunk of the
  ones that raced.
* **A run is recorded before its slice can go.** The worker calls `AdvanceStreams` after the Indexer knows the chunks, and counts
  the run as flushed only after it succeeded, so no slice is finalized past a run whose progress the core does not hold: a replica
  that starts after the finalization sees the row of every run that reaches into the slices it lists, and skips what is flushed.
* **No cut between runs.** The core finalizes a prefix of the slices, and the prefix needs no place where no run crosses it: a run
  is flushed whole, with its records in the later slices, and the progress rows tell a replica that starts there to skip them.
* **A slice waits for its slowest run.** `F` is held back by the oldest record of a run that is not flushed. A run closes at the latest
  `FlushMaxAge` after its first record, which is not later than the slice's own, so a slice, and the staging object behind it, is
  released at the latest `FlushMaxAge` (or at the window's end) after the last stream that started a run in it: the wait is bounded
  (R10).
* **Chunk keys are derived from content**: `chunks/<tenant>/<stream ID>/<from>:<through>:<checksum>`, with the checksum a CRC-32C
  of the chunk bytes. Building is deterministic, so the same run gives the same key.
* **A flush is idempotent, so nothing fences it.** Chunk PUT, `AddChunks` and `AdvanceStreams` can be repeated, and a run is counted
  as flushed only after the Indexer knows its chunks and the core has its progress, so a failure at any step leaves the run
  unflushed and the next cycle does it again. Chunks that nothing registers are orphans for the bucket's lifecycle rule to sweep.
* **Register before drop.** A run's chunks are registered in the Indexer before it counts as flushed. Its records stay on disk and
  readable for the retain period, as defence against a reader of the Indexer that is a little behind, and are then dropped from the
  store (the blocks that hold only such records are given up, and a segment with none left is removed), even though their slice may still be unfinalized.
* **The parameters are part of the plan.** `ChunkTargetBytes`, `FlushMaxAge` and the window length (12 h, D24) must be the same on every
  replica of a shard. With different values two replicas cut different runs and write overlapping chunks, which the query merge
  removes (R19).

**Recent reads (D29).** `QueryRecent` is a read method of the Ingester core that answers from the files of the replica's local store
only (D12), not from the replicated state, so any replica can answer it, a follower included; the Monstera client picks one at
random, or one in the Querier's zone if the Querier has one (M1). The worker never calls the StagingService or the core, so a read
costs the same however busy the write path is. A pushed line is visible after the next sync tick plus the download.

* **Pages.** A response ends at a size (default 4 MiB, at most 8 MiB) and never inside a timestamp, with an opaque cursor, the next
  stream and timestamp, for the next page; the streams come in ascending order of ID. The request payload limit of 1 MiB does not
  matter here, and the response stays well under the transport's 16 MiB message cap. A core read has no context, so a replica bounds
  a read with a timeout of 10 s.
* **The Querier** lists the shards with the Monstera client, as the GC workers do, asks every shard in parallel for pages until it has
  them all, and joins the pages of a stream. A shard that cannot answer fails the read: a result that is silently missing a shard
  would look complete.
* **Replicas are eventually consistent.** A replica answers with what it has downloaded. Two reads can get different recent data
  from different replicas, so a line that one read shows can be missing from the next, for as long as a sync interval plus the
  download, and a replica that has just started, or lost its disk, answers with less until it has downloaded again. The merge
  removes what both have. There is no check that a replica holds every slice its core lists (Q21).
  What does hold is that a line is never lost to a flush: a stream's chunks are registered before its lines count as flushed, so a
  replica that has dropped them leaves them in the Indexer.

### 5.6 Indexer (`CowboyIndexer`, `pkg/indexer`)

Per unit `(tenant, window, bucket)`: the streams seen in the window, their label postings, and the chunks of each stream.

* **Stream identity is the IdService ID.** The Indexer allocates nothing and resolves no collisions. It keeps a dense ordinal
  per stream inside the unit for roaring bitmaps; every external reference is the 64-bit ID.
* `KnownStreams(unit, ids)` (read): which of these IDs the unit has. The flush worker fetches labels from the IdService only
  for the rest.
* `AddStreams(unit, [(id, labels)])` (update): idempotent; a stream the unit has is left alone. Batched to fit an update
  (a flush can carry 100k new streams, about 30 MB of labels).
* `AddUnits([(unit, [(id, labels)], [(stream ID, [chunk ref])])])` (update, sent to a shard: the flush groups its units by the shard of their keys, as the Distributor
  groups its touches): `AddStreams` and then `AddChunks` for every unit of the request, in one commit, all or none. A flush of a few thousand runs is a few
  commits of the shard, where one or two for each tenant it touched were more than half of all the commits of the cell. The worker defines a
  stream with its chunks unless it has told the Indexer of it already (it remembers a few million, in the unit it told it for), so `KnownStreams` is not
  asked on the flush path; if the Indexer says a stream is unknown (`unknown_stream`) the worker forgets what it remembers and sends the flush again with every stream
  defined. A unit outside the shard's range refuses the whole request.
* `AddChunks(unit, [(stream ID, [chunk ref])])` (update): a chunk ref is `(from, through, entries, size, checksum)`; the object key
  is derived from it, so no path is stored. Idempotent by (stream, from, checksum). Every stream ID must be known to the unit. At
  most 20,000 chunks per update.
* `SelectChunks(unit, matchers, range, limit, cursor)` (read, leader-only): for each matching stream, its labels and the chunks
  that overlap the range, oldest first. Paged: a page ends after the stream that brings it to `limit` chunks, so the chunks of a
  stream are never split across pages, and the cursor of the next page is in the response.
* Planned: `DropChunks` and `DropWindow` for retention, label and series APIs, `GetStats` for query limits.

The flush worker supplies labels, which come from the IdService; the Indexer only indexes them (Q14). A chunk carries only
lines: the labels of its stream are in the Indexer, which Raft replicates, and in the IdService for as long as the stream is stored.
There is no copy of them in the object store, so an Indexer unit cannot be rebuilt from the chunks alone (Q19).

A query fans out to the `B` units of each window in parallel, grouped by Indexer shard (one request per shard per window).
Registration happens at flush, so the first flush of a unit after a window boundary registers all its streams: a burst of
labels (R5).

### 5.7 Chunks, DataObjects and when to flush

* **Format of the prototype: the classic Loki chunk** (D19): the lines of one stream in time order, Loki's chunk format V4 with
  Snappy, 256 KiB blocks (Loki's defaults), cut at 2.5 MiB compressed (D35), imported from Loki's `chunkenc` (D25). A run is cut to that
  size before it is flushed (D35), so a run is one chunk, and the flush cuts a run itself only at four times the target, for one
  record that overshoots by far. One chunk is one object. Each chunk is checked against the size and the checksum the Indexer holds before it is decoded. A stream with data in
  a flush gets at least one chunk, so the number of objects follows the number of streams (section 8, R3).
* **The target: DataObjects.** One tenant, one window, logs sorted by `(stream ID, timestamp)`, zstd, with a streams section holding
  the labels, 512 MiB compressed, imported from Loki's `logsobj` and sections (Q4). One object holds many streams, which is why
  streams of a tenant stay collocated (4.5): one shard's flush then writes few, large objects.
* **When to flush.** A stream on its own (D27, D32, 5.5): its run closes when the chunk of the lines that were not flushed is `ChunkTargetBytes` big (D35),
  `FlushMaxAge` after its first such line (the design's default is 2 h; it may differ per tenant class), or at the end of the 12 h
  window of that line, whichever is first. A chunk never crosses a window, so no run does. `FlushMaxAge` trades local disk, staging
  retention and the time to rebuild a replica (higher is more) against the number of chunks of thin streams and their size (lower is
  more, and smaller). With DataObjects the unit of flushing is the (tenant, window) on a shard, as one object holds many streams.
* **Order, duplicates, late data.** The flush sorts by (stream, timestamp); out-of-order lines in the pending set need no special
  handling. Duplicates (D22) are dropped at flush and again at query merge. Late data for a window that already has chunks
  produces additional chunks; the Indexer allows many chunks per stream per window.
* **Compaction** is optional. Within a window each stream lives on one shard, except across a mid-window spread widening, where
  the two shards' chunks for the stream are time-disjoint, so chunks never overlap on a stream and correctness does not depend on
  compaction. Compaction would only help small-tenant cost and latency.

### 5.8 Querier

Each Querier is its own coordinator. It parses with `syntax.ParseExpr`, validates limits, plans windows and the shard set, and
runs the read path of 2.3. The Loki v1 `ShardMapper` and `RangeMapper` rewrite the query into sub-queries, and a Cowboy
`Downstreamer` runs them as goroutines bounded by a per-tenant semaphore (later across Queriers). Time is split by window and
step. A shard `i of N` maps to a range of stream-ID buckets, so the parallel unit is the storage unit. Per-query limits,
retries with zone-aware replica failover, and bytes-read limits (from `GetStats`) are kept; the queue, scheduler and shuffle
sharding are dropped. The engine is plugged in through a `logql.Querier` and a `logql.Limits` with the tenant in the context.
The `logql.Querier` does the real work: it applies the pipeline and extractor over ingester streams and over object sections.
The prototype has its own evaluator (a stream selector and `|=`, `!=`, `|~`, `!~` line filters).

### 5.9 Dynamic stream sharding (not built)

A stream that is too fast for one Ingester shard is split by the IdService, as Loki does with `__stream_shard__`.

* The IdService row of a stream gets `shard_count` (default 1). `LookupStreams` and `ResolveStreams` return it.
* If `shard_count = n > 1`, the Distributor treats the stream as `n` sub-streams: its labels plus `__stream_shard__=i`. Each is an
  ordinary stream with its own ID, so a different shard key and a different Ingester shard. The Distributor spreads lines over
  them and refreshes `shard_count` after `ShardRefresh` (default 1 min).
* The Ingester worker measures bytes per stream over 1-minute buckets from its local store (it sees every stream of its key
  range, so no cross-shard aggregation). It asks the IdService to raise `shard_count` to `ceil(rate / limit)` when the 10-minute
  average exceeds the limit or the 1-minute rate exceeds twice the limit, and lowers it after an hour under a quarter of the
  limit (Q9).
* `__stream_shard__` is an ordinary label for the Indexer. Sub-streams count against the tenant's stream limit, as in Loki.

### 5.10 Collectors

Stateless workers (interim: in the gateway process, through the client).

* **StagingGC**: for each StagingService shard the client lists, `ListDeletableObjects`, delete the staging objects from the object store,
  then `DropObjects` with their paths. The shards are collected at once. A shard's page (1000 objects) is cut into requests that go out
  together: batches of `DeleteBatch` objects (default 100, at most S3's 1000) to a bucket that can delete in batches
  (`objstore.BatchDeleter`, S3's `DeleteObjects`), one object each to a bucket that cannot; `Concurrency` (default 16) bounds the requests
  in flight, all shards together. A request is the unit of parallelism, so a page that is one request keeps one in flight on its shard.
  A shard lists its next page after it has dropped the last. A crash between the delete and the drop leaves a record of an object that
  is gone, which the next pass deletes again (deleting a missing object is not an error). An object it cannot delete, or a whole batch
  that fails, stays on the list and does not hold up the others. Orphans (an object PUT and never registered) are left to a bucket
  lifecycle rule (for example 7 days). Collectors do not coordinate: each gateway runs one and they list the same objects, so more of them repeat the work and do not speed it up (they do no harm: deleting a missing object is not an error, and `DropObjects` forgets only what is still listed).
* **IdServiceGC**: for each IdService shard the client lists, `EvictStreams(active_after, evict_after, page)` until nothing is left; the shards
  at once, as StagingGC does.
* **Retention** (not built): reads expired windows page by page, deletes the objects, then drops them from the Indexer.

## 6. Stream limits

The IdService enforces a tenant's active-stream limit `L` (D14), per partition (D28, 5.3). A tenant of up to 100k active streams, the
default `L = 5k` (D17) among them, is one partition and one counter, so its limit is **exact**: it is never rejected below `L` and never
admitted above it. A larger tenant has the limit as a share per partition, and it holds to within about 1% (5.3).
Two properties are required (D16): a tenant is never limited below its promise, and a miscalculation cannot seriously hurt downstream
components.

* **Active window.** The limit counts unique streams seen in the last 2 h (D13), by arrival time (`req.Now`), not the log line's
  timestamp. A stream that leaves the window is demoted and counts again only if it comes back and the tenant has room (5.3).
* **Limits are configuration of the core** (`MaxStreamsPerTenant`, the same for every tenant). Per-tenant limits as replicated rows,
  set by the classifier, are designed and not built; a core never takes a limit from a request.
* **Changing a limit.** A limit that crosses a power of two of 100k changes `P`. A stream keeps its ID, and half of them are in another
  partition: each registers there with its next push (a touch of a stream the new shard does not hold is answered as unknown, which makes
  the Distributor resolve it again), and its old row counts in the old partition until it is demoted, up to an active window (2 h).
  A tenant's count can include some streams twice for that long, and the old partitions, whose share fell, may refuse new streams
  meanwhile. It is an operator's change and rare; the imprecision is accepted.
* **New-stream creation rate.** A live-stream limit alone does not bound the Indexer under churn: a tenant that keeps replacing
  its streams reaches `L + creation rate x 12 h` distinct streams per window with never more than `L` active. A cap on new
  streams per second, a token bucket on `req.Now`, goes with the limit (designed, not built; Q8). For a 5k tenant, a cap of
  about 5 times the replacement rate (about 3.5 per second, burst 500) allows at most about 155k distinct streams in a
  window. A tenant's cap is divided among its partitions like its limit.
* **Ceilings** that keep a wrong input from propagating: the limit (rejects the tenant's new streams with 429); the creation-rate
  cap per tenant (rate, 429); about 1M streams per Indexer unit (alert only: refusing at flush would strand data, so raise `B`
  for later windows).
* **Capacity.** If all 16k tenants held their default 5k, the promises add up to 80M streams, 1.6 times the 50M target. Either
  the cell is sized so the promises fit, or it is overcommitted on purpose and monitored (Q8). Export committed and active
  totals.
* **The load is divided by the shards.** The lookups, resolves and touches of a tenant land on the shards of its partitions, and the
  stored rows (about 360 B each, 2 days of them: at least 6M to 10M distinct streams per 12 h window at profile A, D18) are divided
  among them. The cell's reports are still `Distributors x streams / granularity`, 24,000 a second at profile A, 88,000 at B and
  670,000 at C (25 and 50 Distributors, once per 30 min each); sharding divides them and does not reduce them (Q23). The model, which
  takes the partitions to spread evenly, has at the 5-minute peak, per shard, 23,600 touched streams a second and 0.62 MB/s of Raft
  payload at A (one shard), 21,900 and 0.55 MB/s at B (4 shards), 20,800 and 0.54 MB/s at C (32 shards), against the 50,000 rows a
  second it assumes a shard updates. The spread is even when tenants are many, or when a large tenant has several times as many
  partitions as there are shards; the shard counts leave room for what is not (the model keeps the peak under 60% of the limit). A
  partition holds at most about 100k active streams, so one costs a shard at most about 1,400 touches a second at 25 Distributors.

Raising the limits is measured, not guessed: a load test steps the active total up (2M, 10M, 25M, 50M, then beyond) and records
at each step the registration and lookup latency, core apply time and snapshot size, Distributor cache memory and warm-up,
Indexer unit sizes and `AddStreams` time at the window boundary, selector latency, and flush duration (Q7).

## 7. Consistency and failures

### 7.1 Invariants

* **Ack.** A push is acknowledged only after the staging object is in the object store and its registration is committed on a
  Raft quorum. An acked push is durable and discoverable.
* **At-least-once.** Every update is idempotent or conditional: registration by path, adoption by path,
  slices by path, marks by union, `AddObject` by path, `AddStreams` by ID.
* **A flush is idempotent.** Chunk keys come from content and `AddChunks` is idempotent, so a repeated flush, or two flushers at once, writes the same objects and registers the same chunks (5.5).
* **Register before purge, read Ingesters before the Indexer.** Any data absent from the Ingester response was flushed, hence
  registered, before the Ingester was asked, so the later Indexer read sees it. Data flushed between the two reads appears twice
  and is removed by the merge. The retain period covers a deposed Indexer leader (M3 closes it).
* **A line a query has shown stays shown**: it is in every later result, also while a flush moves it from an Ingester to an object.
  A push may be invisible for a short time (D12), but never flickers.
* **Marks never claim more than the shard holds** (5.4), and an object is deleted only when every bucket that holds data is
  flushed.
* **Labels outlive data.** `evict_after > max_pending_age + touch granularity` (5.3).
* **Chunk keys are content-derived**, so a repeated flush writes the same objects and a failed flush never deletes a chunk (5.5).
* **A slice is finalized only when it is flushed**: every stream with lines in it has registered its chunks, and the replica that
  finalizes it holds the slice (5.5).

### 7.2 Failure modes

| Failure | Effect | Handling |
|---------|--------|----------|
| Distributor crash before ack | Orphan staging object, possibly registered. The client retries. | Duplicates are dropped at flush and merge. The lifecycle rule sweeps orphans. |
| Object store PUT fails | The buffer's pushes fail with 503. | Client retry. |
| Registration fails | The orphan object is deleted; the pushes fail. | Client retry. |
| StagingService leader election (seconds) | Pushes whose object hashes to that shard stall or fail; the shards cannot list or report its objects until it is back. | Retries, deadlines; Raft timing (M4). |
| `RegisterObjects` double-applied | None. | Idempotent by path. |
| Ingester replica loses its disk | It serves less until it has downloaded again. | Re-download the slices the core still lists, from the object store, within its AZ. |
| The Ingester leader dies mid-flush | The runs it did not finish stay unflushed. | The next leader cuts the same runs and builds the same chunks, finds the ones that are up, and writes the rest. Nothing overlaps. |
| Two replicas run the leader's work briefly | The same work is done twice. | The same chunks, found up the second time; updates are idempotent; contexts are cancelled on role or term change. |
| Indexer leader deposed but still serving | A stale read for about 2 s. | Retain period, M3. |
| Object store outage | Pushes fail; queries still serve local data. | Backpressure at the Distributor. |
| AZ loss | Two of three replicas per shard remain. | Quorum holds; leaders re-elect. |
| A shard never reports a `flushed` mark | Its staging objects are kept. | Alert on the age of the oldest registered object; the lifecycle rule is the backstop; if it expires first, the data is lost. |
| An IdService shard unreachable, or its leader elected | New streams of the partitions on that shard cannot be registered and their touches are delayed (a touch that fails is sent again at the next interval). Lookups of known streams are served by followers, cached streams still push, and the other shards are not affected. A tenant of one partition has no new streams while its shard is out; a large tenant loses `1 / shards` of them. | Retry, 503. |

## 8. Sizing

Cowboy is sized per cell. Three profiles bracket the range: **A** today's largest cell, **B** the throughput target (2x A), **C**
the throughput target plus the cardinality target.

| Assumption | A | B | C |
|------------|---|---|---|
| Raw ingest I | 5 GB/s | 10 GB/s | 10 GB/s |
| Active streams N | 2M | 4M | 50M |
| Distinct streams per 12 h window | 6M to 10M | 12M to 20M | 150M to 250M |
| Stream mix | thick, 2.5 KB/s average | same | same thick streams plus a low-rate tail |
| Tenants | 16k | 16k | 16k |
| Average tenant spread | 2 shards | 2 | 2 |
| Distributors D | 25 | 50 | 50 |
| Ingester shards S | 64 | 128 | 128 |
| Nodes (R = 3, 8 replicas per node) | 24 | 48 | 48 |

Common: staging compression 3x, final compression 8x for DataObjects and about 4x for classic chunks (assumed), staging object cut at 128 MiB raw or 250 ms (D33), a cut into 4 objects (D34), 200 MB/s per Distributor,
average line 150 B, labels about 300 B per stream, Indexer state about 360 B per stream per window, `max_pending_age` 2 h
(12 h as the upper bound).

| Quantity | Formula | A | B and C |
|----------|---------|---|---------|
| Staging PUTs | max(I / 128 MiB, D / 0.25 s) x objects per cut (4) | 400/s | 800/s |
| Staging PUT cost per day | $5 per million | $173 | $346 |
| Staged bytes | I / 3 | 1.7 GB/s | 3.3 GB/s |
| Slice per shard per flush | a cut (200 MB/s x 0.25 s = 50 MB raw) / S | 0.8 MB raw | 0.4 MB raw |
| Slice GETs | cuts x S x R (an object has S / 4 slices) | 19.2k/s | 76.8k/s |
| Slice GET cost per day | $0.4 per million | about $660 | about $2.65k |
| Same, if one range GET serves all replicas of a node | / replicas per node | about $83 | about $330 |
| StagingService Raft log, over all its shards | PUTs x (bucket index at 1,024 buckets + up to 64 pending rows) + marks, `adopted` and `flushed` (R11) | about 1.1 MB/s, plus the marks | about 2.2 MB/s, plus the marks |
| Ingester Raft log per shard | PUTs x (slice pointer about 100 B + flushed mark about 30 B) | 100 x 0.13 KB = 13 KB/s | 200 x 0.13 KB = 26 KB/s |
| Final bytes, classic chunks (prototype) | I / 4 | 108 TB/day | 216 TB/day |
| Chunk objects | streams x chunks per stream per day (a 2.5 KB/s stream fills a 1.5 MB chunk in about 40 min, 36 a day) | about 72M/day | about 144M/day in B; 450M to 650M/day in C (two windows x 150 to 250M distinct streams, plus the thick streams) |
| Chunk PUT cost per day | $5 per million | about $360 | about $720 in B; $2.3k to $3.3k in C |
| Indexer chunk references per window | chunks per window x about 50 B | about 36M, 1.8 GB | about 72M, 3.6 GB in B; 225M to 325M, 11 to 16 GB in C |
| Final bytes, DataObjects (the target) | I / 8 | 54 TB/day | 108 TB/day |
| DataObjects, bulk | I / 8 / 512 MiB per day | about 100k/day | about 200k/day |
| DataObjects, small-tenant tail | tenants x spread x 24 h / `max_pending_age` | 384k/day at 2 h, 64k/day at 12 h | same |
| Staging bytes in the object store | staged rate x (pending age + 1 h) | 18 TB (2 h cap), 78 TB (12 h) | 36 TB, 156 TB |
| Local disk per replica (the store of 5.5) | at most staged rate per shard x pending age | 26 MB/s x 2 h = 190 GB (1.1 TB at 12 h) | same |
| Indexer state per window | distinct streams x 360 B | 2.2 to 3.6 GB | 4.3 to 7.2 GB in B, 54 to 90 GB in C |
| Indexer state, 30 days, x R | 60 windows x R | 0.4 to 0.65 TB | 0.8 to 1.3 TB in B, 10 to 16 TB in C |

The local disk row assumes everything waits for the full pending age. A slice is released when its thinnest stream flushes, and the flushed lines of
the other streams leave the disk after the retain period, so the disk holds about the staged rate of a pending age of the thinnest streams plus
the unflushed lines of the others: far lower when most of the bytes are in thick streams.

What it says:

* **Staging through the object store beats replicating data through Raft by 10x to 20x** on transfer cost (carrying the staged
  bytes through Raft at $0.02 per GB across AZs would cost about $5.8k per day in A and $11.5k in B), before counting leader load.
* **The expensive line is slice GETs**, because it grows with shards x replicas x flush rate. It is a request-count cost, not a
  bandwidth cost: with 30-day retention they are 20% to 40% of the final-object storage bill. The latency bound (D33) sets the flush
  rate, so the lever of fewer, larger staging objects is not there: a 250 ms buffer makes cuts of 20 MB at the reference cell and
  costs about 2.7 times the GETs of a 1 s one. Cutting a buffer into several objects by key range (D34) is the opposite of a lever
  here: it leaves the GETs alone, because a shard reads only the objects that overlap its range, and shortens each write. The levers
  are node-coalesced fetch (one range GET for adjacent replicas of a node, which divides the GETs by the replicas per node,
  constrains placement and is not in the baseline) and fewer shards (per-shard load is only about 78 MB/s).
* **With classic chunks the object count follows streams, not bytes or tenants**: at least one chunk per stream per flush, so tens
  of millions of objects a day in A and hundreds of millions in C, against hundreds of thousands with DataObjects. The PUT cost is
  tens of times the staging PUT cost, and the Indexer holds a reference per chunk. This is the price of the format the v1 engine
  supports fully, and the reason DataObjects stay the target (Q4).
* **With DataObjects, in a mixed cell the object count is dominated by the small-tenant tail**, not by bytes. A 7-day query for a
  small tenant reads up to about 84 objects at a 2 h age cap or 14 at 12 h. `max_pending_age` can be set per tenant class.
* **A staging object waits for its thinnest stream.** An object holds lines of many streams and is kept until every shard that holds data of
  it has flushed all of them, so one stream that flushes by age pins the whole object. Object lifetime is therefore bounded by
  `FlushMaxAge`. With 12 h this drives R10.
* **Push latency is the buffer and the write (D33).** A push waits for the cut (half of 250 ms on average), then for its object to be
  encoded (about 0.1 s for 80 MB at 800 MB/s on four cores, estimate), PUT (35 ms plus the size at about 100 MB/s, calibrated on
  WarpStream's 1 MB files, which take 44 ms on average and 99 ms at p99) and registered (about 15 ms, estimate), on top of the
  Distributor's own 0.13 s: 0.38 s on average and 0.51 s at worst at the reference cell, 0.42 s and 0.55 s at the 5-minute peak,
  against 0.51 s today. At 200 MB/s per Distributor (A, B and C) one object per cut is 50 MB and the mean is 0.5 s, 0.59 s at the
  peak, which is over today's. Those profiles cut each buffer into 4 objects (D34): 0.40 s on average and 0.53 s at worst, 0.45 s
  and 0.58 s at the peak, for four times the PUTs and no more GETs. The other way to the same latency, a shorter buffer (100 ms keeps
  B at 0.35 s), makes 2.5 times the objects and 2.5 times the GETs. A StagingService election stalls the pushes of the cuts whose route hashes to that shard for seconds, a share of 1 / shards of the pushes, whatever the objects per cut.
* **Indexer state follows distinct streams per window, not bytes.** Churn dominates: a lifetime registry instead of per-window
  units could save at most `1 / f`, 20% to 33%, which does not justify giving up `DropWindow` as retention.
* **Scaling down must work.** The smallest cell is three nodes, one per AZ, with a few shards; nonclustered mode is the
  development setup.
* **What the prototype took for profile A (measured, `tools/dev/k8s/README.md`).** 24 nodes, 24 gateways, 64 Ingester shards, 5.9 GB/s of lines pushed by 75 k6 pods: no push
  failed, a push took 0.47 to 0.49 s on average and 1.3 to 1.5 s at p99. The nodes used 12.3 cores and 2.1 GiB each (50 cores and 8.4 GiB for each GB/s) and a gateway
  3.5 cores and 1.0 GiB (14 cores and 4 GiB for each GB/s), a gateway took 245 MB/s where the table has 200; the load's lines compress 36 times in the local store, so a
  volume wrote 93 MB/s (0.38 of the push rate), and real text in thin streams was measured at 1.1 (R29). About 66 cores and 12 GiB for each GB/s, 100 vCPUs and 25 GiB to provision, are
  $3.3k a month a GB/s on c7i at list prices. The object store saw 105 staging PUTs a second (a gateway cuts every 250 ms whatever the load) and, from cuts x shards x replicas, 20,000
  slice GETs a second: the GETs grow with the square of the rate, and at 5 GB/s cost as much as the CPU (R2). The load test's streams are 2,688 thick ones, not the 2M of the table, and
  it has no read path: these are the costs of ingestion on the prototype, and of the stand-in store (SeaweedFS, 6.6 cores a GB/s), not a cell's.
* **The same components in the five largest prod cells (Grafana Ops, 2026-12-05, one-day averages, per GB/s of `loki_distributor_bytes_received_total`).** The components that Cowboy
  replaces: distributors, partition ingesters, ingest-limits (the stream limits that the IdService holds) and WarpStream (agent write, read and jobs, and the control plane).
  CPU used 200 to 320 cores for each GB/s (the largest cell, 1.9 GB/s on average and 2.7 at its peak, 201: distributors 39, ingesters 131, limits 7, WarpStream 24), memory
  working set 950 to 1,650 GiB, requests 360 to 970 vCPUs and 980 to 2,290 GiB, 120 to 285 pods. Cowboy's 65 cores, 12 GiB and 8 pods are 3 to 5 times less CPU and 80 to 135 times less memory;
  at list prices (m7i on demand, the larger of the CPU requests and a quarter of the memory requests) the cells are $13k to $35k a month a GB/s against $3.7k. Not in either: the queriers (Cowboy
  has no read path), the logline index builder and compactor (75 and 465 cores in the largest cell, which the Indexer and the DataObjects would replace), the object store (the chunks and staging objects are
  assumed comparable) and WarpStream's own fee. The cells' ingesters also serve recent reads, and the load test's lines and streams are simpler than theirs: expect Cowboy's CPU to rise on real traffic.
  Read again for cell 021 alone on 2026-12-06 (one-day averages, 1.685 GB/s received): 208 cores for each GB/s (distributors 40.8, ingesters 132.8, limits 7.9, WarpStream 26.4), 1,044 GiB of working set and 428 vCPUs
  requested; the index builder and the compactor add 347 more cores for each GB/s (554 in all).

* **What the prototype took with realistic traffic (`tools/dev/loadgen`, `tools/dev/k8s/README.md`, "The realistic load").** The same cluster, 12 nodes and 12 gateways on volumes of 250 MB/s and
  4,000 IOPS, with lines of nine kinds of services (a mean line of 830 B, which compresses 3.2 times with snappy), 3,702 tenants with the shares of the largest prod cell's, and 120,000 streams, thick and
  thin. In its best window, 1.42 GB/s of lines with the volumes 98% busy, it used 106 cores for each GB/s (nodes 91, gateways 15) and 26 GiB of resident memory (nodes 19, gateways 8), against
  65 cores and 12 GiB for the lines of the first load test (the stand-in object store is not counted in either): 1.9 to 3.0 times less CPU than the five prod cells for each GB/s of the bytes their
  Distributors receive, or 2.4 to 3.8 times for each GB/s of lines (a fifth of those bytes are structured metadata, which the prototype drops). The volumes wrote 1.1 times the push rate
  (the stored records are 0.29 of the plain lines, three copies of them, and the logs of Raft and Badger). It did not hold the 2 GB/s it was offered: over 30 minutes it took 0.72 GB/s on average, 1.42 in the
  best five and 0.55 in the next ten, with 3.6% of the pushes failed (R29); at 300,000, 1M and 2M streams it took 0.3 to 0.5 GB/s before the volumes and Raft stalled. The 120,000 streams are 0.06M for each GB/s, against
  the 1.2M of the prod cell: the stream count the volumes allow is not the cell's.

* **What the prototype takes after the segment store and the records made once (`tools/dev/compose/bench.sh`, one laptop, 14 cores and 7.7 GB of Docker VM).** Three nodes
  (two Ingester shards, one Indexer and one StagingService shard, two IdService shards) and one gateway, the realistic load with structured metadata (815 B of line and 193 B of
  metadata on average, 3,702 tenants, 72,000 streams: the prod cell's 1.2M for each GB/s). Over a window of 210 s it took 74.9 MB/s of lines and metadata (the VM's disk is what stops it
  there), no push failed, a push took 191 ms on average and 410 ms at p99, and the processes used **16 cores for each GB/s** received (12 on the nodes, 5 on the gateway; 20 for each GB/s of lines alone)
  and 51 GiB of resident memory (a collection for each 2x of live data, under a limit: the live heap is a quarter of it). A run of 14.5 minutes at 68 MB/s, with no push failed, took 17.5; with the
  flush age at an hour, so that no chunk is built in the window (what receiving and keeping the records costs), 11 (7 and 5). Two nodes stopped and started one after the other under load failed 5 pushes
  of 269,000. The tree before this work, on the same machine and the same load without the metadata, took 22.5 MB/s at 85 cores for each GB/s (75 and 10), with the VM's disk at 16,000 writes a second
  of 12 KiB (a write for each stream and slice) and the CPU idle: 5.2 times the cost for each GB/s of what the Distributors count, 4.3 times for each line (it carried no metadata), at 3.3 times the rate.
  The nodes' own volumes saw 3.0 segments and 83 Raft commits a second, and 2.2 times the push rate in bytes, of which merges are 0.6 (R28). The VM's disk counted 7,700 writes a second of 35 KiB,
  because the kernel splits the sequential writes of megabytes into pieces of 26 KiB (the idle cluster does 226 a second); a volume that counts a sequential write of up
  to 256 KiB as one I/O (EBS) would count about 1,000 a second for the cluster (an estimate from the bytes, not a measurement). Against the five largest prod cells (201 to 323 cores for each GB/s of the bytes their Distributors receive) the
  same CPU is 12 to 20 times less, or 10 to 16 if the cluster's cores are taken to be 1.25 times as slow as the laptop's (the same load took 106 cores for each GB/s on the cluster and 85 here, on the first design).
  The largest part of what the nodes still spend is the flush (46% of a node's CPU in a window with flushes: building the chunks 30% and reading the runs back 14%), then the Raft apply and Badger (10-15%).
  What is not in the figures: the object store (a directory here), the queriers, and the cost of the idle cluster, 0.36 cores of the 1.2.

* **What a change of leader costs, and what the cluster takes (`tools/dev/compose/failover.sh`, `tools/dev/k8s/failover.sh`; the node that leads the most Ingester shards is killed under the realistic load).**
  *On compose* (one machine, 3 nodes, 4 Ingester shards, 5 min of flush age and 1 min of retain, 30 MB/s, 48,000 streams) the killed node led two shards. The new leaders were elected 6 to 8 s later (Raft's
  election and heartbeat timeouts are 2 s each), their workers started within a second, polled at once, and ticked a second after that. Adoption of staging objects stopped for 7 to 8 s, and the first flush of
  each came 11 to 12 s after the kill, with 14 to 17 s between the flushes on both sides of it. In two runs, where the killed node also held a StagingService replica that had to elect a new leader at the same
  time, adoption stopped for about 21 s, because a poll that asked the StagingService shards one after another waited for the one that was electing; they are asked at once now, each call bounded by `PollTimeout`,
  and adoption stopped for 5 to 9 s in the runs after that. The new leader started with 101 segments of level 0, which its merge loop brought to 8 or fewer in 3 to 4 s.
  **What a new leader's first flush waits for on compose is gRPC's connect attempt to the node that is down**: goroutine dumps of the new leader 4 to 16 s after the kill showed its flush in `Indexer.AddUnits`, its poll in
  `ListPending` and its label lookups in `GetStreams`, all in gRPC's picker, waiting for the connection to the dead node to be established or to fail (20 s by default, `MinConnectTimeout`) before the Monstera client
  could go on to another replica (R31). With the connect timeout at 1 s, which Monstera's `NewDataPlaneClient` does not let a caller set, the first flush came 7 s after the kill and not 20, with 10 to 11 s between flushes and
  not 24. (In Kubernetes the dead pod's name does not resolve for a while ("produced zero addresses"), which fails the call at once.) The client's own timings are Cowboy's to set and are short (`cowboy.ClientConfig`: leaders
  looked for every second, a call that finds no leader tries again every 100 ms for as long as it used to), and a leader's poll, tick and flush loops run at once when it starts, not after their first interval.
  *In Kubernetes, 6 nodes* (dev-us-east-0, 16 Ingester shards, 15 min of flush age and 5 min of retain, 75 MB/s, 90,000 streams, 2 gateways; the pod that led 3 shards was deleted with no grace and was Ready again after
  33 s; followers did not merge): elected 5 to 8 s after the kill, adoption stopped for 8 to 10 s, the first flush came 14 to 17 s after the kill, and 20 to 23 s passed between flushes (5.1 s usually). About 6,700
  slices were listed and the oldest not finalized was up to 12 s older than before: nothing piled up, and every staging object was released 909 s after the load ended (the flush age). **A follower that does not merge hands
  the new leader the merges of the window**: 425 to 428 segments of level 0 (20 min, sealed every 5 s), which took 34, 84 and 105 s to merge to 8 or fewer, and in the first 30 s the flush read 35 to 50 blocks for a run (a leader of
  long standing: 6.0), 70 to 117 ms of reading a run (under 1 ms), and 9 to 13 blocks after 90 s. The flush kept its rate, so it was never stopped by the backlog, only dearer for a minute or two. Pushes: 12 failed of 1,023,000
  (the slowest took 14.8 s, p99 1.2 s), none refused.
  **The node that comes back changes the leadership again**: its elections give the leaders a newer term ("peer has newer term"), and a leader worker starts again with every term. In Kubernetes, from 12 to 37 s
  after the pod was Ready, 8 of the 16 shards (those with a replica on it) had a leader worker start again, 10 starts in all, each with 5 to 8 s without adoption and 10 to 20 s without a flush; on compose the
  4 shards had one each, 20 s after the node was started. A restart is therefore two changes of leadership or more. The node also downloads the slices of the window, and holds in memory only what waits for the next seal (`SealBytes`).
  *In Kubernetes, 24 nodes* (64 Ingester shards, 16 StagingService, 8 Indexer, 16 IdService; 12 gateways; 3 min of flush age and 1 min of retain; 480,000 streams; the object store of 12 S3 gateways and 8 volume servers: with 4
  S3 gateways of 8 GiB they were killed for their memory at 2 GB/s and the pushes failed, which measured the store and not Cowboy): the cluster took **2.17 GB/s received for 6 minutes** (1.76 of lines, 0.41 of structured metadata), with
  **27.3 cores for each GB/s** (nodes 17.3, gateways 10.0) and 31.7 GiB of resident memory for each; the nodes wrote 2.7 GB/s of seals and 1.8 GB/s of merges (2.1 times the push rate), 190 MB/s each on volumes of 250 (gp3), about 3% of the pushes
  were refused for backpressure before the kill. **That is the limit, and it has no room for a failure**: after the pod was deleted, 63 of the 64 shards had their leader worker start again, 717 starts in 9 minutes
  (a node logged hundreds of failed heartbeats and lost leaderships, which is what the starts are), the shards the node had led went 534 s without a flush and the oldest slice was 724 s old, and 19% of the pushes were refused; it ended when the load did (every slice
  was released 309 s later). At **1.45 GB/s received** (1.17 of lines, 0.27 of metadata; 39 cores for each GB/s, nodes 27.3 and gateways 11.6 (the fixed cost of 24 nodes is a larger part of it); segments 2.1 times the push rate) the same kill
  was survived: elected 7 to 10 s after, adoption stopped for 8 to 13 s, but a new leader's first flush took 36 to 45 s after its worker started, when it kept the leadership that long (three of the five shards lost it first; it reads 15 to 24 blocks for a run from the 117 to 136 segments of level 0 it inherited,
  about 35 ms of reading a run, and merging them took 63 to 364 s), four of the 5 shards that lost a leader had 3 to 5 more changes of leader in the next 5 minutes, and they went 25 to 88 s without a flush, 8 shards had a worker start again after the pod's return, and the oldest slice was
  up to 374 s old (the flush age is 180). 0.018% of the pushes were refused (500 and 503), k6 counted 16 failed of 930,000 for a pod (the slowest took 28 s, p99 6.5 s), every slice was released 205 s after the load ended, and no pod
  restarted or was evicted. **Followers that merge the lowest level** (`FollowerMergeLevels` 1) make the volume write a third as much again (3.4 times the push rate against 2.6) and on 12 nodes at the same load the cluster took 558 MB/s
  received against 701 without it, so the default is none.
  **Against cell 021** (the same components, for each GB/s of the bytes the Distributors receive, which in the load are lines and structured metadata, a fifth of them): 27.3 cores at 2.17 GB/s is **7.6 times less CPU**
  (the gateways' 10.0 against the distributors' 40.8, 4.1 times; the nodes' 17.3 against the 167 of the ingesters, limits and WarpStream, 9.7 times); 38.9 cores at the 1.45 GB/s that survived the kill is 5.3 times; the 12-node runs
  at 0.56 to 0.70 GB/s, 41 to 44 cores, are 4.7 to 5.1 times. The cluster's requests (24 nodes of 6 vCPUs and 12 gateways of 2) are 168 vCPUs, 77 for each GB/s against 428: 5.5 times. Resident memory is 31.7 GiB for each GB/s
  against a working set of 1,044 (about 33 times, though the two are not the same measure). What the factor does not say: the load has 480,000 streams, 0.22M for each GB/s, 18% of the cell's 1.2M; it is push only, and the
  cell's ingesters also serve recent reads; the flush age is 3 minutes; and at 2.17 GB/s the volumes are full, so a cluster that is to lose a node and go on runs below that rate (the 5.3 times).
  Not measured: windows of an hour, a volume that is not gp3 at 250 MB/s, the 1.2M streams for each GB/s on 24 nodes, and the failure of a node at 1 GB/s with the connect timeout shortened.

### 8.1 Cardinality budget: what one more stream costs

The goal for 50M streams is that a stream's cost is small, bounded and mostly on disk, and that nothing on the write or read path
does work proportional to the stream count where it can be avoided.

| Component | Cost of one more stream | At 50M streams (C) | Grows with |
|-----------|-------------------------|--------------------|------------|
| Distributor | One cache entry (see R15), label parse and hash per entry. | Cache memory is the open item (R15). CPU follows lines. | lines, active streams |
| Staging object | about 29 B per stream entry (measured, 5.2); about one entry per line. | An object of 0.9M lines has up to 0.9M entries, at most 2% of the streams; up to 59% more bytes than the same lines in few streams. | lines per object |
| IdService | One row (labels about 300 B plus about 60 B) per stored stream, x3 replicas, for 2 days. | at least 150 to 250M rows (R13) | distinct streams in 2 days |
| StagingService | none | none: objects and buckets only | objects |
| Ingester core | one progress row (about 100 B, no labels) while the stream has a run flushed since the finalized prefix | 580,000 rows, 58 MB, per replica at 128 shards (arithmetic); slices, totals and owed marks besides | streams with a run in the last `FlushMaxAge`, slices, tenants |
| Ingester replica | the parsed labels of each stream that has local data (heap), and one file on disk | about 150 MB of heap and 390k files per shard at 390k streams | streams on the shard in its pending windows |
| Indexer | about 360 B per distinct stream per window, plus about 50 B per chunk reference, x3 replicas | 54 to 90 GB per window for streams, 11 to 16 GB for chunk references, 10 to 16 TB for streams over 30 days | distinct streams per window, chunks |
| Chunk | one chunk object per flush that holds the stream, and one reference of about 50 B in the Indexer | 450M to 650M chunk objects a day (section 8) | streams x flushes |
| Selector evaluation | roaring intersections inside one unit of at most about 1M streams; the result is the matched streams with their chunks, paged | up to `B` units per window, in parallel | label cardinality in the unit |
| Series and label APIs | linear in the result | paged, with a maximum | result size |

## 9. Monstera changes and AZ awareness

S3 inside a region costs nothing across AZs, which is why bulk data goes through it.

| Path | Crosses an AZ? | Size |
|------|----------------|------|
| Distributor to the object store, replica to the object store | no | bulk |
| Distributor to the StagingService leader, to the IdService | about 2/3 | small |
| Raft replication | yes | small |
| Querier to an Ingester replica (recent reads) | **no, if the Querier has a zone** (M1): a replica in it answers; a random replica otherwise | large |
| Querier to the Indexer leader | about 2/3 | small to medium |
| Querier to the object store | no | bulk |

| # | Change | Why | Monstera now |
|---|--------|-----|--------------|
| M1 | **Zones.** A node zone; replicas of a shard in distinct zones, validated and respected by the planner; a client zone preference for follower reads; leader balancing across zones. | AZ awareness is a stated goal. | **Partly.** The node label (`zone` metadata, set with `monstera config` and `monstera cluster set-node-zone`) and the client preference (`ClientConfig.Zone`, with a fall back to the other replicas) are there. Missing: the planner and the config validation do not look at zones, so two replicas of a shard can share one (Cowboy checks it in its own cluster builder), and nothing spreads the leaders. |
| M2 | **Leader workers and replica workers.** A worker with a role-change signal after a leader-ready barrier and the term, a post-apply wake-up with the applied index, a framework-managed local directory deleted with the replica, a split hook. | Removes polling and the readiness heuristic; the framework's job, not ours. | **Mostly.** Shard workers run on the leader of each shard, with a barrier, the term, gated proposals, a typed env, supervision, restart and abandonment of stuck instances, metrics and a per-node switch, and on every replica, read-only, once the replica has caught up (3.1). Missing: a wake-up when the log advances (the workers poll), a directory kept for a worker, a hook at a split (a worker stops while the shard splits and starts on each child). |
| M3 | **Linearizable read option** (`VerifyLeader` before a leader read). | Closes the deposed-leader window of D15. | Missing. |
| M4 | **Configurable Raft timing.** | A 2 s election stalls every push that depends on that group. | Missing: the election and heartbeat timeouts are 2 s in the code. |
| M5 | **TLS and mTLS.** | Multi-tenant log data over insecure gRPC is not shippable. | Missing: the transport uses insecure credentials. |
| M6 | **Minimum-applied-index follower reads.** | Lets Queriers read the Indexer from the same zone later. | Missing: a replica reports its applied index, but a read cannot ask for one. |
| M7 | **Per-shard load stats and a rebalance planner.** | At hundreds of shards, manual split and move do not scale. | Missing. |
| M8 | **Restart of a persisted core.** The core's applied index is kept with its state, and a replica that restarts replays the Raft log only after it (or restores the latest snapshot). | A restarted node's cores must not apply twice what they already hold: an update that is not idempotent, like `AdoptSlices`, which numbers a new slice each time, makes the replica diverge from the others. | **Done.** A core is told the Raft log index of each update (`Update(index, ...)`) and reports the last one it holds (`AppliedIndex()`), and it commits the index in the same transaction as the update's rows (`honey.AppliedStore`, which makes that the only way to open a write transaction). The replica reads it before Raft starts and skips the replayed entries at or below it (`monstera_raft_replayed_updates_skipped_total`), so a restart no longer applies the log twice. A persisted core also syncs its store before a snapshot is written and after one is restored, so that a power loss cannot leave it behind the snapshot that Raft has trimmed the log to. Cowboy's four cores do it (`ARCHITECTURE.md`). Tried on the Docker cluster: a node restarted, and a node killed with SIGKILL while load was pushing, skip the entries they hold, log no worker errors, and every line pushed during the kill is there exactly once, as a recent read and as a chunk. Not tried: a replay from a snapshot (Raft takes the first after 8,192 entries of a shard by default, and the clusters were younger), and a power loss. |

Not needed: batching in the framework (message design handles it), cross-shard transactions (the flush saga is enough).

## 10. Implementation status

The prototype is a single-process, end-to-end slice with real Monstera cores. It is structured like Grackle, the reference Monstera
application: cores on `honey` tables over Badger, protobuf core types with vtproto and genmarshal, hand-written `ShardKey()` and
validators, cobra commands (`run single-node`, `run node`, `run gateway`), an in-process multi-node cluster for tests
(`pkg/cowboy/cluster.go`, as Grackle's `debug-cluster` does it), and a live shard layout read from the Monstera client on every use
(`topology.Layout`). See [ARCHITECTURE.md](ARCHITECTURE.md) for the packages.

**Built and tested** (unit, property and mutation tests for every core; end-to-end scenarios in both nonclustered mode and a
three-node in-process Raft cluster, under the race detector):

* The four Monstera applications (IdService, StagingService, Ingester, Indexer) with snapshot and bounds-filtered restore. The IdService is sharded by
  tenant partition (D28, 5.3): the partition math in `pkg/sharding`, the limits in `pkg/limits`, counters per partition in the core, requests grouped by
  partition in the Distributor and the Ingester worker, touches grouped by shard, and the collector walking every shard; a tenant's limit and the
  partition size are configuration (`--tenant-stream-limit`, `--partition-streams`).
* Distributor with the ID cache, one registration per flush, touches and backpressure; the Ingester worker (`IngesterWorker`), one next to every Ingester replica on the nodes (`ReplicaWorkers`),
  over a local store of segments that hold many streams (`pkg/localstore`); the core's `QueryRecent` read method and the Querier's fan-out over the shards the client lists; StagingGC (shards at once, in batches) and IdServiceGC; independent per-stream flushing that writes classic Loki chunks and tells the core how far the slices are flushed; the Indexer's chunk references; the Querier with its own evaluator, reading chunks; the Loki
  push (JSON, and protobuf with snappy) and `query_range` HTTP API with the tenant in `X-Scope-OrgID`.

**Not built:** dynamic stream sharding (5.9); the collectors as shard workers (they run in the gateway);
sorted local blocks and a local label index; Loki's `logql` engine; the DataObject format; `B > 1` Indexer buckets; tenant spread
and the classifier; per-tenant limits as replicated rows and the creation-rate cap (a tenant's limit is configuration, in the cores, the Distributors and the workers, 6); retention and
`DropWindow`; OTLP push; label and series APIs; AWS S3 itself (the S3 client, `objstore.S3`, on minio-go, is tested against SeaweedFS only; a filesystem and an in-memory bucket exist too); the placement of replicas and leaders by zone (the cluster builder of the tests refuses a shard with two replicas in a zone, `--zone` tells a gateway or a node its own); dropping the
shard split and merge of any application exercised under load; changing the key bucket bits on a running system (the format and the marks allow it, D31).

**Prototype simplifications:** the final format is the classic chunk (D19), imported from Loki (a commit of
its main branch, required in `go.mod`); every tenant spans the whole keyspace (`keyBits = 32`); late data is accepted at
any age; two IdService shards and two StagingService shards by default.

**Known limits:**

* `ListPending` reads the marks row of every pending row it examines, and the record of an object, with its whole bucket index (7 to 14 KB at 1,024 buckets), for each object a shard has something to adopt of.
* Slice marks are untested at size: a `ReportSlices` of thousands of marks over thousands of objects, with fragmented `flushed` span
  lists (a dense object whose shards report in random order fragments to about 2,000 spans, and each report rewrites that row),
  has not been run against Badger's transaction size limit. A worker sends at most 5,000 owed reports per request.
* A dropped object is forgotten, so a `RegisterObjects` retry that arrives after `DropObjects` would register a staging object that is
  already deleted. A Distributor retries within seconds and a drop takes minutes at the earliest. (A retry while the object is live or
  deletable is recognized by its path.)
* **Recent reads are eventually consistent.** A replica answers with whatever it has downloaded, without checking that it holds every
  slice its core lists (Q21).
* **Merging two Ingester shards is not designed.** Each half numbers its slices on its own, so the numbers collide, and a restore that merges halves which both went on is refused; an object that both halves adopted would be two slices. A slice that
  exists in both halves in different states is restored last-wins, so unflushed pairs of one half can be lost. Restore reconciles
  owed marks with the surviving slices, so a merge cannot owe a `flushed` mark for a slice that is not finalized.
* A snapshot of an Ingester core taken before the outbox existed restores with nothing owed.
* `GetStreams` answers an empty string for both an unknown and an out-of-range stream.
* A touch of an inactive stream reactivates it even if the reported `last_seen` is old; the next `EvictStreams` demotes it again.
* A `ResolveStreams` batch is one Badger transaction, so the Distributor chunks by label bytes (512 KiB) as well as by count.
* `RunGC` of the Ingester core purges all finalized slices in one transaction; a large backlog needs a per-call cap.
* The Distributor's staging encode is snappy, one pass over the lines of each stream (5.2), at about 1 GB/s a core.
* **The cost of the store is that of a segment, not of a stream.** A slice adds one record to each stream in it, in memory, and a seal writes them all
  in one segment every few seconds (5.5), so the writes of a volume do not grow with the number of streams: 2.8 segments a second at 72 MB/s and 72,000
  streams (the first design wrote a file append for each stream and slice: 16,000 writes a second on the same machine at a third of the rate). What
  it costs instead is a merge of the segments of each level, a read and a write of the bytes for each level, on the leader of the shard (and of the lowest level on the followers, if they are set to; 1.5 to 2 times the
  stored bytes at 90 s of flush age on the leader; more with a longer one: R28), and memory for the records of the last seal.
* **A replica's own record of what it flushed is only in memory, and need not be durable.** The core holds the progress of every
  stream, and a restarted replica reads it and cuts the same runs from the slices the core still lists; what it did not record, it
  flushes again to the same chunk keys at the price of reading the lines and a `HEAD` per chunk (the first flush of a new leader, and the one after a failure, ask whether a chunk is there; the others do not).
* **Runs end together again.** A run ends `FlushMaxAge` after its stream's first line, so the streams that were seen at the start of a
  window (most of them: they have a line every few seconds) end their runs together at the window's end, and again `FlushMaxAge`
  after it, blurred only by the gap between their lines. A shard has a burst of chunk writes and registrations then, which the worker
  drains at its own pace (a batch of runs per cycle). At the reference cell, with 2 h, the model puts the first such burst after a
  window boundary at about a third of the burst of the boundary itself (13,000 and 34,000 object-store PUTs a second, against 760 on
  average). A delay of each write by a number taken from the stream ID would spread it without changing a chunk; it is not built (Q22).
* **The oldest unflushed line holds back every newer slice.** `FinalizeThrough` takes one number, so a slice that is fully flushed
  waits for an older slice that is not. The wait is bounded by `FlushMaxAge`: no run stays open longer than that after its first record.
* A failed download can leave records of a slice that does not count yet. They stay in the store, and a record that a stream has
  already got is not appended again when the slice is downloaded again. A failed seal leaves its records in memory, where they wait for the next one.
* A restarted replica downloads everything the core still lists again, because the store is cleared at start.
* A failed flush leaves its chunks behind: chunk keys are content-derived and shared, so the flush cannot delete them (5.5). Orphans
  are left to the bucket's lifecycle rule.
* A query reads every chunk it selects into memory before it merges and limits; it does not stop early.
* A `SelectChunks` page ends after the stream that crosses the limit, so a stream with very many chunks in one window can overflow
  the gRPC message cap (16 MiB). It needs a cap on chunks per stream per window, or paging inside a stream.
* `SelectChunks` scans the chunk range of each matched stream separately, so a broad selector over a narrow time range touches every
  matched stream. Not measured at millions of streams; one iterator across the unit's chunk range would avoid it.
* Registering a chunk that the unit already has (same stream, `from` and checksum) keeps the stored `through`, `entries` and `size`; a
  mismatch is not reported.
* Not measured: poll and adoption latency, the real size of the StagingService index, the cost of `ListPending` at 256 shards,
  and every number in section 8.

## 11. Risks

| # | Risk | Mitigation |
|---|------|------------|
| R1 | Stream entries in staging objects. A buffer of 128 MiB holds about 0.9M lines, and lines of one stream are spread over all Distributors, so an object has about one entry per line unless a stream does more than about 200 lines/s (a stream is in almost every buffer only above that, at 50 Distributors). A one-line entry costs about 29 B, so an object is up to 59% larger than one with the same lines in few streams. The entries live only in the object store and in replica memory: the StagingService sees at most 4096 bucket ranges per object. | Measure with real lines (Q6). Options in Q18. |
| R2 | Slice GET cost grows with shards x replicas x flush rate, and the flush rate is fixed by the ack latency bound (D33): 250 ms makes the reference cell 2.7 times the GETs of a 1 s buffer. | The levers in section 8, node-coalesced fetch first. Cost dashboard from day one. |
| R3 | Object count. With classic chunks: at least one object per stream per flush, 72M a day in profile A and 450M to 650M in C, with a reference in the Indexer for each. With DataObjects: the small-tenant tail, up to about 380k objects/day at a 2 h cap, more than the bulk flow in profile A. | Chunks are the prototype's price for full v1-engine support; DataObjects with spread (4.5) are the target (Q4). Per-class `max_pending_age`, optional compaction. |
| R4 | Something on the write or read path still grows with the stream count and becomes the next collapse point. | The cardinality budget (8.1). Load-test cardinality on its own. |
| R5 | Window-boundary burst at the Indexer: the first flush of each unit registers all its streams, up to about 15 GB of labels in profile C. | Batch `AddStreams` to 512 KiB; optionally offset windows per tenant (Q3). |
| R6 | Indexer follower catch-up and snapshots of multi-GB cores cross AZs. | Bucket sizing, snapshot cadence, measure. |
| R7 | Monstera is young (one reference app, hard-coded Raft timings, no TLS), and Loki's dataobj APIs move fast. | Pin versions, upstream what is still missing (section 9), isolate Loki behind our interfaces. |
| R8 | Hot shards or hot tenants. | Wide spread for large tenants, dynamic stream sharding (5.9), M7. |
| R9 | Visibility lag, and poll load on the StagingService. A pushed line is visible after the next poll of the leader, which adopts its object, and the next sync of the replica that answers, which downloads it: two intervals at most (default 100 ms each, on timers of their own), plus the range GET and the label lookups (measured in section 10's appendix without the object store's latency). Polling costs `Ingester shards / interval` `ListPending` per second on every StagingService shard, each over its share of the objects: 128 shards at 100 ms is about 1,300/s on each, as leader reads. | Accepted lag (D12). Raise the interval, or serve `ListPending` from followers. |
| R10 | StagingService state size. An object record holds a bucket index of 14 to 28 KB at 4,096 buckets, a quarter of that at the default 1,024. The index is needed only until every needed key is adopted, which takes seconds, and the service drops it then: a row is tens of bytes until the object is flushed, at most `FlushMaxAge`. At 100 objects/s and 12 h that is 4.3 million objects, well under 1 GB, divided among the StagingService shards. A shard that does not adopt keeps the indexes of the objects it has not adopted (R12). | Bigger objects, the index in the object footer. |
| R11 | Mark volume: about 25,600 marks/s at 100 objects/s and 128 shards (12,800 `adopted` and 12,800 `flushed`), each a read-modify-write of a row of tens of bytes, plus the pending-row reads of `ListPending`. The StagingService shards share it. | Add StagingService shards (D30). A shard already sends one mark of each kind per slice, for its whole range. |
| R12 | A shard that does not report keeps its objects. Nothing is deleted early and nothing else is held back; an object waits only for the shards that hold data of it. If a shard falls behind the bucket lifecycle limit, data is lost. | Alert on the age of the oldest registered object. |
| R13 | The IdService stores two days of streams: at least the 12 h distinct count (150 to 250M rows at 50M active streams) and probably several times that (not measured). A demoted stream that returns at a full tenant is rejected, which is intended: the stored row is identity, not an entitlement. The IdService is sharded (D28), so the rows, and every lookup, resolve and touch, are divided among the shards: at profile C, 54 to 90 GB of rows per replica on one shard is 1.7 to 2.8 GB on 32 (the model, with the churn of the reference cell, has 7.1 GB), and a snapshot that crosses AZs is that size. Cold Distributors look up every stream they see (25 Distributors x 2M streams is 50M lookups at profile A, served by followers, spread over the shards). Not measured. | The partitions are built (5.3); the prototype has two shards by default. Measure stored rows, lookup and touch load and snapshot size at 2M streams (Q7), and what a shard sustains (Q20). |
| R14 | Eviction before flush: an evicted stream's labels cannot be resolved and its pairs are stuck. | The invariant of 5.3, checked at startup; the Ingester worker resolves labels when it first sees an ID, long before the deadline. |
| R15 | Distributor cache memory. Every Distributor sees every stream, so a cache keyed by label string holds about 350 B per active stream: roughly 17 GB at 50M streams (arithmetic). | Key the cache by a 64-bit label hash and store the ID only for displaced streams (a non-displaced ID is the hash): about 13 B per stream, about 650 MB. Not built. |
| R16 | Leader-only Indexer reads (D15) concentrate load and cross AZs. Nothing spreads the leaders over the zones, and the leader's worker (D9) puts the flush of a shard where its leader is. | Spread leaders (M1, missing); revisit with M6. |
| R17 | The local store gets one record for each stream in each slice, about one for each line (R1): 525,000 a second per shard at profile B. They are appended in memory (a lock, a slice append and no copy of the record: the bytes the Distributor made), so the write rate of the volume does not follow it; what does is the seal and the merges (R28). | The segments (5.5). A shard that is too slow still appends at the rate of one core, and the downloads wait for it. |
| R18 | The leader's parts of the Ingester worker are a shard worker (D9), and a shard worker is stopped when its replica stops leading but not at once: for a moment the old leader's worker and the new one's both run, and a call of the old one that is stuck in a node that is stopping can hold it up. Nothing breaks, because every update of the parts is idempotent or conditional, and a proposal of the old leader is refused once its term is over. The worker gives up waiting for its loops after a few seconds, so a stuck call delays the stop of a node and nothing else. A replica that has just become the leader has to read the progress of its streams before it flushes, and has the lines already (D9). | Idempotent updates (5.5), the term check of Monstera's proposals, bounded stops. |
| R19 | The flush parameters are not replicated. `ChunkTargetBytes` and `FlushMaxAge` are configuration of each worker, and replicas that have different values cut different runs and write overlapping chunks. Nothing is lost: the query merge removes the overlap, which costs storage and reads. | Roll the values out together; a later step puts them in the core, so every replica reads the same. |
| R20 | One slice that cannot be downloaded (its object is missing or corrupt) fails the sync of every replica at that slice. No later slice is downloaded or finalized, and no run whose end is after it can close, so the shard's recent reads lose everything newer, its staging objects pile up and, past the bucket lifecycle, data is lost (R12). | Alert on sync failures and on the age of the oldest unfinalized slice. A replica that skips a slice that keeps failing must keep every run from crossing it. |
| R21 | A wrong progress is a loss. `AdvanceStreams` moves a stream's row forward and every replica then skips the records up to it, so a row that is ahead of what was flushed hides lines from every flush, and the slices they are in can be finalized. The core checks only that it is not beyond the last slice adopted. | Only the flushing worker writes it, after the Indexer holds the chunks; a worker that names only runs it flushed is the same trust as `FinalizeThrough`. A check that the Indexer knows a chunk reaching `through` is possible and not built. |
| R23 | The size of a run (D35) is the sum of the costs of its records, not the size of its chunk: a record is compressed on its own and a chunk compresses blocks of 256 KiB, so for records of a few lines the sum is more than the chunk (a thin stream never reaches the target, and is cut by age, whatever it says), and for the records of a thick stream, which are tens of KB, within a few percent of it. Lines that compress very well in a block, and not in a record, make chunks smaller than the target. Chunks are cut about as large as the target, not exactly, which the number of chunks follows. | A check of the cost against the chunk for lines of a log is in the tests of the local store (`TestTheCostOfARecordIsNearTheSizeOfItsChunk`, within a third). The measure of the first design, which cut the lines of a run into a chunk's encoding to see how big it came out, cost 38% of a node's CPU at 2.4 GB/s of pushes; this one costs nothing on a replica. |
| R24 | The chunks are bigger than any the reference cell has: it cuts at 1.5 MiB and has no chunk above 2.56 MB, and a run here is cut at 2.5 MiB (D35). A reader fetches and decodes a whole chunk, or at least its blocks one by one, so a selective query reads more bytes per chunk that it matches, and a chunk cache holds fewer chunks. Nothing in the prototype measures it: the model counts the writes, not the reads. | `ChunkTargetBytes` is configuration; compare the read cost of a query at 1.5 MiB and at 2.5 MiB on real data before settling it. |
| R26 | A poll that starts at the head of a queue-like range costs time in proportion to the rows deleted there, for as long as Badger keeps their tombstones, and in a memtable that nothing writes to that is for ever. Two ranges were polled that way: the StagingService's `pending` index, which every Ingester leader read from its start on each poll, and the Ingester's slices (`ListSlices` reads the unfinalized index from its start to find the finalized prefix, and from the number the worker has seen for the slices). Measured: three nodes on Docker, 78 MB/s for 5 minutes, then nothing: the node that led the Ingester shards stayed at 47% of a core, 3.5 times its idle, flat, and its CPU profile has 59% in `marksTable.EachPending` and 31% in `ListSlices`, all of it iteration of the memtable (no function of the LSM tables is in it); six nodes in Kubernetes used 19 and 28 cores for 10 to 20 minutes with no load after 240 and 271 MB/s, against 1 core when fresh. On Badger alone a scan of a prefix with no live row takes 0.6 µs, 2 ms after 60,000 rows were written and deleted there and 18 ms after 270,000, and `Flatten` does not change it. **The pending scan is fixed** with the per-block heads of 5.4: the same run on Docker leaves the three nodes at 13%, 20% and 15% of a core (the sum 48%, from 75%, against 34% when fresh), `ListPending` is 1.6% of a profile and not 59%, and a scan after 8,000 deleted rows takes 31 µs and not 14 ms. What was left was not the slices' own tombstones but Monstera's `Txn.EachRange`, which makes its Badger iterator with `PrefetchSize` 100 and no `Prefix`: the prefetch reads 100 keys from the seek point whatever the loop does with them, so a scan of a table with a few live rows reads on into the next table and over all its tombstones (the reports of the Ingester are deleted on every acknowledgement). On Badger alone, one live row next to a table with 20,000 deleted rows costs 0.6 ms to find, 4.8 ms next to 100,000, and 0.9 µs with `Prefix` set on the iterator (turning the value prefetch off changes nothing). With that one change in a copy of Monstera (the common prefix of the two bounds as the iterator's `Prefix`), the same run on Docker has the three nodes at 23% when fresh (it was 35%) and 28 to 37% after the load (it was 48%), the push latency is 4% lower, and the profile is gRPC and syscalls, not Badger. A head for the Ingester's unfinalized slices (`FinalizedPrefix` walks that index from its start) was built and measured and did not help: 28 to 37% after the load with it and 38 to 43% without, in runs that were 23% and 32% fresh, so it is not in the tree. Not measured in Kubernetes, where the cluster after a load had 19 to 28 cores to account for. | Done in Monstera (`b5ebc87`, "prefix fix"): `EachRange` sets the iterator's `Prefix` to the longest prefix its two bounds have in common, in a forward scan, as `EachPrefix` already does; Cowboy builds on it from that commit. Its benchmark of a scan next to a table with 100,000 deleted rows: 2.9 ms before, 48 µs after. A metric of the rows a poll walks would show a range that is polled this way again. |
| R27 | A cold cache turns many concurrent pushes into a stampede on the IdService. A push whose stream the Distributor has no ID for looks it up, and if it is unknown makes it with `ResolveStreams`, an update of the Raft group that holds the tenant's partition, which for nearly every tenant is one shard. Concurrent pushes of the same stream each did so, none of them found it in the cache before the first resolve had been applied, and the duplicates queued behind each other on a single apply path: with 6 k6 pods of 1,600 VUs (about 9,600 pushes in flight, 4 streams each) on 2 gateways, a resolve took 3.3 to 3.8 s, pushes spent 0.9 to 2.2 s of their time resolving (the cut itself took 100 to 290 ms in all), 728,481 of 729,658 resolved streams were answered "exists" against 407 created, 29% of the stream lookups missed after 150 s (45% in a run before), the cache held 1,048 entries for what are fewer streams, and the delivered rate was 126 to 192 MB/s of about 460 asked while a fresh cluster with 6 pods for 60 s took 349 MB/s. Nothing else was near a limit: the IdService leader used no CPU in the apply (0.6%), its disk answered writes in 2 ms, no replica lagged. | **Fixed in the Distributor** and measured: `resolve` keeps a flight for each stream it is finding the ID of, the first push to miss it asks the IdService and the others wait for that push and take the ID from the cache; if it fails they ask themselves (so at most one lookup and one resolve per stream per Distributor are in flight). The same run, 6 nodes and 6 pods for 150 s after a 3-minute idle: a resolve takes 316 ms (3,655 before), 0.9% of the streams miss the cache (29% and 45%), the IdService gets 307 resolves (258,341), a push spends 4 ms resolving (1.5 to 2.2 s), 356 MB/s are delivered with no push failed (126 to 192 MB/s and up to 20,454 failed). Metrics on the Distributor now show the stream cache, the IdService calls and the stages of a push and of a cut (`cowboy_distributor_*`). |
| R28 | The volume is the limit of a node, and every replica writes every record it holds: 3 copies of the lines, and a leader writes them again for each level of merging (a follower for the first, if it is set to). The first design wrote the records as they came, to a file for each stream: 3.6 times the push rate on 12 nodes at 584 MB/s, 16,000 writes a second on the compose machine at 22 MB/s. | Segments (5.5): the records are written once, in a few large writes a second (2.8 a second at 72 MB/s with 72,000 streams, 12 KiB or larger each), and the merges read and write them again for each level on the leader only: with 90 s of flush age that is 1.5 times the stored bytes, with an hour of it 2 to 3 times (levels of 5 s, 40 s and 5 min of data). The records are snappy, which makes the lines 2.3 times smaller on the generator's text, where zstd made them 3.5 to 5.5 times: the volume is 1.5 to 2 times what it was, in bytes, for a hundredth of the writes. Measured at 72 MB/s: 161 MB/s of segments (2.2 times the push rate) over three nodes. `cowboy_localstore_segment_bytes_total` shows it. |
| R29 | The volumes of the nodes were the limit at real text and real stream counts, in writes a second: with 120,000 streams on 12 nodes of the cluster the volumes were 98% busy at 4,200 writes a second a node, and 300,000 streams or more stalled Raft and the IdService. | The segments of the local store (5.5) write few and large: the nodes' volumes see 3 segments a second a cluster and the Raft logs, whatever the number of streams. On the compose machine the same load took 66 to 72 MB/s with 72,000 streams where the first design took 22 MB/s with 27,000 and wrote 16,000 times a second. Not run again on the cluster: 300,000 and more streams are the next thing to try there. |
| R30 | The IdService creates streams at a rate its shards allow, and nothing else. A shard commits one update at a time (about 30 ms, with the nodes idle), a commit carries about 9 creations, and so 8 shards created 2,000 streams a second (32 took the 4,900 a second they were asked for): a cell of 2M streams filled from empty takes 17 minutes on 8, and the pushes with unknown streams wait behind the creations (a resolve took 4.9 s). A Distributor that starts with an empty cache looks up every stream it sees and reports each once (Q23): 12 gateways and 2M streams are 24M reports in the first minutes. | The shards, a ramp of the traffic to a new Distributor, a seeding pass at a rate (`tools/dev/loadgen`). Group commit of the creations of many pushes is not built. |
| R31 | A call to a node that is down waits for gRPC's connect attempt to it before the Monstera client moves on to another replica: 20 s by default, for every call that was bound for the leader that died (a flush, a poll, a label lookup), and the data-plane client takes no dial options to shorten it. A new leader's first flush comes 20 s after the kill instead of 7. | The connect timeout and backoff of the connections (`grpc.WithConnectParams`, 1 s and 2 s measured) through an option of `NewDataPlaneClient` (Monstera, missing); `cowboy.ClientConfig` shortens the rest. |

## 12. Open questions

| # | Question |
|---|----------|
| Q1 | **Units.** Is "5Gb/s" gigabytes or gigabits per second, and is it bytes of log content before compression (what Loki's received-bytes metric reports)? The sizing assumes uncompressed gigabytes. If it is gigabits, divide the throughput rows by 8. Measured on 2026-12-05 (`loki_distributor_bytes_received_total` of the prod cells over one day): the largest cell averages 1.9 GB/s and peaks at 2.7 GB/s (5-minute rate), so 5 GB/s is about twice its peak, and 5 Gb/s (0.6 GB/s) is a third of its average. |
| Q2 | **Tenant size distribution.** In a mixed cell, what share of bytes do the top 10 tenants carry, and what is the median tenant's rate? Drives the spread classes (4.5) and the small-tenant tail (R3). Placeholder: most tenants well under 1 MB/s. |
| Q3 | **Spread schedule and window offsets.** Where does the per-tenant schedule live and how do Distributors and Queriers agree on it? Default: a small Monstera app with one unit per tenant, written by the classifier and cached by readers. Also: per-tenant window offsets to flatten the boundary burst (R5)? Default: no, fixed 12 h UTC. |
| Q4 | **Moving to DataObjects.** What triggers it (the chunk PUT cost, the Indexer's chunk references, or the Querier's chunk fan-out, section 8), and in what order: the format first, or the Loki `logql` engine over chunks first? |
| Q5 | **What collapses today at high cardinality?** Ingester memory or WAL, index size, selector and series queries, limits? That decides which rows of the cardinality budget to attack first. The Indexer's per-unit stream counter measures the true distinct-streams-per-window churn factor once it runs: export it as a metric and revisit D18 and the Indexer sizing. |
| Q6 | **Line and label size.** The sizing assumes about 150 B per line and 300 B of labels per stream. Real numbers from a few cells pin down R1 and the staging format. |
| Q7 | **What counts as degradation.** To loosen limits by measurement we need thresholds: push latency p99, query latency, registration latency, failover time. Default: today's SLOs for the largest cell. |
| Q8 | **Capacity and creation-rate policy.** Is the cell sized so the sum of promises fits under its capacity, or overcommitted on purpose and monitored? Is the creation-rate cap of about 5 times the replacement rate (about 3.5 new streams/s for a 5k tenant, burst 500) acceptable, or is there a plan value? |
| Q9 | **Dynamic sharding thresholds.** Raise on a 10-minute average over the limit or a 1-minute rate over twice the limit; lower after an hour under a quarter of it. Confirm, or give other windows. |
| Q10 | **Late data.** Keep Loki's 7-day `reject_old_samples_max_age`? Default: yes (the prototype accepts any age). |
| Q11 | **API surface.** Which Loki APIs and which compatibility targets (Grafana data source, `logcli`, `loki-canary`)? Default: `query`, `query_range`, labels, series, push and OTLP. |
| Q12 | **Object store.** AWS S3 Standard only, or any S3-compatible store? S3 Express One Zone is single-AZ and does not fit D4. StagingGC deletes in batches where the store has a multi-object delete (`objstore.BatchDeleter`), and one object per request, in parallel, where it has not. |
| Q13 | **Upstreaming.** Do the Monstera changes go upstream (the maintainers say breaking changes are fine) or into a fork? Default: upstream, starting with the parts of M1 and M2 that are still missing. |
| Q14 | **Indexer label source.** The flush worker takes labels from the IdService and supplies them to the Indexer. The alternative is a pull model, where an Indexer leader worker reads labels from the IdService for IDs it sees in objects; it avoids labels travelling through the Ingester, but a query must treat objects with unresolved IDs conservatively. |
| Q15 | **DataObject tenancy.** One tenant per object with spread (assumed, D19), or multi-tenant objects, which remove the small-tenant fragmentation without spread but make retention and deletes hard. |
| Q16 | **Merging Ingester shards.** Each half numbers its slices on its own, from the same number, so the numbers of two halves that both went on collide. A restore that merges such halves is refused, and so is one where two slices share a path; halves that adopted nothing new, or the same slices, merge. A real merge needs a design: renumbering slices (and with them the runs cut from them and the owed marks) instead of last-wins. |
| Q17 | **Pending-index granularity.** 64 blocks (the top 6 bits of the key) is a guess. With more Ingester shards than blocks, siblings share the rows of a block and one that is behind makes the others read them again. Measure, then choose between more blocks (more rows per object) and a queue for each shard. |
| Q18 | **Stream entries per staging object.** An object has about one entry per line (R1). Options, none built. (a) A cheaper entry: the first timestamp relative to a base per frame, and the ID as a delta of its key inside the bucket plus its upper 32 bits, which should bring about 29 B to about 20 B (arithmetic). (b) Stream affinity: route each stream's lines to one Distributor, or to one per AZ, so a stream with `lines/s x flush time` above 1 forms one entry per buffer instead of one per line (a stream of 17 lines/s: 11 lines per entry instead of 1). It does nothing for the tail of streams with under one line per buffer, and it needs a routing tier with an extra hop of bulk data, which costs about $11k per day if it crosses AZs at 10 GB/s. (c) Longer buffers or fewer, larger Distributors: little effect on the tail, and more push latency. Default: (a) only, after measuring with real lines (Q6). |
| Q19 | **An Indexer rebuild source.** Chunks carry no labels, so the Indexer cannot be rebuilt from the object store alone: the labels live in the Indexer and in the IdService. A checkpoint object per shard in the object store, naming its chunks and their labels, would be a source. Default: none in the prototype. The flush progress needs no such object (D27). |
| Q20 | **IdService partitions.** The design is D28 and 5.3. What is not settled: (a) the partition target (100k active streams) and the slack (1%) are chosen, not measured: measure the latency and apply time of a shard at its load (Q7), and the deviation of the busiest partition of a real large tenant. (b) A tenant's limit, and so its partition count, must be the same in the cores, the Distributors and the workers. Configuration in the prototype, with the refusal of a mismatch (5.3); replicated rows set by the classifier (Q3) later, and they must reach all three before a partition count changes. (c) The number of IdService shards is fixed when the cluster is made, like the Ingester's, until Monstera splits shards (M7); a split moves the rows of a key range and divides no partition. Default: (a) as set, (b) configuration, (c) fixed. |
| Q21 | **Recent-read freshness across replicas.** Replicas answer with what they have, so two reads can differ, and a replica that just started answers with less. Options: a replica says it is behind when it has not downloaded every slice its core lists, and the Querier asks again, usually reaching another replica; or the Querier asks two replicas and merges. Default: neither in the prototype (eventually consistent, D12). |
| Q22 | **Spreading the ends of runs.** A run ends `FlushMaxAge` after its stream's first line after the window boundary, so most streams end together at the boundary and again at each `FlushMaxAge` after it, blurred only by the gaps between their lines (5.5, section 10). Options, none built. (a) Delay the write of each closed run by a number taken from the stream ID (the chunk does not change, the slices are released that much later). (b) Count a stream's age from a point other than its first line after the boundary, for example a number taken from its ID; the run's end is still a function of the records. (c) Leave it to the worker's drain rate. Default: (c). |
| Q23 | **Touch fan-in.** Every Distributor reports every stream it sees, so the IdService updates `Distributors x active streams / granularity` rows a second, whatever the number of streams that each Distributor sees only now and then. Half an hour is as far as the granularity goes (5.1); at 30 min the model has 24,000 a second at profile A, 88,000 at B and 670,000 at C. Options, none built: a stage between the Distributors and the IdService that merges the reports of one granularity, so the IdService hears of a stream once per granularity and not once per Distributor. Sharding the IdService (D28) divides the rows between shards and does not reduce them. Measured at the start of a gateway: with 2M streams and 12 gateways the first minutes were reports of every stream each gateway cached, and the IdService fell behind (R30); a ramp of the traffic let it keep up. Default: none in the prototype. |

## Appendix: verified facts

* **Loki as a library.** The prototype imports `chunkenc`, `compression`, `logproto` and the log pipeline from Loki, at
  commit `811fabe9ce` (required in `go.mod` as a pseudo-version, which the Go proxy serves; Go 1.27.4, the same toolchain as this
  repository), with the `replace` entries that Loki's own `go.mod` has. The
  wider surface (`logql`, `logql/syntax`, `loghttp/push`, `querier/dataobjread`, and `dataobj` with `logsobj`, `metastore` and the
  streams, logs and postings sections) built alongside Monstera in a scratch module against an older checkout (`87f5361401`); only
  `chunkenc` is used so far. Loki's v2 query engine is not in the checkout, so reads over data objects happen inside the v1 engine
  (`querier.DataObjStore`), for stream-first sample queries only.
* **Monstera facts checked in source:** a node's zone is its `zone` metadata and a client with `ClientConfig.Zone` orders the
  replicas of a follower read with the ones in its zone first (a test of ours reads only from the zone, and falls back when the zone's
  node is stopped); placement validation only requires distinct nodes; 1 MiB default read and update request payload limits (a
  response may be up to the gRPC message cap, 16 MiB); election and heartbeat timeouts 2 s; the transport has no TLS; split children
  must be on the parent's nodes; a leader shard worker has one instance for a shard, on the leader, started after a barrier, and one
  registered on every replica has an instance on each, read-only and started once the replica has caught up (tests of ours: exactly one
  replica of each shard runs the leader's parts, every replica runs the replica's part from its own core, and another replica takes over
  the leader's parts when the node of the leader stops without the others' workers restarting; stopping a node while its worker's calls
  are in flight waits for them, which is why the worker's stops are bounded); there is no wake-up for the applied index.
* **Measured in the prototype** (one process, in-memory object store, no network, so not comparable to section 8; 8 concurrent
  pushers, 20,000 streams of 10 lines each, 60 MB of 150-byte lines, 8 Ingester shards, lines on the local disk): about 300k lines/s
  (45 MB/s) through push, staging registration and ack, the same for new and for cached streams; one sync of all the data (poll, adopt,
  download, write 20,000 streams' records) in 1.9 s (the numbers of this paragraph are those of the first design); a recent read of one stream in 1.9 ms and of 5,000 lines across all streams in 0.55 s;
  flushing all 20,000 streams, which writes 20,000 chunk objects (22.6 MB, 2.7x compression, because each chunk holds only 10 lines),
  in 0.76 s; a one-stream read from its chunk in 1.9 ms and a read across all 20,000 chunks in 1.1 s (the Querier fetches every
  selected chunk before it limits). The real binary shows a pushed line readable about 0.3 s after the push, with a 100 ms sync
  interval. In the in-process three-node cluster, with no object-store or network latency, a line is readable 150 ms on average after the
  push is acknowledged (91 to 201 ms) with the poll and the sync every 100 ms, and 30 ms (16 to 43 ms) with both every 20 ms. A replica
  that fetches one slice at a time did 644 slices/s with no GET latency, 63/s with 10 ms and 31/s with 25 ms (slices of 40 streams);
  it now fetches 16 at once.
* **Not verified:** the cell numbers beyond what the owner gave; prices; every number in section 8; S3 behaviour under 29k range
  GETs per second; that a `logql.Querier` over data objects performs acceptably; behaviour of the cores at real scale (hours of
  windows and millions of streams); leader changes of shards under load.
