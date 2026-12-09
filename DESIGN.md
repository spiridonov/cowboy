# Cowboy design

This is the one design document. It describes the current design and its open questions, and nothing else: no history,
no decision log, no proposals in side notes. When the design changes, edit this file in place.
[ARCHITECTURE.md](ARCHITECTURE.md) is the map of the code; this file says what the system is and what is still open.

Open questions are numbered **Q1** to **Q26** (section 12); the code refers to them by number. Numbers are back-of-envelope
estimates from stated assumptions, not measurements, unless a sentence says it was measured. Cloud prices are AWS list prices
from memory.

## 1. Goals and principles

Cowboy is an experimental implementation of Grafana Loki. The small, strongly consistent state (stream IDs, the index of
staging objects, slice pointers, the index of chunks) lives in Monstera applications. The log bytes live in an object store.
There is no Kafka.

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
| Push ack latency | no more than today's: a mean of 0.51 s at the Distributor of the reference cell (a large mixed-tenant cell), 99.99% of pushes within 1 s |

The two cell regimes use the same mechanisms and differ in defaults:

| | Mixed-tenant cell | Giant-tenant cell |
|---|---|---|
| Tenant spread over shards | by tenant rate (4.5; the prototype uses the whole keyspace) | the whole keyspace |
| Indexer buckets per window | by distinct streams, mostly 1 | about 256 at 50M streams, at most 1024 |
| Flushes | big tenants by size, small tenants by age | all by size |
| Dominant costs | small-tenant tail objects | slice GETs, Indexer unit size, hot shards |
| Isolation | spread and per-tenant limits | the cell itself |

### 1.2 Principles

* **Cells are independent.** Scale is per cell (1.1). 3 AZs, replication factor 3. No Kafka: the stateful parts are Monstera
  applications (3.1).
* **Raft carries pointers and small state; the object store carries log data.** Staging objects, chunks and the objects of
  later formats are in an object store (AWS S3 Standard is the target); no bulk bytes cross an AZ on a paid path (9).
* **The query engine is Loki's.** The gateway runs Loki's own query frontend, querier and store as a library over the Indexer,
  the bucket and the Ingesters (3.2, 5.8). There is no separate Query Frontend, scheduler or queue.
* **A Distributor stages, then registers once.** It accumulates push requests into a staging object, cuts it every 250 ms or
  at a maximum size, PUTs it, and registers it (the objects of one cut, with one call) with the StagingService. It
  acknowledges the pushes when that registration commits. A push is acknowledged no later than it is today (5.1).
* **Stream IDs are 64-bit and made by the IdService.** A Distributor looks streams up before it registers them and
  reports `last_seen` so idle streams can be evicted. The IdService is the only stream registry and enforces the
  active-stream limit (5.3, 6).
* **Ingester shards pull their slice of each staging object by key range.** The StagingService keeps, for each object, the
  ranges that hold data, the ones a shard adopted and the ones a shard flushed, and deletes the object when the flushed marks
  cover its data. No component needs to know how many Ingester shards there are (5.4).
* **An Ingester shard has two parts.** Every replica downloads the shard's slices into a local store of its own and serves
  recent reads; the leader alone polls and adopts, flushes, sends the marks and runs GC (5.5).
* **The flush is a function of the replicated state.** A stream's lines are cut into runs by rules that read only the slices,
  the times the core adopted them at, the core's clock and the stream's progress. A run becomes the same chunks on every
  replica, whoever flushes it and whenever, so a flush can be repeated or taken over without overlap (5.5, 5.7).
* **The final format is the classic Loki chunk**, one object per chunk, closed by age, by the window or by its compressed
  size (5.7). DataObjects (multi-stream objects of one tenant and window) are the intended later format, so the shard key and
  the tenant spread are kept for them (4.3, 4.5).
* **The Indexer keeps streams and chunk references**, per tenant and 12 h window. Reads are leader-only (5.6).
* **Recent reads are served by the Ingesters alone**, from the replica-local store, by any replica. A small lag is accepted;
  there is no read-your-writes guarantee (2.3, 5.5).
* **Time.** Windows are 12 h UTC and a chunk never crosses one (4.1). Data waits unflushed for at most 12 h. A stream is
  active for 2 h after it was last seen and stored with its ID and labels for 2 days (4.2).
* **Every update is idempotent or conditional, and bounded** by one Badger transaction (7.1, 7.3).
* **Key buckets are per object.** A bucket is a prefix of the shard key, so more bits refine buckets exactly, and marks are key
  ranges, not bucket numbers (4.4).
* **A line identical to another in stream, timestamp and text is a duplicate** and is dropped (5.1).
* **Hot streams are split by the Ingester**: a stream that is faster than a shard should be becomes several streams of the
  Indexer with one more label, never counted against the tenant's limit (5.9).
* **Loki is imported as a Go module** from a checkout next to this repository (`chunkenc`, `logproto`, the log pipeline and
  `logql`, the query frontend, querier and store). A fork is considered only if something must change that cannot be imported
  (3.2).

## 2. Architecture

### 2.1 Components

| Component | Kind | State | Role |
|-----------|------|-------|------|
| Distributor | stateless | buffers, an ID cache | Parse and validate pushes, resolve stream IDs, build staging objects, PUT, register once, ack. |
| IdService | Monstera app, sharded by tenant partition | one row per stored stream | Stream IDs and labels, `last_seen`, active-stream limits, eviction. |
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

The query side of the gateway (5.8) splits a query into parts by time and by stream (Loki's frontend), and for each part its store, under Loki's LogQL engine:

1. reads **the Ingesters first**: from one replica of every shard, any replica, its local data (recent, unflushed or just flushed);
2. then asks the **Indexer** (`SelectChunks`: the selected streams, with their labels, and their chunks in the time range);
3. then reads those chunks from the object store and checks each against its checksum;
4. merges, removes duplicates, applies filters, orders and limits.

The order is what makes a concurrent flush safe (7.1). Recent reads never call the StagingService. A replica that has not caught up answers with less, for the moment it takes it to download (Q21).

**There is no recent-read window.** Loki's Queriers ask the Ingesters only for a range that ends within `query_ingesters_within` (3 h by default) and the store for
the rest, so an unflushed line older than that is invisible there. Cowboy's Querier asks both sources for the whole range of every query. An Ingester replica
answers with the lines it holds in the range, those of the slices that count (5.5, "Which data counts"): the slices the core still lists, which hold every line that is not flushed (at most `FlushMaxAge`
after a stream's first line, 2 h by default), and a slice for `LocalRetain` (10 min) after the core stopped listing it. The Indexer
names the chunks that overlap the range. A line is in the Ingesters' answer, in the chunks', or in both, never in neither (register before drop, 5.5), and the merge removes
what both have (the same time and text in the same stream). So a range inside the unflushed part gets nothing from the chunks, a range older than what the Ingesters hold gets nothing from them, and a
range over a flush, or over a run that was flushed and is still held, gets each line once. Checked on the compose cluster (`queryload`, tools/dev/compose/README.md): 2,660 probes over windows of 3 s to 9 min,
at every age from 10 s to 6 min 40 s, across a flush age of 2 min and a retain of 1 min, missed no line that was acknowledged, repeated none, and returned none that was not pushed; and the answers to
20 queries are the same when the lines are only in the Ingesters, only in chunks, in both, and split in one stream, and the same as Loki 3.5.0's. What it costs is that every query asks every Ingester shard, whatever its range, and the replica reads what it holds of every
matching stream, not only the range (5.5).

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
  key the caller computes with the functions in `pkg/sharding`. The IdService routes by the hash of (tenant, partition) (4.3).
  The StagingService routes `RegisterObjects` by the hash of the route of the path and takes shard IDs for everything else.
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
  whole plug-in surface of the v1 engine; the querier of Loki (`querier.New`) takes a `querier.Store` and builds it. The frontend
  middleware (`queryrange.NewMiddleware`: time splitting, sharding, parallelism caps, retries, bytes limits, merging of the parts) is
  where splitting and parallelism live; the engine has none. It wraps any `queryrangebase.Handler`, so it runs on top of the
  querier's handler in one process, with no scheduler or queue between (5.8). Loki's own `LokiStore` cannot be given another
  index (it builds a TSDB one from the schema), but it is a struct with an exported `Store` field of the index and chunk interfaces
  (`stores.Store`, `index.Reader`, `client.Client`), which `pkg/lokiquery` replaces with Cowboy's after it is built.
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
| Object writer and readers | `pkg/dataobj/logsobj`, `sections/*` | import, or fork if a section must change |
| LogQL parse, pipeline, engine, mappers | `pkg/logql`, `logql/syntax`, `logql/log`, `pkg/iter` | import |
| Index, table of contents, metastore | `pkg/dataobj/metastore` | not used: the Indexer replaces it |
| Query frontend (splitting, sharding, limits, retries, merging), querier, store (chunk fetcher, batch iterators) | `pkg/querier/queryrange`, `pkg/querier`, `pkg/storage` | imported and run in the gateway (5.8) |
| Scheduler, queue | `pkg/scheduler`, `pkg/queue` | not used |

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
runs:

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
  StagingService's state. 1,024 buckets cost about a quarter of 4,096.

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
     DataObjects arrive. The alternative to spread for this reason is multi-tenant objects (Q15).
  2. **Fan-out and blast radius.** A recent read goes only to the tenant's shards, and a shard failure or election stalls only
     the tenants on it.
* **Changing the spread.** It may widen at any time and narrow only at a window boundary. Slices are aligned and nested, so
  data already written stays inside a wider slice. A query uses the union of the slices of every schedule entry that
  overlaps the window and the query's time range. Widening moves part of the tenant's streams to other shards.
* **Who sets it.** A stateless classifier measures each tenant's rate and stream count and publishes a schedule that
  Distributors and Queriers read (Q3).
* **Indexer buckets.** `B_t = clamp(pow2ceil(distinct_t / 1M), 1, 1024)`, with `distinct_t` the tenant's distinct streams
  per window. `B` is fixed for a (tenant, window) and is 1 for most tenants. A unit should stay under about 1M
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
  with 429 and leaves nothing behind. Concurrent pushes of one stream share a flight: the first push to miss asks the IdService and the
  others wait for it and take the ID from the cache (and ask themselves only if it failed), so a cold cache does not turn many pushes into
  a stampede on the single apply path of the partition's shard: at most one lookup and one resolve per stream per Distributor are in flight.
* **Buffer** entries sorted by shard key. Cut the buffer when it holds `FlushBytes` or is `FlushInterval` old (250 ms). The cut does
  not wait for the one before it: up to `MaxInFlight` (4) cuts are written at a time, so a slow PUT delays the pushes in its own cut
  and no others. A cut is `ObjectsPerFlush` objects, each with the streams whose keys are in a part of the key space (the top
  bits of the key), built, PUT and registered in parallel. Cap the unflushed bytes and refuse further pushes beyond the cap (429 or 503): the cap is
  twice `FlushBytes` and at least 256 MiB, room for the cut that is being made and the one that fills meanwhile (a Distributor that takes 147 MB/s and cuts
  every 2 s holds 294 MB, and its pushes come in bursts; with a fixed 256 MiB it refused 6% of the pushes at 1.8 GB/s).
* **Flush**: build the staging objects of the cut (5.2), PUT them in parallel under paths `staging/<route>/<n>.cpb` with one route for the cut
  (the Distributor's ID, the time and the cut's number), send **one** `RegisterObjects` for the ones that were PUT (retried; idempotent by
  path; one shard, applied as one), ack every push in the buffer when it commits. If an object could not be PUT, the pushes that have a
  stream in it fail and the others are acknowledged (a retried push writes the lines that did reach an object again, and the duplicates
  are dropped); if the registration fails, delete the orphans and fail every push of the cut. 503 if the object store or the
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
plain   := { tsDelta(zigzag) lineLen(uv) line [metaLen(uv) meta] }*count      body := plain, or zstd(plain) when that is smaller
```

* **The lines are compressed once, by the Distributor, one record for each stream** (package `record`, zstd's fastest level: on the realistic load a
  record, which is a few lines of a thin stream, takes 0.36 of its plain bytes against 0.50 with snappy, and a block of one thick stream 5.5x against 3.2x). The frame is not compressed. Everything after the Distributor copies the record's bytes: an Ingester replica
  keeps it as it is (5.5), and only a flush, which builds a chunk, reads the lines out of it. That is what keeps the cost of a line at the
  replicas, of which there are three for every shard, to a copy of its bytes: no replica decompresses and compresses again to store.
* Bit 2 of `form` says that the entries carry structured metadata (`meta`, packed, after the line; empty for a line that has none). A
  stream whose lines have none pays nothing for it.
* Frames are self-contained, so a run of consecutive frames reads on its own.
* An entry carries the 8-byte stream ID and no labels. Labels live in the IdService. A stream that has one line in an object costs the 8-byte
  ID, a tenant index and about 12 bytes of record header besides the line.
* The number of records in an object is about the number of lines in it, not the number of streams in the cell (Q18).
* `bits` and the bucket index (offset and length of each non-empty bucket) are registered with the StagingService, so no replica
  reads the header.
* Records are independent, so a frame is encoded in parallel with the others; the Distributor's encoding is one pass over the lines, at about 2 core-ms
  for each MB more than snappy took (on compose a gateway took 0.51 cores at 75 MB/s of pushes with zstd and 0.36 with snappy). The object is bigger than one zstd frame of
  the lines of all its streams would be, because a record is compressed on its own and a thin stream has few lines in it, which the object store holds for the few minutes a staging object lives.

### 5.3 IdService (`CowboyIdService`, `pkg/idservice`)

Sharded by tenant partition. The prototype has two shards by default.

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

**Active and stored.** A stream is *active* while it was seen in the last `active_after` (2 h) and *stored* until
it was not seen for `evict_after` (2 days). Only active streams count against the tenant's limit. A stored inactive stream
keeps its ID and labels, so a flush that needs them, and a stream that comes back, are served.

Methods:

| Method | Kind | Behaviour |
|--------|------|-----------|
| `LookupStreams(tenant, [labels])` | read, followers allowed | For each stream: EXISTS with the ID, or UNKNOWN. An inactive stream is UNKNOWN, so the caller goes through `ResolveStreams`, where the limit is enforced. |
| `GetStreams(tenant, [id])` | **leader read** | The labels of each stored stream, active or not. Empty for an unknown stream. Its caller holds an ID created a moment ago, which a lagging follower would not know. |
| `ResolveStreams(tenant, [labels])` | update | Per stream: EXISTS (moves `last_seen` forward), CREATED, LIMIT (the partition's active streams are at its share of the limit; no ID), COLLISION (all eight slots taken), INVALID (the labels do not parse). The limit is checked before the collision. An inactive stream is reactivated with its same ID if the partition has room, and answers LIMIT, unchanged, if not. **Bounded**: at most 2,000 streams and 512 KiB of labels in a request, a label set at most 8 KiB, a tenant at most 150 bytes. |
| `TouchStreams([(tenant, id, last_seen)])` | update | Moves `last_seen` forward (never past the core's own clock, never back). Answers whether the stream is known. An inactive stream is reactivated, or at the limit answered as unknown, which makes the Distributor forget it and resolve it with its next push. **Bounded**: at most 300 streams in a request. |
| `EvictStreams(active_after, evict_after, limit)` | update | One call, two phases: delete the stored streams not seen for `evict_after`, then demote the active streams not seen for `active_after`. A stream old enough to be evicted is evicted, never demoted first. Demotion starts at the eviction cutoff, so a backlog the first phase left behind stays active until a later call evicts it. **Bounded**: `limit` is at most 250 (0 means 250), for the eviction and for the demotion each. |

`ResolveStreams` with `derived` is how an Ingester makes the ID of a shard of a hot stream (5.9): the streams must have the label `__stream_shard__`, they are stored inactive and so never counted or refused for the limit, and one that exists is seen and not reactivated.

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

Several Monstera shards, sharded by the hash of the route of the object path (`sharding.ByObject`): the route is the second element of
`staging/<route>/<n>.cpb` (`sharding.RouteOf`; a path of another form is its own route). A shard owns the objects whose route hashes into
its key range, and every row it has is keyed by path, so a split or a merge of the service moves whole routes, which are whole cuts. It knows nothing
about Ingester shards: not how many there are, which are alive, or how they are laid out.

State per object:

* the **object record**, written once: `path`, `size`, `registered_at`, `bits` (4.4) and the **bucket index** (the offset and length
  of each non-empty bucket). Once every needed key is adopted nobody lists the object again, and the bucket index, the bulk of
  the row, is dropped;
* the **marks row**, small and mutable (kept apart so a mark does not rewrite the index): three lists of **key ranges**, each sorted,
  disjoint and merged: `needed` (the keys of the non-empty buckets), `adopted` and `flushed`. A `flushed` mark counts as `adopted`
  too, so the two arriving in either order, or one of them lost, cannot leave an object that is flushed and still listed;
* the **pending index**, a row `(block, path)` for each block of the key space (the top 6 bits: 64 blocks) in which the object
  has needed keys that are not adopted yet. A row is deleted when `adopted` covers the needed keys of its block. It is a
  secondary index, rebuilt when a snapshot is restored. Each block also has a **head**, a bound that every live row of the block is at
  or after (a path, or "empty"), written in the transaction of the rows: a row below it lowers it, deleting the row it names moves it
  to the next live row, and `ListPending` scans a block from its head, not from its start, because rows are deleted from wherever
  they are and Badger keeps the tombstones, which a scan from the start would walk.

Methods:

| Method | Kind | Behaviour |
|--------|------|-----------|
| `RegisterObjects(objects[(path, size, bits, buckets)])` | update, routed by the hash of the route of the first path | A batch of 1 to 64 objects of one route, applied as one: all of them or, if any is not valid or not in the shard's range (`bad_object`, `range_mismatch`), none. Each is idempotent by path and answers whether it was registered already. For each new one it writes the record, the marks row (`needed` from the buckets and `bits`) and one pending row for each block that has data. **Bounded**: at most 64 objects, 4,096 buckets with data in an object and 65,536 in a request, a path at most 256 bytes. |
| `ListPending(key_lo, key_hi, after, limit)` | read, one shard | The objects with needed keys in the range that are not adopted there: for each, the slice `(path, offset, length, key_lo, key_hi)` covering the buckets that meet the range, so its range can be wider than the one asked for. It reads the pending rows of the blocks that meet the range, in order of (block, path), and the marks row of each; the object record only for an object that has something to give. `after` is where the last page ended, `next` says where the next one starts or that there is none. The range need not be aligned. |
| `ReportSlices(adopted[], flushed[])` | update, one shard | A mark is `(path, key_lo, key_hi)`, any range. Idempotent and commutative; a mark for an object that is not registered is ignored. The whole request is rejected, applying nothing, if a mark is malformed or its path does not belong to the shard (`range_mismatch`: the caller's layout is old, and it asks for the layout again). When an object's `flushed` covers its `needed`, the object is complete: its record, marks and pending rows are removed in the same transaction and it becomes deletable. **Bounded**: at most 30 objects and 4,000 marks in a request. |
| `ListDeletableObjects(after, limit)` | read, one shard | The completed objects in order of path, for the collector. |
| `DropObjects(paths)` | update, one shard | Forgets deletable objects after their staging objects were deleted. A path that is not deletable is left alone. **Bounded**: at most 5,000 paths in a request. |

**Details of the methods.** `ListPending` lists an object once, at the first block in the range where it has unadopted keys (its other
pending rows count as examined and give no slice); the `after` and `next` token is one byte, the block, then the path. A request
that fails is an `InvalidRequest` application error with a `reason` in its context: `range_mismatch` (a path that is not in the
shard: the caller's layout is old, and it asks for the layout again), `bad_range` and `bad_path` (a malformed mark: a bug of the
caller, not a reason to ask again) and `bad_object` (an object of a registration that is not valid: bits, buckets, path) and `bad_batch` (a registration that is not a batch of one route: none, more than 64, a path twice, or paths of different routes). The snapshot has the
sections `Objects`, `Marks` and `Deletable`, in that order; a restore refuses a snapshot that contradicts itself (marks without an
object, a bucket index that is there when `adopted` covers `needed` or missing when it does not, a pending row that the marks
do not imply).

**Adoption is a set.** An Ingester shard asks every StagingService shard for the objects in its range that nobody has
adopted, adopts them in its core (idempotent by path), and the `adopted` mark it owes takes them off the list. There is no cursor and
no order to agree on, so:

* a poll that misses a StagingService shard, or sees an object on both sides of a split, only delays or repeats the adoption: what is
  not adopted stays listed, and the core adopts a path once;
* nothing has to be recovered. A new leader lists again; what the core holds is the truth, and a mark that was lost is sent again
  from the core's outbox;
* the order the Ingester numbers its slices in is its own (5.5), and it is the same on every replica of the shard.

What it costs is writes: an `adopted` mark for each (object, Ingester shard) next to the `flushed` one, so twice the mark volume, spread over the StagingService shards. The pending index is by block, not by bucket, because an object has data in most
of its buckets: a row per bucket would be about a thousand rows per object, and a row per block is at most 64. Shards that share a
block share its rows, and one that is behind makes the others read them again: the rows are small, and the object record is read
only for an object that a shard has something to adopt of.

**Marks.**

* An object is done when the union of the flushed marks covers every key that holds data. Marks are key ranges, so this holds
  whatever the shards are, whatever the object's `bits`, and even if the layouts changed meanwhile.
* **A mark never claims more than the shard holds.** A shard sends the key range of the slice it adopted, narrowed to its own
  range. After a split a child inherits a slice wider than itself and speaks only for its part, and so does a shard that is narrower
  than a bucket of an object. A slice with nothing for the shard is adopted and flushed at once and still reported.
* **Delivery is durable.** The Ingester core keeps an outbox of owed marks, both kinds; a mark leaves it only after the
  StagingService shard took it (5.5). A repeated mark changes nothing.
* **Volume.** A shard sends one `ReportSlices` per StagingService shard per report interval (default 2 s) with every owed mark, up to
  5,000 at a time. At 100 objects/s and 128 shards that is about 25,600 marks/s in all (12,800 `adopted` and 12,800 `flushed`), each
  a read-modify-write of a row of tens of bytes, shared among the StagingService shards.
* **A slice keeps its path until its marks are delivered.** The core adopts an object path once. A purged slice forgets its path only
  when neither of its marks is owed any more, so an object whose `adopted` mark is stuck behind an unreachable StagingService shard
  is never adopted a second time, however long the shard is away, and the collector cannot delete an object that a new slice still
  has to download.
* An object that is never completed (a shard whose `flushed` mark never arrives) is **kept**, never deleted early. The failure
  is a leak, visible as the age of the oldest registered object, with the bucket lifecycle rule as the backstop.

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
| `AdoptSlices(slices)` | update | Adopts the slices it does not have: idempotent by object path, so two pollers that overlap, a poll that repeats and a StagingService shard that lists an object twice adopt it once. Each new slice gets the next number and the clock as `adopted_at`, and owes an `adopted` mark for the part of the object that this shard's range covers. A slice whose range does not meet the shard is rejected, and nothing is applied. **Bounded**: at most 2,000 slices in a request. |
| `FinalizeThrough(seq)` | update | Everything in the slices up to `seq` is flushed, as the replica that calls it holds them. Finalizes the slices up to it, in order. The core cannot tell which replica holds what, so the caller must name only slices it holds. Owes a `flushed` mark for each, and deletes the progress rows that the finalized prefix now says (`through` at or below it), the lowest first, at most `MaxRowsDeleted` (3,000) in a call and at most `MaxFinalized` (1,000) slices, because an update is one Badger transaction: the response says how many of each, and the worker asks for steps of `MaxFinalized` slices and calls again with the same `seq` while a call deleted that many rows. Idempotent and monotone: a repeated or smaller `seq` finalizes nothing. |
| `AdvanceStreams(streams)` | update | Moves the progress of each `(tenant, stream ID)` forward to `through`, the number of the last slice of a run that was flushed. Monotone and idempotent: a `through` at or below the row, or at or below the finalized prefix, changes nothing. The whole request is rejected, applying nothing, if a `through` is zero or beyond the last slice adopted (`bad_through`). **Bounded**: at most 4,000 streams in a request. |
| `GetStreamProgress(streams)` | **leader read** | The progress of each stream, zero if it has no row, and the finalized prefix as of the same read. A leader read for a client, so that a caller that has just listed the slices does not read a state older than its listing; a replica's own worker reads it from its own core, after it listed the slices from that core, which only goes forward, so the number is not older than its listing either. A replica starts a stream at the larger of the two: a row is deleted once the prefix has reached it, and the prefix, which every record below it is flushed under, is a place where no run of the stream crosses. It also answers, for each stream, how many shards it is split into and from which slice (`shards`, `shards_since`; 0 for a stream that is not split), read in the same transaction (5.9). |
| `SetStreamShards(streams)` | update | Sets how many shards each stream is split into (5.9), from the slice the next adoption will number, so that every replica cuts the same runs; a count below 2 deletes the row, the count a stream has already changes nothing, and a stream named twice has its last count. **Bounded**: at most 2,000 streams in a request, at most 1,024 shards. The rows are part of the snapshot and of a split child (a row of a stream that is not its own is harmless: the worker asks only for streams it flushes). |
| `Tick` | update | Moves the clock to the time of the request, if that is later, and changes nothing else. |
| `ListSlices`, `GetProgress` | reads | `ListSlices`: the slices after a number that are not finalized, each with its `adopted_at`, and the clock and the finalized prefix as of the same read. The slices that are not finalized are all the slices above the prefix (`FinalizeThrough` finalizes from the front), so a worker that has listed the slices up to a number needs only the ones after it, and the prefix. `GetProgress`: the number of the last slice adopted. |
| `QueryRecent(tenant, matchers, range, cursor, max_bytes)` | read, followers allowed | One page of the lines that match, from the replica-local store (see Recent reads). Not a read of the replicated state. |
| `RunGC` | update | Purges the finalized slices that are older than the retain period, the oldest first and at most `MaxPurged` (5,000) in a call: the response says how many, and the worker calls again while a call purges that many. |
| `ListReports(limit, after_id)`, `AckReports(ids)` | read, update | The outbox of owed `adopted` and `flushed` marks, in order of id (twice the slice number, plus one for a `flushed` mark), after `after_id` so that a StagingService shard that does not answer cannot hold back the marks for the others. `AckReports` is **bounded**: at most 5,000 ids in a request. |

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
stream's next one, so `through` is a place where any replica can start cutting the stream's runs and get the same ones. A row
at or below the finalized prefix says nothing the prefix does not say, so `FinalizeThrough` deletes it, and a restore does not keep it: there is a row for each stream
that has had a run flushed since the prefix, about 100 B each (67,000 rows, 7 MB, per replica at the reference cell; 580,000 rows,
58 MB, at 50M streams, arithmetic). It carries no label and no line. A split child keeps the parent's rows; rows of streams outside
its range age out with the prefix, and two halves would merge by the larger `through` of each row.

**Workers.** Every replica runs one worker next to its core, on its node. It has two kinds of parts:

| Part | Runs on | Does |
|------|---------|------|
| Download | every replica (a replica worker, from its own core) | Lists the slices that are new, from the core of its own replica, the ones after the last it has listed, and learns from the finalized prefix which of the slices it knows are done (it keeps the list of the others, and the answer of a replica that is behind moves nothing back); fetches up to `DownloadConcurrency` (16) adopted slices at once (the range GET, the decoding, the labels, the progress of the streams that are new) and appends them one slice after another, in the order of the slices, the streams of a slice at once (`AppendConcurrency`, up to 8, each to a file of its own), drops the streams outside the shard's range (a slice can be wider than the shard after a split), resolves labels from the IdService, reads the progress of a stream it has not seen before (`GetStreamProgress`, before its first record is appended), writes the lines to its local store on disk, purges local data after the retain period |
| Recent reads | every replica | Answers the core's `QueryRecent` from the local store |
| Poll | the shard leader | `ListPending` on every StagingService shard the client lists, all at once and each bounded by `PollTimeout` (2 s), so that a shard that is electing holds up its own objects only; then `AdoptSlices` with the objects the core does not have |
| Flush | the shard leader | Flushes the streams that are due, from its own local store, in batches of `FlushBatch` (1,000) runs: the runs of a batch are read, cut into chunks and uploaded `FlushConcurrency` (8) at a time, because the reads of a run are many small ones and one at a time a shard is limited by the latency of its volume (14 ms a run at 2M streams: 70 runs a second against the 52 a second that arrive, with no room to catch up after a change of leader); then registers the chunks, records the progress (`AdvanceStreams`) and calls `FinalizeThrough`; later the rate measurement (5.9) |
| Shards | the shard leader | Every `--stream-shard-bucket`, looks at the rates the local store has measured (every replica measures them, from the lines it downloads, by the time the core adopted them) and sends the counts that are not what the core holds (`SetStreamShards`, 5.9); and the flush cuts the run of a split stream into one shard (5.9). Off with `--stream-shard-rate` 0 |
| Report | the shard leader | `ListReports`, then one `ReportSlices` for each StagingService shard that owns some of the objects (grouped by the shard of the route of the path), then `AckReports`; `RunGC` |

**Every replica holds the data.** Each replica downloads the shard's slices into a local store of its own, so any replica can answer
a Querier, and a replica that is in the Querier's zone does when the Querier has one (9.1), and so that a new leader already has the lines it must flush. The
core does not know which replica holds which slice, so the leader finalizes through the slices **it holds**, and flushes the lines it
holds, on its own progress: a leader that is behind can never release a staging object whose lines it has not flushed. Replicas are
eventually consistent: nothing makes a replica wait for every slice its core lists before it answers a read (Q21).

The leader's parts are idempotent or conditional, because the shard workers of two leaders may overlap for a moment (3.1). The poll load on the
StagingService is `Ingester shards x StagingService shards / interval` regardless of the query rate.

**Local store.** What a replica downloads is the records of the staging object, the bytes the Distributor made (5.2), and it keeps them as they
are: the number of the slice in front, and nothing read out of them. Every replica writes every line it holds, and the volume of a
node counts its writes, so the records of the thousands of streams that a slice holds are not written as they come, each to a place of its
own (a file for each tenant and stream would make a volume of 4,000 IOPS the limit at 120,000 streams). They wait in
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
  again. So it needs no fsync and no crash recovery.
* **Which data counts.** A read says which slices count: those the worker holds, until the core has stopped listing them for the
  retain period, measured on the core's clock. A slice that does not count disappears from reads at once. The disk is given back
  later by a compaction that gives up the blocks whose records are all in no run still to be flushed, once the retain period has passed on the
  core's clock since they were flushed or since the core finalized their slices, a bounded number of streams per sync; a segment that has no
  block left is removed. A record is appended once: a slice that is downloaded again after a failure adds nothing to a stream it already reached.
* **A record costs what its lines make in a chunk.** The size of a run is the sum of the costs of its records, a record's cost being the
  bytes of its body and half as much again (zstd takes two thirds of what the snappy of a chunk takes of the same lines), so it is worked out from the record alone, the same on every replica, and nothing is read back.
* **Not built:** sorted local blocks and a local label index, so a recent read evaluates the matchers over the labels of every
  stream of the tenant that has data, and reads the records of each in full.

**Flush.** A flush is a function of the replicated state. Every replica cuts the lines of a stream into the same *runs*,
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
* **A size.** A run is closed after the record that makes the chunk it would be `ChunkTargetBytes` big, compressed, so a thick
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
  released at the latest `FlushMaxAge` (or at the window's end) after the last stream that started a run in it: the wait is bounded.
* **Chunk keys are derived from content**: `chunks/<tenant>/<stream ID>/<from>:<through>:<checksum>`, with the times in milliseconds, `from` rounded down and `through` up (Loki's chunk references carry no more, and its fetcher names an object by its reference), and the checksum a CRC-32C
  of the chunk bytes. Building is deterministic, so the same run gives the same key.
* **A flush is idempotent, so nothing fences it.** Chunk PUT, `AddChunks` and `AdvanceStreams` can be repeated, and a run is counted
  as flushed only after the Indexer knows its chunks and the core has its progress, so a failure at any step leaves the run
  unflushed and the next cycle does it again. Chunks that nothing registers are orphans for the bucket's lifecycle rule to sweep.
* **Register before drop.** A run's chunks are registered in the Indexer before it counts as flushed. Its records stay on disk and
  readable for the retain period, as defence against a reader of the Indexer that is a little behind, and are then dropped from the
  store (the blocks that hold only such records are given up, and a segment with none left is removed), even though their slice may still be unfinalized.
* **The parameters are part of the plan.** `ChunkTargetBytes`, `FlushMaxAge` and the window length (12 h) must be the same on every
  replica of a shard. With different values two replicas cut different runs and write overlapping chunks, which the query merge
  removes.

**Recent reads.** `QueryRecent` is a read method of the Ingester core that answers from the files of the replica's local store
only, not from the replicated state, so any replica can answer it, a follower included; the Monstera client picks one at
random, or one in the Querier's zone if the Querier has one (9.1). The worker never calls the StagingService or the core, so a read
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
* `AddStreams(unit, [(id, labels)])` (update): idempotent; a stream the unit has is left alone. Batched to fit an update **Bounded**: the update adds up what it writes (the postings of a new stream are as large as its unit) and refuses a request over the budget (30,000 entries, 3 MiB) with InvalidRequest `too_big`, changing nothing; the caller sends it in two parts.
  (a flush can carry 100k new streams, about 30 MB of labels).
* `AddUnits([(unit, [(id, labels)], [(stream ID, [chunk ref])])])` (update, sent to a shard: the flush groups its units by the shard of their keys, as the Distributor **Bounded**: at most 10,000 streams and chunks, and the same budget as `AddStreams`; over it the worker sends the units in two halves (one stream that is too big alone is an error).
  groups its touches): `AddStreams` and then `AddChunks` for every unit of the request, in one commit, all or none. A flush of a few thousand runs is a few
  commits of the shard, where one or two for each tenant it touched were more than half of all the commits of the cell. The worker defines a
  stream with its chunks unless it has told the Indexer of it already (it remembers a few million, in the unit it told it for), so `KnownStreams` is not
  asked on the flush path; if the Indexer says a stream is unknown (`unknown_stream`) the worker forgets what it remembers and sends the flush again with every stream
  defined. A unit outside the shard's range refuses the whole request.
* `AddChunks(unit, [(stream ID, [chunk ref])])` (update): a chunk ref is `(from, through, entries, size, checksum)`; the object key **Bounded**: at most 10,000 chunks, and the same budget.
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
labels.

### 5.7 Chunks, DataObjects and when to flush

* **Format of the prototype: the classic Loki chunk**: the lines of one stream in time order, Loki's chunk format V4 with
  Snappy, 256 KiB blocks (Loki's defaults), cut at 2.5 MiB compressed, imported from Loki's `chunkenc`. A run is cut to that
  size before it is flushed, so a run is one chunk, and the flush cuts a run itself only at four times the target, for one
  record that overshoots by far. One chunk is one object. Each chunk is checked against the size and the checksum the Indexer holds before it is decoded. A stream with data in
  a flush gets at least one chunk, so the number of objects follows the number of streams (section 8).
* **The target: DataObjects.** One tenant, one window, logs sorted by `(stream ID, timestamp)`, zstd, with a streams section holding
  the labels, 512 MiB compressed, imported from Loki's `logsobj` and sections (Q4). One object holds many streams, which is why
  streams of a tenant stay collocated (4.5): one shard's flush then writes few, large objects.
* **When to flush.** A stream on its own (5.5): its run closes when the chunk of the lines that were not flushed is `ChunkTargetBytes` big,
  `FlushMaxAge` after its first such line (the design's default is 2 h; it may differ per tenant class), or at the end of the 12 h
  window of that line, whichever is first. A chunk never crosses a window, so no run does. `FlushMaxAge` trades local disk, staging
  retention and the time to rebuild a replica (higher is more) against the number of chunks of thin streams and their size (lower is
  more, and smaller). With DataObjects the unit of flushing is the (tenant, window) on a shard, as one object holds many streams.
* **Order, duplicates, late data.** The flush sorts by (stream, timestamp); out-of-order lines in the pending set need no special
  handling. Duplicates are dropped at flush and again at query merge. Late data for a window that already has chunks
  produces additional chunks; the Indexer allows many chunks per stream per window.
* **Compaction** is optional. Within a window each stream lives on one shard, except across a mid-window spread widening, where
  the two shards' chunks for the stream are time-disjoint, so chunks never overlap on a stream and correctness does not depend on
  compaction. Compaction would only help small-tenant cost and latency.

### 5.8 Querier

The gateway runs Loki's own query frontend and querier in its process (`pkg/lokiquery`, the code of Loki imported, none copied or changed), and
Cowboy supplies what they read through. A request takes the path of a request in Loki's single binary, without the scheduler, the queue and the
gRPC hop between the frontend and the querier:

* **The frontend** (`queryrange.NewMiddleware`) is Loki's as it is, with Loki's configuration (`--query-config`, a YAML file with the sections
  `limits_config`, `query_range`, `querier`, and `store` for what Cowboy adds; what it does not set is Loki's default): a range query is split by
  `split_queries_by_interval` (1 h), a part is cut into shards by the bytes that the index says it reads (`tsdb_max_bytes_per_shard`, 600 MB;
  `max_query_parallelism` parts and shards run at once), instant queries are split by their range, the limits are checked (the length of a query,
  its series, its lines), failed parts are retried, and what the parts answer is merged. There is no results cache: a cache is a service
  of its own, and the first thing to add when the load wants one.
* **The querier** is Loki's `SingleTenantQuerier`, which runs the LogQL engine: every stage of a pipeline, every range and vector aggregation, the
  binary operators, the instant and the range API, and the labels, series, statistics and shards endpoints. It asks one store, in which the
  Ingesters are included (`query_store_only`, there being no Ingester ring to ask).
* **The store** (`lokiquery.Store`) is Loki's `storage.LokiStore`: its chunk fetcher, its batch iterators, which open the chunks of a query
  `max_chunk_batch_size` at a time in the order of time, so that a query stops reading when it has its limit, and its sample iterators in both
  orders. Two things are Cowboy's: the **index** (`indexReader`, Loki's `index.Reader` over the Indexer: the chunk references of a query, with the
  stream's ID as the fingerprint and the times in milliseconds, the series, the label names and values, the statistics, the shards) and the
  **chunk client** (`chunkClient`: the object that `chunk.Key` names for a reference, checked against the checksum, decoded by Loki's `chunkenc`,
  and given the labels that the index reader has just returned, a chunk having none). The Ingesters are merged in by a decorator, which reads them
  first, all pages of every shard, makes a chunk in memory of each stream's lines (`chunk.Mem`, not compressed) and runs it through the same pipeline
  and extractor and the same chunk iterators as the stored chunks, and merges the two with Loki's `NewMergeEntryIterator`, which removes what both
  hold. Reading the Ingesters before the Indexer is what makes a concurrent flush safe (2.3).
* **Shards.** A shard of Loki's frontend is a range of stream fingerprints, and a stream's ID is a hash of its labels, so a shard is a range of IDs
  and holds about the same number of streams as another. The range goes to the Indexer (`SelectChunksRequest.min_id`, `max_id`, which skips the
  streams outside before it looks at their chunks) and to every Ingester shard (`QueryRecentRequest`, which skips them before it reads their records).
  The statistics that decide how many shards a query has come from the Indexer, the bytes of a chunk being estimated at four times the object; the
  lines still in the Ingesters are not counted, so a query over what is mostly recent is split but not sharded.
* **Not built:** the volume (`/index/volume`), patterns, tail, `format_query` and the build information endpoints; the statistics, series and
  label names of the streams that are only in the Ingesters (they appear when their first chunk is registered); the pipeline run on the Ingester
  node (a recent read returns the lines of the streams, and the gateway filters them); stream-first execution and the data-object store of Loki's
  querier; delete requests; a results cache.

### 5.9 Dynamic stream sharding

A stream that is faster than a shard should be is split by the Ingester shard that has it, and flushed as shards: streams of the Indexer with the labels of the stream and
one more, `__stream_shard__`, as in Loki. In Loki the Distributor splits the lines of a push, to spread the write; here the lines of a stream all go to one Ingester shard
(the stream's ID decides, 4.3), and the purpose is the read. Loki's query frontend cuts a query by ranges of stream fingerprints, so one stream is one piece of work
however many lines it has, and the query that reads a stream of 20 MB/s is as slow as that stream. A hot stream split into `n` shards has `n` fingerprints, spread over the
range of IDs, and a query that reads it is cut into pieces that read about `1/n` of it each. `--stream-shard-rate` turns it on (0, the default, is never).

* **Measure.** The local store of every replica counts the bytes of lines that each stream receives in buckets of `--stream-shard-bucket` (1 min) of the time the core adopted the
  slices, so a replica that has just started has the buckets of what it downloads. It keeps the last buckets of the streams that were at least a quarter of a shard's rate in one:
  a stream that is not fast costs two numbers, and the leader sees every stream of its range.
* **Decide.** Every bucket the leader of the shard looks at them. The shards a stream should have are `ceil(rate / --stream-shard-rate)`, the rate being the average of the last
  `--stream-shard-window` (5) buckets, up to `--max-stream-shards` (64). It goes up at once; a burst of the newest bucket alone that needs more than twice what the stream has
  goes up to what it needs. It goes down only when every one of the last `--stream-shard-lower-after` (60) buckets needed fewer, to what the busiest of them needed, and a worker
  that has not been watching for that long does not lower anything. The decision is a row of the Ingester core (`SetStreamShards`): `(tenant, ID) -> {count, since}`, `since` the number the next
  slice adopted will get. A count that the stream has is not written again; a count below 2 deletes the row. The row is part of the snapshot. The worker reads it with the progress
  of the streams it flushes (`GetStreamProgress` answers the counts and `since`), so what is flushed is a function of the replicated state, as everything in the flush is.
* **Cut.** A run that starts at `since` or after it is flushed as one chunk, or a few, of **one** shard of the stream, `shard = hash(ID, first slice of the run) mod count`: the unit is the run,
  not the line. The chunks stay as big as without sharding, there are as many of them, and the chunks of the stream (all its shards together) still do not overlap in time. A run that
  started before `since` is flushed whole, as it would have been. The lines of a run are not divided between shards because that would make `n` chunks of a run of `1/n` the size, `n` times the
  objects of a stream that is already the one with the most. A query that reads fewer runs than the stream has shards (a few seconds of a hot stream) has them in few shards; it is a
  small query.
* **IDs.** The labels of a shard are the stream's with `__stream_shard__="i"`. The worker asks the IdService for the ID (`ResolveStreams` with `derived`, in the partition of the shard's labels, as a Distributor
  does) and remembers it for an hour, after which it asks again, which also keeps the row from being evicted while the stream is flushed. A `derived` stream must have the label (INVALID otherwise), is
  stored **inactive** (ID and labels resolve; it is never counted against the tenant's limit, nor refused for it), and is found, not reactivated, when it exists. A shard whose hash is taken by other
  labels in all eight slots (COLLISION) is not made: the run is flushed whole. The Indexer registers a shard as any stream, in the unit of its window, with its chunks.
* **Reads.** The label is the Indexer's: Loki's store reads the labels of a shard as the stream's (`lokiquery`, 5.8), so the lines in a chunk of a shard and the same lines that the Ingesters
  still hold have the same labels, and the merge removes what both have; series, label names and values have no shard, and a query answers with one stream. A matcher on `__stream_shard__` is not
  supported. The IDs of the shards are the fingerprints of the Loki pieces of a query, which is the point.
* **Checked** on the compose cluster (three nodes, four Ingester shards): 24 streams of 300 kB/s each, `--stream-shard-rate` 100,000 and buckets of 10 s, six waves of 20,000 lines
  each. The leaders split the streams after the third wave: the bucket then held 94 stream directories of chunks for the 24 streams (70 shards, from 2 to 3 chunks each), no IdService
  error or collision, and the 20 queries of `queryload verify` were right, as was the count of every line (`sum(count_over_time(...))`: 2,880,000 of 2,880,000); labels and series show no
  shard. In-process, with a split of a hot stream under a running query, the same on one node and on three (`pkg/cowboy/query_test.go`).
* **Not built:** the recent read does not use the shards (the Ingesters hold the stream whole, and a hot stream's recent read is the cost of all of it, 5.5); the statistics of a query count the
  chunks of the shards as streams; a row of the core is not purged when its stream is gone (it is lowered when the stream is seen slow, 60 buckets after it has been fast), and the leader learns of a
  row when it flushes a run of the stream.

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

The IdService enforces a tenant's active-stream limit `L`, per partition (5.3). A tenant of up to 100k active streams, the
default `L = 5k` among them, is one partition and one counter, so its limit is **exact**: it is never rejected below `L` and never
admitted above it. A larger tenant has the limit as a share per partition, and it holds to within about 1% (5.3).
Two properties are required: a tenant is never limited below its promise, and a miscalculation cannot seriously hurt downstream
components.

* **Active window.** The limit counts unique streams seen in the last 2 h, by arrival time (`req.Now`), not the log line's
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
  stored rows (about 360 B each, 2 days of them: at least 6M to 10M distinct streams per 12 h window at profile A) are divided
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
  and is removed by the merge. The retain period covers a deposed Indexer leader (9.3 closes it).
* **A line a query has shown stays shown**: it is in every later result, also while a flush moves it from an Ingester to an object.
  A push may be invisible for a short time, but never flickers.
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
| StagingService leader election (seconds) | Pushes whose object hashes to that shard stall or fail; the shards cannot list or report its objects until it is back. | Retries, deadlines; Raft timing (9.4). |
| `RegisterObjects` double-applied | None. | Idempotent by path. |
| Ingester replica loses its disk | It serves less until it has downloaded again. | Re-download the slices the core still lists, from the object store, within its AZ. |
| The Ingester leader dies mid-flush | The runs it did not finish stay unflushed. | The next leader cuts the same runs and builds the same chunks, finds the ones that are up, and writes the rest. Nothing overlaps. |
| Two replicas run the leader's work briefly | The same work is done twice. | The same chunks, found up the second time; updates are idempotent; contexts are cancelled on role or term change. |
| Indexer leader deposed but still serving | A stale read for about 2 s. | Retain period, 9.3. |
| Object store outage | Pushes fail; queries still serve local data. | Backpressure at the Distributor. |
| AZ loss | Two of three replicas per shard remain. | Quorum holds; leaders re-elect. |
| A shard never reports a `flushed` mark | Its staging objects are kept. | Alert on the age of the oldest registered object; the lifecycle rule is the backstop; if it expires first, the data is lost. |
| An IdService shard unreachable, or its leader elected | New streams of the partitions on that shard cannot be registered and their touches are delayed (a touch that fails is sent again at the next interval). Lookups of known streams are served by followers, cached streams still push, and the other shards are not affected. A tenant of one partition has no new streams while its shard is out; a large tenant loses `1 / shards` of them. | Retry, 503. |

### 7.3 Bounded updates

An update of a core is one Badger transaction, which takes about 104,000 entries or 10 MB of keys and values. Past that Badger
answers "Txn is too big to fit into one request", Monstera takes an error of a core for a bug, the node stops, and every replica
of the shard stops again on the same log entry when it replays it. So every update is bounded: its worst case, with the longest
keys and the largest rows that the validators let in (a tenant of 150 bytes, a path of 256, a label set of 8 KiB, buckets scattered
over the key space, every table in its heaviest state), uses at most 40% of a transaction in entries and in bytes both.

* **Work that a request decides** is capped by its validator (`corepb.Max*`, listed with each update in the tables of 5), and
  the callers cut their requests to it (the Distributor's resolve and touch, the Ingester worker's adopt, advance, acknowledge and
  report).
* **Work that the state decides** (a purge, a deletion, an eviction, anything that loops over the rows it finds) is cut by the
  core, and the response says how much it did, so that the worker asks again while a call did the most: `FinalizeThrough` (1,000
  slices, 3,000 rows), `RunGC` (5,000 slices), `EvictStreams` (250).
* **The Indexer's postings** depend on the size of the unit a stream is added to, so `AddStreams`, `AddUnits` and `AddChunks` add up
  what they write first and refuse a request over the budget with `too_big`.
* **`Restore`** of all four cores inserts through a wrapper (`pkg/internal/boundedrestore`) that commits what it has and halves a
  transaction that does not fit, because honey commits 512 entities at a time whatever they weigh.
* **Tests.** Each core's `txnbound_test.go` runs every update at its bound on a store whose limits are cut to 1/2.5
  (`pkg/internal/txnlimit`; `TXNLIMIT_REPORT=1` prints the share used, 11% to 28%). A new update gets such a test, and its bound
  goes in the tables of 5.

Not bounded: an object has at most 4,096 buckets with data, so with more than 12 bucket bits and one object a flush, a large cut
is refused at registration (the default is 10), and objects registered before the cap can carry more; the adopted and flushed
spans of a marks row grow with the marks reported, with no cap across calls (the worst case assumes the realistic shape, where
shard-range marks merge); one stream whose rows alone are over 3 MiB (a unit of millions of streams) is `too_big` for ever; the
Indexer's restore writes O(n^2) bytes for a unit of n streams.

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

Common: staging compression 3x, final compression 8x for DataObjects and about 4x for classic chunks (assumed), staging object cut at 128 MiB raw or 250 ms, a cut into 4 objects, 200 MB/s per Distributor,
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
| StagingService Raft log, over all its shards | PUTs x (bucket index at 1,024 buckets + up to 64 pending rows) + marks, `adopted` and `flushed` | about 1.1 MB/s, plus the marks | about 2.2 MB/s, plus the marks |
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
  bandwidth cost: with 30-day retention they are 20% to 40% of the final-object storage bill. The latency bound sets the flush
  rate, so the lever of fewer, larger staging objects is not there: a 250 ms buffer makes cuts of 20 MB at the reference cell and
  costs about 2.7 times the GETs of a 1 s one. Cutting a buffer into several objects by key range is the opposite of a lever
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
  `FlushMaxAge`. With 12 h the StagingService holds more rows (11.1).
* **Push latency is the buffer and the write.** A push waits for the cut (half of 250 ms on average), then for its object to be
  encoded (about 0.1 s for 80 MB at 800 MB/s on four cores, estimate), PUT (35 ms plus the size at about 100 MB/s, calibrated on
  WarpStream's 1 MB files, which take 44 ms on average and 99 ms at p99) and registered (about 15 ms, estimate), on top of the
  Distributor's own 0.13 s: 0.38 s on average and 0.51 s at worst at the reference cell, 0.42 s and 0.55 s at the 5-minute peak,
  against 0.51 s today. At 200 MB/s per Distributor (A, B and C) one object per cut is 50 MB and the mean is 0.5 s, 0.59 s at the
  peak, which is over today's. Those profiles cut each buffer into 4 objects: 0.40 s on average and 0.53 s at worst, 0.45 s
  and 0.58 s at the peak, for four times the PUTs and no more GETs. The other way to the same latency, a shorter buffer (100 ms keeps
  B at 0.35 s), makes 2.5 times the objects and 2.5 times the GETs. A StagingService election stalls the pushes of the cuts whose route hashes to that shard for seconds, a share of 1 / shards of the pushes, whatever the objects per cut.
* **Indexer state follows distinct streams per window, not bytes.** Churn dominates: a lifetime registry instead of per-window
  units could save at most `1 / f`, 20% to 33%, which does not justify giving up `DropWindow` as retention.
* **Scaling down must work.** The smallest cell is three nodes, one per AZ, with a few shards; nonclustered mode is the
  development setup.

### 8.1 Cardinality budget: what one more stream costs

The goal for 50M streams is that a stream's cost is small, bounded and mostly on disk, and that nothing on the write or read path
does work proportional to the stream count where it can be avoided.

| Component | Cost of one more stream | At 50M streams (C) | Grows with |
|-----------|-------------------------|--------------------|------------|
| Distributor | One cache entry (see 11.1), label parse and hash per entry. | Cache memory is the open item. CPU follows lines. | lines, active streams |
| Staging object | about 29 B per stream entry (measured, 5.2); about one entry per line. | An object of 0.9M lines has up to 0.9M entries, at most 2% of the streams; up to 59% more bytes than the same lines in few streams. | lines per object |
| IdService | One row (labels about 300 B plus about 60 B) per stored stream, x3 replicas, for 2 days. | at least 150 to 250M rows | distinct streams in 2 days |
| StagingService | none | none: objects and buckets only | objects |
| Ingester core | one progress row (about 100 B, no labels) while the stream has a run flushed since the finalized prefix | 580,000 rows, 58 MB, per replica at 128 shards (arithmetic); slices, totals and owed marks besides | streams with a run in the last `FlushMaxAge`, slices, tenants |
| Ingester replica | the parsed labels of each stream that has local data (heap), and one file on disk | about 150 MB of heap and 390k files per shard at 390k streams | streams on the shard in its pending windows |
| Indexer | about 360 B per distinct stream per window, plus about 50 B per chunk reference, x3 replicas | 54 to 90 GB per window for streams, 11 to 16 GB for chunk references, 10 to 16 TB for streams over 30 days | distinct streams per window, chunks |
| Chunk | one chunk object per flush that holds the stream, and one reference of about 50 B in the Indexer | 450M to 650M chunk objects a day (section 8) | streams x flushes |
| Selector evaluation | roaring intersections inside one unit of at most about 1M streams; the result is the matched streams with their chunks, paged | up to `B` units per window, in parallel | label cardinality in the unit |
| Series and label APIs | linear in the result | paged, with a maximum | result size |

### 8.2 What the prototype has measured

The prototype was run on one laptop (Docker compose, `tools/dev/compose/bench.sh`) and on Kubernetes clusters of 6 to 150 nodes
with volumes of 250 MB/s (`tools/dev/k8s/README.md`, overlays in `tools/dev/k8s-overlays`). Ingestion and the read path are
measured in separate runs. The load is the realistic one of `tools/dev/loadgen` (thousands of tenants, nine kinds of services,
structured metadata) unless said otherwise.

* **CPU for each GB/s received.** 16 cores on the laptop (3 nodes, 72,000 streams, 75 MB/s; a push took 191 ms on average and
  410 ms at p99); 27 on 24 nodes at 480,000 streams (2.17 GB/s); 49 to 51 at 2M streams (24 nodes, 12 to 18 gateways,
  1.5 GB/s); 65 to 75 on 78 nodes at 1.8 to 3 GB/s. The cost grows with the stream count: a gateway's cache of 2M streams is
  3.3 GiB, a quarter to a third of its CPU is collections, and the flush builds a chunk for each stream every flush age.
  The components that Cowboy replaces in the largest prod cell (distributors, ingesters, limits, WarpStream) use 208 cores and
  1,044 GiB for each GB/s: 3 to 5 times more CPU than the prototype, which has no queriers, index builder or compactor
  in its figures (those add 347 cores for each GB/s in the prod cell), no real object store and simpler lines.
* **Throughput.** On 78 nodes the flush kept pace at 1.8 and 3.0 GB/s. 4.1 to 4.75 GB/s was not sustained, and what limited it
  looks like the test's object store (SeaweedFS), not the nodes. A node's volume is its limit: the volumes write 1.8 to 1.9
  times the push rate (seals, then merges). With the Raft log on a volume of its own the registration of a staging object took
  10 to 70 ms instead of 0.4 to 0.7 s.
* **Leader changes.** With Raft's leader lease at 500 ms the Ingester leaders changed 12 times a minute on 24 nodes and 1.2 on
  78; with the lease at 2 s, once in 37 minutes of load up to 4.7 GB/s (11.3).
* **A change of leader.** The election takes 2 to 4 s (timeouts of 2 s); adoption stops for 5 to 13 s; the new leader's first
  flush comes 7 s after the kill with gRPC's connect timeout at 1 s and 20 s or more with its default. A new leader must also merge
  the segments of the window, which took 3 to 4 s (101 segments) to 105 s (428 segments). The cluster at 1.5 to 2 GB/s on 24
  nodes survived one lost node and had no room for more.
* **The object store.** Against a bucket that Loki also used, S3 refused chunk PUTs and slice range GETs above about 1.4 GB/s of
  pushes at a flush age of 10 minutes, and at a flush age of 1 h with 5M streams it gave 1,500 to 2,700 PUTs a second against the
  8,500 that the first wave of runs asks for. The other users of the bucket slowed down too (11.4).
* **Memory.** 150 nodes with 24 GiB and `GOMEMLIMIT` 18 GiB took a flush age of 1 h for almost 2 hours with no node killed.
  78 nodes with 12 GiB and no limit had six nodes killed in 40 minutes (11.2).
* **The read path** (laptop, one gateway, the object store a directory): 240 streams for 24 h in 12 chunks each take 1,107
  queries a second at 16 in flight and 980 at 64 (p99 179 ms) with the gateway at 6.4 to 6.8 cores; Loki's engine and
  frontend add about 2 ms to a query that reads nothing. Chunks are opened 50 at a time, so with a 25 ms GET a query of 2,500
  chunks takes at least 1.3 s. A differential test against a real Loki (`queryload diff`) compares 134 queries (11.5).

Not measured: queries with the object store's latency in the path, a rebuild of a node of hundreds of GB, `ListPending` at
256 shards, the size of the StagingService's index at scale, a flush age of 1 h on an object store of its own, and a failure of a node
at 1 GB/s with the connect timeout shortened. Every number in the model of this section is an estimate.

## 9. What the design needs from Monstera, and AZ awareness

S3 inside a region costs nothing across AZs, which is why bulk data goes through it.

| Path | Crosses an AZ? | Size |
|------|----------------|------|
| Distributor to the object store, replica to the object store | no | bulk |
| Distributor to the StagingService leader, to the IdService | about 2/3 | small |
| Raft replication | yes | small |
| Querier to an Ingester replica (recent reads) | **no, if the Querier has a zone** (9.1): a replica in it answers; a random replica otherwise | large |
| Querier to the Indexer leader | about 2/3 | small to medium |
| Querier to the object store | no | bulk |

| # | What | Why | State in Monstera |
|---|------|-----|-------------------|
| 9.1 | **Zones.** A node zone; replicas of a shard in distinct zones, validated and respected by the planner; a client zone preference for follower reads; leader balancing across zones. | AZ awareness is a stated goal. | **Partly.** The node label (`zone` metadata, set with `monstera config` and `monstera cluster set-node-zone`) and the client preference (`ClientConfig.Zone`, with a fall back to the other replicas) are there. The planner and the config validation do not look at zones, so two replicas of a shard can share one (Cowboy checks it in its own cluster builder), and nothing spreads the leaders. |
| 9.2 | **Leader workers and replica workers.** A worker with a role-change signal after a leader-ready barrier and the term, a post-apply wake-up with the applied index, a framework-managed local directory deleted with the replica, a split hook. | No polling and no readiness heuristic; the framework's job. | **Mostly.** Shard workers run on the leader of each shard, with a barrier, the term, gated proposals, a typed env, supervision, restart and abandonment of stuck instances, metrics and a per-node switch, and on every replica, read-only, once the replica has caught up (3.1). Missing: a wake-up when the log advances (the workers poll), a directory kept for a worker, a hook at a split (a worker stops while the shard splits and starts on each child). |
| 9.3 | **Linearizable read option** (`VerifyLeader` before a leader read). | Closes the deposed-leader window of the Indexer's leader-only reads (7.1). | Missing. |
| 9.4 | **Configurable Raft timing**: election and heartbeat timeouts, the leader lease, the log level. | A 2 s election stalls every push that depends on that group, and a leader that is stalled for the lease steps down. | **Done** as node settings (`RaftHeartbeatTimeout`, `RaftElectionTimeout`, `RaftLeaderLeaseTimeout`, `RaftLogLevel`); Cowboy runs the lease at 2 s (11.3). |
| 9.5 | **TLS and mTLS.** | Multi-tenant log data over insecure gRPC is not shippable. | Missing: the transport uses insecure credentials. |
| 9.6 | **Minimum-applied-index follower reads.** | Lets Queriers read the Indexer from the same zone. | Missing: a replica reports its applied index, but a read cannot ask for one. |
| 9.7 | **Per-shard load stats and a rebalance planner.** | At hundreds of shards, manual split and move do not scale. | Missing. |
| 9.8 | **Restart of a persisted core.** The core's applied index is kept with its state, and a replica that restarts replays the Raft log only after it. | A restarted node's cores must not apply twice what they already hold: an update that is not idempotent, like `AdoptSlices`, which numbers a new slice each time, would make the replica diverge. | **Done.** A core is told the Raft log index of each update (`Update(index, ...)`) and reports the last one it holds (`AppliedIndex()`), and commits the index in the same transaction as the update's rows (`honey.AppliedStore`, the only way to open a write transaction). The replica skips replayed entries at or below it (`monstera_raft_replayed_updates_skipped_total`). A persisted core syncs its store before a snapshot is written and after one is restored. Cowboy's four cores do it. Tried: a restart, and a SIGKILL under load; not tried: a replay from a snapshot, and a power loss. |
| 9.9 | **Per-client dial options** (a connect timeout and backoff on the connections of `NewDataPlaneClient`). | A call to a node that is down waits for gRPC's connect attempt, 20 s by default, before the client moves on to another replica. | Missing; `cowboy.ClientConfig` shortens the rest (11.3). |
| 9.10 | **Iterator prefix** (`Txn.EachRange` sets the Badger iterator's `Prefix` to the common prefix of its bounds). | A scan of a table with few live rows otherwise reads on into the next table and over its tombstones. | **Done.** |

Not needed: batching in the framework (message design handles it), cross-shard transactions (the flush saga is enough).
Open: whether the missing parts go upstream or into a fork (Q13).

## 10. Implementation status

The prototype is a single-process, end-to-end slice with real Monstera cores. It is structured like Grackle, the reference Monstera
application: cores on `honey` tables over Badger, protobuf core types with vtproto and genmarshal, hand-written `ShardKey()` and
validators, cobra commands (`run single-node`, `run node`, `run gateway`), an in-process multi-node cluster for tests
(`pkg/cowboy/cluster.go`), and a live shard layout read from the Monstera client on every use (`topology.Layout`). See
[ARCHITECTURE.md](ARCHITECTURE.md) for the packages.

**Built and tested** (unit and property tests for every core; end-to-end scenarios in both nonclustered mode and a three-node
in-process Raft cluster, under the race detector; a differential test of the read path against a real Loki):

* The four Monstera applications (IdService, StagingService, Ingester, Indexer) with snapshot and bounds-filtered restore, and
  the skipping of replayed log entries (9.8). The IdService is sharded by tenant partition (5.3); the StagingService by the
  hash of an object's route (5.4).
* The Distributor with the ID cache, one registration per cut, touches and backpressure; the Loki push (JSON, and protobuf with
  snappy) with structured metadata and the tenant in `X-Scope-OrgID`.
* The Ingester worker in its two parts (5.5): the replica part over a local store of segments that hold many streams
  (`pkg/localstore`) and the leader part, with independent per-stream flushing that writes classic Loki chunks, the marks, the
  core's `QueryRecent` read method, StagingGC and IdServiceGC.
* The read path (5.8): Loki's query frontend, querier and store in the gateway over the Indexer's chunk references, the bucket
  and the Ingesters; `query_range`, `query`, labels, label values, series, index stats and shards.
* Dynamic stream sharding in the Ingester, with IDs from the IdService (5.9); off by default.
* An S3 client (`objstore.S3`, tested against SeaweedFS and a real bucket), a filesystem store and an in-memory store; Docker
  compose and Kubernetes tooling with load generators (`tools/dev`), and the cost model `cowboy-model`.

**Not built:** the collectors as shard workers (they run in the gateway); sorted local blocks and a local label index (5.5);
the DataObject format; `B > 1` Indexer buckets; tenant spread and the classifier; per-tenant limits as replicated rows and the
creation-rate cap (a tenant's limit is configuration, 6); retention and `DropWindow`; OTLP push; the endpoints volume, patterns,
tail and `format_query`; recent-read statistics for the query frontend (11.5); the purge of the rows of stream shards that
went quiet; placement of replicas and leaders by zone (9.1); shard split and merge of any application under load; changing the
key bucket bits on a running system (the format and the marks allow it).

**Prototype simplifications:** the final format is the classic chunk; every tenant spans the whole keyspace (`keyBits = 32`);
late data is accepted at any age; two IdService shards and two StagingService shards by default.

## 11. Known limits

What is true of the design and the prototype today, grouped by where it bites. Each is current, none is resolved history.

### 11.1 The write path and the services

* **Stream entries in staging objects.** A buffer of 128 MiB holds about 0.9M lines, and the lines of one stream are spread over
  all Distributors, so an object has about one entry per line unless a stream does more than about 200 lines/s. A one-line entry
  costs about 29 B, so an object is up to 59% larger than one with the same lines in few streams. Options in Q18.
* **Slice GETs** grow with shards x replicas x flush rate, and the flush rate is fixed by the ack-latency bound: a 250 ms buffer
  makes the reference cell 2.7 times the GETs of a 1 s buffer. The levers are in section 8, node-coalesced fetch first.
* **Object count.** With classic chunks there is at least one object per stream per flush: 72M a day in profile A, 450M to 650M in C,
  with a reference in the Indexer for each. DataObjects are the target (Q4).
* **Window-boundary burst at the Indexer.** The first flush of each unit registers all its streams, up to about 15 GB of labels in
  profile C. `AddStreams` is batched to 512 KiB; per-tenant window offsets are Q3.
* **Visibility lag** is two intervals at most (the poll and the replica's sync, 100 ms each by default) plus the range GET and the
  label lookups. Polling costs `Ingester shards / interval` `ListPending` per second on every StagingService shard: 128
  shards at 100 ms are about 1,300/s on each, as leader reads. `ListPending` reads the marks row of every pending row it
  examines, and the record of an object, with its bucket index (7 to 14 KB at 1,024 buckets), for each object a shard has something
  to adopt of.
* **StagingService state.** The bucket index of an object (14 to 28 KB at 4,096 buckets) is dropped once every needed key is
  adopted, so a row is tens of bytes until the object is flushed, at most `FlushMaxAge`: 4.3 million objects at 100 objects/s
  and 12 h, under 1 GB, divided among the shards. Marks are about 25,600/s at 100 objects/s and 128 shards. A `ReportSlices` that
  adopts costs 1.4 to 1.6 ms of apply (85% of it `marksTable.removePending` scanning over tombstones), and an object takes 64
  such calls: 11 to 14 ms of core for its life, on each replica. A head that needs no scan, or the adopt marks of many shards in
  one call, would cut it; not built.
* **A shard that does not report keeps its objects.** Nothing is deleted early and nothing else is held back; if a shard falls
  behind the bucket lifecycle limit, data is lost. Alert on the age of the oldest registered object.
* **A dropped object is forgotten**, so a `RegisterObjects` retry that arrives after `DropObjects` would register a staging
  object that is already deleted. A Distributor retries within seconds and a drop takes minutes at the earliest.
* **Slice marks are untested at size**: a `ReportSlices` of thousands of marks over thousands of objects, with fragmented
  `flushed` span lists, has not been run against Badger's transaction limit. A worker sends at most 4,000 marks per request.
* **The IdService stores two days of streams**: at least 150M to 250M rows at 50M active streams. Sharding divides the rows and
  every lookup (54 to 90 GB of rows per replica on one shard is 1.7 to 2.8 GB on 32), and a snapshot that crosses AZs is that
  size. Not measured at that size (Q7, Q20). A demoted stream that returns at a full tenant is rejected: the stored row is
  identity, not an entitlement.
* **Creation rate.** A shard commits one update at a time (about 30 ms) and a commit carries about 9 creations, so 8 shards
  create 2,000 streams a second: a cell of 2M streams filled from empty takes 17 minutes on 8, and pushes with unknown streams
  wait behind the creations. A Distributor that starts with an empty cache reports every stream it sees once (Q23). The levers
  are more shards, a ramp of the traffic to a new Distributor, and a seeding pass at a rate (`tools/dev/loadgen`); a group commit
  of the creations of many pushes is not built.
* **A limit counts every stream seen in the last 2 h**, and the pods of a cell are replaced all the time: a tenant has about
  twice its streams active, and a limit of 1.5 times its streams refuses its pushes from the first hour on, with a 429 that looks
  like backpressure. The load test's limits are 3 times the streams of the big tenants. How a limit should count the streams
  whose pod is gone is open (Q8). A new limit can change the partition count, which is a new cluster.
* **Distributor cache memory.** A cache keyed by label string holds about 350 B per active stream (17 GB at 50M streams). Keyed
  by a 64-bit hash with the ID stored only for displaced streams it would be about 13 B per stream; not built.
* A touch of an inactive stream reactivates it even if the reported `last_seen` is old; the next `EvictStreams` demotes it again.
  `GetStreams` answers an empty string for both an unknown and an out-of-range stream. A `ResolveStreams` batch is one Badger
  transaction, so the Distributor chunks by label bytes (512 KiB) as well as by count.
* The Distributor's staging encode is zstd's fastest level, one pass over the lines of each stream (5.2), at about 2 core-ms for
  each MB more than snappy took.

### 11.2 The Ingester

* **Recent reads are eventually consistent.** A replica answers with whatever it has downloaded, without checking that it holds
  every slice its core lists (Q21).
* **Merging two Ingester shards is not designed** (Q16).
* **The cost of the store is that of a segment, not of a stream.** A slice adds one record to each stream in it, in memory, and a
  seal writes them all in one segment every few seconds (5.5), so the writes of a volume do not grow with the number of streams
  (about 3 segments a second for a cluster of 72,000 streams at 72 MB/s). The cost is a merge of the segments of each level, on the
  leader of the shard (a read and a write for each level: 1.5 times the stored bytes at 90 s of flush age, 2 to 3 times at an hour),
  and memory for the records of the last seal. Every replica writes every record it holds, so the volume of a node is its limit:
  at 250 MB/s a node took 136 to 147 MB/s of segments at 1.5 GB/s of cluster pushes with the volume 100% busy. Followers merging the
  lowest level (`FollowerMergeLevels`) make the volume write a third as much again; the default is none.
* **A replica's own record of what it flushed is only in memory, and need not be durable.** The core holds the progress of every
  stream, and a restarted replica reads it and cuts the same runs from the slices the core still lists; what it did not record,
  it flushes again to the same chunk keys at the price of reading the lines and a `HEAD` per chunk. A restarted replica downloads
  everything the core still lists again, because the store is cleared at start.
* **Runs end together** (Q22). A run ends `FlushMaxAge` after its stream's first line, so the streams seen at the start of a window
  end their runs together at the window's end, and again `FlushMaxAge` after it. A shard has a burst of chunk writes and
  registrations then, which the worker drains at its own pace.
* **The oldest unfinalized line holds back every newer slice.** `FinalizeThrough` takes one number, so a slice that is fully
  flushed waits for an older slice that is not. The wait is bounded by `FlushMaxAge`.
* **One slice that cannot be downloaded stops its shard.** A replica downloads the slices in order and stops at the first
  that fails, so a slice whose object is gone (a lost volume of a test object store, a deletion by hand) is neither read nor
  skipped: the leader finalizes nothing, the lag grows a second a second, the staging objects pile up, and every shard whose range
  meets the object is stopped. A real S3 keeps its objects. A policy for an object that is missing is Q24.
* **Failures leave things behind.** A failed download can leave records of a slice that does not count yet (a record a stream has
  already got is not appended again); a failed seal leaves its records in memory for the next one; a failed flush leaves its chunks,
  whose keys are content-derived and shared, so the flush cannot delete them: orphans are left to the bucket's lifecycle rule.
* **The flush parameters are not replicated.** `ChunkTargetBytes` and `FlushMaxAge` are configuration of each worker, and replicas
  with different values cut different runs and write overlapping chunks. Nothing is lost (the query merge removes the overlap),
  but it costs storage and reads. Roll values out together; a later step puts them in the core.
* **A wrong progress is a loss.** `AdvanceStreams` moves a stream's row forward and every replica then skips the records up to it,
  so a row that is ahead of what was flushed hides lines from every flush. The core checks only that it is not beyond the last
  slice adopted; only the flushing worker writes it, after the Indexer holds the chunks. A check that the Indexer knows a chunk
  reaching `through` is possible and not built.
* **The size of a run** is the sum of the costs of its records, not the size of its chunk: a record is compressed on its own and
  a chunk compresses blocks of 256 KiB, so for records of a few lines the sum is more than the chunk (a thin stream never reaches
  the target and is cut by age), and for the records of a thick stream within a few percent of it. Chunks are cut about as large
  as the target, within a third for lines of a log (`TestTheCostOfARecordIsNearTheSizeOfItsChunk`).
* **The chunks are bigger than any the reference cell has** (2.5 MiB against a cut at 1.5 MiB), so a selective query reads more
  bytes per matched chunk and a chunk cache holds fewer (Q25).
* **Two leaders for a moment.** A leader's worker is stopped when its replica stops leading, but not at once, so for a moment
  the old worker and the new one both run, and a stuck call of the old one can hold the stop up. Every update of the leader part is
  idempotent or conditional and the proposals of the old leader are refused once its term is over; the worker gives up waiting for
  its loops after a few seconds.
* **CPU at the stream count of a prod cell** is 2.4 times that at 480,000 streams (the nodes' 2.7): a gateway's cache of 2M streams
  is 3.3 GiB, a node spends a fifth in collections and 13% in `slicesTable.FinalizedPrefix`, which scans the unfinalized slices
  from the start of the table, and the flush builds a chunk for each stream every flush age. Not done: a smaller cache entry,
  `FinalizedPrefix` kept in the core, a longer flush age for thin streams.
* **Memory grows with the age of what a node holds.** At a flush age of 1 h, 78 nodes of 12 GiB without a `GOMEMLIMIT` were killed
  for memory; 150 nodes of 24 GiB with `GOMEMLIMIT` 18 GiB were not. A node that restarts takes in what it lacks at the speed of
  its volume (an hour of a node's data is 425 GB: 30 minutes at 250 MB/s), and its shards stall meanwhile. Faster volumes (local
  NVMe), a rebuild from the object store instead of the peers, and a bound of a node's memory by the number of shards it leads are
  the levers; none is built.

### 11.3 Raft and Monstera

* **Leader stability.** At 1.8 GB/s on 24 nodes the leaders of the Ingester shards changed 12 times a minute with Raft's lease at
  500 ms, and a new leader flushed late. The changes were changes of nodes, not of shards: a node whose process stalled for the
  lease lost every shard it led. With the lease at 2 s, 78 nodes had one change in 37 minutes up to 4.7 GB/s while stalls of 0.5 s
  and more went on. What stalls the process is not known (candidates: page faults of an mmapped Badger file the cgroup threw out,
  writeback throttling); the nodes report cgroup pressure, device counters, collection pauses and a stall canary
  (`pkg/nodehealth`, `tools/dev/k8s/pace-report.py`). A stall over 2 s would still move leaders. A new leader's flush is made to
  catch up quickly (`FlushConcurrency` 8, batches of 1,000 runs, so that a batch is registered and its progress recorded well within a
  leader's term).
* **The Raft log shares the node's volume with the segments.** The kernel writes the segments out in bursts, and the log's fsync waits
  behind them: in a test with the disk held to 250 MB/s an append averaged 22 ms and took 1.27 s at p99 with segments written, and
  0.65 ms alone. Monstera has one log store for the node, so the fix is a volume of its own for the log
  (`tools/dev/k8s-overlays/raft-volume`), which took a registration from 0.4 to 0.7 s to 10 to 70 ms. A raft-wal log store does not cure
  sharing a volume. Segments written with a sync every few MiB would give 15 times fewer stalls; not done.
* **A call to a node that is down** waits for gRPC's connect attempt (20 s by default) before the client tries another replica
  (9.9).
* **Monstera takes an error of a core for a bug**, so a core must never return one for a state it can reach (7.3).
* A scan over deleted rows costs time in proportion to them for as long as Badger keeps the tombstones: `EachRange` is fixed in
  Monstera (9.10), and the pending index of the StagingService has per-block heads (5.4). A metric of the rows a poll walks
  would show another range polled that way.
* **Monstera is young**: one reference application, no TLS (9.5), and Loki's dataobj APIs move fast. Loki is isolated behind
  our interfaces.

### 11.4 The object store

* **S3 limits the rate of requests, not of bytes, and chunks are small objects.** A thin stream never reaches `ChunkTargetBytes`:
  in the load calibrated to a prod cell, 90% of the streams carry 24% of the bytes, 10 to 18 KB compressed per 10 minutes, and end
  their runs by age. The number of chunks a second is the streams over the flush age: 5M streams over 600 s are 8,300 a second at
  full rate, over 2 h 700. S3 serves 3,500 PUTs and 5,500 GETs a second to a prefix as it has split its partitions, which takes
  minutes to hours of high traffic, and answers 503 `SlowDown` until then. The slice reads (4,700 range GETs a second at 1.4 GB/s,
  13,000 at 5 GB/s) are refused as much as the chunk puts, and in a bucket that others use their requests slow down too.
  Measured on a bucket that Loki used: the push rate at which it pushed back was about 1.4 GB/s at a flush age of 10 minutes, and at
  1 h with 5M streams the first wave of ended runs asked for 8,500 PUTs a second and got 1,500 to 2,700 for 50 minutes while the flush
  fell behind a second a second. The flush fails a batch at the first refusal and tries again at its next tick, and the nodes keep
  no count of calls and refusals.
* **Levers, none built:** a longer `FlushMaxAge` (2 h makes 12 times fewer chunks than 10 minutes, but the bursts come every
  `FlushMaxAge`, and it needs volumes that hold 2 h: about 66 TB at 5 GB/s); a flush that keeps the rest of a batch going
  when a PUT is refused and counts the refusals; a wave spread over the hour (Q22); and one object for the chunks of a flush run
  of a shard, a pack with an index, which cuts the PUTs by the number of chunks in it and changes the chunk reference (Q25).
  A run on a shared bucket stays under 1.4 GB/s and watches the other users' requests from its first minute
  (`tools/dev/k8s/README.md`, "The bucket of a Loki cell").
* **A staging object waits for its thinnest stream**: an object holds lines of many streams and is kept until every shard that
  holds data of it has flushed all of them, so object lifetime is bounded by `FlushMaxAge`.

### 11.5 The read path

* **The gateway is the ceiling.** Loki's frontend, querier and store run in the gateway (5.8). On the laptop, one gateway took
  about 1,100 queries a second on a small data set at 6.4 to 6.8 cores. Behind it, the Indexer's leader, one node for a tenant's
  window, does a seek and a get for every matched stream, twice per query (the statistics, then the references), and the recent
  read decodes every record and tests every stream it holds.
* **`SelectChunks`** scans the chunk range of each matched stream separately, so a broad selector over a narrow time range touches
  every matched stream, and it evaluates the matchers again for every page; at 20,000 streams of one chunk the leader of the
  unit's shard was at 124% of a core at 40 queries a second of an app of 2,500 streams, 85% of it in the two lookups. One iterator
  across the unit's chunk range, and a statistics read that sends no references, would avoid it; a per-unit stream-ID index would
  keep a shard from looking up the streams of the others. Not measured at millions of streams.
* **A `SelectChunks` page** ends after the stream that crosses the limit, so a stream with very many chunks in one window can
  overflow the gRPC message cap (16 MiB). It needs a cap on chunks per stream per window, or paging inside a stream.
* **Statistics.** What Loki's frontend asks before it shards a query counts the chunks and not the lines still in the Ingesters, and
  the bytes of a chunk are estimated at four times its object, so a query over mostly recent data is split by time but not
  sharded. The labels, series and statistics endpoints do not show a stream until its first chunk is registered.
* **A recent read costs what the replica holds, not the range.** `Store.Read` decodes every record of each matching stream and
  then keeps the lines in the range, and the matchers are evaluated over the labels of every stream of the tenant that has data
  (the sorted blocks and the label index of 5.5 are not built). With 26 h of 240 streams held, a query for the app for 5 minutes
  takes 5 ms where 2 h held take 1 ms, and with 20,000 streams held a query for one stream costs 5.8 core-ms. The replica that
  answers is the one in the Querier's zone, so one gateway puts all of it on one node. A recent read returns the lines of every
  matching stream, however few the pipeline keeps: the line filters are not sent with the read.
* A query reads the chunks of a stream in the order of time, `max_chunk_batch_size` of them at a time, so a query that has its limit
  stops reading, but the chunks of many streams that overlap in time are opened together: with 20,000 streams of one chunk a
  limit of 5,000 opens all 20,000 chunks that overlap.
* **S3 latency is not in any read measurement.** Chunks are opened 50 at a time, so a query of 2,500 chunks takes at least 1.3 s at
  a 25 ms GET.
* **Loki's batch iterator has a data race of its own.** While one batch of chunks is read, the next is fetched, and the fetch writes
  a `LazyChunk` whose `From` and `Through` the reader of the first batch looks at (`storage/batch.go` and `lazy_chunk.go` in Loki; the
  values are the same, so no result changes). The race detector reports it when a query opens more chunks than
  `max_chunk_batch_size` (50). The in-process tests set the batch size so large that a query is one batch.
* Registering a chunk that the unit already has (same stream, `from` and checksum) keeps the stored `through`, `entries` and
  `size`; a mismatch is not reported.

### 11.6 Elsewhere

* **Hot shards or hot tenants** are met by a wide tenant spread, dynamic stream sharding (5.9) and, for placement, a rebalance
  planner in Monstera (9.7).
* **Leader-only Indexer reads** concentrate load and cross AZs, and nothing spreads the leaders over the zones (9.1).
  Indexer follower catch-up and snapshots of multi-GB cores also cross AZs.
* **Eviction before flush** would strand an evicted stream's pairs: labels outlive data (7.1), and the invariant is checked at
  startup.
* **Something on the write or read path may still grow with the stream count** and become the next collapse point; the cardinality
  budget (8.1) is the guard, and cardinality gets a load test of its own.
* **Not measured:** poll and adoption latency, the real size of the StagingService index, the cost of `ListPending` at 256 shards,
  and every number of section 8 except 8.2.

## 12. Open questions

* **Q1. Units.** Is "5Gb/s" gigabytes or gigabits per second, and is it bytes of log content before compression (what Loki's
  received-bytes metric reports)? The sizing assumes uncompressed gigabytes. If it is gigabits, divide the throughput rows by 8.
  Measured on 2026-12-05 (`loki_distributor_bytes_received_total` of the prod cells over one day): the largest cell averages 1.9
  GB/s and peaks at 2.7 GB/s (5-minute rate), so 5 GB/s is about twice its peak, and 5 Gb/s (0.6 GB/s) is a third of its average.
* **Q2. Tenant size distribution.** In a mixed cell, what share of bytes do the top 10 tenants carry, and what is the median
  tenant's rate? Drives the spread classes (4.5) and the small-tenant tail (11.1). Placeholder: most tenants well under 1 MB/s.
* **Q3. Spread schedule and window offsets.** Where does the per-tenant schedule live and how do Distributors and Queriers agree
  on it? Default: a small Monstera app with one unit per tenant, written by the classifier and cached by readers. Also:
  per-tenant window offsets to flatten the boundary burst (11.1)? Default: no, fixed 12 h UTC.
* **Q4. Moving to DataObjects.** What triggers it (the chunk PUT cost, the Indexer's chunk references, or the Querier's chunk
  fan-out, section 8), and in what order: the format first, or the Loki `logql` engine over chunks first?
* **Q5. What collapses today at high cardinality?** Ingester memory or WAL, index size, selector and series queries, limits?
  That decides which rows of the cardinality budget to attack first. The Indexer's per-unit stream counter measures the true
  distinct-streams-per-window churn factor (assumed 3 to 5 times the active streams, section 8) once it runs: export it as a
  metric and revisit the Indexer sizing.
* **Q6. Line and label size.** The sizing assumes about 150 B per line and 300 B of labels per stream. Real numbers from a few
  cells pin down the stream entries of 11.1 and the staging format.
* **Q7. What counts as degradation.** To loosen limits by measurement we need thresholds: push latency p99, query latency,
  registration latency, failover time. Default: today's SLOs for the largest cell.
* **Q8. Capacity and creation-rate policy.** Is the cell sized so the sum of promises fits under its capacity, or overcommitted on
  purpose and monitored? Is the creation-rate cap of about 5 times the replacement rate (about 3.5 new streams/s for a 5k tenant,
  burst 500) acceptable, or is there a plan value? How should a limit count the streams whose pod is gone (11.1)?
* **Q9. Dynamic sharding thresholds.** The defaults are 1 min buckets, the average of 5 for going up, 60 in a row for going down,
  64 shards at the most; the rate of a shard (`--stream-shard-rate`) has no default (0, off): Loki's is 1.5 MiB/s, and what a shard
  of a query should read depends on how fast a querier reads chunks (11.5). Measure, and set one.
* **Q10. Late data.** Keep Loki's 7-day `reject_old_samples_max_age`? Default: yes (the prototype accepts any age).
* **Q11. API surface.** Which Loki APIs and which compatibility targets (Grafana data source, `logcli`, `loki-canary`)? The
  prototype serves push, `query`, `query_range`, labels, label values, series, index stats and shards; volume, patterns, tail,
  `format_query` and OTLP are not served. Default: the first list plus OTLP.
* **Q12. Object store.** AWS S3 Standard only, or any S3-compatible store? S3 Express One Zone is single-AZ and does not fit the
  regional bulk path (9). StagingGC deletes in batches where the store has a multi-object delete (`objstore.BatchDeleter`), and
  one object per request, in parallel, where it has not.
* **Q13. Upstreaming.** Do the Monstera changes go upstream (the maintainers say breaking changes are fine) or into a fork?
  Default: upstream, starting with the parts of 9.1 and 9.2 that are still missing.
* **Q14. Indexer label source.** The flush worker takes labels from the IdService and supplies them to the Indexer. The
  alternative is a pull model, where an Indexer leader worker reads labels from the IdService for IDs it sees in objects; it
  avoids labels travelling through the Ingester, but a query must treat objects with unresolved IDs conservatively.
* **Q15. DataObject tenancy.** One tenant per object with spread (assumed, 5.7), or multi-tenant objects, which remove the
  small-tenant fragmentation without spread but make retention and deletes hard.
* **Q16. Merging Ingester shards.** Each half numbers its slices on its own, from the same number, so the numbers of two halves
  that both went on collide. A restore that merges such halves is refused, and so is one where two slices share a path; halves that
  adopted nothing new, or the same slices, merge. A real merge needs a design: renumbering slices (and with them the runs cut from
  them and the owed marks) instead of last-wins.
* **Q17. Pending-index granularity.** 64 blocks (the top 6 bits of the key) is a guess. With more Ingester shards than blocks,
  siblings share the rows of a block and one that is behind makes the others read them again. Measure, then choose between more
  blocks (more rows per object) and a queue for each shard.
* **Q18. Stream entries per staging object.** An object has about one entry per line (11.1). Options, none built. (a) A cheaper
  entry: the first timestamp relative to a base per frame, and the ID as a delta of its key inside the bucket plus its upper 32
  bits, which should bring about 29 B to about 20 B (arithmetic). (b) Stream affinity: route each stream's lines to one
  Distributor, or to one per AZ, so a stream with `lines/s x flush time` above 1 forms one entry per buffer instead of one per line
  (a stream of 17 lines/s: 11 lines per entry instead of 1). It does nothing for the tail of streams with under one line per
  buffer, and it needs a routing tier with an extra hop of bulk data, which costs about $11k per day if it crosses AZs at 10 GB/s.
  (c) Longer buffers or fewer, larger Distributors: little effect on the tail, and more push latency. Default: (a) only, after
  measuring with real lines (Q6).
* **Q19. An Indexer rebuild source.** Chunks carry no labels, so the Indexer cannot be rebuilt from the object store alone: the
  labels live in the Indexer and in the IdService. A checkpoint object per shard in the object store, naming its chunks and their
  labels, would be a source. Default: none in the prototype. The flush progress needs no such object (5.5).
* **Q20. IdService partitions.** The design is in 5.3 and 6. What is not settled: (a) the partition target (100k active streams)
  and the slack (1%) are chosen, not measured: measure the latency and apply time of a shard at its load (Q7), and the deviation of
  the busiest partition of a real large tenant. (b) A tenant's limit, and so its partition count, must be the same in the cores,
  the Distributors and the workers. Configuration in the prototype, with the refusal of a mismatch (5.3); replicated rows set by the
  classifier (Q3) later, and they must reach all three before a partition count changes. (c) The number of IdService shards is
  fixed when the cluster is made, like the Ingester's, until Monstera splits shards (9.7); a split moves the rows of a key range and
  divides no partition. Default: (a) as set, (b) configuration, (c) fixed.
* **Q21. Recent-read freshness across replicas.** Replicas answer with what they have, so two reads can differ, and a replica
  that just started answers with less. Options: a replica says it is behind when it has not downloaded every slice its core lists,
  and the Querier asks again, usually reaching another replica; or the Querier asks two replicas and merges. Default: neither in the
  prototype (eventually consistent, 2.3).
* **Q22. Spreading the ends of runs.** A run ends `FlushMaxAge` after its stream's first line after the window boundary, so most
  streams end together at the boundary and again at each `FlushMaxAge` after it, blurred only by the gaps between their lines
  (5.5, 11.2). The model puts the first burst after a boundary at about a third of the burst of the boundary itself (13,000 and
  34,000 object-store PUTs a second, against 760 on average, at the reference cell with 2 h). Options, none built. (a) Delay the
  write of each closed run by a number taken from the stream ID (the chunk does not change, the slices are released that much
  later). (b) Count a stream's age from a point other than its first line after the boundary, for example a number taken from its
  ID; the run's end is still a function of the records. (c) Leave it to the worker's drain rate. Default: (c).
* **Q23. Touch fan-in.** Every Distributor reports every stream it sees, so the IdService updates `Distributors x active
  streams / granularity` rows a second, whatever the number of streams that each Distributor sees only now and then. Half an hour
  is as far as the granularity goes (5.1); at 30 min the model has 24,000 a second at profile A, 88,000 at B and 670,000 at C.
  Options, none built: a stage between the Distributors and the IdService that merges the reports of one granularity, so the
  IdService hears of a stream once per granularity and not once per Distributor. Sharding the IdService (5.3) divides the rows
  between shards and does not reduce them. Measured at the start of a gateway: with 2M streams and 12 gateways the first minutes
  were reports of every stream each gateway cached, and the IdService fell behind (11.1); a ramp of the traffic let it keep up.
  Default: none in the prototype.
* **Q24. A missing slice object.** A staging object that is gone (NotFound, as against a failure that passes) stops every shard
  whose range meets it (11.2). Options: count it lost after a number of tries, report the slice as lost, finalize it without its
  lines and say so in a metric. A real bucket keeps its objects, so this is for mistakes and for test stores. Default: none; a
  load test aborts when the lag shows it (`PACE_ABORT`).
* **Q25. Chunk size and object count.** `ChunkTargetBytes` is 2.5 MiB (Loki cuts at 1.5 MiB). What does a query read at 1.5 and
  at 2.5 MiB on real data (11.2)? And, if a short flush age is wanted for thin streams, is a pack of the chunks of one flush run
  of a shard (one object with an index of its chunks, which changes the chunk reference) the way out of the request rate of 11.4,
  or is a longer `FlushMaxAge` enough?
* **Q26. The read path at scale.** The Indexer's statistics read without references, a per-unit stream-ID index, statistics of
  the recent data for the frontend, the pipeline's line filters sent to the Ingester with the read, a time range on the local
  blocks and a label index in the local store, Queriers in every zone so that the recent reads spread over the nodes, and a load test
  with the object store's latency in the path (11.5): which come first, once the read path is measured at millions of streams?
