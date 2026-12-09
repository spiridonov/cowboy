# Cowboy Development Guide

## Architecture

See [ARCHITECTURE.md](./ARCHITECTURE.md) for a map of the codebase: the write and read paths, the package layout, the
core conventions (deterministic state machines, pointer-only Raft entries, fencing), the codegen pipeline and the
testing patterns. Read it before making structural changes. The design is in [DESIGN.md](./DESIGN.md): decisions, open questions, and
what the prototype does and does not do yet. It is the only design document. When a design decision changes, edit DESIGN.md
in place, describing the current design only: no history, and no proposals in side notes.

## Build & Test Commands

```bash
make build                    # build everything
make generate                 # generate protobufs, vtproto, genmarshal and Monstera stubs
go test -v --race ./...       # run all tests with Go directly
make format                   # format code (gofmt and goimports)
make lint                     # run go vet, staticcheck, govulncheck
```

## Code Style Guidelines

- Follow standard Go formatting (gofmt/goimports)
- Import order: standard lib, external packages (including `evrblk/*` repositories), then `spiridonov/cowboy` packages
- Error handling: Always check errors with `if err != nil { return ... }`
- Document all exported functions, types, and variables
- Use table-driven tests when appropriate
- Use `testify/require` for test assertions
- In tests use `EqualValues` when comparing integers instead of `Equal` with a typecast
- Cores are deterministic: no clocks (use `req.Now`), no randomness, no IO, no map iteration order in anything that
  reaches the state or a response. Domain errors go in `ApplicationError`, internal errors are returned as `error`. The one
  exception is the Ingester core's `QueryRecent` read, which changes nothing and answers from the replica-local store of
  the worker next to the core (DESIGN.md 5.5).
- The Ingester worker's flush is a function of replicated state: which runs close and what a chunk holds depend only on the
  slices, their `adopted_at`, the core's clock (`ListSlices.Clock`) and the per-stream progress the core holds, never on
  `time.Now()` or on what a replica happened to see when. A run starts at a stream's first unflushed record and ends `FlushMaxAge`
  later, at the end of its 12 h window, or when the chunk it makes is `ChunkTargetBytes` (compressed, measured by the local store
  from the lines). A timer may only schedule a look. See DESIGN.md 5.5 and 5.7.
- The Ingester worker has two parts (DESIGN.md 5.5), each a Monstera shard worker of the Ingester core (`ReplicaWorkers`). What every replica
  needs, the download into the local store and the recent reads, is `RunReplica`: it runs on every replica (`IngesterReplicaWorker`,
  `OnEveryReplica`), reads the replica's own core and must never write (Monstera refuses it). What is done once per shard, the poll, the
  tick, the flush, the reports and the GC, is `RunLeader` (`IngesterLeaderWorker`), which runs on the replica that leads the shard and
  stops when it stops leading. Everything `RunLeader` sends must be idempotent or conditional, and a loop must not wait for a call that
  ignores its context for more than the stop grace.
- Every update must be bounded: one update is one Badger transaction (about 104,000 entries or 10 MB), "Txn is too big to fit into one request" is
  an error of a core, and Monstera stops the node on it and every replica again on replay. Work that a request decides is capped by its validator
  (`corepb.Max*`, with the callers cutting their requests to it); work that the state decides (a purge, a deletion, an eviction, anything that loops over
  the rows it finds) is cut by the core at a bound and the response says how much it did, so that the worker asks again while a call did the most.
  A new update gets a test at its worst case on a store with cut limits (`pkg/internal/txnlimit`, see the `txnbound_test.go` of each core), and the bound
  goes in the tables of DESIGN.md 5 (see DESIGN.md 7.3).
- Core state lives in `honey` tables on Badger, under the replica prefix. Row types are protobuf messages in
  `pkg/corepb`; do not hand-write encoders.
- A core holds its store as a `honey.AppliedStore`. An update opens its one write transaction with `c.badgerStore.Update(req.Index)`
  and commits it once: the log index is written with the rows, and Monstera uses it (`AppliedIndex()`) to skip the log entries a
  restarted node replays into state that already has them. Never open a write transaction for an update on `Store()`, and never
  commit the effects of one update in two transactions. Add a new update to the list in the core's `applied_test.go`.

## Do not

- Do not edit generated files (`*.pb.go`, `*_vtproto.pb.go`, `marshal_gen.go`, and `api.go`, `adapters.go`, `stubs.go`,
  `validation.go` in `pkg/coreapis`). Change the `.proto` or `monstera.yaml` and run `make generate`.
- Do not commit unless asked. `.gitignore` is an allowlist: a new file type (a `*.sh`, a Dockerfile, a YAML file) needs
  an explicit `!` entry or git will not see it.
