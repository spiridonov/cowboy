# Cowboy

An experimental reimplementation of Grafana Loki on [Monstera](https://github.com/evrblk/monstera): Raft-replicated,
sharded application cores for the small, strongly consistent state (stream IDs, the index of staging objects, slice
pointers, the index of chunks), and an object store for the log bytes. A push is one object PUT and
one registration write. It is structured like
[Grackle](https://github.com/evrblk/grackle), the reference Monstera application.

This is a prototype built to learn from, not a product. The design, the decisions, the open questions and the status of the
prototype are in [DESIGN.md](DESIGN.md), and the code map is in [ARCHITECTURE.md](ARCHITECTURE.md).

## Run

```bash
make build
go run ./cmd/cowboy run single-node --data-dir ./data --http-listen-addr :3100 --flush-max-age 10s
```

```bash
curl -s -H 'X-Scope-OrgID: demo' http://localhost:3100/loki/api/v1/push \
  -d '{"streams":[{"stream":{"app":"web","env":"prod"},"values":[["'$(date +%s)000000000'","hello"]]}]}'
curl -s -G -H 'X-Scope-OrgID: demo' http://localhost:3100/loki/api/v1/query_range \
  --data-urlencode 'query={app="web"} |= "hello"'
```

A push is JSON, as above (gzip is fine), or in Loki's native format, protobuf in one block of snappy, which promtail, Alloy and the canary
send: any client that sets `Content-Type: application/x-protobuf` or `Content-Encoding: snappy` can push to it as it pushes to Loki. A push
with no `Content-Type` is read as JSON.

The query language is a stream selector plus `|=`, `!=`, `|~`, `!~` line filters.

The StagingService, the index of the staging objects, is sharded by the hash of the route in an object's path (the objects of one cut of a Distributor's buffer share it). Single-node mode runs two shards
by default, so that every run exercises the fan-out of the workers over them (`--staging-shards`, a power of two, one is valid).

The IdService, which gives streams their IDs and enforces the active-stream limit, is sharded by tenant partition (DESIGN.md D28, 5.3):
a tenant of up to `--partition-streams` active streams (100,000) is one partition, with an exact limit; a tenant with a larger limit of its own
(`--tenant-stream-limit tenant=limit`, the same on every process, with `--max-streams-per-tenant` for the others) has several, spread over the
shards. Single-node mode runs two shards by default (`--idservice-shards`, a power of two).
A staging object is laid out by key bucket, the top `--bucket-bits` bits of the shard key (default 10, from 6 to 16, on the
single-node command and the gateway). Each object records its own bits, so Distributors with different values can write side by
side; keep at least as many buckets as Ingester shards (`2^bits >= --ingester-shards`), or a shard reads whole frames (DESIGN.md D31).

Other modes: `run node` (a Monstera node with the cores and the Ingester workers next to them; it needs `--monstera-nodes` to
reach the cluster and an object store that the gateway shares: `--object-dir`, or an S3 bucket, `--object-s3-bucket` with `--object-s3-endpoint` and the credentials in the environment), `run gateway` (the HTTP API on a `monstera.Client`; it takes
`--bucket-bits`), [tools/dev/compose](tools/dev/compose) for a three-node cluster in Docker Compose, with a k6 load test, [tools/dev/k8s](tools/dev/k8s) for the same on Kubernetes, and [tools/dev/debug-cluster](tools/dev/debug-cluster) for several nodes in one process. A node and a gateway read
the StagingService layout from the cluster config (two shards in the debug cluster's `generate_config.sh`), not from a flag.

Zones: label the nodes in the cluster config (`monstera config init --node-zone`, `config add-node --zone`, or `monstera cluster
set-node-zone` on a running cluster) and give each gateway and node its own with `--zone`. A gateway or node with a zone sends the reads
that any replica can answer, the recent reads and the stream ID lookups, to the replicas in its zone first. Monstera does not place
replicas by zone, so put the replicas of a shard on nodes in different zones when you write the config (the in-process cluster of the
tests refuses a config that does not, `cowboy.CheckReplicaZones`). The debug cluster's nodes are in three zones.

## Model a cell

```bash
go run ./cmd/cowboy-model            # the reference cell (today's loki-prod-021, 2.2 GB/s)
go run ./cmd/cowboy-model B          # a profile: prod, fixed (prod without the calibration block), and A, B, C of DESIGN.md section 8
go run ./cmd/cowboy-model compare    # the headline numbers of every profile side by side
go run ./cmd/cowboy-model sweep flush fixed   # one thing changed at a time (sweep alone lists them), on a profile
```

A back-of-envelope model, not part of the system: give it the ingest rate, active streams, tenants and the number of Distributors,
Ingester shards and nodes, and it prints the object-store requests and objects, the Raft traffic per shard, the polls, and the disk
and memory at the peak, and says where a number is past a limit. There are no flags: edit the profiles in
[inputs.go](cmd/cowboy-model/inputs.go) and the constants in [constants.go](cmd/cowboy-model/constants.go), and run again.

## Develop

```bash
make generate    # protoc + vtproto, Monstera stubs, genmarshal
go test ./... -race
make format lint
```

See [AGENTS.md](AGENTS.md) for the conventions.
