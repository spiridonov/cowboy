# Debug Cluster

Runs a complete Cowboy cluster (Monstera nodes and, optionally, the HTTP gateway) in one process, for local debugging.

## Setup

```bash
./generate_config.sh          # writes cluster_config.json: 3 nodes; 1 IdService, 2 StagingService, 4 Ingester, 2 Indexer shards
go build -o debug-cluster .
```

## Usage

```bash
./debug-cluster --gateway-port 3100                  # gRPC between nodes
./debug-cluster --gateway-port 3100 --transport local  # in-memory transport
```

Flags: `--config`, `--data-dir`, `--prometheus-listen-addr`, `--cpu-profile`, `--transport`, `--gateway-port`,
`--ingester-shards`, `--indexer-shards` (these must match the cluster config), and `--bucket-bits` (the key bucket bits of the
staging objects the gateway's Distributor writes, 6 to 16, default 10). The StagingService shards are read from the cluster config,
so a different number is a different `--shards-count` in `generate_config.sh`.

The nodes, the Ingester workers next to their cores, and the gateway share the object store under `<data-dir>/objects`. Push and query as in the main README:

```bash
curl -s -H 'X-Scope-OrgID: demo' http://localhost:3100/loki/api/v1/push -d '{"streams":[{"stream":{"app":"web"},"values":[["'$(date +%s)000000000'","hello"]]}]}'
curl -s -G -H 'X-Scope-OrgID: demo' http://localhost:3100/loki/api/v1/query_range --data-urlencode 'query={app="web"}'
```
