# Cowboy on Kubernetes (a dev cluster)

The cluster of [../compose](../compose), on Kubernetes: three Monstera nodes (a StatefulSet, one pod per zone `zone-a` to `zone-c`, each
with a volume of its own), the HTTP gateway, an object store, a job that makes the cluster config and provisions the nodes, and a k6 load
test that runs in the cluster as a Job. Everything lives in one namespace (`cowboy`), and `./down.sh` removes all of it.

| File | What it is |
| --- | --- |
| `config.yaml` | the settings (ConfigMap `cowboy-settings`): shard counts, stream limits, flush times, the object store, the nodes |
| `s3.yaml` | the object store: SeaweedFS with its S3 API, one pod, on the disk of its node (see "The object store") |
| `nodes.yaml` | the three nodes: a headless service and the StatefulSet, 50 Gi volumes |
| `bootstrap.yaml` | a Job that makes the cluster config and provisions the nodes with it, once they listen |
| `gateway.yaml` | the gateway (Deployment and Service `gateway:3100`) |
| `kustomization.yaml` | puts them together, and names the image tag |
| `up.sh`, `down.sh` | create and delete the namespace, the secret and everything above |
| `load.sh` | runs the k6 load test of [../compose/load.js](../compose/load.js) as a Job and follows its log |
| `build-push.sh` | builds the images for amd64 and arm64 and pushes them to Docker Hub |

## What the cluster needs

Requests, as the manifests have them (they are what the scheduler reserves; change them, see "Settings"):

| | CPU | memory | disk |
| --- | --- | --- | --- |
| 3 nodes | 4 each | 4 Gi each (12 Gi limit) | 50 Gi volume each, of the default StorageClass |
| gateway | 2 | 2 Gi (8 Gi limit) | |
| s3 (SeaweedFS) | 1 | 1 Gi (8 Gi limit) | the node's disk (`emptyDir`) |
| k6 (per pod) | 4 | 2 Gi | |

So 19 CPUs and 17 Gi with a load pod, and 150 Gi of volumes. A node costs about 20 core-seconds per GB of lines pushed and the gateway 5
(protobuf) to 12 (JSON): at 100 MB/s the nodes use about 2 cores each and the gateway half a core; the generator is the most expensive
part (k6 takes 4 to 6 cores for 160 MB/s). On a smaller cluster lower the requests.

Rights: to create a namespace and what is in it (workloads, services, a secret, PVCs). If you cannot create namespaces, have one made with
the label `app.kubernetes.io/part-of=cowboy-dev` and `NAMESPACE=<it> ./up.sh`.

## Run

```bash
# 1. the images, once and after a change of the code (Docker with buildx; `docker login -u spiridonov1` first)
./build-push.sh                      # spiridonov1/cowboy and spiridonov1/cowboy-k6, :dev and :<git sha>, amd64 and arm64

# 2. kubectl pointing at the dev cluster (a context you chose: both scripts print which one they use)
kubectl config current-context
./up.sh                              # about a minute once the images are pulled; NAMESPACE=name for another namespace

# 3. push and query through the gateway
kubectl -n cowboy port-forward svc/gateway 3100:3100
curl -s -H 'X-Scope-OrgID: t1' -H 'Content-Type: application/json' \
  -d "{\"streams\":[{\"stream\":{\"app\":\"demo\"},\"values\":[[\"$(date +%s)000000000\",\"hello\"]]}]}" \
  localhost:3100/loki/api/v1/push
sleep 2
curl -s -G -H 'X-Scope-OrgID: t1' localhost:3100/loki/api/v1/query_range --data-urlencode 'query={app="demo"}'

# 4. load it, from inside the cluster, pushes only (the settings are those of ../compose/load.js)
VUS=800 RATE=1600 INSTANCES=64 DURATION=5m ./load.sh
PARALLELISM=4 VUS=800 RATE=1600 INSTANCES=64 DURATION=5m ./load.sh    # four k6 pods, each with those settings

# 5. take it away, with the volumes and the data
./down.sh                            # asks first; -y does not
```

What `up.sh` and `down.sh` do, in `kubectl`:

```bash
kubectl create namespace cowboy
kubectl label namespace cowboy app.kubernetes.io/part-of=cowboy-dev
kubectl -n cowboy create secret generic s3-credentials \
  --from-literal=AWS_ACCESS_KEY_ID=cowboy --from-literal=AWS_SECRET_ACCESS_KEY="$(openssl rand -hex 16)"
kubectl -n cowboy apply -k .
kubectl -n cowboy wait --for=condition=complete job/cowboy-bootstrap --timeout=15m
kubectl -n cowboy rollout status deployment/gateway

kubectl delete namespace cowboy            # everything, including the nodes' volumes
```

### Looking at it

```bash
kubectl -n cowboy get pods -o wide
kubectl -n cowboy logs cowboy-node-0 ; kubectl -n cowboy logs deploy/gateway
kubectl -n cowboy top pods                                    # with a metrics server

kubectl -n cowboy port-forward svc/gateway 3100:3100 2120:2112   # the API, and the gateway's Prometheus metrics at localhost:2120/metrics
kubectl -n cowboy port-forward pod/cowboy-node-0 2121:2112       # a node's (cowboy-node-1 and -2 the same, on other local ports)
```

`process_cpu_seconds_total` of those endpoints, before and after a run, divided by the GB the run pushed (`loki_client_uncompressed_bytes`
in the k6 summary), is the core-seconds per GB of the compose README.

## Settings

`config.yaml` is the one place: shard counts (read when the bootstrap job makes the cluster config, so a change needs `./down.sh` and
`./up.sh`), the stream limits, `FLUSH_MAX_AGE` and `LOCAL_RETAIN`, and the object store. Limits and flush times change with a restart of
the nodes **and** the gateway, all together (`kubectl -n cowboy rollout restart statefulset/cowboy-node deployment/gateway`; see the note
on restarts below, and prefer `./down.sh` and `./up.sh`).

Resources, replicas of the gateway, the StorageClass and the image tag are in the manifests (`resources:`, `replicas:`,
`storageClassName`, `kustomization.yaml`). To keep your changes out of them, make a kustomization with this directory as its base and
give it to `up.sh`:

```yaml
# mine/kustomization.yaml
resources: [../tools/dev/k8s]
patches:
  - target: {kind: StatefulSet, name: cowboy-node}
    patch: |-
      apiVersion: apps/v1
      kind: StatefulSet
      metadata: {name: cowboy-node}
      spec:
        template:
          spec:
            containers:
              - name: node
                resources: {requests: {cpu: "2", memory: 2Gi}}
```

`OVERLAY=mine ./up.sh`.

## The object store

The nodes and the gateway share an object store, and there is only one S3 client: `--object-s3-bucket` (`pkg/objstore/s3.go`, on
minio-go). `s3.yaml` runs SeaweedFS for it, one pod with its data on the disk of the node (`emptyDir`): it is not S3, its throughput is
what one pod and one disk give, and what it holds goes with the pod. That is enough to see Cowboy work and to find its first bottlenecks,
and then it is the first thing to take away: for a real store, delete `s3.yaml` from `kustomization.yaml` and set in `config.yaml`

```yaml
S3_ENDPOINT: ""            # empty is Amazon S3; another store: host:port, without a scheme
S3_BUCKET: "my-bucket"
S3_REGION: "eu-west-1"
S3_PREFIX: "cowboy-dev/"   # keys go under it, so a bucket can be shared
S3_INSECURE: "false"       # true is plain HTTP
S3_CREATE_BUCKET: "false"
```

and give the pods the keys of the bucket (or, on EKS, the role of their service account: with no keys in the secret the client takes the
role of the pod):

```bash
kubectl -n cowboy delete secret s3-credentials
kubectl -n cowboy create secret generic s3-credentials \
  --from-literal=AWS_ACCESS_KEY_ID=... --from-literal=AWS_SECRET_ACCESS_KEY=...
```

## Things to know

* **A node can be restarted, one at a time.** A pod that comes back (an eviction, an out-of-memory kill, a drained machine) replays its
  Raft log into cores that already hold most of it, and Monstera skips what they hold (DESIGN.md M8). On the Docker cluster a node
  restarted, and a node killed with SIGKILL while 200 pushes a second were going in, came back with no worker errors and every line
  pushed during the kill was read back exactly once; it has not been tried in Kubernetes yet. A node needs about half a minute to serve
  again, and with two of the three down every shard is without a quorum, so drain one machine at a time and do not run the nodes on spot
  instances, which can take several at once. There are no liveness probes: a probe that restarts a node that is only busy costs it that
  half minute. The gateway is stateless and can be restarted or scaled.
* The three nodes are in three *logical* zones, `zone-a` to `zone-c`, by the number of the pod; they are not the zones of the cloud, and
  the pods are spread over machines by a preferred anti-affinity only.
* The images are public, `spiridonov1/cowboy` and `spiridonov1/cowboy-k6`, with the tag `:dev` (pulled always). `build-push.sh` also
  tags `:<git sha>` (`-dirty` with uncommitted changes); to run one build and not whatever `:dev` is next, set `newTag` in
  `kustomization.yaml`.
* The generator runs in the cluster, so it does not go through a port-forward (which carries a few tens of MB/s). Reads are off in the
  load test (`READ_RATE=0`): a load test here is a test of ingestion.
* Data and messages are not secret, but the cluster has no authentication: the gateway trusts the `X-Scope-OrgID` header, as Loki does
  with auth enabled and a proxy in front. Do not expose the service outside the cluster.
