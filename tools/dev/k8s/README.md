# Cowboy on Kubernetes (a dev cluster)

The cluster of [../compose](../compose), on Kubernetes: twelve Monstera nodes (a StatefulSet, in the logical zones `zone-a` to `zone-c`, each
with a volume of its own, `./nodes.sh N` for another number), the HTTP gateway, an object store, a job that makes the cluster config and provisions the nodes, and a k6 load
test that runs in the cluster as a Job. Everything lives in one namespace (`cowboy`), and `./down.sh` removes all of it.

| File | What it is |
| --- | --- |
| `config.yaml` | the settings (ConfigMap `cowboy-settings`): shard counts, stream limits, flush times, the object store, the nodes |
| `s3.yaml` | the object store: SeaweedFS with its S3 API, one pod, on the disk of its node (see "The object store") |
| `nodes.yaml` | the nodes: a headless service and the StatefulSet, 50 Gi volumes of `faster-dont-retain` |
| `nodes.sh` | `./nodes.sh N` sets the number of nodes (3 or more): the list in `config.yaml` and the replicas in `nodes.yaml` |
| `bootstrap.yaml` | a Job that provisions the nodes with the cluster config, once they listen (`up.sh` makes the config, with [`cmd/cowboy-cluster-config`](../../cmd/cowboy-cluster-config), and keeps it in the ConfigMap `cowboy-cluster-config`) |
| `gateway.yaml` | the gateway (Deployment and Service `cowboy-gateway:3100`) |
| `kustomization.yaml` | puts them together, and names the image tag |
| `up.sh`, `down.sh` | create and delete the namespace, the secret and everything above (in a namespace that holds other things: add Cowboy's objects and delete those, see "In a namespace that holds other things") |
| `context.sh`, `namespace.sh` | sourced by the three scripts: the kubectl context they use (only `dev-us-east-0`), and the rules for the namespace (which objects are Cowboy's) |
| `load.sh` | runs the k6 load test of [../compose/load.js](../compose/load.js) as a Job and follows its log |
| `build-push.sh` | builds the images for amd64 and arm64 and pushes them to Docker Hub |
| `../k8s-overlays/` | kustomizations that build on this directory: `fast-s3` (an object store with volumes of its own) and `five-gbps` (24 nodes, 24 gateways, SeaweedFS in pieces: the size of the 5.9 GB/s run below) |

## What the cluster needs

Requests, as the manifests have them (they are what the scheduler reserves; change them, see "Settings"):

| | CPU | memory | disk |
| --- | --- | --- | --- |
| 12 nodes | 4 each | 4 Gi each (12 Gi limit) | 50 Gi volume each, of `faster-dont-retain` |
| 2 gateways | 2 each | 2 Gi each (8 Gi limit) | |
| s3 (SeaweedFS) | 1 | 1 Gi (8 Gi limit) | the node's disk (`emptyDir`); with `fast-s3`: 8 CPUs, 4 Gi (16 Gi limit), 4 volumes of 100 Gi |
| k6 (per pod) | 4 | 2 Gi | |

So 57 CPUs and 59 Gi with a load pod, and 600 Gi of volumes (`kubectl scale deployment/cowboy-gateway --replicas=8` and a k6 pod for each 77 MB/s are what the 12-node runs below used). A node costs about 20 core-seconds per GB of lines pushed and the gateway 5
(protobuf) to 12 (JSON): at 100 MB/s the nodes use about 2 cores each and the gateway half a core; the generator is the most expensive
part (a k6 pod takes 6.6 to 7 cores for its 77 MB/s, on machines that are shared: 90 core-ms for each MB, more than the cluster it loads). On a smaller cluster lower the requests.

### What 1 GB/s of pushes takes

Measured on 24 nodes and 24 gateways at 5.9 GB/s of lines (two runs of 75 k6 pods, 0 failed pushes, 0.47 to 0.49 s mean, p99 1.3 to 1.5 s; the table of results below),
and at 1.6 GB/s on the same cluster. CPU is what the pods used in a window of two minutes in the middle of a run, the machines at 80 to 100% (the nodes
burst to 12.3 cores each, two of them on a machine, which costs more for each MB than idle machines do: at 1.6 GB/s a node took 38 core-ms for each
MB, and at 5.9 it took 50). The lines of this load test are repetitive (the local store compresses them 36 times), 150 B long, in 2,688 streams, which a real log is not: the
section after the prices measures the same cluster with realistic traffic, and its numbers are the ones to use.

| for each 1 GB/s of lines | measured | to provision | what it is |
| --- | --- | --- | --- |
| CPU of the nodes | 50 cores (38 at 1.6 GB/s) | 80 | the Raft shards, the local store, the flush: each replica holds the lines (3 copies) |
| CPU of the gateways | 14 cores (10.5 at 1.6 GB/s) | 22 | push decoding (snappy and protobuf) 29%, the staging object (zstd) 24%, the garbage collector 27% |
| RAM | 8.4 GiB of nodes (2.1 GiB working set each, 3.7 peak) and 4 GiB of gateways (1.0 each, 1.4 peak) | 25 GiB | no chunks are held in memory: the lines are on the disk for `LOCAL_RETAIN` and the flush |
| pods | 4.1 nodes and 4.1 gateways | 8 | a node is 245 MB/s of pushes and 12 cores, a gateway 245 MB/s and 3.5 |
| volumes | 12 GiB used (3 GiB a node), 0.38 GB/s of writes | 4 volumes of 20 GiB, gp3 at 250 MB/s | writes are 0.38 of the push rate here (a node 93 MB/s) and 1.1 for real text in thin streams (below): 125 MB/s of gp3 is enough here and not for real logs |
| object store requests | 18 staging PUTs a second; slice GETs 585 x G^2 a second (G in GB/s: 585 at 1, 20,000 at 5.9) | | a gateway cuts every 250 ms whatever the load, and the GETs are cuts x shards x replicas (DESIGN.md 11.1): cuts and shards both grow with the rate, so the GETs grow with its square. Counted from the design with the run's cuts (105 a second) and 64 shards, not read from the store |
| object store bytes | 0.22 GB/s in (chunks 0.15, staging objects 0.065), 0.17 GB/s out | | the three replicas of a shard read the staging objects (3 x 0.065 = 0.2 of it is the nodes' 0.17 down); the gateway's zstd makes them 15 times smaller than the lines, the chunks (snappy) 7 times |
| the stand-in store | 6.6 cores | | SeaweedFS (S3 gateways 3.9, volume servers 2.1, filer 0.4 cores a GB/s): not Cowboy's, a real S3 is priced by request and by byte |

At AWS list prices (us-east-2, on demand, the machine's price over its vCPUs: c7i.8xlarge $1.428 an hour, $0.0446 a vCPU; c7g.8xlarge $1.1562, $0.0361; m7i.8xlarge
$1.6128, $0.0504) 100 vCPUs for each 1 GB/s are $4.46 an hour on c7i, $3.6 on c7g (a Graviton vCPU is a whole core, not a thread: not measured here), about $3.3k
a month or $1.26 for each TB pushed. RAM does not decide the machine: 25 GiB for 100 vCPUs is far under the 2 GiB a vCPU of c7i. The volumes are tens of dollars a month
(gp3 $0.08 a GiB-month). The object store is extra: staging PUTs ($5 a million) 18 a second for each GB/s are about $230 a month. The slice GETs ($0.40 a million) are $600 a month at 1 GB/s
and $15k at 5, and $21k at 5.9, about as much as the CPU at 5 GB/s: the lever DESIGN.md names, one range GET for the replicas of a node (8 here), would divide it by 8. The chunks and the
stored bytes are the same as with any other writer of chunks (DESIGN.md section 8: PUTs by stream count, $0.023 a GB-month stored). At 5 GB/s: about $16k a month of CPU, $1.2k of staging PUTs and $15k of slice GETs, $33k and
$6.6k for each GB/s.

### The realistic load

`LOAD=realistic` (`../loadgen`, `../compose/load-realistic.js`, overlay `../k8s-overlays/realistic`) pushes what the largest prod Loki cell receives, as far as a generator can say
(`../loadgen/README.md` has the model and where each number comes from): lines of nine kinds of services with a mean of 830 B, which compress 3.2 times with snappy; 3,702 tenants of
the cell's sizes (the biggest 20% of the bytes, the top 10 74%) with pushes of 55 KiB on average; streams thick and thin, whose pod is replaced every two hours; a seeding pass first,
at a rate, so that the cluster knows its streams. It costs the generator 0.6 cores a pod for 77 MB/s (15 cores for 26 pods), against the 7 cores a pod of the first test.
12 nodes, 12 gateways, volumes of 200 GiB at 250 MB/s and 4,000 IOPS, `FLUSH_MAX_AGE` 10 min, a ramp of 8 min, 26 pods offering 2 GB/s.

What each size of cell did (each run on a new cluster):

| streams | what it did |
| --- | --- |
| 2M, 8 IdService shards | the seeding pass created 2,000 streams a second and stalled at a third of the pool, with the nodes at 0.5 cores each: a shard commits one update at a time (about 30 ms), a commit carries about 9 creations. A resolve took 4.9 s, then the pushes timed out |
| 2M, 32 shards | the pass created 4,900 a second, the nodes idle. The load then failed: the volumes at 5,000 to 6,000 writes a second (the class has 4,000), 7 to 12 ms a write, 120% busy, shards losing their leaders, IdService updates 15 s, 130 pushes a second a gateway (a tenth of the target) |
| 1M | the same, at 0.3 GB/s |
| 300k | the same, at 0.3 to 0.5 GB/s (a ramp of the load over 8 minutes and 16 IdService shards changed nothing) |
| 120k | 1.42 GB/s in the best five minutes, 0.55 in the ten after them, 0.72 on average over 30 minutes, 3.6% of the pushes failed, mean push 1.9 s, p99 21 s. Volumes 87 to 98% busy |

In the best window of the 120k run (180 s, 1.42 GB/s of lines, 1.71M lines a second, 98% of the volume's writes):

| for each 1 GB/s of lines | measured | what it is |
| --- | --- | --- |
| CPU of the nodes | 91 cores (138 in the next window, at 0.55 GB/s: a node idles at 0.3 and the flush goes on) | 10.7 cores a node (the first test took 50 for each GB/s) |
| CPU of the gateways | 15 cores | 1.8 a gateway (14 for each GB/s in the first test) |
| resident memory | 18.6 GiB of nodes (2.2 each, peak 6.9) and 7.6 GiB of gateways (0.9 each) | the first test took 12.4 |
| pods | 8.5 nodes and 8.5 gateways | the volumes' limit, not the CPU's: the nodes' cores were 10.7 of 10 requested |
| volumes | 1.09 GB/s written, 36,000 writes and reads a second | the stored records are 0.29 of the plain lines (3.4 times, not the 36 of the first test), three copies of them, and the Raft and Badger logs; a volume of 4,000 IOPS and 250 MB/s is 12 of them at 98% for 1.4 GB/s |
| the stand-in store | 11 cores | not Cowboy's |

That is 106 cores and 26 GiB for each GB/s (153 in the next window), against 65 and 12 in the first test and 201 to 323 cores and 950 to 1,650 GiB in the five largest prod cells (DESIGN.md section 8), for the
same components: 1.9 to 3.0 times less CPU for each GB/s of the bytes the prod Distributors receive, 2.4 to 3.8 times for each GB/s of lines (a fifth of those bytes are structured metadata, which the prototype drops).
At m7i list prices, 106 cores used are $3.9k a month for each GB/s at full use, $5.6k with the next window's. It is not a pass: the cluster did not take what it was offered, and the cores are those of nodes whose volumes were the limit.

Found on the way (DESIGN.md 11.2 and 11.1, Q23):

* The volumes are the limit at real text. The IOPS of the class (4,000) were passed at every size of cell, from 0.3 to 1.4 GB/s; Raft's fsyncs wait behind the writes, and then shards lose their leaders. Which writes are the stream files
  and which are Raft and Badger was not separated. These 12 volumes took 1.4 GB/s at best; more needs volumes with the IOPS (io2, or an instance's NVMe), and the only classes of the cluster with more are `Retain`.
* The IdService created streams at about `shards x 33 commits a second x 9` (8 shards: 2,000 a second, measured; 32 took the 4,900 a second they were asked for, which is not their limit), with the CPU idle. Pace the seeding pass (`SEED_STREAMS`), and give a gateway that starts a ramp (`RAMP_SECONDS`): every stream a gateway caches is reported once.
* `Store.Compact` chose each file to compact with a scan of every candidate (`nextDue`), so a node with hundreds of thousands of streams spent 92% of its CPU there after its first flush. It looks at the candidates once now.
* Not tried: 24 nodes, which would put the same streams on twice the volumes; an io2 class; the stream count of the prod cell (1.2M for each GB/s, against 0.06M here).

Rights: to create a namespace and what is in it (workloads, services, a secret, PVCs). If you cannot create namespaces, either have one
made with the label `app.kubernetes.io/part-of=cowboy-dev` and run `NAMESPACE=<it> ./up.sh`, or use a namespace that is there already, as
below.

## Run

```bash
# 1. the images, once and after a change of the code (Docker with buildx; `docker login -u spiridonov1` first)
./build-push.sh                      # spiridonov1/cowboy and spiridonov1/cowboy-k6, :dev and :<git sha>, amd64 and arm64

# 2. the scripts work with the kubectl context dev-us-east-0 and no other (context.sh), whatever the current context is; they stop if
#    kubectl does not have it. The commands below that you type say --context dev-us-east-0 too.
./up.sh                              # about a minute once the images are pulled; NAMESPACE=name for another namespace

# 3. push and query through the gateway
kubectl --context dev-us-east-0 -n cowboy port-forward svc/cowboy-gateway 3100:3100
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
kubectl --context dev-us-east-0 create namespace cowboy
kubectl --context dev-us-east-0 label namespace cowboy app.kubernetes.io/part-of=cowboy-dev
kubectl --context dev-us-east-0 -n cowboy create secret generic cowboy-s3-credentials \
  --from-literal=AWS_ACCESS_KEY_ID=cowboy --from-literal=AWS_SECRET_ACCESS_KEY="$(openssl rand -hex 16)"   # and the label, as below
kubectl --context dev-us-east-0 -n cowboy apply -k .
kubectl --context dev-us-east-0 -n cowboy wait --for=condition=complete job/cowboy-bootstrap --timeout=15m
kubectl --context dev-us-east-0 -n cowboy rollout status deployment/cowboy-gateway

kubectl --context dev-us-east-0 delete namespace cowboy            # everything, including the nodes' volumes
```

### In a namespace that holds other things

`NAMESPACE=<it> SHARED_NAMESPACE=1 ./up.sh` (and the same for `down.sh` and `load.sh`) uses a namespace that was there before, a Loki cell
for one, and changes nothing that is in it:

* Every object Cowboy makes has the label `app.kubernetes.io/part-of=cowboy-dev` (`kustomization.yaml` puts it on the objects, their pod
  templates and the volume claims of the nodes; the scripts put it on the secret and on the k6 Job and ConfigMap), and every name begins
  with `cowboy-`, so no service of Cowboy adds environment variables like `GATEWAY_PORT` to the pods of the cell, and no selector of
  Cowboy matches a pod of the cell.
* `up.sh` first lists what it would apply and stops, having made nothing, if any of those objects (or the secret) exists in the namespace and
  is not Cowboy's. It never changes the namespace itself: no label, no annotation.
* `down.sh` deletes the objects that have the label, after it has listed them, and never the namespace. It stops if an object with the label
  is not named as Cowboy names its objects. Without `SHARED_NAMESPACE=1` the scripts refuse a namespace that has no label.
* The pods are scheduled next to the pods of the cell and share its machines: a load test uses CPU and network of the nodes the cell
  runs on.

### Looking at it

```bash
kubectl --context dev-us-east-0 -n cowboy get pods -o wide
kubectl --context dev-us-east-0 -n cowboy logs cowboy-node-0 ; kubectl --context dev-us-east-0 -n cowboy logs deploy/cowboy-gateway
kubectl --context dev-us-east-0 -n cowboy top pods                                    # with a metrics server

kubectl --context dev-us-east-0 -n cowboy port-forward svc/cowboy-gateway 3100:3100 2120:2112   # the API, and the gateway's Prometheus metrics at localhost:2120/metrics
kubectl --context dev-us-east-0 -n cowboy port-forward pod/cowboy-node-0 2121:2112       # a node's (cowboy-node-1 and -2 the same, on other local ports)
```

`process_cpu_seconds_total` of those endpoints, before and after a run, divided by the GB the run pushed (`loki_client_uncompressed_bytes`
in the k6 summary), is the core-seconds per GB of the compose README.

## Settings

`config.yaml` is the one place: the Distributor's cut (`DISTRIBUTOR_FLUSH_BYTES`, 128 MiB; `DISTRIBUTOR_FLUSH_INTERVAL`; `DISTRIBUTOR_OBJECTS_PER_FLUSH`, which the gateways read), shard counts (powers of two; `up.sh` makes the cluster config from them and from the list of nodes, so a
change of either needs `./down.sh` and `./up.sh`, and `up.sh` stops if it finds a config made for other settings), the stream limits, `FLUSH_MAX_AGE` and `LOCAL_RETAIN`, and the object store. Limits and flush times change with a restart of
the nodes **and** the gateway, all together (`kubectl --context dev-us-east-0 -n cowboy rollout restart statefulset/cowboy-node deployment/cowboy-gateway`; see the note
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
and then it is the first thing to take away (at about 650 MB/s of pushes it is the limit: "Things to know"; `OVERLAY=../k8s-overlays/fast-s3 ./up.sh` gives it four volumes of its own and takes it to 2.5 GB/s of pushes and more): for a real store, delete `s3.yaml` from `kustomization.yaml` and set in `config.yaml`

```yaml
S3_ENDPOINT: ""            # empty is Amazon S3; another store: host:port, without a scheme
S3_BUCKET: "my-bucket"
S3_REGION: "eu-west-1"
S3_PREFIX: "cowboy-dev/"   # keys go under it, so a bucket can be shared (Amazon S3 needs one: the client does not start without)
S3_INSECURE: "false"       # true is plain HTTP
S3_CREATE_BUCKET: "false"   # not on Amazon S3: the client refuses it there
```

and give the pods the keys of the bucket (or, on EKS, the role of their service account: with no keys in the secret the client takes the
role of the pod):

```bash
kubectl --context dev-us-east-0 -n cowboy delete secret cowboy-s3-credentials
kubectl --context dev-us-east-0 -n cowboy create secret generic cowboy-s3-credentials \
  --from-literal=AWS_ACCESS_KEY_ID=... --from-literal=AWS_SECRET_ACCESS_KEY=...
kubectl --context dev-us-east-0 -n cowboy label secret cowboy-s3-credentials app.kubernetes.io/part-of=cowboy-dev   # so that down.sh and up.sh know it is Cowboy's
```

## The bucket of a Loki cell

`OVERLAY=../k8s-overlays/five-gbps-loki-bucket` is `five-gbps-density` with the data bucket of the Loki cell that the namespace holds as its object store (`dev-us-east-0-loki-dev-002-data`, us-east-2), instead of the SeaweedFS: the keys of the run are under `cowboy/five-gbps/` and nothing else of the bucket is Cowboy's. It needs an image that has `cowboy objstore` (`./build-push.sh`).

```bash
SHARED_NAMESPACE=1 NAMESPACE=loki-dev-002 OVERLAY=../k8s-overlays/five-gbps-loki-bucket ./up.sh
...                                                         # the load, as for five-gbps-density
SHARED_NAMESPACE=1 NAMESPACE=loki-dev-002 ./down.sh         # shows what it will delete in the bucket too, asks, purges, then deletes the cluster
```

What keeps the run out of Loki's objects:

* **The client.** Every call of `objstore.S3` (put, get, range, size, delete, list) goes under the prefix, which has to end in `/` (the client adds it). A bucket on Amazon S3 is refused without a prefix, and is never made (`S3_CREATE_BUCKET`). Cowboy lists the bucket nowhere but in `cowboy objstore`: a delete is of a key a Distributor wrote and the StagingService registered (`staging/<gateway>-<time>-<n>/<j>.cpb`, `chunks/<tenant>/...`).
* **`up.sh`** runs `cowboy objstore check --expect-empty` first (`objstore.sh`, a pod of the nodes' service account): the role can write and read under the prefix, and there is nothing under it, so that a run does not start over the objects of another. A cluster that is up is checked without the second.
* **`down.sh`** runs `cowboy objstore purge` before it deletes anything: a dry run that says how many objects and bytes are under the prefix, and, after you say yes, the delete. If the purge fails nothing of the cluster is deleted, and `./down.sh` can be run again. `objstore.sh` takes only a prefix of the form `cowboy/NAME/`, and `purge` in the client refuses a bucket with no prefix at all.
* **The secret of the SeaweedFS** (`cowboy-s3-credentials`, which `up.sh` still makes) is taken out of the pods: its keys would be used before the role is. `kubectl kustomize ../k8s-overlays/five-gbps-loki-bucket | grep -c cowboy-s3-credentials` is 0.

What it does not do: **the pods run as the service account `loki`, so they hold Loki's role on the whole bucket**, and IAM does not stop a Cowboy process from reading or deleting anything in it. The prefix is kept by Cowboy's code and by the scripts, not by AWS. For IAM to keep it, make a role of its own for a service account `cowboy` that may read, write and delete `arn:aws:s3:::<bucket>/cowboy/*` and list the bucket for the prefix `cowboy/*`, and set `S3_SERVICE_ACCOUNT` and the `serviceAccountName` of the patches of the overlay to it.

**The one run on Loki's bucket (2026-12-08) slowed Loki down** (DESIGN.md section 8 and DESIGN.md 11.4): at 1.4 to 1.9 GB/s of pushes S3 answered the nodes with 503 `SlowDown`, the flush fell behind, and for 17 minutes the 99th percentile of Loki's own uploads, range reads, listings and deletes on the bucket was 10 to 40 times what it had been, with a few of its requests failing (0.1 to 0.2 a second of about 200). It was seen at minute 30, because the check of Loki's metrics was not on a timer. So: **start such a run below 1.4 GB/s, and check the cell's own requests to the bucket every two minutes from the first minute of the load, and stop the load at the first sign** (the cell's metrics, `dev-cortex` in Grafana ops, `namespace="loki-dev-002"`):

```promql
# operations that never fail at rest: any rate above 0 is a sign (`get` fails 47 times a second at rest, and is left out)
sum(rate(loki_objstore_bucket_operation_failures_total{namespace="loki-dev-002", operation!="get"}[2m]))
# at rest: upload 0.10 s, get_range 0.59 s, iter 0.10 s, delete 0.10 s; the run's slowdown was 2.0, 5.0, 4.0 and 1.0 s
histogram_quantile(0.99, sum by (le, operation) (rate(loki_objstore_bucket_operation_duration_seconds_bucket{namespace="loki-dev-002", operation=~"upload|get_range|iter|delete"}[2m])))
```

To stop at once: `kubectl scale deployment/cowboy-gateway --replicas=0` and `kubectl scale statefulset/cowboy-node --replicas=0` take every request of Cowboy's off the bucket (the cluster and its objects stay for `./down.sh`). The prefix of the run held 2.2 million chunk objects of 17 to 22 KB and 19,000 staging objects, and `down.sh` deleted them at `--max-per-second` 1000 (the default of `cowboy objstore purge`): about 40 minutes, with the dry run it shows first stopping at the count of 100,000 (a purge that is interrupted is run again: it lists what is left). The role of the cell's `loki` service account may not list unfinished multipart uploads (`s3:ListBucketMultipartUploads` is denied), so `purge` cannot abort the upload of a large put that was stopped, and says so in a warning: the bucket bills the parts until a lifecycle rule, or somebody who may, aborts it.

What to know: a bucket that other things use is not the SeaweedFS to be measured. S3 gives a prefix its request rate as it splits the partitions, so a run that starts at once with 13,000 range GETs a second can see 503 `SlowDown` (the run climbs in rungs for that); watch the error rate of Loki's own requests to the bucket during the run, and stop if it moves. The bucket's lifecycle rules and versioning are not Cowboy's to read: with versioning on, `purge` leaves the old versions to the bucket's rules. Data that goes to S3 from the nodes leaves the cluster by the route the cluster has to S3 (a gateway endpoint costs nothing; a NAT gateway is paid by the GB).


**The second run (2026-12-08, 1 h flush age on 150 nodes, DESIGN.md section 8 and DESIGN.md 11.4) showed where the slowdown comes from**: nothing was seen of the run for the first hour, with 13,000 slice range GETs a second and 17 staging PUTs a second of 100 to 300 MB, and the Loki cell slowed (listing p99 4 to 5 s, range read 2 to 4.5 s, upload 2 to 3 s, failures 0.1 to 0.56 a second) from the minute the first chunks were PUT (the ends of 5M runs, which S3 refused at 1,500 to 2,700 a second) until the nodes were scaled to 0, after which it was at its baseline in 3 minutes. Reading its metrics: **take a range query of one-minute steps and ignore its last point** (a scrape that is not yet complete made a p99 of 17.8 s and 120 s out of a few slow requests, and the next evaluation of the same minute said 0.25 s), and look for two or more minutes of it; the failure rate is the better sign than a p99 of a few requests. To stop at once, scale the nodes and the gateways to 0, as above: the load's own pods only stop the pushes, the wave of chunk PUTs goes on without them.

**Taking the objects out takes time**: the second pass of the purge of that run deleted 7.69 million objects and 10.0 TB in 1 h 23 min (the first pass, with the older build, had done about 200,000): the chunks, of 640 KB on average (an hour of a stream's lines, not the 17 to 22 KB of the 10 minutes), and the staging objects of the 90 minutes of slices that were not finalized. `Purge` lists the prefix 1,000 keys a request and deletes them in requests of 1,000 with `PurgeWorkers` (4) in flight; the listing is the limit (1,100 keys a second at first, 1,500 to 1,600 later, whatever `PURGE_RATE`, 100 to 5000 keys a second for `objstore.sh` and so for `down.sh`, says). It changed nothing in the Loki cell's metrics at 440 to 1,600 deletes a second. `down.sh` keeps the cluster's volumes (63 TB of gp3, about $6 an hour) until the purge is done: a run with a flush age of 1 h should be stopped as soon as the wave has shown what it can. **Unfinished multipart uploads** (a gateway replaced or scaled to 0 while it was writing a 100 to 300 MB staging object leaves one) cannot be listed with Loki's role (`s3:ListBucketMultipartUploads` is denied, the purge says so): a lifecycle rule on `cowboy/` that aborts incomplete uploads after a day, or somebody who may list them, takes them out.
## A flush age of 1 h or 2 h

The ladders above ran with `FLUSH_MAX_AGE` 10m, which makes 6 to 12 times the chunk objects of 1 h or of the design's default of 2 h (5M streams over 600 s are 8,300 chunks a second on average, over 3,600 s 1,400, over 7,200 s 700: DESIGN.md 11.4). `OVERLAY=../k8s-overlays/five-gbps-realistic` (the SeaweedFS of the earlier runs) or `five-gbps-realistic-loki-bucket` (Loki's bucket, with the warning that goes with it) give the nodes 600 Gi of data volume each (`components/realistic-flush`: 33 TB of segments in 1 h at 5 GB/s, 425 GB a node; 66 TB for 2 h, then 1000 Gi) and, for the SeaweedFS, volume servers of 2 x 800 Gi and 16 GiB. The rest is as for the ladder, with `FLUSH_MAX_AGE "1h"` in `config.yaml` and:

* **Nothing is flushed for the first hour**: a stream's first run ends 1 h after its first line, so the flush can be judged only after that (`RUNGS="0.36:15m,0.6:15m,1:90m"` takes 2 h 16 min with the seeding and the ramp; the rungs below the last show the push path and the object store, not the flush). `pace-report.py` and `PACE_ABORT` take their limit from the flush age (1.5 x 1 h), so a flush that never starts is not stopped by them for 1 h 30 min: watch the object store's errors and the backlog of unfinalized slices.
* **The chunk writes come in bursts**: the ends of the runs come together (DESIGN.md Q22), at the seeding's end here, and the flush drains them at its own speed (2,000 to 3,000 chunks a second in the run on Loki's bucket, so 5M streams take about 33 minutes of each hour): a longer flush age makes the bursts rarer, not smaller.
* **The slice reads do not shrink**: a cut every second is 4,700 range GETs a second at rung 1 and 13,000 at 5 GB/s whatever the flush age (DESIGN.md 11.1), which is more than S3 gives a prefix at first.
* **Cost** (for 2.4 hours): 47 Ti of gp3 is about $5 an hour, the volume servers' 26 Ti about $3, and the machines about $65.
* **What the one run at 1 h did** (2026-12-08, DESIGN.md section 8 and DESIGN.md 11.2): the first wave of age-cut runs, 5.15M chunks in 11 minutes at up to 17,000 a second, was taken by the flush and the SeaweedFS (filer 11 cores); the nodes at 12 GiB were not: their memory grew 0.07 GiB a minute on average, six were OOM-killed from 19:49 on, and a node that restarted needed half an hour to rebuild at its volume's 250 MB/s, with the 5 shards it shared with two others stalled. `components/realistic-flush` now gives the nodes 24 GiB and a `GOMEMLIMIT` of 18 GiB, which has not been tried; the volume's speed needs NVMe (below).
* **What the run at 1 h on 150 nodes did** (2026-12-08, DESIGN.md section 8, DESIGN.md 11.4 and 11.2; `OVERLAY=../k8s-overlays/five-gbps-wide-loki-bucket`, Loki's bucket, which that cell's owners had said could slow down): `./nodes.sh 150` and `INGESTER_SHARDS "256"`, `STAGING_SHARDS "128"`, `INDEXER_SHARDS "64"`, `IDSERVICE_SHARDS "128"`, `FLUSH_MAX_AGE "1h"`, `LOCAL_RETAIN "1m"`, `DISTRIBUTOR_FLUSH_INTERVAL "2s"` and `DISTRIBUTOR_FLUSH_BYTES "536870912"` (the slice reads are gateways x Ingester shards x 3 / interval GETs a second: 13,000 with 34 gateways, 256 shards and 2 s, 26,000 with 1 s), `RAFT_LEADER_LEASE_TIMEOUT "2s"`, and then `LOAD=realistic PARALLELISM=85 K6_CPU=4 VUS=3500 MBPS=48 TOTAL_STREAMS=5000000 SEED_STREAMS=100 SEED_SECONDS=640 RAMP_SECONDS=300 RUNGS="0.36:15m,0.6:15m,1:110m" PACE_ABORT=1 SAMPLE=6 GATEWAY_SAMPLE=10 ./failover.sh` (`SAMPLE=6`: 150 `kubectl exec` loops are a lot for the API server, and 3.8 GB of samples became 11 GB; 3,500 VUs, because the push takes 3.5 s with a 2 s cut and 2,000 ran out at rung 3). It took 1.8, 3.0 and 4.1 to 4.2 GB/s, no node was OOM-killed or restarted, no leader changed in 1 h 55 min, and the first wave of age-cut runs met the object store's limit and not the nodes': S3 refused the chunk PUTs and the flush wrote 1,500 to 2,700 a second for 50 minutes, the Loki cell's calls slowed from the first of them (and not before, with 13,000 slice GETs a second for an hour), and `PACE_ABORT` stopped the load at 23:34. The Loki cell was back at its baseline 3 minutes after the nodes were scaled to 0. The pace lines of `failover.sh` end when the load is stopped: `cum.py`-like sums of `cowboy_ingester_runs_flushed_total` over the nodes' sample files say how far a wave is; the drain that `failover.sh` waits for takes the age and more (the second runs of the streams end an hour after the first's), so stop it (`kill` the script, then `REPORT=1 LABEL=... ./failover.sh`) when the wave is what is measured.
* **Stop it by hand** when the pace line cannot say it: `touch .bench/LABEL/aborted` and `kubectl delete job cowboy-k6-load` is what `PACE_ABORT` does (`failover.sh` then drains and reports). A replica that is recovering reports an old slice age, and the line takes the largest over the replicas of a shard, so it can say `BEHIND` for a shard that its leader flushes: compare the replicas of a shard (`.bench/LABEL/metrics-cowboy-node-N.log`, `cowboy_ingester_oldest_slice_age_seconds` and `cowboy_ingester_leading`).

## Local NVMe

What the cluster has (read in 2026-12, with the rights of this user): the NodePool `loki-ssd-caches` on the EC2NodeClass `nvme-startup`, which mounts the first local NVMe disk at `/mnt/disks/ssd0`. It allows `i4i.xlarge` only, in us-east-2a, with the taint `type=local-ssd:NoSchedule`, and Loki's `bloom-gateway` and `memcached-extstore` use it (hostPath, 0 replicas at the time). **This user cannot create NodePools or EC2NodeClasses** (`kubectl auth can-i create nodepools.karpenter.sh` is no), so a pool for Cowboy is something the owners of the cluster make. A Cowboy node requests 6 vCPU, so an `i4i.xlarge` (4 vCPU) does not take one; the sizes that fit are `i4i.4xlarge` (16 vCPU, 128 GiB, one 3.75 TB disk: 2 nodes with 1.9 TB each, 39 machines, about $53 an hour for 78 nodes) and `i4i.8xlarge` (32 vCPU, 256 GiB: 4 nodes with 937 GB each, which holds the 850 GB of a 2 h run, 20 machines, about $55 an hour; the node class mounts one of its two disks). The data and Raft volumes would be hostPath directories of that disk (`subPathExpr` of the pod's name, with an init container that makes them the node's user's), which the namespace allows, and they do not outlive the machine: a replica that loses its disk catches up from the object store (DESIGN.md 5.5), as it does after a lost EBS volume.

**The run at 1 h made the case for it**: a node that restarted rebuilt at 220 to 245 MB/s, the 250 MB/s of its gp3 (228 GB in 17 minutes, of about 425 GB), and the shards it shared with two other nodes stalled for as long; a local disk does a gigabyte a second or more, which makes that half an hour a few minutes, and the leader of the shards is not slowed to 12 ms a read by the rebuilds of its replicas.

What it buys, by the numbers of the runs: the Raft device of a node did 15 to 26 MB/s at 1.9 ms a write on gp3, which a local disk does in about 0.1 ms, but a registration took 9 to 12 ms with the core's apply at 0.3 ms, so the fsync is less than a fifth of a commit; the bigger change is that the data volume stops being the limit of a node (gp3 at 250 MB/s against 118 MB/s of segment writes a node at 5 GB/s, 40 to 60 MB/s of it read back) and that the I/O pressure that went with the leader changes cannot come back.

## What a change of leader costs: `failover.sh`

`./failover.sh` is `../compose/failover.sh` in the cluster: Cowboy must be up with the `FLUSH_MAX_AGE` and `LOCAL_RETAIN` of `config.yaml` that it is to be measured
with, and the script starts the load (`load.sh`, with the environment it is given), samples the metrics of every node pod every 2 s, waits until the replicas hold a full
window, deletes the pod that leads the most Ingester shards (with no grace, or `MODE=stop` for the 30 s; `MODE=none` is a steady measurement with no kill), watches 5 minutes, waits for every shard to flush what the load left, and prints
the report that `../compose/failover-report.py` makes, which also says what the processes used in the two minutes before the kill (or in the measured window) for each GB/s the gateways received. The pod it deletes must have Cowboy's label, or it stops. In a shared namespace:

```bash
LOAD=realistic PARALLELISM=2 MBPS=75 TOTAL_STREAMS=60000 SHARED_NAMESPACE=1 NAMESPACE=loki-dev-002 ./failover.sh
```

For 2 GB/s of the realistic load, `../k8s-overlays/two-gbps` (on `realistic`: 12 S3 gateways of 16 GiB and 8 volume servers, nodes asking 6 cores, gateways 2) with 24 nodes, `INGESTER_SHARDS` 64, `STAGING_SHARDS` 16,
`INDEXER_SHARDS` 8, `IDSERVICE_SHARDS` 16, `FLUSH_MAX_AGE` 3m, `LOCAL_RETAIN` 1m, and `PARALLELISM=26 VUS=2000 K6_CPU=7 MBPS=77 TOTAL_STREAMS=480000 SEED_STREAMS=115`: the 26 load pods take 182 cores and 46 GB. The object store
is the first thing to fail (the S3 gateways are killed for their memory), the nodes' volumes the second (gp3 at 250 MB/s: 24 nodes take 2.2 GB/s and no more, and then a failure sets off a storm of leader changes), so offer 60 to 70% of what
the steady measurement (`MODE=none`) took if the run is to include a kill. `down.sh` asks before it deletes and needs `-y` when it does not run in a terminal.

For the stream count of a prod cell, `../k8s-overlays/prod-density` (on `two-gbps`: 18 gateways of 16 GiB with GOGC 200, volume servers of 200 GiB each) with 24 nodes, `INGESTER_SHARDS` 64, `STAGING_SHARDS` 16, `INDEXER_SHARDS` 8, `IDSERVICE_SHARDS` 32,
`FLUSH_MAX_AGE` 10m, `LOCAL_RETAIN` 1m, and `TENANT_STREAM_LIMITS` from `cd ../loadgen && go run ./cmd/tenantlimits -streams 2000000 -factor 3`. **The limits need the factor 3 for a run of more than an hour**: the load replaces the pod of each stream about every 2 h
under new labels, a stream counts against its tenant's limit for 2 h after its last push, and a tenant that is limited at 1.5 times its streams (the default of the tool) is refused with 429 from about the 50th minute after the seeding. The partitions of a tenant follow its limit,
so a new limit is a new cluster. Then `LOAD=realistic PARALLELISM=26 K6_CPU=4 VUS=1500 MBPS=56 TOTAL_STREAMS=2000000 SEED_STREAMS=190 SEED_SECONDS=600 RAMP_SECONDS=300 DURATION=1860s MODE=none OBSERVE=600 ./failover.sh`: the seeding takes 10 minutes
(2M streams at 190 streams a second a pod), and the first flush of the population comes 10 minutes after it ends. It took 1.47 GB/s of the 1.8 offered (DESIGN.md section 8). `failover.sh` does not sample the disks: during a run, `kubectl exec` into a node and read
`/sys/fs/cgroup/io.pressure`, `/sys/fs/cgroup/cpu.stat` and `/proc/diskstats` (the volume's device is the one `df /data` names).

`../k8s-overlays/raft-volume` is that cluster with the Raft log of each node on a volume of its own (a second claim, `raft-cowboy-node-N`, 20 Gi of the same class, mounted at `/data/raft`: Monstera has one log store for the node, at `<data-dir>/raft`, so the volume is the node's, not each replica's). Everything else is the same, so are the
settings above. The log's fsyncs no longer wait behind the segments' writes: the registration of a staging object took 10 to 70 ms and not 0.4 to 0.7 s, and the cluster took the 1.8 GB/s offered (DESIGN.md 11.3, section 8). `down.sh` deletes the second claim with the first. The samplers read `/proc/diskstats`
for the device of each: `df /data/raft` names the log's.

**A run is judged on the pace of the flush, not only on the rate the gateways took.** A cluster takes pushes at a rate its flush cannot keep up with for many minutes (the 1.8 GB/s of `.bench/pd-raft` was accepted with 15 of 64 shards 15 minutes behind after half an hour, and 55 after three quarters),
and a run that stops at the first sign says all it can. `failover.sh` prints a line a minute from the first flush wave on (`pace-report.py --live`): how many shards have a lag (the age of the oldest slice not finalized) over 1.5 times the flush age, and how many leaders changed in the last 3 minutes.
`PACE_ABORT=1` stops the load after 3 minutes of lag, and goes on to the drain and the report. At the end `pace-report.py` (also run by itself on a run's directory: `python3 -I pace-report.py ../../../.bench/<label>`) prints, for the last 10 minutes of the load, a verdict
(**THE FLUSH KEEPS PACE** only if no shard's lag was over the limit, the backlog of unfinalized slices did not grow by more than 15%, and the flush was busy no more than 60% of the time at the 90th percentile and 80% on the busiest shard, so that it has room to catch up), and
what moved the leaders: the changes by node and replica set, how many came together on one node, the length of the terms, and, from the node health metrics (`cowboy_node_*`: the pressure, memory events, disk and network counters of the node and a canary that counts the times the process did not run, `pkg/nodehealth`),
what the node that lost a leadership saw just before. The samples are `SAMPLE` seconds apart plus the 1 to 2 s that a `kubectl exec` takes: the counters are what makes that enough.

Look at `kubectl get events` for `Evicted` afterwards (the report says what it found in `evictions.txt`): an eviction in the middle of the run is a second kill.

**The 5 GB/s ladder** (`../k8s-overlays/five-gbps-density`, which `up.sh` and the comment of the overlay describe: `./nodes.sh 78`, 128/32/16/64 shards, 34 gateways of 24 GiB, 28 S3 gateways and 16 volume servers of 2 x 400 Gi, `DISTRIBUTOR_FLUSH_INTERVAL` 1s so that the object store takes 13,000 range GETs a second and not 52,000, `tenantlimits -streams 5000000 -factor 3`):
`LOAD=realistic PARALLELISM=85 K6_CPU=4 VUS=2000 MBPS=48 TOTAL_STREAMS=5000000 SEED_STREAMS=100 SEED_SECONDS=640 RAMP_SECONDS=300 RUNGS="0.36:25m,0.6:15m,1:20m" PACE_ABORT=1 SAMPLE=3 GATEWAY_SAMPLE=10 ./failover.sh`.
`RUNGS` (load-realistic.js) holds fractions of the rate for given times; the run takes about 80 minutes, `pace-report.py` gives a verdict for each rung and the highest rung at which the flush kept pace. Bringing up 160 pods takes 10 to 15 minutes if Karpenter has to make machines. The run of 2026-12-08 (`LABEL=five-gbps-2`, the object store's volume servers on persistent claims, `RAFT_LEADER_LEASE_TIMEOUT=2s`): the flush kept pace at 1.82 and 3.02 GB/s with 1 change of leader in 37 minutes; at 4.1 to 4.75 GB/s (rung 3) it did not (busy 61 to 97%, 2 to 4% of the pushes refused), with the test's object store as the likely limit (DESIGN.md section 8). The gateways' cut metrics (`cowboy_distributor_*`) are in `metrics-gateway-*.log`; `kubectl top` of the object store's pods is not sampled: take it by hand during the top rung.

**Raft settings** (config.yaml, `RAFT_STORE`, `RAFT_COMMIT_TIMEOUT`, `RAFT_HEARTBEAT_TIMEOUT`, `RAFT_ELECTION_TIMEOUT`, `RAFT_LEADER_LEASE_TIMEOUT`; the flags of `cowboy run node`; Monstera's docs/raft-tuning.md): the log store is `badger-per-node` unless `RAFT_STORE` says `raft-wal` or `badger-per-replica`,
and a store cannot change over a node's data (`down.sh`, `up.sh`). The commit timeout of Monstera is 250 ms; the lease of a leader 500 ms, up to the heartbeat timeout (2 s), which is what a stall of a node's process must stay under to move no leader (at 2 s the 78-node ladder had 1 change of leader in 37 minutes, against 28 in 23 with 500 ms). `raft-wal` does not take the log's fsyncs out of the segments' queue on a shared volume
(DESIGN.md 11.3): for that the log needs a volume of its own (`../k8s-overlays/raft-volume`).

## Things to know

* **The object store's volumes die with their pods, unless they are persistent.** In `../k8s-overlays/five-gbps-density` the volume servers (`cowboy-s3-volume`) are a StatefulSet with claims of their own (`d1-cowboy-s3-volume-N`, `d2-...`; `down.sh` deletes them), and a pod that is killed comes back to its volumes. In the other overlays the claims of `cowboy-s3-volume` are ephemeral: a volume server that is killed (from outside the test: the 5 GB/s run lost one at 20:57:54 with no reason in the events) takes its volumes, and the staging objects that were in them, and the shards that need those objects stop for good (DESIGN.md 11.2): start again with `./down.sh` and `./up.sh`. `PACE_ABORT=1` ends the run three minutes after it.
* **A machine of the shared cluster can be broken for volumes.** Karpenter made one whose `ebs-csi-node` could not reach the API server (CrashLoopBackOff): the pods that landed there stayed `Init`, the claims of the pods it was nominated for stayed Pending with a `selected-node` that never worked, and `up.sh` timed out on the bootstrap Job at 15 minutes. We cannot cordon a machine here (no rights on nodes). What worked: a Deployment with `nodeName` set to that machine, labelled as Cowboy's and named `cowboy-*`, which requests the CPU and memory the machine has left (read them from `kubectl describe node`; a request over what is free is refused by the kubelet with `OutOfmemory`, and the Deployment makes pods again for ever, so check it), then deleting the pods that were stuck and their Pending claims, then `./up.sh` again.

* **Replicas are spread evenly over the nodes.** Each shard has three replicas, and `cmd/cowboy-cluster-config` puts them round and round
  the nodes (the `monstera config add-application` command chooses at random: with six nodes one draw gave a node 11 of the 16 Ingester
  shards and another 5, which is a node writing twice the lines of the other). With six nodes each holds 13 of the 78 replicas, 8 of the
  Ingester's 16 shards, so it stores about half the lines; the zones of its three replicas are the three of the cluster when the nodes are
  a multiple of three.
* **The cluster's autoscaler evicts pods.** On `dev-us-east-0` Karpenter consolidates machines it finds underutilized, and evicts the pods on
  them (`Evicted pod: Underutilized`). It killed the pods of two nodes in the last two minutes of the first six-node load run (they were
  recreated at 17:07:16 and 17:07:45, a run lasts 5 minutes; a node needs about a minute and a half to come back, the volume is attached
  again first) and a third one 20 minutes later. That run took 195 MB/s of the 308 MB/s asked, 38% of the iterations were dropped,
  0.85% of the pushes failed, the nodes were at 10 to 2 cores right after it, and two nodes had written 10 and 5 GB against 35 GB for the
  others: with two of six nodes down for a part of it, none of that says what limits six nodes.
  `kustomization.yaml` annotates every pod `karpenter.sh/do-not-disrupt` (so does `load.sh` for the k6 pods), which keeps the autoscaler
  from taking the machine of a pod that carries it; it is gone with the pods (`./down.sh`). The nodes' volumes survive an eviction,
  SeaweedFS's `emptyDir` does not, and a restarted SeaweedFS pod leaves the cluster with registered staging objects that are gone, so
  start again with `./down.sh` and `./up.sh`.
* **What the throughput was, and what each change bought** (k6 pods of `load.sh`, 4 streams of 48 KiB a push, 150 to 300 s, pushes only;
  "delivered" is what the pods sent and the gateways acknowledged, a push is acknowledged when its object is written and registered).

  | cluster | asked | delivered | what limited it |
  | --- | --- | --- | --- |
  | 3 nodes, default volumes (125 MB/s) | 154 | 82 | the volumes: each node writes every line |
  | 3 nodes, 250 MB/s volumes | 154 | 126 | still the volumes, and 4 Ingester shards |
  | 6 nodes, 128 MiB cut | 308 | 240 to 271 | 800 VUs a pod were not enough for a push that waits about a second; 1,600 are |
  | 6 nodes, the IdService stampede | 460 | 120 to 190, then falling | pushes waiting for a stream ID (DESIGN.md 5.1) |
  | 6 nodes, stampede fixed | 460 / 615 | 356 / 410 | the volumes: 230 to 246 MB/s of 250 on every node |
  | 12 nodes, leaders spread | 615 | 575 | nothing: 63 to 73% of the volumes, 2 to 3 cores a node, 0.7 s mean latency |
  | 12 nodes | 920 | 582 | the volumes again on the busiest nodes (247, 238, 226 of 250), 2.1 s mean latency |
  | 12 nodes, records compressed (DESIGN.md 11.2) | 615 | 576 | the generator: 8 pods ask for 614 and 94% went through; volumes at 19 to 25 MB/s of 250, 0.47 s mean |
  | 12 nodes, 12 pods | 920 | 617 to 659 | the object store: SeaweedFS wrote 131 MB/s to the root volume of its machine (gp3, 125 MB/s), and a PUT of 25 MB took 1.2 s; 1.7 s mean, 32% of the iterations dropped |
  | the same, `fast-s3` | 920 | 960 | the generator (2% dropped); PUT 8 ms, 0.24 s mean |
  | the same, 16 pods | 1,230 | 1,220 | nothing: 0 dropped, 0.24 s mean, 3 to 5.6 cores a node, 1.2 a gateway |
  | the same, 24 pods | 1,840 | 1,932 | nothing: 1% dropped, 0.38 s mean, 5 to 10 cores a node, 2.4 a gateway |
  | the same, 32 pods | 2,460 | 2,455 | nothing yet: 1% dropped, 0.39 s mean, 8 to 11.6 cores a node, 3 a gateway |
| 24 nodes (64 Ingester shards), 24 gateways, 20 pods | 1,570 | 1,588 | nothing: 0 dropped, 0.22 s mean, 2.5 cores a node, 0.7 a gateway |
| the same, 40 pods | 3,140 | 2,817 | the object store: one SeaweedFS at 17 cores, a PUT took 325 ms (12 ms at 20 pods), 10% dropped |
| the same, SeaweedFS in pieces, 40 pods | 3,140 | 2,539 | the generator: k6 pods of 4 CPUs on machines at 95% (VUs busy making the lines), 19% dropped, PUT 29 ms |
| the same, 52 pods of 6 CPUs | 4,090 | 3,772 | the generator again: its machines at 95%, 7% dropped, 0.41 s mean |
| the same, 70 pods of 7 CPUs, 4 volume servers | 5,500 | 4,698 | the object store: the four volume servers wrote 320 MB/s each, a PUT took 446 ms, 10,167 pushes (0.06%) timed out |
| the same, 75 pods of 7 CPUs, 8 volume servers | 5,895 | 5,880 and 5,862 | nothing: 0 failed, 1% dropped, 0.47 and 0.49 s mean, 12.3 cores a node, 3.5 a gateway, 2.2 GiB of RAM a node |

  Writes to the volumes, summed over the nodes, were 3.5 times the push rate on 6 nodes (1.43 GB/s for 410 MB/s) and 4.3 times on 12 (2.49
  GB/s for 582 MB/s) while the local store wrote the lines as they came: 3 replicas of every shard, each holding the lines, plus the Raft
  logs and the store's own rewrites (on 12 nodes, 90 s at 584 MB/s: 3.57 times through the write calls and 3.27 times to the disk, net of
  what was written to files that were removed before the page cache was flushed). A node stops at about 250 MB/s and the busiest reach it
  before the average does: about 410 MB/s on 6 nodes and about 580 on 12. At that rate 5 GB/s of pushes was some 100 volumes of 250 MB/s.
  The local store now compresses its records (zstd, DESIGN.md 11.2): the lines of the load test compress 35 times (`xk6-loki` lines are
  very repetitive, much more than a real log), and the same 12 nodes wrote 0.27 times the push rate through the write calls and 0.16
  times to the disk at 1,220 MB/s (0.31 and 0.38 at 576 MB/s, 20 MB/s a node: some of what they write does not grow with the load, 16
  MB/s for the cluster when it is idle). About 0.2 of the push rate is not lines at all (the Raft logs and Badger), and it stays. Real
  log text compresses less: 5.4 times with snappy and 10 with zstd on 290 KiB records of a macOS system log, so about 0.5 to 0.6 times
  the push rate is what to expect (an estimate, not a run): 5 GB/s is 2.5 to 3 GB/s of volume writes, 12 volumes of 250 MB/s and not 100.
  The records are stored plain when they do not compress, and `cowboy_localstore_appended_bytes_total` (plain and stored) shows the
  ratio of a cluster.
* **The object store is the limit after the volumes.** The SeaweedFS of `s3.yaml` keeps its data in an `emptyDir`, on the root volume of
  the machine it runs on, gp3 at 125 MB/s, and what it holds is about a fifth of the lines (the staging objects 6.5%, the chunks 15%): at 650 MB/s of
  pushes that volume wrote 131 MB/s, the machine's CPU was at 14%, and a PUT of a 25 MB object took 1.2 s on average (10 ms
  after), which is most of a push's latency (`cowboy_distributor_cut_seconds{stage="put"}`) and all of what the k6 pods dropped. `../k8s-overlays/fast-s3`
  (`OVERLAY=../k8s-overlays/fast-s3 ./up.sh`) gives it four volumes of 250 MB/s of its own, 8 CPUs and bigger chunks: 960 MB/s at 12
  pods, then the rows above. It is still one SeaweedFS in one pod, and it was not the limit up to 2.5 GB/s of pushes (about 500 MB/s of
  objects); a real store takes more than that, and it is the one to use for a number that is meant to be Cowboy's.
  Above that it is the limit again, and by the number of requests more than by bytes: 24 gateways cut every 250 ms (about 100 cuts a second) and 64 shards on three
  replicas read their slices, about 18,000 range GETs a second whatever the load, which one SeaweedFS served at 17 cores for 2.8 GB/s while its PUTs went from
  12 ms to 325 ms. `../k8s-overlays/five-gbps` runs it in pieces (a master and a filer, volume servers with 2 volumes each, S3 gateways: `s3-scaled.yaml`): with 6 S3 gateways
  and 4 volume servers PUTs were 29 ms at 2.5 GB/s and 446 ms at 4.7, where the volume servers wrote 320 MB/s each; 8 took 5.9 GB/s (PUT 51 ms, the store at 39 cores in all).
  Whether a real S3 takes 18,000 GETs a second in one prefix is not known (DESIGN.md: not verified).
* **A new cluster fails its first seconds.** The first run on a cluster that was just made had 1% of its pushes time out (10 s in k6):
  0 of 48,000 in the second run of 30 s, on the same cluster. Run 30 s of load before the one that counts.
* **Where a node's CPU goes** (30 s profiles at 5.9 GB/s, a node at 6.2 cores and a gateway at 2.7 cores; the nodes and the gateways serve the Go profiler on `:6060`,
  `go tool pprof -top http://localhost:6060/debug/pprof/profile?seconds=30` through a port-forward). A node: `localstore.Append` is 58%. Of that 35% is the measure of the runs
  (DESIGN.md 5.7 and 11.2: every 256 KiB block of a record is cut into a chunk's encoding, `chunk.EncodedSize` 25%, snappy 9%, on each of the three replicas), 22% encoding the record (zstd 16%) and 11% decoding
  records back; the leader's flush is 14% (`chunk.Build` 9%), downloads 10%. `chunk.SortDedup`'s stable sort was 17% before the change that skips entries in order and uses the generic sort: it
  is about 5% now (`slices.symMerge`). A gateway: decoding the push 29% (snappy 11%), the staging object 24% (zstd 14%), and the garbage collector's mark workers 27%, which a larger `GOGC`
  would spend memory on (a gateway holds 1 GiB of the 8 it may have): not tried. Together about 50 core-ms a MB on the nodes and 14 on the gateways.
* **The generator is the biggest part of a big test, and the machines are shared.** A k6 pod took 6.6 to 7 cores for 77 MB/s (90 core-ms for each MB) with 1,200 to 2,400 VUs, and 4 cores
  were not enough: its VUs were busy making the lines, not waiting for the cluster (1,000 to 1,600 of 1,600 busy at a 0.36 s mean latency), the machines of the pods were at 95%, and 10 to 19%
  of the iterations were dropped. 75 pods of 7 CPUs (`K6_CPU=7 VUS=1200`) are about 500 cores, twice the cores of the cluster they load. `load.sh` followed at most 50 pods' logs and
  now follows `PARALLELISM + 10`.
* **Placement matters at this size.** The first 24-node cluster had 6 gateways and 2 nodes on one machine, and 5 gateways, the object store and a node on another, sharing one network
  card. `five-gbps` allows at most two nodes and two gateways on a machine (`topologySpreadConstraints`) and keeps the filer off their machines.
* **The leader of a shard is the first replica in the cluster config.** Monstera bootstraps a shard's Raft group on its first replica
  only, which then leads, and the poll, the flush and the reports of an Ingester shard run on the leader. A config that lists the
  replicas in node order (`monstera config add-application` lists them at random, `cmd/cowboy-cluster-config` first did in order) makes
  the lowest node of every three the leader of everything: two of six nodes led all the Ingester shards and used 4 to 5 cores while the
  rest used 2. The generator now starts the list at a different one of the three from one cycle of triples to the next, and the leaders go
  round all the nodes (3 of 32 shards at most for a node in 12; 2 to 3 shards each on 12 nodes in the run above).
* **A cold cache of stream IDs must not stampede.** Pushes that need a stream the Distributor has no ID for each used to look it up and
  make it, an update of the Raft group of the tenant's one IdService shard, and with thousands of pushes in flight the duplicates
  queued for seconds while more arrived. The Distributor now keeps one flight for each stream (DESIGN.md 5.1); its metrics
  (`cowboy_distributor_*` on the gateways' metrics port) show the cache hits, the IdService calls and the stages of a push and of a cut.
  Before: a resolve took 3.8 s, 29 to 45% of the streams missed the cache, 258,000 resolves in a run, 20,000 failed pushes. After: 316 ms,
  0.9%, 307 resolves, none failed.
* **After a run the nodes keep burning CPU with nothing to do.** A fresh cluster idles at 0.1 to 0.2 cores a node, about 1 core in all. Ten
  minutes after a run, with the gateways at 2 millicores, the data volumes empty (56 to 75 MB, so the flush had finished) and the disks at
  1 MB/s, the six nodes used 19 cores after the 240 MB/s run and 28 cores after the 271 MB/s one (one node at 14), flat for 10 to 20
  minutes and not decaying. The same shows on the local compose cluster, smaller (see below), and a CPU profile of it says what it is: the
  polls of the leaders scan ranges that were emptied by deleting rows, and Badger keeps the tombstones, which a scan from the head has to
  walk (DESIGN.md 11.3). `./down.sh` and `./up.sh` get rid of it. The scan of the StagingService's pending index is fixed. What was left on the local cluster after that was Monstera's `EachRange`, whose Badger iterator reads 100 keys past the end of a small range, over the tombstones of the next table; Monstera sets a `Prefix` on that iterator since `b5ebc87`, which Cowboy builds on now: on the local cluster the idle cost after a load was about 30% of a core a node, near the fresh idle (DESIGN.md 11.3). The image on Docker Hub has both fixes since the build of 2026-12-04, with it the nodes idled at 0.29 cores each (6.8 for 24 nodes) two to four minutes after a 5.9 GB/s run, the gateways and the object store at nothing. The nodes and gateways serve the Go profiler on
  `--pprof-listen-addr` (off by default; the manifests here and compose have it on: 6060 in a pod, and on ports 6060 to 6063 on compose), and `go tool pprof -top
  http://localhost:6063/debug/pprof/profile?seconds=30` shows it.
* **The volumes were the first limit** (before the local store compressed its records). With three nodes and three replicas every node stores every line, so a node writes about the
  whole push rate (the lines, the Raft log, the staging bookkeeping) to its volume, and a volume is the ceiling of the cluster. On
  `dev-us-east-0` the default StorageClass (`balanced-dont-retain`) is `gp3` at its defaults, 125 MB/s. A run of 2 k6 pods asking for
  154 MB/s for 5 minutes got 82 MB/s through: each node wrote 29 GB (about 97 MB/s on average, more in the bursts), a replicated update took
  2.6 s to commit (`monstera_raft_apply_duration_seconds`; the state machine itself 0.2 ms), 48% of the iterations were dropped, 0.1% of the
  pushes failed with a 503 or a timeout, and the CPUs were at 0.3 (nodes) and 0.9 (gateway) cores. The volumes were the only thing at
  its limit that I found; I did not measure the disks' own queue. `nodes.yaml` now names `faster-dont-retain`, `gp3` at 250 MB/s and 4000
  IOPS: the same run got 126 MB/s through (63 per pod), no push failed, 20% of the iterations were dropped, p95 1.4 s, a replicated update
  took 0.85 s to commit, each node wrote about 45 GB (about 137 MB/s on average) and used about 2 cores, the gateway 1.4. So the volumes
  were the limit of the first run and are probably part of this one, but at 55% of their throughput on average something else, the IOPS
  or the Raft commits of four Ingester shards, may be what is left; `/proc/diskstats` of a node during a run would say. More than a
  volume's throughput takes more nodes, which the manifests do not have yet.
* **The bootstrap job must retry in the same pod.** `bootstrap.yaml` has `restartPolicy: OnFailure`: the cluster config is made once per pod
  (`/config` is an `emptyDir`), and a retry in a new pod would write a config with replica ids of its own, so the nodes the first
  pod had provisioned and the others would hold different configs and no shard could elect a leader (the nodes log `no replica ...
  found on this node`). If that happens anyway, `./down.sh` and `./up.sh`.
* **A node can be restarted, one at a time.** A pod that comes back (an eviction, an out-of-memory kill, a drained machine) replays its
  Raft log into cores that already hold most of it, and Monstera skips what they hold (DESIGN.md 9.8). On the Docker cluster a node
  restarted, and a node killed with SIGKILL while 200 pushes a second were going in, came back with no worker errors and every line
  pushed during the kill was read back exactly once; it has not been tried in Kubernetes yet. A node needs about half a minute to serve
  again, and a shard with two of its three replicas on nodes that are down is without a quorum, so drain one machine at a time and do not run the nodes on spot
  instances, which can take several at once. There are no liveness probes: a probe that restarts a node that is only busy costs it that
  half minute. The gateway is stateless and can be restarted or scaled.
* The nodes are in three *logical* zones, `zone-a` to `zone-c`, by the number of the pod modulo three; they are not the zones of the cloud, and
  the pods are spread over machines by a preferred anti-affinity only.
* The images are public, `spiridonov1/cowboy` and `spiridonov1/cowboy-k6`, with the tag `:dev` (pulled always). `build-push.sh` also
  tags `:<git sha>` (`-dirty` with uncommitted changes); to run one build and not whatever `:dev` is next, set `newTag` in
  `kustomization.yaml`.
* The generator runs in the cluster, so it does not go through a port-forward (which carries a few tens of MB/s). Reads are off in the
  load test (`READ_RATE=0`): a load test here is a test of ingestion.
* Data and messages are not secret, but the cluster has no authentication: the gateway trusts the `X-Scope-OrgID` header, as Loki does
  with auth enabled and a proxy in front. Do not expose the service outside the cluster.
