package commands

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/cowboy"
	"github.com/spiridonov/cowboy/pkg/distributor"
	"github.com/spiridonov/cowboy/pkg/objstore"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/workers"
)

// systemFlags are the flags of the commands that run the Distributor and the Querier (single-node and gateway), the
// workers of the Ingester replicas (single-node and node), and the cores (single-node and node).
type systemFlags struct {
	dataDir             string
	objectDir           string
	objectNoSync        bool
	s3Bucket            string
	s3Endpoint          string
	s3Region            string
	s3Prefix            string
	s3Insecure          bool
	s3Create            bool
	ingesterShards      int
	indexerShards       int
	stagingShards       int
	idServiceShards     int
	bucketBits          int
	maxStreamsPerTenant int
	tenantStreamLimits  []string // the --tenant-stream-limit values, tenant=limit
	partitionStreams    int
	evictAfter          time.Duration
	activeAfter         time.Duration

	chunkTargetBytes    int64
	downloadConcurrency int
	appendConcurrency   int
	followerMergeLevels int
	flushMaxAge         time.Duration
	localRetain         time.Duration
	distributorFlushIn  time.Duration
	distributorFlushBy  int
	distributorObjects  int
	touchGranularity    time.Duration

	stagingGCConcurrency int
	stagingGCDeleteBatch int
}

func addSystemFlags(cmd *cobra.Command, f *systemFlags) {
	cmd.PersistentFlags().StringVar(&f.dataDir, "data-dir", "./data", "Base directory for data")
	cmd.PersistentFlags().StringVar(&f.objectDir, "object-dir", "", "Directory of the object store, which the gateway and the nodes must share (default <data-dir>/objects); --object-s3-bucket makes it an S3 bucket instead")
	cmd.PersistentFlags().BoolVar(&f.objectNoSync, "object-nosync", false, "Do not fsync an object of the directory object store before it is renamed into place: a bucket does not make a client wait for a disk, so a dev cluster does not charge its volume for it; with --object-dir")
	cmd.PersistentFlags().StringVar(&f.s3Bucket, "object-s3-bucket", "", "Keep the object store in this S3 bucket (Amazon S3, MinIO or another S3-compatible store) instead of a directory; the gateway and the nodes name the same one. The credentials are the environment's (AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY, or MINIO_ACCESS_KEY and MINIO_SECRET_KEY), then the role of the pod or the instance")
	cmd.PersistentFlags().StringVar(&f.s3Endpoint, "object-s3-endpoint", "", "Host or host:port of the S3 API, without a scheme (default Amazon S3); with --object-s3-bucket")
	cmd.PersistentFlags().StringVar(&f.s3Region, "object-s3-region", "", "Region of the S3 bucket (default: found for Amazon S3, us-east-1 for other stores); with --object-s3-bucket")
	cmd.PersistentFlags().StringVar(&f.s3Prefix, "object-s3-prefix", "", "Put this in front of every key, so that one bucket can hold more than one cluster; with --object-s3-bucket")
	cmd.PersistentFlags().BoolVar(&f.s3Insecure, "object-s3-insecure", false, "Reach the S3 API over plain HTTP, not TLS (a MinIO inside a cluster); with --object-s3-bucket")
	cmd.PersistentFlags().BoolVar(&f.s3Create, "object-s3-create-bucket", false, "Make the S3 bucket if it is not there (a MinIO of a dev cluster); with --object-s3-bucket")
	cmd.PersistentFlags().IntVar(&f.ingesterShards, "ingester-shards", 4, "Number of Ingester shards (power of two, at most 4096); must match the cluster config")
	cmd.PersistentFlags().IntVar(&f.indexerShards, "indexer-shards", 2, "Number of Indexer shards (power of two); must match the cluster config")
	cmd.PersistentFlags().IntVar(&f.maxStreamsPerTenant, "max-streams-per-tenant", 0, "Active stream limit of a tenant that has none of its own (0 = unlimited)")
	cmd.PersistentFlags().StringSliceVar(&f.tenantStreamLimits, "tenant-stream-limit", nil, "Active stream limit of a tenant of its own, tenant=limit, repeatable or separated by commas (0 = unlimited); an empty value is none. A tenant with a limit above --partition-streams has several IdService partitions, so a tenant larger than the default needs one. The same on every gateway and node")
	cmd.PersistentFlags().IntVar(&f.partitionStreams, "partition-streams", sharding.DefaultPartitionStreams, "Active streams one IdService partition is for: a tenant has the smallest power of two of partitions that holds its limit, each admitting its share. The same on every gateway and node: a request carries the partition count its sender assumes, and the IdService refuses another (DESIGN.md 5.3)")
}

// addIdServiceShardsFlag registers --idservice-shards on the command that creates the IdService shards (single-node). A gateway and a node
// read the layout from the cluster config.
func addIdServiceShardsFlag(cmd *cobra.Command, f *systemFlags) {
	cmd.PersistentFlags().IntVar(&f.idServiceShards, "idservice-shards", cowboy.DefaultIdServiceShards, "Number of IdService shards (power of two, at most 4096; 1 is valid, 2 exercises the routing by partition)")
}

// addStagingShardsFlag registers --staging-shards on the command that creates the StagingService shards (single-node). A gateway and
// a node read the layout from the cluster config, which tools/dev/debug-cluster/generate_config.sh or `monstera config` makes.
func addStagingShardsFlag(cmd *cobra.Command, f *systemFlags) {
	cmd.PersistentFlags().IntVar(&f.stagingShards, "staging-shards", cowboy.DefaultStagingShards, "Number of StagingService shards (power of two, at most 4096; 1 is valid, 2 exercises the fan-out of the workers)")
}

// addBucketBitsFlag registers --bucket-bits on the commands that run the Distributor (single-node and gateway).
func addBucketBitsFlag(cmd *cobra.Command, f *systemFlags) {
	cmd.PersistentFlags().IntVar(&f.bucketBits, "bucket-bits", sharding.DefaultKeyBucketBits, fmt.Sprintf("Key bucket bits of the staging objects this Distributor writes, from %d to %d: 2^bits buckets, which should be at least as many as the Ingester shards. Every object records its own bits, so Distributors may differ", sharding.MinKeyBucketBits, sharding.MaxKeyBucketBits))
}

// validate checks the values of the flags that the system would otherwise refuse later with a less specific error.
func (f *systemFlags) validate() error {
	if !sharding.ValidKeyBucketBits(f.bucketBits) {
		return fmt.Errorf("--bucket-bits must be from %d to %d, got %d", sharding.MinKeyBucketBits, sharding.MaxKeyBucketBits, f.bucketBits)
	}
	return nil
}

// validateStagingShards checks --staging-shards, on the command that has it.
func (f *systemFlags) validateStagingShards() error {
	if n := f.stagingShards; n < 1 || n > cowboy.MaxStagingShards || n&(n-1) != 0 {
		return fmt.Errorf("--staging-shards must be a power of two from 1 to %d, got %d", cowboy.MaxStagingShards, n)
	}
	return nil
}

// narrowBuckets says whether the Ingester shards outnumber the key buckets, so that a shard is narrower than a bucket of the objects
// this Distributor writes (DESIGN.md 4.4). It works, at the cost of reading whole frames; the caller warns.
func (f *systemFlags) narrowBuckets() bool { return f.ingesterShards > 1<<f.bucketBits }

// addWorkerFlags are the flags of the Ingester replica workers, which run on the nodes (and in single-node mode).
func addWorkerFlags(cmd *cobra.Command, f *systemFlags) {
	cmd.PersistentFlags().Int64Var(&f.chunkTargetBytes, "chunk-target-bytes", chunk.TargetBytes, "Close a run of a stream once the chunk made of it is this many bytes, compressed (default 2.5 MiB; Loki's target is 1.5 MiB); must be the same on every replica of a shard")
	addFlushMaxAgeFlag(cmd, f)
	cmd.PersistentFlags().DurationVar(&f.localRetain, "local-retain", time.Minute, "Keep flushed data readable from the ingester this long")
	cmd.PersistentFlags().IntVar(&f.downloadConcurrency, "download-concurrency", 16, "How many slices of the staging objects a replica fetches at once (the range GET, the decoding, the labels); they are stored in order, so it bounds the memory of the slices that are fetched and wait their turn. A replica downloads at most this many slices per object-store round trip")
	cmd.PersistentFlags().IntVar(&f.followerMergeLevels, "follower-merge-levels", 0, "How many levels of local-store segments a replica merges while it is not the leader: 0 is none (only the leader merges), 1 joins the segments of level 0, so that the leader it becomes starts with few segments and not one for each seal of the window; each level is a read and a write of every byte on every replica, about a third more volume writes for the first")
	cmd.PersistentFlags().IntVar(&f.appendConcurrency, "append-concurrency", 0, "How many streams of a slice a replica appends to its local store at once, each to a file of its own (0 = the number of cores, at most 8); the slices are stored one after another, so the order of a stream's records does not change")
}

// addFlushMaxAgeFlag registers --flush-max-age. The gateway takes it too, only to check --evict-after against it.
func addFlushMaxAgeFlag(cmd *cobra.Command, f *systemFlags) {
	cmd.PersistentFlags().DurationVar(&f.flushMaxAge, "flush-max-age", 2*time.Minute, "How long a stream's run lasts: a run is cut this long after the first moment its stream is seen (the first line of it that is not flushed), at the end of the 12 h window that moment is in, or at --chunk-target-bytes, whichever comes first, so a line is flushed at most this long after it is adopted; must be the same on every replica of a shard (the gateway uses the nodes' value to check --evict-after)")
}

// addCollectorFlags are the flags of the Distributor and the collectors, which run in the gateway (and in single-node mode).
func addCollectorFlags(cmd *cobra.Command, f *systemFlags) {
	cmd.PersistentFlags().DurationVar(&f.distributorFlushIn, "distributor-flush-interval", 250*time.Millisecond, "How long a push may wait in the buffer before its staging object is cut; it is most of the time a push takes to be acknowledged, which must not be more than today's (DESIGN.md D33)")
	cmd.PersistentFlags().IntVar(&f.distributorFlushBy, "distributor-flush-bytes", distributor.DefaultFlushBytes, "The size at which the Distributor cuts its buffer before the interval ends, in bytes of lines (128 MiB, which DESIGN.md 8 sizes the cell with): a Distributor that takes more than this in an interval cuts sooner than the interval, makes more staging objects and registrations, and the Ingester shards read more slices (DESIGN.md R2)")
	cmd.PersistentFlags().IntVar(&f.distributorObjects, "distributor-objects-per-flush", 1, "How many staging objects the Distributor cuts each buffer into, by key range (a power of two from 1 to 64), and writes in parallel: each is that many times smaller, so a push is acknowledged sooner, and with at most as many as there are Ingester shards the slice reads do not change; it costs a PUT and a registration for each (DESIGN.md D34)")
	cmd.PersistentFlags().IntVar(&f.stagingGCConcurrency, "staging-gc-concurrency", 16, "How many requests to the object store the staging object collector has in flight at once, all StagingService shards together: a request deletes a batch of staging objects, or one object if the object store cannot delete in batches")
	cmd.PersistentFlags().IntVar(&f.stagingGCDeleteBatch, "staging-gc-delete-batch", 100, "How many staging objects one delete request to the object store carries, when it can delete in batches (at most 1000, the limit of S3's DeleteObjects); a page of 1000 objects is cut into requests of this many, which go out together, so the default makes ten of them")
	cmd.PersistentFlags().DurationVar(&f.touchGranularity, "touch-granularity", distributor.DefaultTouchGranularity, "How often the Distributor reports a stream it keeps seeing to the IdService (a stream is reported at most once per this long, so the IdService sees about active streams / this from each Distributor). The IdService hears of a stream up to this late, so a stream that went quiet stops counting against its tenant's limit up to this much sooner than --active-after; this and the Distributor's 1 h cache and 1 min touch interval must stay below --active-after (2h), or the gateway refuses to start")
	cmd.PersistentFlags().DurationVar(&f.activeAfter, "active-after", 0, "A stream counts against its tenant's stream limit for this long after it was last seen (0 = 2h); it must exceed the Distributor's 1 h cache plus --touch-granularity plus 1 min")
	cmd.PersistentFlags().DurationVar(&f.evictAfter, "evict-after", 0, "Evict streams not seen for this long (0 = 48h, or flush max age + touch granularity + 1h if longer); must exceed the flush max age plus the touch granularity")
}

// parseTenantLimits reads the tenant=limit pairs of --tenant-stream-limit. A limit is a number of streams, 0 or more.
func parseTenantLimits(pairs []string) (map[string]int, error) {
	var limits map[string]int
	for _, pair := range pairs {
		tenant, value, ok := strings.Cut(pair, "=")
		n, err := strconv.Atoi(value)
		if !ok || tenant == "" || err != nil || n < 0 {
			return nil, fmt.Errorf("--tenant-stream-limit %q is not tenant=limit, the limit being 0 or more", pair)
		}
		if limits == nil {
			limits = map[string]int{}
		}
		limits[tenant] = n
	}
	return limits, nil
}

// checkS3 refuses the S3 flags that do not go together: a directory and a bucket both, and a setting of a bucket that is not named.
func (f *systemFlags) checkS3() error {
	if f.s3Bucket == "" {
		if f.s3Endpoint != "" || f.s3Region != "" || f.s3Prefix != "" || f.s3Insecure || f.s3Create {
			return errors.New("the --object-s3-* flags go with --object-s3-bucket, which is not set")
		}
		return nil
	}
	if f.objectDir != "" {
		return errors.New("--object-dir and --object-s3-bucket both name an object store: set one")
	}
	return nil
}

// s3 connects to the S3 bucket the flags name, which is the object store then. It is nil when they name none (the directory is it).
func (f *systemFlags) s3() (objstore.Bucket, error) {
	if err := f.checkS3(); err != nil {
		return nil, err
	}
	if f.s3Bucket == "" {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	b, err := objstore.NewS3(ctx, objstore.S3Config{Endpoint: f.s3Endpoint, Bucket: f.s3Bucket, Prefix: f.s3Prefix, Region: f.s3Region, Insecure: f.s3Insecure, Create: f.s3Create})
	if err != nil {
		return nil, err
	}
	return b, nil
}

func (f *systemFlags) config() (cowboy.Config, error) {
	limits, err := parseTenantLimits(f.tenantStreamLimits)
	if err != nil {
		return cowboy.Config{}, err
	}
	bucket, err := f.s3()
	if err != nil {
		return cowboy.Config{}, err
	}
	return cowboy.Config{
		Bucket:              bucket,
		DataDir:             f.dataDir,
		ObjectDir:           f.objectDir,
		ObjectNoSync:        f.objectNoSync,
		IngesterShards:      f.ingesterShards,
		IndexerShards:       f.indexerShards,
		StagingShards:       f.stagingShards,
		IdServiceShards:     f.idServiceShards,
		MaxStreamsPerTenant: f.maxStreamsPerTenant,
		TenantLimits:        limits,
		PartitionStreams:    f.partitionStreams,
		Distributor:         distributor.Config{FlushBytes: f.distributorFlushBy, FlushInterval: f.distributorFlushIn, ObjectsPerFlush: f.distributorObjects, BucketBits: f.bucketBits, TouchGranularity: f.touchGranularity},
		Worker:              workers.IngesterWorkerConfig{ChunkTargetBytes: f.chunkTargetBytes, FlushMaxAge: f.flushMaxAge, LocalRetain: f.localRetain, DownloadConcurrency: f.downloadConcurrency, AppendConcurrency: f.appendConcurrency, FollowerMergeLevels: f.followerMergeLevels},
		StagingGC:           workers.StagingGCConfig{Concurrency: f.stagingGCConcurrency, DeleteBatch: f.stagingGCDeleteBatch},
		IdGC:                workers.IdServiceGCConfig{ActiveAfter: f.activeAfter, EvictAfter: f.evictAfter},
	}, nil
}
