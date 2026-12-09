package corepb

import (
	"errors"
	"fmt"

	"github.com/spiridonov/cowboy/pkg/sharding"
)

// MaxBatch bounds the number of items in one request of a read, so a single read cannot stall a shard's apply thread. The updates have
// bounds of their own, below.
const MaxBatch = 20000

// An update of a core is one Badger transaction. Badger refuses a transaction of more than about 100,000 entries or about 10 MB of keys and
// values ("Txn is too big to fit into one request"), and Monstera takes an error of a core for a bug: the node stops, and every replica of the
// shard stops on the same entry of the Raft log when it replays it. So no update may be able to reach the limit, whatever its request and the
// state it applies to, and each of the bounds below is the largest number of items such that the update at its worst, with the longest keys and the
// largest rows that the validators let in, uses at most 40% of a transaction in entries and in bytes both (the tests of each core run it on a store
// whose limits are cut to 1/2.5, see pkg/internal/txnlimit). A request over a bound is refused by its validator, and the callers cut their
// requests to it. Work that the state decides (the purge of slices, the deletion of progress rows) is cut by the core, which says in its response
// how much it did, and the caller asks again while it did the most.
const (
	// MaxTenantLen is the longest tenant (Loki's own limit is 150). A tenant is in every key of a stream, in six of them in the IdService.
	MaxTenantLen = 150
	// MaxLabelsLen is the longest canonical label set of a stream. It is stored in the IdService, in the Indexer, and rewritten each time the
	// stream is touched.
	MaxLabelsLen = 8 << 10
	// MaxResolveStreams and MaxResolveLabelBytes bound one ResolveStreams: the streams, and their label bytes together.
	MaxResolveStreams    = 2000
	MaxResolveLabelBytes = 512 << 10
	// MaxTouchStreams bounds one TouchStreams, which rewrites the row of each stream, its labels with it.
	MaxTouchStreams = 300
	// MaxEvictLimit bounds the limit of EvictStreams, for the eviction and for the demotion, which rewrites the row of a stream.
	MaxEvictLimit = 250
	// MaxAdoptSlices bounds one AdoptSlices.
	MaxAdoptSlices = 2000
	// MaxAckReports bounds one AckReports.
	MaxAckReports = 5000
	// MaxAdvanceStreams bounds one AdvanceStreams.
	MaxAdvanceStreams = 4000
	// MaxSetStreamShards bounds one SetStreamShards, and MaxStreamShards is the most shards a stream is split into.
	MaxSetStreamShards = 2000
	MaxStreamShards    = 1024
	// MaxFinalized is the most slices one FinalizeThrough finalizes, MaxRowsDeleted the most stream progress rows it deletes, and MaxPurged
	// the most slices one RunGC purges. A call of a shard that is behind finds more, and does this much: the response says how much was done,
	// and what a call leaves, the next one does.
	MaxFinalized   = 1000
	MaxRowsDeleted = 3000
	MaxPurged      = 5000
	// MaxPathLen bounds an object path (the Distributor makes them of about 40 bytes).
	MaxPathLen = 256
	// MaxObjectBuckets bounds the buckets with data that one staged object has, MaxRegisterBuckets those of one RegisterObjects, and
	// MaxReportObjects the objects that one ReportSlices names (a mark of each, any number), MaxReportMarks its marks.
	MaxObjectBuckets   = 4096
	MaxRegisterBuckets = 65536
	MaxReportObjects   = 30
	MaxReportMarks     = 4000
	// MaxDropObjects bounds one DropObjects.
	MaxDropObjects = 5000
	// MaxAddChunks bounds the chunks of one AddChunks, and MaxUnitItems the streams and the chunks of one AddUnits. These two and AddStreams
	// also add up what they write before they write it (Budget), because what a new stream costs depends on the unit it is added to.
	MaxAddChunks = 10000
	MaxUnitItems = 10000
)

// MaxObjectStreams bounds the stream IDs one KnownStreams request may carry: 8 bytes each, so
// the request stays under the 1 MiB update size.
const MaxObjectStreams = 100000

// validateTenant is why a tenant cannot be one that is stored, or nil.
func validateTenant(tenant string) error {
	if tenant == "" {
		return errors.New("tenant is required")
	}
	if len(tenant) > MaxTenantLen {
		return fmt.Errorf("tenant is longer than %d bytes", MaxTenantLen)
	}
	return nil
}

// Validate is required on every request by the generated stubs. It checks structure
// only; the cores still enforce limits and existence.

// ---------------------------------------------------------------- IdService

// validateRegs checks the streams of a LookupStreams or a ResolveStreams: at most max of them (reads may have MaxBatch, an update less), each
// with labels, none longer than MaxLabelsLen, and, if maxBytes is positive, their labels together at most maxBytes.
func validateRegs(tenant string, streams []*StreamReg, max, maxBytes int) error {
	if tenant == "" {
		return errors.New("tenant is required")
	}
	if len(streams) == 0 || len(streams) > max {
		return fmt.Errorf("streams must have 1..%d items", max)
	}
	bytes := 0
	for _, s := range streams {
		if s.GetLabels() == "" {
			return errors.New("stream labels are required")
		}
		bytes += len(s.Labels)
	}
	if maxBytes > 0 && bytes > maxBytes {
		return fmt.Errorf("the labels of the streams are %d bytes, at most %d", bytes, maxBytes)
	}
	return nil
}

// validateLabelsLen is why a label set cannot be stored, or nil.
func validateLabelsLen(labels string) error {
	if len(labels) > MaxLabelsLen {
		return fmt.Errorf("labels are longer than %d bytes", MaxLabelsLen)
	}
	return nil
}

// ValidatePartition checks the partition a request names against the partition count it assumes (zero is one): the count is a power of
// two up to sharding.MaxPartitions, and the partition is one of them.
func ValidatePartition(partition, partitions uint32) error {
	n := max(partitions, 1)
	if !sharding.ValidPartitions(int(n)) {
		return fmt.Errorf("partitions must be a power of two from 1 to %d, got %d", sharding.MaxPartitions, partitions)
	}
	if partition >= n {
		return fmt.Errorf("partition %d is not one of the %d partitions", partition, n)
	}
	return nil
}

func (r *LookupStreamsRequest) Validate() error {
	if err := ValidatePartition(r.Partition, r.Partitions); err != nil {
		return err
	}
	return validateRegs(r.Tenant, r.Streams, MaxBatch, 0)
}

func (r *ResolveStreamsRequest) Validate() error {
	if err := ValidatePartition(r.Partition, r.Partitions); err != nil {
		return err
	}
	if err := validateTenant(r.Tenant); err != nil {
		return err
	}
	for _, s := range r.Streams {
		if err := validateLabelsLen(s.GetLabels()); err != nil {
			return err
		}
	}
	return validateRegs(r.Tenant, r.Streams, MaxResolveStreams, MaxResolveLabelBytes)
}

func (r *GetStreamsRequest) Validate() error {
	if err := ValidatePartition(r.Partition, r.Partitions); err != nil {
		return err
	}
	if r.Tenant == "" {
		return errors.New("tenant is required")
	}
	if len(r.Streams) == 0 || len(r.Streams) > MaxBatch {
		return fmt.Errorf("streams must have 1..%d items", MaxBatch)
	}
	for _, s := range r.Streams {
		if s == nil {
			return errors.New("stream reference is required")
		}
	}
	return nil
}

func (r *TouchStreamsRequest) Validate() error {
	if len(r.Streams) == 0 || len(r.Streams) > MaxTouchStreams {
		return fmt.Errorf("streams must have 1..%d items", MaxTouchStreams)
	}
	for _, s := range r.Streams {
		if s == nil {
			return errors.New("tenant is required")
		}
		if err := validateTenant(s.Tenant); err != nil {
			return err
		}
		if s.LastSeen < 0 {
			return errors.New("last_seen must not be negative")
		}
	}
	return nil
}

func (r *EvictStreamsRequest) Validate() error {
	if r.EvictAfterNanos <= 0 {
		return errors.New("evict_after_nanos must be positive")
	}
	if r.ActiveAfterNanos < 0 {
		return errors.New("active_after_nanos must not be negative")
	}
	if r.Limit < 0 || r.Limit > MaxEvictLimit {
		return fmt.Errorf("limit must be 0..%d", MaxEvictLimit)
	}
	return nil
}

// ---------------------------------------------------------------- StagingService

// validate is why a registration cannot be of a staging object, or nil if it can. The core refuses the same
// registrations: this is the check of the stubs, in front of it.
func (o *ObjectRegistration) validate() error {
	if o == nil {
		return errors.New("an object is required")
	}
	if o.Path == "" {
		return errors.New("path is required")
	}
	if len(o.Path) > MaxPathLen {
		return errors.New("path too long")
	}
	if o.Size <= 0 {
		return errors.New("size must be positive")
	}
	if !sharding.ValidKeyBucketBits(int(o.Bits)) {
		return fmt.Errorf("bits must be %d to %d", sharding.MinKeyBucketBits, sharding.MaxKeyBucketBits)
	}
	buckets := 1 << o.Bits
	if len(o.Buckets) == 0 || len(o.Buckets) > buckets {
		return fmt.Errorf("buckets must have 1..%d items", buckets)
	}
	if len(o.Buckets) > MaxObjectBuckets {
		return fmt.Errorf("an object has at most %d buckets with data", MaxObjectBuckets)
	}
	var end int64 = -1
	last := int64(-1)
	for _, b := range o.Buckets {
		if b == nil || int(b.Bucket) >= buckets {
			return errors.New("bad bucket")
		}
		if int64(b.Bucket) <= last {
			return errors.New("buckets must be strictly increasing")
		}
		last = int64(b.Bucket)
		if b.Offset < 0 || b.Length <= 0 {
			return errors.New("bad bucket range")
		}
		if end >= 0 && b.Offset != end {
			return errors.New("buckets must be contiguous")
		}
		end = b.Offset + b.Length
	}
	if end > o.Size {
		return errors.New("buckets exceed the object size")
	}
	return nil
}

// MaxObjectsPerRegistration bounds the objects of one RegisterObjects: a Distributor cuts a buffer into a power of two of
// objects, and one registration is one Raft entry.
const MaxObjectsPerRegistration = 64

// Validate checks a batch: 1 to MaxObjectsPerRegistration objects, each valid by itself, with distinct paths, all of the same
// route (sharding.RouteOf), so that they are on one shard and a split or a merge of the service never parts them.
func (r *RegisterObjectsRequest) Validate() error {
	if len(r.Objects) == 0 || len(r.Objects) > MaxObjectsPerRegistration {
		return fmt.Errorf("objects must have 1..%d items", MaxObjectsPerRegistration)
	}
	seen := make(map[string]struct{}, len(r.Objects))
	buckets := 0
	for i, o := range r.Objects {
		if err := o.validate(); err != nil {
			return fmt.Errorf("object %d: %w", i, err)
		}
		buckets += len(o.Buckets)
		if _, ok := seen[o.Path]; ok {
			return fmt.Errorf("object %d: the path is in the request twice", i)
		}
		seen[o.Path] = struct{}{}
		if sharding.RouteOf(o.Path) != sharding.RouteOf(r.Objects[0].Path) {
			return fmt.Errorf("object %d: the route of the path differs from that of the first object", i)
		}
	}
	if buckets > MaxRegisterBuckets {
		return fmt.Errorf("the objects have %d buckets with data together, at most %d", buckets, MaxRegisterBuckets)
	}
	return nil
}

func (r *ListPendingRequest) Validate() error {
	if r.KeyLo > r.KeyHi {
		return errors.New("key_lo must not exceed key_hi")
	}
	if r.Limit < 0 || r.Limit > MaxBatch {
		return errors.New("bad limit")
	}
	if len(r.After) > MaxPathLen+1 {
		return errors.New("bad after")
	}
	return nil
}

func (m *SliceMark) validate() error {
	switch {
	case m == nil || m.Path == "":
		return errors.New("a mark needs a path")
	case len(m.Path) > MaxPathLen:
		return errors.New("path too long")
	case m.KeyLo > m.KeyHi:
		return errors.New("key_lo must not exceed key_hi")
	}
	return nil
}

func (r *ReportSlicesRequest) Validate() error {
	if n := len(r.Flushed) + len(r.Adopted); n == 0 || n > MaxReportMarks {
		return fmt.Errorf("a report needs between 1 and %d marks", MaxReportMarks)
	}
	paths := map[string]struct{}{}
	for _, list := range [][]*SliceMark{r.Flushed, r.Adopted} {
		for _, m := range list {
			if err := m.validate(); err != nil {
				return err
			}
			paths[m.Path] = struct{}{}
		}
	}
	if len(paths) > MaxReportObjects {
		return fmt.Errorf("a report names %d objects, at most %d", len(paths), MaxReportObjects)
	}
	return nil
}

func (r *ListDeletableObjectsRequest) Validate() error {
	if r.Limit < 0 || r.Limit > MaxBatch {
		return errors.New("bad limit")
	}
	if len(r.After) > MaxPathLen {
		return errors.New("bad after")
	}
	return nil
}

func (r *DropObjectsRequest) Validate() error {
	if len(r.Paths) == 0 || len(r.Paths) > MaxDropObjects {
		return fmt.Errorf("drop needs between 1 and %d paths", MaxDropObjects)
	}
	for _, p := range r.Paths {
		if p == "" || len(p) > MaxPathLen {
			return errors.New("bad path")
		}
	}
	return nil
}

// ---------------------------------------------------------------- Ingester

func (r *AdoptSlicesRequest) Validate() error {
	if len(r.Slices) == 0 || len(r.Slices) > MaxAdoptSlices {
		return fmt.Errorf("between 1 and %d slices", MaxAdoptSlices)
	}
	for _, s := range r.Slices {
		switch {
		case s == nil:
			return errors.New("slice is required")
		case s.Path == "" || len(s.Path) > MaxPathLen:
			return errors.New("bad slice path")
		case s.Offset < 0 || s.Length <= 0:
			return errors.New("bad byte range")
		case s.KeyLo > s.KeyHi:
			return errors.New("key_lo must not exceed key_hi")
		}
	}
	return nil
}

func (r *TickRequest) Validate() error { return nil }

func (r *FinalizeThroughRequest) Validate() error {
	if r.Seq == 0 {
		return errors.New("seq is required")
	}
	return nil
}

func (r *ListSlicesRequest) Validate() error {
	if r.Limit < 0 || r.Limit > MaxBatch {
		return errors.New("bad limit")
	}
	return nil
}

func (r *GetProgressRequest) Validate() error { return nil }

func (r *AdvanceStreamsRequest) Validate() error {
	if len(r.Streams) == 0 || len(r.Streams) > MaxAdvanceStreams {
		return fmt.Errorf("streams must have 1..%d items", MaxAdvanceStreams)
	}
	for _, s := range r.Streams {
		switch {
		case s == nil:
			return errors.New("stream is required")
		case s.Tenant == "":
			return errors.New("tenant is required")
		case len(s.Tenant) > MaxTenantLen:
			return fmt.Errorf("tenant is longer than %d bytes", MaxTenantLen)
		case s.Through == 0:
			return errors.New("through must be at least 1")
		}
	}
	return nil
}

func (r *SetStreamShardsRequest) Validate() error {
	if len(r.Streams) == 0 || len(r.Streams) > MaxSetStreamShards {
		return fmt.Errorf("streams must have 1..%d items", MaxSetStreamShards)
	}
	for _, s := range r.Streams {
		switch {
		case s == nil:
			return errors.New("stream is required")
		case s.Tenant == "":
			return errors.New("tenant is required")
		case len(s.Tenant) > MaxTenantLen:
			return fmt.Errorf("tenant is longer than %d bytes", MaxTenantLen)
		case s.Count > MaxStreamShards:
			return fmt.Errorf("a stream is split into %d shards at the most", MaxStreamShards)
		}
	}
	return nil
}

func (r *GetStreamProgressRequest) Validate() error {
	if len(r.Streams) == 0 || len(r.Streams) > MaxBatch {
		return fmt.Errorf("streams must have 1..%d items", MaxBatch)
	}
	for _, s := range r.Streams {
		switch {
		case s == nil:
			return errors.New("stream is required")
		case s.Tenant == "":
			return errors.New("tenant is required")
		}
	}
	return nil
}

func (r *ListReportsRequest) Validate() error {
	if r.Limit < 0 || r.Limit > MaxBatch {
		return errors.New("bad limit")
	}
	return nil
}

func (r *AckReportsRequest) Validate() error {
	if len(r.Ids) == 0 || len(r.Ids) > MaxAckReports {
		return fmt.Errorf("an acknowledgement needs between 1 and %d ids", MaxAckReports)
	}
	for _, id := range r.Ids {
		if id == 0 {
			return errors.New("a report id is required")
		}
	}
	return nil
}

// MaxRecentBytes is the most bytes of lines one QueryRecent page may carry. It leaves room under the 16 MiB message cap of
// Monstera's gRPC transport.
const MaxRecentBytes = 8 << 20

func (r *QueryRecentRequest) Validate() error {
	if r.Tenant == "" {
		return errors.New("tenant is required")
	}
	if len(r.Matchers) == 0 {
		return errors.New("at least one matcher is required")
	}
	if r.EndNs < r.StartNs {
		return errors.New("end before start")
	}
	if r.MaxBytes < 0 || r.MaxBytes > MaxRecentBytes {
		return errors.New("bad max_bytes")
	}
	if r.MinId > r.MaxId {
		return errors.New("the range of stream IDs is empty")
	}
	for _, m := range r.Matchers {
		if m.GetName() == "" || m.Type < MatchType_MATCH_TYPE_EQUAL || m.Type > MatchType_MATCH_TYPE_NOT_REGEXP {
			return errors.New("bad matcher")
		}
	}
	return nil
}

func (r *RunGCRequest) Validate() error {
	if r.RetainNanos < 0 {
		return errors.New("retain_nanos must not be negative")
	}
	return nil
}

// ---------------------------------------------------------------- Indexer

func validateUnit(u *UnitRef) error {
	if u == nil || u.Tenant == "" {
		return errors.New("tenant is required")
	}
	if u.Bucket < 0 {
		return errors.New("bucket must not be negative")
	}
	return nil
}

func (r *KnownStreamsRequest) Validate() error {
	if len(r.Ids) > MaxObjectStreams {
		return fmt.Errorf("at most %d ids", MaxObjectStreams)
	}
	return validateUnit(r.Unit)
}

// validateWriteUnit is validateUnit for the requests that write: the tenant is in every key of the unit, and is no longer than MaxTenantLen.
func validateWriteUnit(u *UnitRef) error {
	if err := validateUnit(u); err != nil {
		return err
	}
	return validateTenant(u.Tenant)
}

func (r *AddStreamsRequest) Validate() error {
	if len(r.Streams) == 0 || len(r.Streams) > MaxBatch {
		return fmt.Errorf("streams must have 1..%d items", MaxBatch)
	}
	for _, s := range r.Streams {
		if s == nil || s.Labels == "" {
			return errors.New("stream labels are required")
		}
		if err := validateLabelsLen(s.Labels); err != nil {
			return err
		}
	}
	return validateWriteUnit(r.Unit)
}

func (r *AddChunksRequest) Validate() error {
	n := 0
	for _, st := range r.Streams {
		if st == nil || len(st.Chunks) == 0 {
			return errors.New("every stream needs chunks")
		}
		for _, c := range st.Chunks {
			if c == nil || c.From > c.Through || c.Entries <= 0 || c.Size <= 0 {
				return errors.New("bad chunk")
			}
		}
		n += len(st.Chunks)
	}
	if n == 0 || n > MaxAddChunks {
		return fmt.Errorf("an AddChunks needs 1..%d chunks", MaxAddChunks)
	}
	return validateWriteUnit(r.Unit)
}

// MaxUnitsPerBatch bounds the units one AddUnits carries.
const MaxUnitsPerBatch = 20000

func (r *AddUnitsRequest) Validate() error {
	if len(r.Units) == 0 || len(r.Units) > MaxUnitsPerBatch {
		return fmt.Errorf("an AddUnits needs 1..%d units", MaxUnitsPerBatch)
	}
	items := 0
	for _, u := range r.Units {
		if u == nil {
			return errors.New("a unit batch is empty")
		}
		if err := validateWriteUnit(u.Unit); err != nil {
			return err
		}
		for _, sd := range u.Streams {
			if sd == nil || sd.Labels == "" {
				return errors.New("a stream needs labels")
			}
			if err := validateLabelsLen(sd.Labels); err != nil {
				return err
			}
		}
		for _, st := range u.Chunks {
			if st == nil || len(st.Chunks) == 0 {
				return errors.New("every stream needs chunks")
			}
			for _, c := range st.Chunks {
				if c == nil || c.From > c.Through || c.Entries <= 0 || c.Size <= 0 {
					return errors.New("bad chunk")
				}
			}
			items += len(st.Chunks)
		}
		items += len(u.Streams)
	}
	if items == 0 || items > MaxUnitItems {
		return fmt.Errorf("an AddUnits needs 1..%d streams and chunks", MaxUnitItems)
	}
	return nil
}

func (r *SelectChunksRequest) Validate() error {
	if len(r.Matchers) == 0 {
		return errors.New("at least one matcher is required")
	}
	if r.EndNs < r.StartNs {
		return errors.New("end before start")
	}
	if r.Limit < 0 || r.Limit > MaxBatch {
		return errors.New("bad limit")
	}
	if r.MinId > r.MaxId {
		return errors.New("the range of stream IDs is empty")
	}
	for _, m := range r.Matchers {
		if m.Name == "" || m.Type < MatchType_MATCH_TYPE_EQUAL || m.Type > MatchType_MATCH_TYPE_NOT_REGEXP {
			return errors.New("bad matcher")
		}
	}
	return validateUnit(r.Unit)
}
