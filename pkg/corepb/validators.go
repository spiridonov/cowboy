package corepb

import (
	"errors"
	"fmt"

	"github.com/spiridonov/cowboy/pkg/sharding"
)

// MaxBatch bounds the number of items in one request, so a single update cannot
// stall a shard's apply thread.
const MaxBatch = 20000

// MaxObjectStreams bounds the stream IDs one KnownStreams request may carry: 8 bytes each, so
// the request stays under the 1 MiB update size.
const MaxObjectStreams = 100000

// Validate is required on every request by the generated stubs. It checks structure
// only; the cores still enforce limits and existence.

// ---------------------------------------------------------------- IdService

func validateRegs(tenant string, streams []*StreamReg) error {
	if tenant == "" {
		return errors.New("tenant is required")
	}
	if len(streams) == 0 || len(streams) > MaxBatch {
		return fmt.Errorf("streams must have 1..%d items", MaxBatch)
	}
	for _, s := range streams {
		if s.GetLabels() == "" {
			return errors.New("stream labels are required")
		}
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
	return validateRegs(r.Tenant, r.Streams)
}

func (r *ResolveStreamsRequest) Validate() error {
	if err := ValidatePartition(r.Partition, r.Partitions); err != nil {
		return err
	}
	return validateRegs(r.Tenant, r.Streams)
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
	if len(r.Streams) == 0 || len(r.Streams) > MaxBatch {
		return fmt.Errorf("streams must have 1..%d items", MaxBatch)
	}
	for _, s := range r.Streams {
		if s == nil || s.Tenant == "" {
			return errors.New("tenant is required")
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
	if r.Limit < 0 || r.Limit > MaxBatch {
		return errors.New("bad limit")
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
	for i, o := range r.Objects {
		if err := o.validate(); err != nil {
			return fmt.Errorf("object %d: %w", i, err)
		}
		if _, ok := seen[o.Path]; ok {
			return fmt.Errorf("object %d: the path is in the request twice", i)
		}
		seen[o.Path] = struct{}{}
		if sharding.RouteOf(o.Path) != sharding.RouteOf(r.Objects[0].Path) {
			return fmt.Errorf("object %d: the route of the path differs from that of the first object", i)
		}
	}
	return nil
}

// MaxPathLen bounds an object path.
const MaxPathLen = 1024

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
	if n := len(r.Flushed) + len(r.Adopted); n == 0 || n > MaxBatch {
		return errors.New("a report needs between 1 and MaxBatch marks")
	}
	for _, list := range [][]*SliceMark{r.Flushed, r.Adopted} {
		for _, m := range list {
			if err := m.validate(); err != nil {
				return err
			}
		}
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
	if len(r.Paths) == 0 || len(r.Paths) > MaxBatch {
		return errors.New("drop needs between 1 and MaxBatch paths")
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
	if len(r.Slices) == 0 || len(r.Slices) > MaxBatch {
		return fmt.Errorf("between 1 and %d slices", MaxBatch)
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
	if len(r.Streams) == 0 || len(r.Streams) > MaxBatch {
		return fmt.Errorf("streams must have 1..%d items", MaxBatch)
	}
	for _, s := range r.Streams {
		switch {
		case s == nil:
			return errors.New("stream is required")
		case s.Tenant == "":
			return errors.New("tenant is required")
		case s.Through == 0:
			return errors.New("through must be at least 1")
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
	if len(r.Ids) == 0 || len(r.Ids) > MaxBatch {
		return errors.New("an acknowledgement needs between 1 and MaxBatch ids")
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

func (r *AddStreamsRequest) Validate() error {
	if len(r.Streams) == 0 || len(r.Streams) > MaxBatch {
		return fmt.Errorf("streams must have 1..%d items", MaxBatch)
	}
	for _, s := range r.Streams {
		if s == nil || s.Labels == "" {
			return errors.New("stream labels are required")
		}
	}
	return validateUnit(r.Unit)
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
	if n == 0 || n > MaxBatch {
		return fmt.Errorf("an AddChunks needs 1..%d chunks", MaxBatch)
	}
	return validateUnit(r.Unit)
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
		if err := validateUnit(u.Unit); err != nil {
			return err
		}
		for _, sd := range u.Streams {
			if sd == nil || sd.Labels == "" {
				return errors.New("a stream needs labels")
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
	if items == 0 || items > MaxBatch {
		return fmt.Errorf("an AddUnits needs 1..%d streams and chunks", MaxBatch)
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
	for _, m := range r.Matchers {
		if m.Name == "" || m.Type < MatchType_MATCH_TYPE_EQUAL || m.Type > MatchType_MATCH_TYPE_NOT_REGEXP {
			return errors.New("bad matcher")
		}
	}
	return validateUnit(r.Unit)
}
