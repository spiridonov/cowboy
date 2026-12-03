package corepb

import (
	"encoding"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/spiridonov/cowboy/pkg/sharding"
)

type message interface {
	proto.Message
	encoding.BinaryMarshaler
	encoding.BinaryUnmarshaler
}

// Monstera's nonclustered stub passes typed values and never serializes them, so these
// codecs only run in a clustered deployment. Check every message now: each must survive a
// round trip, including the fields that are easy to lose (empty slices, byte slices,
// 64-bit values above 2^53 that JSON would round if they were floats).
func TestEveryMessageRoundTrips(t *testing.T) {
	big := uint64(1)<<63 + 12345
	unit := &UnitRef{Tenant: "t", Window: 9, Bucket: 3, Key: 1 << 31}
	slice := &StagedSlice{Path: "p", Offset: 1 << 40, Length: 9, KeyLo: 1, KeyHi: 1<<32 - 1, RegisteredAt: 1 << 61}
	info := &SliceInfo{Seq: big, ObjectPath: "p", Offset: 1, Length: 2, KeyLo: 3, KeyHi: 4, AdoptedAt: 1 << 61}
	samples := []message{
		// IdService
		&LookupStreamsRequest{Tenant: "t", Streams: []*StreamReg{{Labels: `{a="b"}`}}},
		&LookupStreamsResponse{Results: []*StreamRegResult{{Id: big, Status: StreamStatus_STREAM_STATUS_EXISTS}, {Status: StreamStatus_STREAM_STATUS_UNKNOWN}}},
		&ResolveStreamsRequest{Tenant: "t", Streams: []*StreamReg{{Labels: `{a="b"}`}}},
		&ResolveStreamsResponse{Results: []*StreamRegResult{{Id: big, Status: StreamStatus_STREAM_STATUS_CREATED}}},
		&GetStreamsRequest{Tenant: "t", Streams: []*StreamRef{{Id: big}}},
		&GetStreamsResponse{Labels: []string{`{a="b"}`, ""}},
		&TouchStreamsRequest{Streams: []*TouchedStream{{Tenant: "t", Id: big, LastSeen: 1 << 60}}},
		&TouchStreamsResponse{Known: []bool{true, false}},
		&EvictStreamsRequest{EvictAfterNanos: 1 << 45, Limit: 5, ActiveAfterNanos: 1 << 43},
		&EvictStreamsResponse{Evicted: 3, More: true, Demoted: 7},
		&Stream{Labels: `{a="b"}`, CreatedAt: 1 << 60, LastSeen: 1 << 61, Inactive: true},

		// StagingService
		&ObjectRegistration{Path: "p", Size: 1 << 33, Bits: 16, Buckets: []*BucketRange{{Bucket: 65535, Offset: 1 << 32, Length: 1 << 20}}},
		&RegisterObjectsRequest{Objects: []*ObjectRegistration{
			{Path: "staging/r/0.cpb", Size: 1 << 33, Bits: 16, Buckets: []*BucketRange{{Bucket: 65535, Offset: 1 << 32, Length: 1 << 20}}},
			{Path: "staging/r/1.cpb", Size: 20, Bits: 6, Buckets: []*BucketRange{{Bucket: 0, Offset: 8, Length: 5}, {Bucket: 63, Offset: 13, Length: 7}}},
		}},
		&RegisterObjectsResponse{Duplicate: []bool{false, true, false, false}},
		&RegisterObjectsResponse{Duplicate: []bool{false, false}},
		&ListPendingRequest{KeyLo: 1, KeyHi: 1<<32 - 1, After: []byte{3, 'p', 0, 255}, Limit: 5},
		&ListPendingResponse{Slices: []*StagedSlice{slice}, Next: []byte{4, 'q'}},
		&ReportSlicesRequest{
			Flushed: []*SliceMark{{Path: "p", KeyLo: 0, KeyHi: 1<<20 - 1}, {Path: "q", KeyLo: 1 << 31, KeyHi: 1<<32 - 1}},
			Adopted: []*SliceMark{{Path: "p", KeyLo: 7, KeyHi: 1<<32 - 2}},
		},
		&ReportSlicesResponse{Completed: 2},
		&ListDeletableObjectsRequest{After: "p", Limit: 5},
		&ListDeletableObjectsResponse{Paths: []string{"p", "q"}},
		&DropObjectsRequest{Paths: []string{"p", "q"}},
		&DropObjectsResponse{Dropped: 4},
		&StagedObject{Path: "p", Size: 2, RegisteredAt: 3, Bits: 10, Buckets: []*BucketRange{{Bucket: 1, Offset: 2, Length: 3}}},

		// Ingester
		&AdoptSlicesRequest{Slices: []*StagedSlice{slice}},
		&AdoptSlicesResponse{Adopted: 3},
		&TickRequest{},
		&TickResponse{Clock: 1 << 62},
		&FinalizeThroughRequest{Seq: big},
		&FinalizeThroughResponse{Finalized: 3},
		&ListSlicesRequest{AfterSeq: big, Limit: 5},
		&ListSlicesResponse{Slices: []*SliceInfo{info}, Clock: 1 << 62, Finalized: 1<<40 + 7},
		&GetProgressRequest{},
		&GetProgressResponse{LastSeq: big},
		&ListReportsRequest{Limit: 7},
		&ListReportsResponse{Reports: []*Report{{Id: big, Kind: ReportKind_REPORT_KIND_FLUSHED, Path: "p", KeyLo: 0, KeyHi: 1<<20 - 1}, {Id: 2, Kind: ReportKind_REPORT_KIND_ADOPTED, Path: "q", KeyLo: 1, KeyHi: 2}}},
		&AckReportsRequest{Ids: []uint64{big, 2}},
		&AckReportsResponse{},
		&ObjectMarks{Path: "p", Needed: []*KeySpan{{Lo: 0, Hi: 1<<32 - 1}}, Flushed: []*KeySpan{{Lo: 3, Hi: 4}}, Adopted: []*KeySpan{{Lo: 1, Hi: 5}}},
		&DeletableObject{Path: "p", CompletedAt: 1 << 60},
		&RunGCRequest{RetainNanos: 1 << 40},
		&RunGCResponse{PurgedSlices: 2},
		&AdvanceStreamsRequest{Streams: []*StreamThrough{{Tenant: "t", Id: big, Through: big - 1}, {Tenant: "u", Id: 1, Through: 1}}},
		&AdvanceStreamsResponse{Advanced: 3},
		&GetStreamProgressRequest{Streams: []*TenantStream{{Tenant: "t", Id: big}, {Tenant: "u", Id: 0}}},
		&GetStreamProgressResponse{Through: []uint64{big, 0, 7}, Finalized: big - 3},
		&TenantStream{Tenant: "t", Id: big},
		&StreamThrough{Tenant: "t", Id: big, Through: big - 1},
		&Slice{Seq: big, ObjectPath: "p", Offset: 1, Length: 2, KeyLo: 3, KeyHi: 4, AdoptedAt: 5, FinalizedAt: 6},
		&StreamProgress{Through: big},
		&Counters{Clock: 1 << 62, NextSeq: big},

		// Indexer
		&KnownStreamsRequest{Unit: unit, Ids: []uint64{big, 1}},
		&KnownStreamsResponse{Known: []bool{true, false}},
		&AddStreamsRequest{Unit: unit, Streams: []*StreamDef{{Id: big, Labels: `{a="b"}`}}},
		&AddStreamsResponse{Added: 2},
		&AddChunksRequest{Unit: unit, Streams: []*StreamChunks{{Id: big, Chunks: []*ChunkRef{{From: -1, Through: 1 << 62, Entries: 3, Size: 1 << 33, Checksum: 1<<32 - 1}}}}},
		&AddChunksResponse{Added: 4},
		&SelectChunksRequest{Unit: unit, Matchers: []*Matcher{{Name: "a", Type: MatchType_MATCH_TYPE_NOT_REGEXP, Value: "x.*"}}, StartNs: -1, EndNs: 1 << 62, Limit: 7, Cursor: []byte{0, 1, 255}},
		&SelectChunksResponse{Streams: []*SelectedStream{{Id: big, Labels: `{a="b"}`, Chunks: []*ChunkRef{{From: 2, Through: 3, Entries: 1, Size: 1, Checksum: 9}}}}, NextCursor: []byte{1, 2}},
		&UnitMeta{NextOrdinal: 1<<32 - 1, Key: 1 << 31},
		&IndexedStream{Id: big, Labels: `{a="b"}`},
		&Bitmap{Data: []byte{1, 2, 3}},
		&IndexedChunk{Through: 1 << 61, Entries: 3, Size: 1 << 33},
	}
	for _, m := range samples {
		name := reflect.TypeOf(m).Elem().Name()
		b, err := m.MarshalBinary()
		require.NoError(t, err, name)
		out := reflect.New(reflect.TypeOf(m).Elem()).Interface().(message)
		require.NoError(t, out.UnmarshalBinary(b), name)
		require.True(t, proto.Equal(m, out), name)
	}
}

func TestValidateRejectsBadRequests(t *testing.T) {
	over := make([]uint64, MaxObjectStreams+1)
	tooMany := make([]*ChunkRef, MaxBatch+1)
	for i := range tooMany {
		tooMany[i] = &ChunkRef{From: 1, Through: 2, Entries: 1, Size: 1}
	}
	unit := &UnitRef{Tenant: "t"}
	reg := []*StreamReg{{Labels: "{}"}}
	tooManyThrough := make([]*StreamThrough, MaxBatch+1)
	for i := range tooManyThrough {
		tooManyThrough[i] = &StreamThrough{Tenant: "t", Id: uint64(i), Through: 1}
	}
	tooManyRefs := make([]*TenantStream, MaxBatch+1)
	for i := range tooManyRefs {
		tooManyRefs[i] = &TenantStream{Tenant: "t", Id: uint64(i)}
	}
	ok := &BucketRange{Bucket: 0, Offset: 10, Length: 5}
	for name, r := range map[string]interface{ Validate() error }{
		"lookup: no tenant":         &LookupStreamsRequest{Streams: reg},
		"lookup: no streams":        &LookupStreamsRequest{Tenant: "t"},
		"lookup: empty labels":      &LookupStreamsRequest{Tenant: "t", Streams: []*StreamReg{{}}},
		"resolve: no tenant":        &ResolveStreamsRequest{Streams: reg},
		"resolve: empty labels":     &ResolveStreamsRequest{Tenant: "t", Streams: []*StreamReg{{}}},
		"get: no streams":           &GetStreamsRequest{Tenant: "t"},
		"get: no tenant":            &GetStreamsRequest{Streams: []*StreamRef{{}}},
		"touch: none":               &TouchStreamsRequest{},
		"touch: no tenant":          &TouchStreamsRequest{Streams: []*TouchedStream{{Id: 1}}},
		"touch: negative last_seen": &TouchStreamsRequest{Streams: []*TouchedStream{{Tenant: "t", LastSeen: -1}}},
		"evict: zero":               &EvictStreamsRequest{},
		"evict: bad limit":          &EvictStreamsRequest{EvictAfterNanos: 1, Limit: -1},
		"evict: negative active":    &EvictStreamsRequest{EvictAfterNanos: 1, ActiveAfterNanos: -1},

		"register object: no path":                             one(&ObjectRegistration{Size: 20, Bits: 10, Buckets: []*BucketRange{ok}}),
		"register object: long path":                           one(&ObjectRegistration{Path: strings.Repeat("p", MaxPathLen+1), Size: 20, Bits: 10, Buckets: []*BucketRange{ok}}),
		"register object: no size":                             one(&ObjectRegistration{Path: "p", Bits: 10, Buckets: []*BucketRange{ok}}),
		"register object: no buckets":                          one(&ObjectRegistration{Path: "p", Size: 20, Bits: 10}),
		"register object: no bits":                             one(&ObjectRegistration{Path: "p", Size: 20, Buckets: []*BucketRange{ok}}),
		"register object: few bits":                            one(&ObjectRegistration{Path: "p", Size: 20, Bits: 5, Buckets: []*BucketRange{ok}}),
		"register object: many bits":                           one(&ObjectRegistration{Path: "p", Size: 20, Bits: 17, Buckets: []*BucketRange{ok}}),
		"register object: bad bucket":                          one(&ObjectRegistration{Path: "p", Size: 20, Bits: 10, Buckets: []*BucketRange{{Bucket: 1024, Offset: 0, Length: 1}}}),
		"register object: a nil bucket":                        one(&ObjectRegistration{Path: "p", Size: 20, Bits: 10, Buckets: []*BucketRange{nil}}),
		"register object: unordered":                           one(&ObjectRegistration{Path: "p", Size: 30, Bits: 10, Buckets: []*BucketRange{{Bucket: 5, Offset: 0, Length: 5}, {Bucket: 4, Offset: 5, Length: 5}}}),
		"register object: repeated":                            one(&ObjectRegistration{Path: "p", Size: 30, Bits: 10, Buckets: []*BucketRange{{Bucket: 5, Offset: 0, Length: 5}, {Bucket: 5, Offset: 5, Length: 5}}}),
		"register object: gap":                                 one(&ObjectRegistration{Path: "p", Size: 30, Bits: 10, Buckets: []*BucketRange{{Bucket: 1, Offset: 0, Length: 5}, {Bucket: 2, Offset: 6, Length: 5}}}),
		"register object: past size":                           one(&ObjectRegistration{Path: "p", Size: 12, Bits: 10, Buckets: []*BucketRange{ok}}),
		"register object: a negative offset":                   one(&ObjectRegistration{Path: "p", Size: 20, Bits: 10, Buckets: []*BucketRange{{Bucket: 1, Offset: -1, Length: 5}}}),
		"register object: an empty bucket":                     one(&ObjectRegistration{Path: "p", Size: 20, Bits: 10, Buckets: []*BucketRange{{Bucket: 1, Offset: 0}}}),
		"register: none":                                       &RegisterObjectsRequest{},
		"register: too many":                                   &RegisterObjectsRequest{Objects: sameRoute(MaxObjectsPerRegistration + 1)},
		"register: a nil object":                               &RegisterObjectsRequest{Objects: []*ObjectRegistration{nil}},
		"register: a nil object last":                          &RegisterObjectsRequest{Objects: []*ObjectRegistration{object("staging/r/0.cpb"), nil}},
		"register: a nil object first":                         &RegisterObjectsRequest{Objects: []*ObjectRegistration{nil, object("staging/r/0.cpb")}},
		"register: a path twice":                               &RegisterObjectsRequest{Objects: []*ObjectRegistration{object("staging/r/0.cpb"), object("staging/r/1.cpb"), object("staging/r/0.cpb")}},
		"register: a path twice, adjacent":                     &RegisterObjectsRequest{Objects: []*ObjectRegistration{object("p"), object("p")}},
		"register: another route":                              &RegisterObjectsRequest{Objects: []*ObjectRegistration{object("staging/r/0.cpb"), object("staging/s/1.cpb")}},
		"register: another route, last":                        &RegisterObjectsRequest{Objects: []*ObjectRegistration{object("staging/r/0.cpb"), object("staging/r/1.cpb"), object("staging/rr/2.cpb")}},
		"register: another route, first":                       &RegisterObjectsRequest{Objects: []*ObjectRegistration{object("staging/s/0.cpb"), object("staging/r/1.cpb"), object("staging/r/2.cpb")}},
		"register: paths of two elements are their own routes": &RegisterObjectsRequest{Objects: []*ObjectRegistration{object("staging/a"), object("staging/b")}},
		"register: a bad object first":                         &RegisterObjectsRequest{Objects: []*ObjectRegistration{{Path: "staging/r/0.cpb", Size: 20, Bits: 5, Buckets: []*BucketRange{ok}}, object("staging/r/1.cpb"), object("staging/r/2.cpb")}},
		"register: a bad object middle":                        &RegisterObjectsRequest{Objects: []*ObjectRegistration{object("staging/r/0.cpb"), {Path: "staging/r/1.cpb", Size: 1, Bits: 10, Buckets: []*BucketRange{ok}}, object("staging/r/2.cpb")}},
		"register: a bad object last":                          &RegisterObjectsRequest{Objects: []*ObjectRegistration{object("staging/r/0.cpb"), object("staging/r/1.cpb"), {Path: "staging/r/2.cpb", Size: 20, Bits: 10}}},
		"list pending: bad range":                              &ListPendingRequest{KeyLo: 5, KeyHi: 4},
		"list pending: bad limit":                              &ListPendingRequest{KeyHi: 1, Limit: -1},
		"list pending: long after":                             &ListPendingRequest{KeyHi: 1, After: make([]byte, MaxPathLen+2)},
		"report: nothing":                                      &ReportSlicesRequest{},
		"report: no path":                                      &ReportSlicesRequest{Flushed: []*SliceMark{{KeyLo: 0, KeyHi: 1<<20 - 1}}},
		"report: no path (adopted)":                            &ReportSlicesRequest{Adopted: []*SliceMark{{KeyLo: 0, KeyHi: 1}}},
		"report: backwards range":                              &ReportSlicesRequest{Flushed: []*SliceMark{{Path: "p", KeyLo: 1 << 20, KeyHi: 1<<20 - 1}}},
		"report: nil mark":                                     &ReportSlicesRequest{Flushed: []*SliceMark{nil}},
		"report: too many":                                     &ReportSlicesRequest{Flushed: make([]*SliceMark, MaxBatch+1)},
		"report: too many together":                            &ReportSlicesRequest{Flushed: make([]*SliceMark, MaxBatch), Adopted: make([]*SliceMark, 1)},
		"deletable: bad limit":                                 &ListDeletableObjectsRequest{Limit: MaxBatch + 1},
		"drop: none":                                           &DropObjectsRequest{},
		"drop: empty path":                                     &DropObjectsRequest{Paths: []string{"p", ""}},
		"drop: too many":                                       &DropObjectsRequest{Paths: make([]string, MaxBatch+1)},
		"list reports: bad limit":                              &ListReportsRequest{Limit: -1},
		"ack: none":                                            &AckReportsRequest{},
		"ack: id 0":                                            &AckReportsRequest{Ids: []uint64{3, 0}},
		"ack: too many":                                        &AckReportsRequest{Ids: make([]uint64, MaxBatch+1)},

		"adopt: none":          &AdoptSlicesRequest{},
		"adopt: nil slice":     &AdoptSlicesRequest{Slices: []*StagedSlice{nil}},
		"adopt: no path":       &AdoptSlicesRequest{Slices: []*StagedSlice{{Length: 1}}},
		"adopt: zero length":   &AdoptSlicesRequest{Slices: []*StagedSlice{{Path: "p"}}},
		"adopt: bad key range": &AdoptSlicesRequest{Slices: []*StagedSlice{{Path: "p", Length: 1, KeyLo: 5, KeyHi: 4}}},
		"adopt: too many":      &AdoptSlicesRequest{Slices: make([]*StagedSlice, MaxBatch+1)},
		"finalize through: 0":  &FinalizeThroughRequest{},
		"gc: negative":         &RunGCRequest{RetainNanos: -1},

		"advance: none":            &AdvanceStreamsRequest{},
		"advance: nil stream":      &AdvanceStreamsRequest{Streams: []*StreamThrough{{Tenant: "t", Id: 1, Through: 1}, nil}},
		"advance: no tenant":       &AdvanceStreamsRequest{Streams: []*StreamThrough{{Id: 1, Through: 1}}},
		"advance: no tenant late":  &AdvanceStreamsRequest{Streams: []*StreamThrough{{Tenant: "t", Id: 1, Through: 1}, {Id: 2, Through: 1}}},
		"advance: through 0":       &AdvanceStreamsRequest{Streams: []*StreamThrough{{Tenant: "t", Id: 1}}},
		"advance: through 0 late":  &AdvanceStreamsRequest{Streams: []*StreamThrough{{Tenant: "t", Id: 1, Through: 5}, {Tenant: "t", Id: 2}}},
		"advance: too many":        &AdvanceStreamsRequest{Streams: tooManyThrough},
		"progress: none":           &GetStreamProgressRequest{},
		"progress: nil stream":     &GetStreamProgressRequest{Streams: []*TenantStream{{Tenant: "t", Id: 1}, nil}},
		"progress: no tenant":      &GetStreamProgressRequest{Streams: []*TenantStream{{Id: 1}}},
		"progress: no tenant late": &GetStreamProgressRequest{Streams: []*TenantStream{{Tenant: "t", Id: 1}, {Id: 2}}},
		"progress: too many":       &GetStreamProgressRequest{Streams: tooManyRefs},

		"known: too many":          &KnownStreamsRequest{Unit: unit, Ids: over},
		"add streams: none":        &AddStreamsRequest{Unit: unit},
		"add streams: no labels":   &AddStreamsRequest{Unit: unit, Streams: []*StreamDef{{Id: 1}}},
		"add chunks: none":         &AddChunksRequest{Unit: unit},
		"add chunks: empty stream": &AddChunksRequest{Unit: unit, Streams: []*StreamChunks{{Id: 1}}},
		"add chunks: backwards":    &AddChunksRequest{Unit: unit, Streams: []*StreamChunks{{Id: 1, Chunks: []*ChunkRef{{From: 5, Through: 4, Entries: 1, Size: 1}}}}},
		"add chunks: no entries":   &AddChunksRequest{Unit: unit, Streams: []*StreamChunks{{Id: 1, Chunks: []*ChunkRef{{From: 1, Through: 2, Size: 1}}}}},
		"add chunks: no size":      &AddChunksRequest{Unit: unit, Streams: []*StreamChunks{{Id: 1, Chunks: []*ChunkRef{{From: 1, Through: 2, Entries: 1}}}}},
		"add chunks: nil chunk":    &AddChunksRequest{Unit: unit, Streams: []*StreamChunks{{Id: 1, Chunks: []*ChunkRef{nil}}}},
		"add chunks: too many":     &AddChunksRequest{Unit: unit, Streams: []*StreamChunks{{Id: 1, Chunks: tooMany}}},
		"select: no matchers":      &SelectChunksRequest{Unit: unit},
		"select: end before start": &SelectChunksRequest{Unit: unit, Matchers: []*Matcher{{Name: "a"}}, StartNs: 5, EndNs: 1},
		"select: bad type":         &SelectChunksRequest{Unit: unit, Matchers: []*Matcher{{Name: "a", Type: 9}}},
		"select: bad limit":        &SelectChunksRequest{Unit: unit, Matchers: []*Matcher{{Name: "a", Type: MatchType_MATCH_TYPE_EQUAL}}, Limit: MaxBatch + 1},
		"unit: negative bucket":    &KnownStreamsRequest{Unit: &UnitRef{Tenant: "t", Bucket: -1}},
		"unit: missing":            &KnownStreamsRequest{},
	} {
		require.Error(t, r.Validate(), name)
	}
}

func TestValidateAcceptsGoodRequests(t *testing.T) {
	batchThrough := make([]*StreamThrough, MaxBatch)
	batchRefs := make([]*TenantStream, MaxBatch)
	for i := range batchThrough {
		batchThrough[i] = &StreamThrough{Tenant: "t", Id: uint64(i), Through: 1}
		batchRefs[i] = &TenantStream{Tenant: "t", Id: uint64(i)}
	}
	for name, r := range map[string]interface{ Validate() error }{
		"register object":          one(&ObjectRegistration{Path: "p", Size: 20, Bits: 10, Buckets: []*BucketRange{{Bucket: 3, Offset: 8, Length: 5}, {Bucket: 9, Offset: 13, Length: 7}}}),
		"register, 16 bits":        one(&ObjectRegistration{Path: "p", Size: 20, Bits: 16, Buckets: []*BucketRange{{Bucket: 65535, Offset: 8, Length: 5}}}),
		"register, 6 bits":         one(&ObjectRegistration{Path: "p", Size: 20, Bits: 6, Buckets: []*BucketRange{{Bucket: 63, Offset: 8, Length: 5}}}),
		"register, a staging path": one(object("staging/r/0.cpb")),
		"register, a path that is its own route is of the route it is": two(object("staging/r/0.cpb"), object("r")),
		"register, the longest path":                                   one(object(strings.Repeat("p", MaxPathLen))),
		"register, a batch of a route":                                 &RegisterObjectsRequest{Objects: sameRoute(4)},
		"register, the biggest batch":                                  &RegisterObjectsRequest{Objects: sameRoute(MaxObjectsPerRegistration)},
		"register, a route in other paths":                             &RegisterObjectsRequest{Objects: []*ObjectRegistration{object("staging/r/0.cpb"), object("other/r/1.cpb"), object("x/r/y/z/2.cpb"), object("/r/"), object("a/r/")}},
		"register, objects of other bits": &RegisterObjectsRequest{Objects: []*ObjectRegistration{
			{Path: "staging/r/0.cpb", Size: 20, Bits: 6, Buckets: []*BucketRange{{Bucket: 63, Offset: 8, Length: 5}}},
			{Path: "staging/r/1.cpb", Size: 20, Bits: 16, Buckets: []*BucketRange{{Bucket: 65535, Offset: 8, Length: 5}}},
		}},
		"list pending":      &ListPendingRequest{KeyLo: 1 << 20, KeyHi: 1<<21 + 5, After: []byte{3, 'p'}, Limit: 10},
		"adopt":             &AdoptSlicesRequest{Slices: []*StagedSlice{{Path: "p", Length: 1}, {Path: "q", Length: 1, KeyLo: 3, KeyHi: 9}}},
		"report":            &ReportSlicesRequest{Flushed: []*SliceMark{{Path: "p", KeyLo: 0, KeyHi: 1<<20 - 1}, {Path: "q", KeyLo: 7, KeyHi: 1<<32 - 1}}, Adopted: []*SliceMark{{Path: "p", KeyLo: 1, KeyHi: 2}}},
		"report, adopted":   &ReportSlicesRequest{Adopted: []*SliceMark{{Path: "p", KeyLo: 1, KeyHi: 2}}},
		"drop":              &DropObjectsRequest{Paths: []string{"p", "q"}},
		"ack":               &AckReportsRequest{Ids: []uint64{1, 7}},
		"finalize through":  &FinalizeThroughRequest{Seq: 9},
		"advance":           &AdvanceStreamsRequest{Streams: []*StreamThrough{{Tenant: "t", Id: 0, Through: 1}, {Tenant: "t", Id: 1<<64 - 1, Through: 1<<64 - 1}, {Tenant: "t", Id: 0, Through: 1}}},
		"advance, a batch":  &AdvanceStreamsRequest{Streams: batchThrough},
		"progress":          &GetStreamProgressRequest{Streams: []*TenantStream{{Tenant: "t"}, {Tenant: "u", Id: 1<<64 - 1}, {Tenant: "t"}}},
		"progress, a batch": &GetStreamProgressRequest{Streams: batchRefs},
	} {
		require.NoError(t, r.Validate(), name)
	}
}

// A Distributor cuts a buffer into a power of two of objects, and a batch is one Raft entry: the bound is part of the contract.
func TestMaxObjectsPerRegistrationIsPinned(t *testing.T) {
	require.Equal(t, 64, MaxObjectsPerRegistration)
}

func TestShardKeyIsTheRoutingKeyOfTheRequest(t *testing.T) {
	// the IdService is routed by the hash of (tenant, partition): the three requests that name a partition of a tenant. TouchStreams and
	// EvictStreams name their shard and have no key.
	for _, partition := range []uint32{0, 1, 511} {
		want := sharding.ByPartition("t", partition)
		require.EqualValues(t, want, (&ResolveStreamsRequest{Tenant: "t", Partition: partition, Streams: []*StreamReg{{Labels: `{a="b"}`}}}).ShardKey())
		require.EqualValues(t, want, (&LookupStreamsRequest{Tenant: "t", Partition: partition, Streams: []*StreamReg{{Labels: `{a="b"}`}}}).ShardKey())
		require.EqualValues(t, want, (&GetStreamsRequest{Tenant: "t", Partition: partition, Streams: []*StreamRef{{Id: 1 << 40}}}).ShardKey())
	}
	require.NotEqualValues(t, (&ResolveStreamsRequest{Tenant: "t"}).ShardKey(), (&ResolveStreamsRequest{Tenant: "u"}).ShardKey(), "another tenant")
	require.NotEqualValues(t, (&ResolveStreamsRequest{Tenant: "t"}).ShardKey(), (&ResolveStreamsRequest{Tenant: "t", Partition: 1}).ShardKey(), "another partition")
	require.EqualValues(t, 5, (&KnownStreamsRequest{Unit: &UnitRef{Key: 5}}).ShardKey())
	require.EqualValues(t, 5, (&AddStreamsRequest{Unit: &UnitRef{Key: 5}}).ShardKey())
	require.EqualValues(t, 0, (&SelectChunksRequest{}).ShardKey()) // a nil unit has key 0
	// the StagingService is sharded by the hash of the route of the object path: RegisterObjects is the one routed method,
	// by the key of the first path of the batch
	require.EqualValues(t, sharding.ByObject("x"), (&RegisterObjectsRequest{Objects: []*ObjectRegistration{{Path: "x"}}}).ShardKey())
	require.NotEqualValues(t, (&RegisterObjectsRequest{Objects: []*ObjectRegistration{{Path: "x"}}}).ShardKey(), (&RegisterObjectsRequest{Objects: []*ObjectRegistration{{Path: "y"}}}).ShardKey())
	require.EqualValues(t, 0, (&RegisterObjectsRequest{}).ShardKey(), "an empty batch, which the validator refuses, has key 0")
	require.EqualValues(t, sharding.ByObject(""), (&RegisterObjectsRequest{Objects: []*ObjectRegistration{nil}}).ShardKey(), "a nil first object does not panic")

	batch := &RegisterObjectsRequest{Objects: sameRoute(MaxObjectsPerRegistration)}
	require.NoError(t, batch.Validate())
	want := sharding.ByObject("staging/route-7/0.cpb")
	require.EqualValues(t, want, batch.ShardKey(), "the key of a batch is the hash of its route")
	for _, o := range batch.Objects {
		require.EqualValues(t, want, sharding.ByObject(o.Path), "every object of a valid batch is routed to the shard of the batch: %s", o.Path)
	}
	// the key of the batch is the key of its first path, and not a function of the others
	require.EqualValues(t, want, (&RegisterObjectsRequest{Objects: batch.Objects[:1]}).ShardKey())
	require.EqualValues(t, want, (&RegisterObjectsRequest{Objects: batch.Objects[len(batch.Objects)-1:]}).ShardKey())
	require.NotEqualValues(t, want, (&RegisterObjectsRequest{Objects: []*ObjectRegistration{object("staging/route-8/0.cpb")}}).ShardKey())
	// a batch that is not one (two routes, which the validator refuses) is routed by its first path, as the design says
	mixed := &RegisterObjectsRequest{Objects: []*ObjectRegistration{object("staging/route-8/0.cpb"), object("staging/route-9/0.cpb")}}
	require.Error(t, mixed.Validate())
	require.EqualValues(t, sharding.ByObject("staging/route-8/0.cpb"), mixed.ShardKey())
	require.NotEqualValues(t, sharding.ByObject("staging/route-9/0.cpb"), mixed.ShardKey())
}

// object is a valid registration of a path.
func object(path string) *ObjectRegistration {
	return &ObjectRegistration{Path: path, Size: 20, Bits: 10, Buckets: []*BucketRange{{Bucket: 3, Offset: 8, Length: 5}}}
}

// one is a batch of one registration.
func one(o *ObjectRegistration) *RegisterObjectsRequest {
	return &RegisterObjectsRequest{Objects: []*ObjectRegistration{o}}
}

// two is a batch of two registrations.
func two(a, b *ObjectRegistration) *RegisterObjectsRequest {
	return &RegisterObjectsRequest{Objects: []*ObjectRegistration{a, b}}
}

// sameRoute is n valid registrations of the paths of one route.
func sameRoute(n int) []*ObjectRegistration {
	out := make([]*ObjectRegistration, n)
	for i := range out {
		out[i] = object(fmt.Sprintf("staging/route-7/%d.cpb", i))
	}
	return out
}
