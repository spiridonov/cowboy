package loki

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/grafana/loki/v3/pkg/logproto"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/chunk"
	"github.com/spiridonov/cowboy/pkg/distributor"
	"github.com/spiridonov/cowboy/pkg/querier"
	"github.com/spiridonov/cowboy/pkg/structmeta"
)

func withMeta(e logproto.Entry, pairs ...string) logproto.Entry {
	for i := 0; i+1 < len(pairs); i += 2 {
		e.StructuredMetadata = append(e.StructuredMetadata, logproto.LabelAdapter{Name: pairs[i], Value: pairs[i+1]})
	}
	return e
}

// The structured metadata of an entry of a native push is kept with the line, in its packed form, whatever order the client sent it in.
func TestStructuredMetadataOfAProtobufPushIsKept(t *testing.T) {
	e := withMeta(entry(9, "with metadata"), "trace_id", "abc", "pod", "p-1")
	got, err := decodePush(httptest.NewRecorder(), pushRequest(protobufPush(t, stream(`{a="b"}`, e, entry(10, "without"))), nativeHeaders...))
	require.NoError(t, err)
	want := structmeta.Pack([]structmeta.Pair{{Name: "pod", Value: "p-1"}, {Name: "trace_id", Value: "abc"}})
	require.Equal(t, []distributor.Entry{{Ts: 9, Line: "with metadata", Meta: want}, {Ts: 10, Line: "without"}}, got[0].Entries)
}

func TestStructuredMetadataOfAJSONPushIsTheThirdElementOfAValue(t *testing.T) {
	body := `{"streams":[{"stream":{"a":"b"},"values":[["9","with metadata",{"trace_id":"abc","pod":"p-1"}],["10","without"],["11","empty",{}]]}]}`
	got, err := decodePush(httptest.NewRecorder(), pushRequest([]byte(body)))
	require.NoError(t, err)
	want := structmeta.Pack([]structmeta.Pair{{Name: "pod", Value: "p-1"}, {Name: "trace_id", Value: "abc"}})
	require.Equal(t, []distributor.Entry{{Ts: 9, Line: "with metadata", Meta: want}, {Ts: 10, Line: "without"}, {Ts: 11, Line: "empty"}}, got[0].Entries)

	for name, bad := range map[string]string{
		"a string":            `{"streams":[{"stream":{"a":"b"},"values":[["9","x","text"]]}]}`,
		"a value that is not": `{"streams":[{"stream":{"a":"b"},"values":[["9","x",{"k":1}]]}]}`,
		"an empty name":       `{"streams":[{"stream":{"a":"b"},"values":[["9","x",{"":"v"}]]}]}`,
	} {
		_, err := decodePush(httptest.NewRecorder(), pushRequest([]byte(bad)))
		require.Error(t, err, name)
	}
}

func TestStructuredMetadataOverTheLimitsIsRefused(t *testing.T) {
	var many []string
	for i := 0; i < maxMetaPairs+1; i++ {
		many = append(many, "k"+strings.Repeat("x", i%7)+string(rune('a'+i%26))+string(rune('A'+i/26)), "v")
	}
	for name, e := range map[string]logproto.Entry{
		"too many pairs": withMeta(entry(1, "x"), many...),
		"too big":        withMeta(entry(1, "x"), "k", strings.Repeat("v", maxMetaBytes+1)),
		"an empty name":  withMeta(entry(1, "x"), "", "v"),
		"a long name":    withMeta(entry(1, "x"), strings.Repeat("n", maxMetaNameBytes+1), "v"),
	} {
		_, err := decodePush(httptest.NewRecorder(), pushRequest(protobufPush(t, stream(`{a="b"}`, e)), nativeHeaders...))
		require.Error(t, err, name)
	}
	// at the limits it is accepted
	_, err := decodePush(httptest.NewRecorder(), pushRequest(protobufPush(t, stream(`{a="b"}`, withMeta(entry(1, "x"), many[:2*maxMetaPairs]...))), nativeHeaders...))
	require.NoError(t, err)
}

func result() []querier.Stream {
	m1 := structmeta.Pack([]structmeta.Pair{{Name: "trace_id", Value: "abc"}})
	m2 := structmeta.Pack([]structmeta.Pair{{Name: "trace_id", Value: "def"}, {Name: "app", Value: "meta-app"}})
	return []querier.Stream{{Labels: `{app="web"}`, Entries: []chunk.Entry{{Ts: 1, Line: "a", Meta: m1}, {Ts: 2, Line: "b"}, {Ts: 3, Line: "c", Meta: m1}, {Ts: 4, Line: "d", Meta: m2}}}}
}

// Without a flag the metadata is among the labels of the stream, as Loki has it: the lines that differ in it are streams of their own.
func TestQueryResultsPutMetadataAmongTheLabelsByDefault(t *testing.T) {
	out, err := encodeStreams(result(), false)
	require.NoError(t, err)
	require.Len(t, out.Data.Result, 3)
	byTrace := map[string][][]any{}
	for _, rs := range out.Data.Result {
		byTrace[rs.Stream["trace_id"]] = rs.Values
		require.Equal(t, "web", func() string {
			if rs.Stream["app"] == "meta-app" {
				return "web" // taken: kept, and the metadata's is app_extracted
			}
			return rs.Stream["app"]
		}())
	}
	require.Equal(t, [][]any{{"1", "a"}, {"3", "c"}}, byTrace["abc"])
	require.Equal(t, [][]any{{"2", "b"}}, byTrace[""])
	require.Equal(t, [][]any{{"4", "d"}}, byTrace["def"])
	for _, rs := range out.Data.Result {
		if rs.Stream["trace_id"] == "def" {
			require.Equal(t, "web", rs.Stream["app"])
			require.Equal(t, "meta-app", rs.Stream["app_extracted"])
		}
	}
}

// With categorize-labels the stream is the stream, and a line that has metadata says it as a third element.
func TestQueryResultsCategorizeMetadataWhenAsked(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range", nil)
	require.False(t, wantsCategorized(r))
	r.Header.Set("X-Loki-Response-Encoding-Flags", "other, categorize-labels")
	require.True(t, wantsCategorized(r))
	out, err := encodeStreams(result(), true)
	require.NoError(t, err)
	require.Len(t, out.Data.Result, 1)
	require.Equal(t, map[string]string{"app": "web"}, out.Data.Result[0].Stream)
	vs := out.Data.Result[0].Values
	require.Len(t, vs, 4)
	require.Equal(t, []any{"1", "a", map[string]map[string]string{"structuredMetadata": {"trace_id": "abc"}}}, vs[0])
	require.Equal(t, []any{"2", "b"}, vs[1])
	require.Equal(t, []any{"4", "d", map[string]map[string]string{"structuredMetadata": {"trace_id": "def", "app": "meta-app"}}}, vs[3])
}
