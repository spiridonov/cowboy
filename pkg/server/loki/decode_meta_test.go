package loki

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/grafana/loki/v3/pkg/logproto"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/distributor"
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
