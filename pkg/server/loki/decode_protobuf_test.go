package loki

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/stretchr/testify/require"

	"github.com/grafana/loki/v3/pkg/logproto"

	"github.com/spiridonov/cowboy/pkg/distributor"
)

// protobufPush is a push request in Loki's native format: protobuf, in one block of snappy.
func protobufPush(t testing.TB, streams ...logproto.Stream) []byte {
	t.Helper()
	raw, err := (&logproto.PushRequest{Streams: streams}).Marshal()
	require.NoError(t, err)
	return snappy.Encode(nil, raw)
}

func stream(labels string, entries ...logproto.Entry) logproto.Stream {
	return logproto.Stream{Labels: labels, Entries: entries}
}

func entry(ns int64, line string) logproto.Entry {
	return logproto.Entry{Timestamp: time.Unix(0, ns).UTC(), Line: line}
}

// pushRequest is a POST of a body with these headers (name, value pairs).
func pushRequest(body []byte, headers ...string) *http.Request {
	r := httptest.NewRequest("POST", "/loki/api/v1/push", bytes.NewReader(body))
	for i := 0; i+1 < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	return r
}

var nativeHeaders = []string{"Content-Type", "application/x-protobuf", "Content-Encoding", "snappy"}

func TestAProtobufPushIsDecodedLikeTheJSONOneOfTheSameData(t *testing.T) {
	body := protobufPush(t,
		stream(`{app="web", env="prod"}`, entry(1700000000000000000, "hello"), entry(1700000000000000001, "world")),
		stream(`{app="db"}`, entry(1700000000000000002, "")),
	)
	got, err := decodePush(httptest.NewRecorder(), pushRequest(body, nativeHeaders...))
	require.NoError(t, err)

	jsonBody := `{"streams":[{"stream":{"app":"web","env":"prod"},"values":[["1700000000000000000","hello"],["1700000000000000001","world"]]},` +
		`{"stream":{"app":"db"},"values":[["1700000000000000002",""]]}]}`
	want, err := decodePush(httptest.NewRecorder(), pushRequest([]byte(jsonBody), "Content-Type", "application/json"))
	require.NoError(t, err)
	require.Equal(t, want, got, "the same streams, entries, timestamps and lines from either format")
	require.Len(t, got, 2)
	require.Equal(t, map[string]string{"app": "web", "env": "prod"}, got[0].Labels)
	require.EqualValues(t, 1700000000000000001, got[0].Entries[1].Ts)
}

// What marks a push as protobuf is either header; with neither it is JSON, as it was before there was a protobuf one (curl -d, whose
// Content-Type is a form, and the clients that set none, send JSON).
func TestTheFormatOfAPushFollowsItsHeaders(t *testing.T) {
	proto := protobufPush(t, stream(`{a="b"}`, entry(5, "x")))
	jsonBody := []byte(`{"streams":[{"stream":{"a":"b"},"values":[["5","x"]]}]}`)
	want := []distributor.Stream{{Labels: map[string]string{"a": "b"}, Entries: []distributor.Entry{{Ts: 5, Line: "x"}}}}

	for name, tc := range map[string]struct {
		body    []byte
		headers []string
	}{
		"protobuf, both headers (xk6-loki, promtail)": {proto, nativeHeaders},
		"protobuf, the content type only":             {proto, []string{"Content-Type", "application/x-protobuf"}},
		"protobuf, snappy only":                       {proto, []string{"Content-Encoding", "snappy"}},
		"protobuf, a content type with parameters":    {proto, []string{"Content-Type", "application/x-protobuf; proto=logproto.PushRequest"}},
		"json":                             {jsonBody, []string{"Content-Type", "application/json"}},
		"json, with a charset":             {jsonBody, []string{"Content-Type", "application/json; charset=utf-8"}},
		"json, no content type":            {jsonBody, nil},
		"json, the form type curl -d sets": {jsonBody, []string{"Content-Type", "application/x-www-form-urlencoded"}},
	} {
		got, err := decodePush(httptest.NewRecorder(), pushRequest(tc.body, tc.headers...))
		require.NoError(t, err, name)
		require.Equal(t, want, got, name)
	}

	// JSON may still be gzipped
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	_, _ = zw.Write(jsonBody)
	require.NoError(t, zw.Close())
	got, err := decodePush(httptest.NewRecorder(), pushRequest(gz.Bytes(), "Content-Type", "application/json", "Content-Encoding", "gzip"))
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// The labels of a stream are a string, in the order and the spacing that the client likes.
func TestTheLabelsOfAProtobufStreamAreReadAsClientsWriteThem(t *testing.T) {
	for in, want := range map[string]map[string]string{
		`{app="web", env="prod"}`:       {"app": "web", "env": "prod"},
		`{env="prod",app="web"}`:        {"app": "web", "env": "prod"},
		`{a="1"}`:                       {"a": "1"},
		`{path="/a \"b\" c", n="x\\y"}`: {"path": `/a "b" c`, "n": `x\y`},
		`{a="é ü 日本"}`:                  {"a": "é ü 日本"},
		`{a=""}`:                        {"a": ""},
	} {
		got, err := decodePush(httptest.NewRecorder(), pushRequest(protobufPush(t, stream(in, entry(1, "x"))), nativeHeaders...))
		require.NoError(t, err, in)
		require.Equal(t, want, got[0].Labels, in)
	}

	// no labels is decoded, and the Distributor says a stream needs one (400); a label twice and text that is not labels are refused here
	got, err := decodePush(httptest.NewRecorder(), pushRequest(protobufPush(t, stream(`{}`, entry(1, "x"))), nativeHeaders...))
	require.NoError(t, err)
	require.Empty(t, got[0].Labels)
	for _, bad := range []string{`{a="1", a="2"}`, `a="b"`, `{a=b}`, `{a="b"`, ``, `{="b"}`} {
		_, err := decodePush(httptest.NewRecorder(), pushRequest(protobufPush(t, stream(bad, entry(1, "x"))), nativeHeaders...))
		require.Error(t, err, "%q", bad)
	}
	_, err = decodePush(httptest.NewRecorder(), pushRequest(protobufPush(t, stream(strings.Repeat("x", 5000), entry(1, "x"))), nativeHeaders...))
	require.ErrorContains(t, err, "bad labels")
	require.Less(t, len(err.Error()), 300, "an error does not repeat what a client sent at length")
}

func TestTheTimestampsAndLinesOfAProtobufPushSurviveExactly(t *testing.T) {
	binary := string([]byte{0x00, 0x01, 0xff, 0xfe, '\n', '\r', 0x7f})
	long := strings.Repeat("0123456789", 30000) // 300 KB in one line
	body := protobufPush(t, stream(`{a="b"}`,
		entry(0, "the epoch"),
		entry(1700000000123456789, "nanoseconds"),
		entry(1<<62, "far"),
		entry(2, binary),
		entry(3, long),
		entry(4, "ünïcödé 日本語 🙂"),
	))
	got, err := decodePush(httptest.NewRecorder(), pushRequest(body, nativeHeaders...))
	require.NoError(t, err)
	es := got[0].Entries
	require.Len(t, es, 6)
	require.EqualValues(t, 0, es[0].Ts)
	require.EqualValues(t, 1700000000123456789, es[1].Ts)
	require.EqualValues(t, 1<<62, es[2].Ts)
	require.Equal(t, binary, es[3].Line)
	require.Equal(t, long, es[4].Line)
	require.Equal(t, "ünïcödé 日本語 🙂", es[5].Line)

	// before 1970 is a negative timestamp, which the Distributor refuses; after 2262 has no count of nanoseconds
	got, err = decodePush(httptest.NewRecorder(), pushRequest(protobufPush(t, logproto.Stream{Labels: `{a="b"}`, Entries: []logproto.Entry{{Timestamp: time.Date(1960, 1, 1, 0, 0, 0, 0, time.UTC), Line: "old"}}}), nativeHeaders...))
	require.NoError(t, err)
	require.Negative(t, got[0].Entries[0].Ts)
	got, err = decodePush(httptest.NewRecorder(), pushRequest(protobufPush(t, logproto.Stream{Labels: `{a="b"}`, Entries: []logproto.Entry{{Line: "no time at all"}}}), nativeHeaders...))
	require.NoError(t, err)
	require.Negative(t, got[0].Entries[0].Ts, "an entry without a timestamp is the year 1")
	_, err = decodePush(httptest.NewRecorder(), pushRequest(protobufPush(t, logproto.Stream{Labels: `{a="b"}`, Entries: []logproto.Entry{{Timestamp: time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC), Line: "future"}}}), nativeHeaders...))
	require.ErrorContains(t, err, "2262")
}

// Structured metadata has no place in a JSON push either: it is dropped, and what is around it is read.
func TestStructuredMetadataIsDroppedAndTheLineIsKept(t *testing.T) {
	e := entry(9, "with metadata")
	e.StructuredMetadata = []logproto.LabelAdapter{{Name: "trace_id", Value: "abc"}}
	got, err := decodePush(httptest.NewRecorder(), pushRequest(protobufPush(t, stream(`{a="b"}`, e, entry(10, "without"))), nativeHeaders...))
	require.NoError(t, err)
	require.Equal(t, []distributor.Entry{{Ts: 9, Line: "with metadata"}, {Ts: 10, Line: "without"}}, got[0].Entries)
}

func TestAnEmptyProtobufPushIsNothingToStore(t *testing.T) {
	got, err := decodePush(httptest.NewRecorder(), pushRequest(protobufPush(t), nativeHeaders...))
	require.NoError(t, err)
	require.Empty(t, got)
	got, err = decodePush(httptest.NewRecorder(), pushRequest(protobufPush(t, stream(`{a="b"}`)), nativeHeaders...))
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Empty(t, got[0].Entries)
}

func TestProtobufBodiesThatAreNotPushesAreRefused(t *testing.T) {
	valid := protobufPush(t, stream(`{a="b"}`, entry(1, "x")))
	huge := make([]byte, binary.MaxVarintLen64)
	huge = huge[:binary.PutUvarint(huge, 1<<40)] // a block that says it decodes to a terabyte, which snappy cannot even say
	justOver := make([]byte, binary.MaxVarintLen64)
	justOver = justOver[:binary.PutUvarint(justOver, maxPushBody+1)]
	notProto := snappy.Encode(nil, []byte(`{"streams":[]}`)) // valid snappy of text that is not a push request

	for name, tc := range map[string]struct {
		body    []byte
		headers []string
		want    string
	}{
		"an empty body":                                          {nil, nativeHeaders, "snappy"},
		"text that is not snappy":                                {[]byte("hello, this is not a push"), nativeHeaders, "snappy"},
		"snappy cut short":                                       {valid[:len(valid)-3], nativeHeaders, "snappy"},
		"snappy with a flipped byte":                             {flip(valid, len(valid)/2), nativeHeaders, ""},
		"snappy of text, not of a push":                          {notProto, nativeHeaders, "push request"},
		"a block that claims a terabyte (snappy stops at 4 GiB)": {huge, nativeHeaders, "snappy"},
		"a block that claims one byte too many":                  {justOver, nativeHeaders, "limit"},
		"JSON said to be protobuf":                               {[]byte(`{"streams":[]}`), nativeHeaders, "snappy"},
		"another encoding of protobuf":                           {valid, []string{"Content-Type", "application/x-protobuf", "Content-Encoding", "gzip"}, "Content-Encoding"},
	} {
		_, err := decodePush(httptest.NewRecorder(), pushRequest(tc.body, tc.headers...))
		require.Error(t, err, name)
		require.Contains(t, err.Error(), tc.want, name)
	}

	// a body of protobuf that is cut where a field ends or in the middle of one never panics
	raw, err := (&logproto.PushRequest{Streams: []logproto.Stream{stream(`{a="b"}`, entry(1, "one"), entry(2, "two"))}}).Marshal()
	require.NoError(t, err)
	for cut := 0; cut < len(raw); cut++ {
		_, _ = decodePush(httptest.NewRecorder(), pushRequest(snappy.Encode(nil, raw[:cut]), nativeHeaders...))
	}
}

func flip(b []byte, at int) []byte {
	c := append([]byte(nil), b...)
	c[at] ^= 0xff
	return c
}

// A client that sends more than the limit is stopped, whichever format it sent.
func TestABodyOverTheLimitIsRefused(t *testing.T) {
	big := bytes.Repeat([]byte{'x'}, maxPushBody+1)
	_, err := decodePush(httptest.NewRecorder(), pushRequest(big, nativeHeaders...))
	require.Error(t, err)
	_, err = decodePush(httptest.NewRecorder(), pushRequest(big, "Content-Type", "application/json"))
	require.Error(t, err)
}

// A push of the shape the capacity model has for a cell (D33: an object of 44.8 KB decoded per request, about 2 streams, lines of 150 B to 1 KB):
// the cost of reading it in either format, which is what the gateway spends most of its CPU on. Run it with
// go test ./pkg/server/loki -bench DecodePush -benchmem
func BenchmarkDecodePush(b *testing.B) {
	const streams, perStream = 4, 70 // about 280 lines of 160 B, 45 KB of lines
	var req logproto.PushRequest
	pb := pushBody{}
	for s := 0; s < streams; s++ {
		labels := fmt.Sprintf(`{app="app-%d", env="prod", format="json", instance="vu%d.host", namespace="ns", os="linux", pod="pod-%d"}`, s, s, s)
		ps := logproto.Stream{Labels: labels}
		var values [][]json.RawMessage
		for i := 0; i < perStream; i++ {
			line := fmt.Sprintf(`{"ts":"2026-12-03T10:00:%02d","level":"info","msg":"request served","path":"/api/v1/items/%d","status":200,"bytes":%d,"user":"user-%d"}`, i%60, i, 1000+i, s)
			ps.Entries = append(ps.Entries, entry(int64(1700000000000000000+i), line))
			ts, _ := json.Marshal(fmt.Sprint(1700000000000000000 + i))
			l, _ := json.Marshal(line)
			values = append(values, []json.RawMessage{ts, l})
		}
		req.Streams = append(req.Streams, ps)
		pb.Streams = append(pb.Streams, struct {
			Stream map[string]string   `json:"stream"`
			Values [][]json.RawMessage `json:"values"`
		}{map[string]string{"app": fmt.Sprintf("app-%d", s), "env": "prod", "format": "json", "instance": fmt.Sprintf("vu%d.host", s), "namespace": "ns", "os": "linux", "pod": fmt.Sprintf("pod-%d", s)}, values})
	}
	protoBody := protobufPush(b, req.Streams...)
	jsonBody, err := json.Marshal(pb)
	require.NoError(b, err)
	b.Logf("the same push: %d bytes of JSON, %d of snappy protobuf (%.1fx smaller)", len(jsonBody), len(protoBody), float64(len(jsonBody))/float64(len(protoBody)))

	b.Run("json", func(b *testing.B) {
		b.SetBytes(int64(len(jsonBody)))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := decodePush(httptest.NewRecorder(), pushRequest(jsonBody, "Content-Type", "application/json")); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("protobuf", func(b *testing.B) {
		b.SetBytes(int64(len(jsonBody))) // the same lines, so the rates are comparable
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := decodePush(httptest.NewRecorder(), pushRequest(protoBody, nativeHeaders...)); err != nil {
				b.Fatal(err)
			}
		}
	})
}
