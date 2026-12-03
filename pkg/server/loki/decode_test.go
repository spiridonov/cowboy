package loki

import (
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestParseTime(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want int64
		ok   bool
	}{
		{"1700000000000000000", 1700000000000000000, true},
		{"1700000000", 1700000000 * 1e9, true},
		{"1700000000.5", 1700000000*1e9 + 5e8, true},
		{"2023-11-14T22:13:20Z", 1700000000 * 1e9, true},
		{"2023-11-14T22:13:20.000000001Z", 1700000000*1e9 + 1, true},
		{"-5", 0, false},
		{"yesterday", 0, false},
		{"", 0, false},
	} {
		got, err := ParseTime(tc.in)
		if !tc.ok {
			require.Error(t, err, tc.in)
			continue
		}
		require.NoError(t, err, tc.in)
		require.EqualValues(t, tc.want, got, tc.in)
	}
}

func TestDecodeQueryRangeDefaults(t *testing.T) {
	now := time.Unix(1700000000, 0)
	r, err := decodeQueryRange(url.Values{"query": {`{a="b"}`}}, now)
	require.NoError(t, err)
	require.EqualValues(t, now.UnixNano(), r.End)
	require.EqualValues(t, now.UnixNano()-int64(time.Hour), r.Start)
	require.Equal(t, 100, r.Limit)
	require.True(t, r.Backward)
}

func TestDecodeQueryRangeRejectsGarbage(t *testing.T) {
	now := time.Unix(1700000000, 0)
	for _, v := range []url.Values{
		{"start": {"x"}},
		{"end": {"x"}},
		{"limit": {"many"}},
		{"direction": {"sideways"}},
	} {
		_, err := decodeQueryRange(v, now)
		require.Error(t, err, v.Encode())
	}
}

func TestValidateQueryRange(t *testing.T) {
	ok := &QueryRangeRequest{Start: 1, End: 2, Limit: 10}
	require.NoError(t, ValidateQueryRange(ok))
	for _, r := range []*QueryRangeRequest{
		{Start: 1, End: 2, Limit: 0},
		{Start: 1, End: 2, Limit: MaxQueryLimit + 1},
		{Start: 2, End: 2, Limit: 10},
		{Start: 3, End: 2, Limit: 10},
	} {
		err := ValidateQueryRange(r)
		require.Error(t, err)
		require.True(t, isValidation(err))
		require.Equal(t, 400, statusOf(err))
	}
}

func TestDecodePush(t *testing.T) {
	body := `{"streams":[{"stream":{"app":"web"},"values":[["1700000000000000000","hello"],["1700000000000000001","world"]]}]}`
	req := httptest.NewRequest("POST", "/loki/api/v1/push", strings.NewReader(body))
	streams, err := decodePush(httptest.NewRecorder(), req)
	require.NoError(t, err)
	require.Len(t, streams, 1)
	require.Equal(t, map[string]string{"app": "web"}, streams[0].Labels)
	require.Len(t, streams[0].Entries, 2)
	require.EqualValues(t, 1700000000000000001, streams[0].Entries[1].Ts)
	require.Equal(t, "world", streams[0].Entries[1].Line)
}

func TestDecodePushRejectsGarbage(t *testing.T) {
	for _, body := range []string{
		`not json`,
		`{"streams":[{"stream":{"a":"b"},"values":[["1"]]}]}`,
		`{"streams":[{"stream":{"a":"b"},"values":[[1,"line"]]}]}`,
		`{"streams":[{"stream":{"a":"b"},"values":[["x","line"]]}]}`,
		`{"streams":[{"stream":{"a":"b"},"values":[["1",2]]}]}`,
	} {
		req := httptest.NewRequest("POST", "/loki/api/v1/push", strings.NewReader(body))
		_, err := decodePush(httptest.NewRecorder(), req)
		require.Error(t, err, body)
	}
}
