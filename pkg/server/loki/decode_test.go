package loki

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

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
