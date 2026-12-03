package loki

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"time"

	"github.com/golang/snappy"

	"github.com/grafana/loki/v3/pkg/logproto"

	"github.com/spiridonov/cowboy/pkg/distributor"
	"github.com/spiridonov/cowboy/pkg/ids"
)

// isProtobufPush says whether a push is in Loki's native format: its Content-Type is application/x-protobuf, or it says it is snappy
// (xk6-loki and some clients send both headers, some only one). Everything else is read as JSON.
func isProtobufPush(r *http.Request) bool {
	if r.Header.Get("Content-Encoding") == "snappy" {
		return true
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	return err == nil && mediaType == "application/x-protobuf"
}

// decodeProtobufPush reads a push in Loki's native format: a logproto.PushRequest, protobuf encoded, compressed in one block of snappy
// (the raw block format, not the framing one). Structured metadata, which the JSON push has no place for either, is dropped.
func decodeProtobufPush(body io.Reader, contentLength int64) ([]distributor.Stream, error) {
	compressed, err := readPushBody(body, contentLength)
	if err != nil {
		return nil, fmt.Errorf("bad push body: %w", err)
	}
	// the block says how big it is when decoded: a small one that claims a huge size is refused before anything is allocated for it
	size, err := snappy.DecodedLen(compressed)
	if err != nil {
		return nil, fmt.Errorf("bad push body: not snappy: %w", err)
	}
	if size > maxPushBody {
		return nil, fmt.Errorf("bad push body: %d bytes once decoded, the limit is %d", size, maxPushBody)
	}
	raw, err := snappy.Decode(nil, compressed)
	if err != nil {
		return nil, fmt.Errorf("bad push body: not snappy: %w", err)
	}
	var req logproto.PushRequest
	if err := req.Unmarshal(raw); err != nil {
		return nil, fmt.Errorf("bad push body: not a push request: %w", err)
	}

	streams := make([]distributor.Stream, 0, len(req.Streams))
	for i := range req.Streams {
		s := &req.Streams[i]
		labels, err := parseStreamLabels(s.Labels)
		if err != nil {
			return nil, err
		}
		ds := distributor.Stream{Labels: labels, Entries: make([]distributor.Entry, len(s.Entries))}
		for j := range s.Entries {
			ts, err := entryNanos(s.Entries[j].Timestamp)
			if err != nil {
				return nil, err
			}
			ds.Entries[j] = distributor.Entry{Ts: ts, Line: s.Entries[j].Line}
		}
		streams = append(streams, ds)
	}
	return streams, nil
}

// readPushBody reads the whole body, which the caller has limited, into a buffer of the size the request says it has.
func readPushBody(body io.Reader, contentLength int64) ([]byte, error) {
	size := int64(512) // a bit for a body that says nothing about its size
	if contentLength > 0 && contentLength <= maxPushBody {
		size = contentLength + 512
	}
	buf := bytes.NewBuffer(make([]byte, 0, size))
	if _, err := buf.ReadFrom(body); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// parseStreamLabels reads the labels of a stream as a client writes them, {app="web", env="prod"}, in any order, and refuses a label
// that is there twice, which Loki refuses too.
func parseStreamLabels(s string) (map[string]string, error) {
	ls, err := ids.ParseCanonical(s)
	if err != nil {
		return nil, fmt.Errorf("bad labels %s", abbreviate(s))
	}
	m := make(map[string]string, len(ls))
	for _, l := range ls {
		if _, dup := m[l.Name]; dup {
			return nil, fmt.Errorf("label %q is twice in %s", l.Name, abbreviate(s))
		}
		m[l.Name] = l.Value
	}
	return m, nil
}

// abbreviate cuts a client's text to what an error message should hold.
func abbreviate(s string) string {
	const most = 120
	if len(s) > most {
		return fmt.Sprintf("%q...", s[:most])
	}
	return fmt.Sprintf("%q", s)
}

// maxEntryTime is the latest time that has a Unix nanosecond count, in the year 2262.
var maxEntryTime = time.Unix(0, math.MaxInt64)

// entryNanos is a timestamp of an entry in Unix nanoseconds. One before 1970 is -1, which the Distributor refuses, as it does a
// negative one in a JSON push; one that has no count is refused here.
func entryNanos(t time.Time) (int64, error) {
	switch {
	case t.Before(time.Unix(0, 0)):
		return -1, nil
	case t.After(maxEntryTime):
		return 0, errors.New("a timestamp is after the year 2262")
	}
	return t.UnixNano(), nil
}
