package loki

import (
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/spiridonov/cowboy/pkg/distributor"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/querier"
)

const maxPushBody = 64 << 20

type pushBody struct {
	Streams []struct {
		Stream map[string]string   `json:"stream"`
		Values [][]json.RawMessage `json:"values"`
	} `json:"streams"`
}

// decodePush reads a push in either of the two formats that Loki clients send: Loki's native one, a protobuf PushRequest in one block
// of snappy (promtail, Alloy and the canary send it, as does anything that sets Content-Type to application/x-protobuf or
// Content-Encoding to snappy), or JSON, which may be gzipped. Anything else is JSON, so a push with no Content-Type, from curl for
// one, is read as JSON; Loki reads it as protobuf.
func decodePush(w http.ResponseWriter, r *http.Request) ([]distributor.Stream, error) {
	body := http.MaxBytesReader(w, r.Body, maxPushBody)
	if isProtobufPush(r) {
		if enc := r.Header.Get("Content-Encoding"); enc != "" && enc != "snappy" {
			return nil, fmt.Errorf("Content-Encoding %q is not supported for a protobuf push, which is snappy", enc)
		}
		return decodeProtobufPush(body, r.ContentLength)
	}
	return decodeJSONPush(body, r.Header.Get("Content-Encoding") == "gzip")
}

// decodeJSONPush reads a Loki JSON push body, which may be gzipped.
func decodeJSONPush(body io.Reader, gzipped bool) ([]distributor.Stream, error) {
	if gzipped {
		gz, err := gzip.NewReader(body)
		if err != nil {
			return nil, fmt.Errorf("bad gzip body: %w", err)
		}
		defer gz.Close()
		body = io.LimitReader(gz, maxPushBody)
	}
	var pb pushBody
	if err := json.NewDecoder(body).Decode(&pb); err != nil {
		return nil, fmt.Errorf("bad push body: %w", err)
	}
	streams := make([]distributor.Stream, 0, len(pb.Streams))
	for _, s := range pb.Streams {
		ds := distributor.Stream{Labels: s.Stream}
		for _, v := range s.Values {
			if len(v) < 2 {
				return nil, errors.New("each value needs a timestamp and a line")
			}
			var tsStr, line string
			if err := json.Unmarshal(v[0], &tsStr); err != nil {
				return nil, errors.New("the timestamp must be a string of nanoseconds")
			}
			if err := json.Unmarshal(v[1], &line); err != nil {
				return nil, errors.New("the line must be a string")
			}
			ts, err := strconv.ParseInt(tsStr, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("bad timestamp %q", tsStr)
			}
			ds.Entries = append(ds.Entries, distributor.Entry{Ts: ts, Line: line})
		}
		streams = append(streams, ds)
	}
	return streams, nil
}

// QueryRangeRequest is a parsed query_range request.
type QueryRangeRequest struct {
	Query    string
	Start    int64
	End      int64
	Limit    int
	Backward bool
}

// ParseTime accepts Unix nanoseconds, Unix seconds (possibly fractional) or RFC3339.
func ParseTime(s string) (int64, error) {
	if strings.ContainsAny(s, "T-:") && !strings.HasPrefix(s, "-") {
		t, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			return 0, fmt.Errorf("bad time %q", s)
		}
		return t.UnixNano(), nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || f < 0 {
		return 0, fmt.Errorf("bad time %q", s)
	}
	if f >= 1e15 { // already nanoseconds; avoid float rounding
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return n, nil
		}
		return int64(f), nil
	}
	return int64(f * 1e9), nil
}

// decodeQueryRange parses the URL parameters of query_range.
func decodeQueryRange(v url.Values, now time.Time) (*QueryRangeRequest, error) {
	req := &QueryRangeRequest{Query: v.Get("query"), Limit: 100, Backward: true, End: now.UnixNano()}
	var err error
	if s := v.Get("end"); s != "" {
		if req.End, err = ParseTime(s); err != nil {
			return nil, err
		}
	}
	req.Start = req.End - int64(time.Hour)
	if s := v.Get("start"); s != "" {
		if req.Start, err = ParseTime(s); err != nil {
			return nil, err
		}
	}
	if s := v.Get("limit"); s != "" {
		if req.Limit, err = strconv.Atoi(s); err != nil {
			return nil, errors.New("limit must be a number")
		}
	}
	switch strings.ToLower(v.Get("direction")) {
	case "", "backward":
	case "forward":
		req.Backward = false
	default:
		return nil, errors.New("direction must be forward or backward")
	}
	return req, nil
}

// encodeStreams renders a query result as Loki's streams response.
type rangeResponse struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string         `json:"resultType"`
		Result     []resultStream `json:"result"`
		Stats      map[string]any `json:"stats"`
	} `json:"data"`
}

type resultStream struct {
	Stream map[string]string `json:"stream"`
	Values [][2]string       `json:"values"`
}

func encodeStreams(res []querier.Stream) (*rangeResponse, error) {
	var out rangeResponse
	out.Status = "success"
	out.Data.ResultType = "streams"
	out.Data.Stats = map[string]any{}
	out.Data.Result = make([]resultStream, 0, len(res))
	for _, s := range res {
		ls, err := ids.ParseCanonical(s.Labels)
		if err != nil {
			return nil, err
		}
		rs := resultStream{Stream: map[string]string{}, Values: make([][2]string, 0, len(s.Entries))}
		for _, l := range ls {
			rs.Stream[l.Name] = l.Value
		}
		for _, e := range s.Entries {
			rs.Values = append(rs.Values, [2]string{strconv.FormatInt(e.Ts, 10), e.Line})
		}
		out.Data.Result = append(out.Data.Result, rs)
	}
	return &out, nil
}
