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
	"github.com/spiridonov/cowboy/pkg/structmeta"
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
			e := distributor.Entry{Ts: ts, Line: line}
			if len(v) > 2 {
				// the third element is the entry's structured metadata, an object of names and values
				var md map[string]string
				if err := json.Unmarshal(v[2], &md); err != nil {
					return nil, errors.New("the structured metadata of a value must be an object of strings")
				}
				ps := make([]structmeta.Pair, 0, len(md))
				for k, val := range md {
					ps = append(ps, structmeta.Pair{Name: k, Value: val})
				}
				if err := checkMeta(ps); err != nil {
					return nil, err
				}
				e.Meta = structmeta.Pack(ps)
			}
			ds.Entries = append(ds.Entries, e)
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

// rangeResponse is Loki's streams response.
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
	Values [][]any           `json:"values"`
}

// categorizeFlag is the value of X-Loki-Response-Encoding-Flags that asks for the structured metadata of a line to be said apart from the
// labels of its stream, as a third element of the value; without it Loki puts the metadata among the stream's labels.
const categorizeFlag = "categorize-labels"

// wantsCategorized says whether the request asks for the metadata of a line to be set apart from the stream's labels.
func wantsCategorized(r *http.Request) bool {
	for _, v := range r.Header.Values("X-Loki-Response-Encoding-Flags") {
		for _, f := range strings.Split(v, ",") {
			if strings.TrimSpace(f) == categorizeFlag {
				return true
			}
		}
	}
	return false
}

// encodeStreams renders a query result. A line's structured metadata is a third element of its value, {"structuredMetadata": {...}}, if the
// request asked for it to be categorized; if not it is among the stream's labels, as in Loki, and the lines of one stream that differ in it
// are streams of their own, a label of the metadata that the stream has already being called name_extracted.
func encodeStreams(res []querier.Stream, categorize bool) (*rangeResponse, error) {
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
		labels := func() map[string]string {
			m := make(map[string]string, len(ls))
			for _, l := range ls {
				m[l.Name] = l.Value
			}
			return m
		}
		if categorize {
			rs := resultStream{Stream: labels(), Values: make([][]any, 0, len(s.Entries))}
			for _, e := range s.Entries {
				v := []any{strconv.FormatInt(e.Ts, 10), e.Line}
				if e.Meta != "" {
					ps, err := structmeta.Unpack(e.Meta)
					if err != nil {
						return nil, err
					}
					md := make(map[string]string, len(ps))
					for _, p := range ps {
						md[p.Name] = p.Value
					}
					v = append(v, map[string]map[string]string{"structuredMetadata": md})
				}
				rs.Values = append(rs.Values, v)
			}
			out.Data.Result = append(out.Data.Result, rs)
			continue
		}
		// the entries of the stream grouped by their metadata, in the order the metadata first shows up
		at := map[string]int{}
		first := len(out.Data.Result)
		for _, e := range s.Entries {
			i, ok := at[e.Meta]
			if !ok {
				i = len(out.Data.Result)
				at[e.Meta] = i
				m := labels()
				if e.Meta != "" {
					ps, err := structmeta.Unpack(e.Meta)
					if err != nil {
						return nil, err
					}
					for _, p := range ps {
						name := p.Name
						if _, taken := m[name]; taken {
							name += "_extracted"
						}
						m[name] = p.Value
					}
				}
				out.Data.Result = append(out.Data.Result, resultStream{Stream: m})
			}
			out.Data.Result[i].Values = append(out.Data.Result[i].Values, []any{strconv.FormatInt(e.Ts, 10), e.Line})
		}
		if len(out.Data.Result) == first && len(s.Entries) == 0 {
			out.Data.Result = append(out.Data.Result, resultStream{Stream: labels(), Values: [][]any{}})
		}
	}
	return &out, nil
}
