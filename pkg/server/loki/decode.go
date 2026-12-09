package loki

import (
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/spiridonov/cowboy/pkg/distributor"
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
