// Package loki is the HTTP front end with Loki's wire format: push, in JSON or in
// protobuf with snappy, and query_range. It decodes and validates a request, hands it to the Handler, and encodes
// the answer; all structural validation lives in validators.go.
package loki

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/spiridonov/cowboy/pkg/distributor"
	"github.com/spiridonov/cowboy/pkg/querier"
)

// Server serves the HTTP API.
type Server struct {
	handler *Handler
}

// NewServer returns a Server over a Distributor and a Querier.
func NewServer(d *distributor.Distributor, q *querier.Querier) *Server {
	return &Server{handler: &Handler{Distributor: d, Querier: q}}
}

// Routes registers the endpoints on a new mux.
func (s *Server) Routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /loki/api/v1/push", monitored("push", s.push))
	mux.HandleFunc("GET /loki/api/v1/query_range", monitored("query_range", s.queryRange))
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ready\n") })
	return mux
}

func fail(w http.ResponseWriter, err error) {
	http.Error(w, err.Error(), statusOf(err))
}

func (s *Server) push(w http.ResponseWriter, r *http.Request) {
	streams, err := decodePush(w, r)
	if err != nil {
		fail(w, validationError{err})
		return
	}
	if err := s.handler.Push(r.Context(), tenantOf(r), streams); err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) queryRange(w http.ResponseWriter, r *http.Request) {
	req, err := decodeQueryRange(r.URL.Query(), s.handler.now())
	if err != nil {
		fail(w, validationError{err})
		return
	}
	if err := ValidateQueryRange(req); err != nil {
		fail(w, err)
		return
	}
	res, err := s.handler.QueryRange(r.Context(), tenantOf(r), req)
	if err != nil {
		fail(w, err)
		return
	}
	out, err := encodeStreams(res, wantsCategorized(r))
	if err != nil {
		fail(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}
