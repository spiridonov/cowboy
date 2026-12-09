// Package loki is the HTTP front end with Loki's wire format for the write path: push, in JSON or in protobuf with snappy. The query API is
// Loki's own (package lokiquery), mounted here beside it. It decodes and validates a push, hands it to the Handler, and encodes the answer;
// all structural validation lives in validators.go.
package loki

import (
	"io"
	"net/http"

	"github.com/spiridonov/cowboy/pkg/distributor"
)

// Server serves the HTTP API.
type Server struct {
	handler *Handler
	query   http.Handler
}

// NewServer returns a Server over a Distributor and the handler of Loki's query API.
func NewServer(d *distributor.Distributor, query http.Handler) *Server {
	return &Server{handler: &Handler{Distributor: d}, query: query}
}

// Routes registers the endpoints on a new mux.
func (s *Server) Routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /loki/api/v1/push", monitored("push", s.push))
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ready\n") })
	// the rest of Loki's API, which its handler routes itself
	mux.Handle("/loki/api/v1/", monitoredHandler("query", s.query))
	mux.Handle("/api/prom/", monitoredHandler("query", s.query))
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
