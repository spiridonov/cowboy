package loki

import (
	"net/http"
	"strconv"
	"strings"
	"time"
)

// DefaultTenant is used when no X-Scope-OrgID header is sent, as Loki does with
// authentication disabled.
const DefaultTenant = "fake"

// tenantOf returns the tenant of a request.
func tenantOf(r *http.Request) string {
	if t := strings.TrimSpace(r.Header.Get("X-Scope-OrgID")); t != "" {
		return t
	}
	return DefaultTenant
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.code = code
	s.ResponseWriter.WriteHeader(code)
}

// monitored counts requests by route and status and times them.
func monitored(route string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		next(rec, r)
		requestsTotal.WithLabelValues(route, strconv.Itoa(rec.code)).Inc()
		requestDuration.WithLabelValues(route).Observe(time.Since(start).Seconds())
	}
}

// monitoredHandler is monitored for a handler that routes by itself: it counts the requests of a route by status and times them.
func monitoredHandler(route string, next http.Handler) http.Handler {
	return http.HandlerFunc(monitored(route, next.ServeHTTP))
}
