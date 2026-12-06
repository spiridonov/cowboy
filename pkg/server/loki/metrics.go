package loki

import "github.com/prometheus/client_golang/prometheus"

var (
	requestsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cowboy_http_requests_total", Help: "HTTP requests by route and status code.",
	}, []string{"route", "code"})

	requestDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "cowboy_http_request_duration_seconds", Help: "HTTP request duration by route.",
		Buckets: prometheus.DefBuckets,
	}, []string{"route"})

	pushedLines = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "cowboy_push_lines_total", Help: "Log lines accepted by Push.",
	})

	pushedBytes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cowboy_push_bytes_total", Help: "Bytes accepted by Push, by kind: the log lines, or their structured metadata (names and values). Together they are what Loki's distributors count as received.",
	}, []string{"kind"})
)

// RegisterMetrics registers the server's metrics. Call it once per process.
func RegisterMetrics(r prometheus.Registerer) {
	r.MustRegister(requestsTotal, requestDuration, pushedLines, pushedBytes)
}
