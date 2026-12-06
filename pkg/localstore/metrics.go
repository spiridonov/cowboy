package localstore

import "github.com/prometheus/client_golang/prometheus"

// The metrics of the store, which show what it writes to the volume (the limit of a node, tools/dev/k8s/README.md): the records it
// appends, as plain and as stored (so the compression is plain over stored), and the segments it writes (a seal writes one, a merge one).
var (
	appended = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cowboy_localstore_appended_bytes_total", Help: "Bytes of records appended to the store by size: plain (as the records count for runs) or stored (compressed).",
	}, []string{"size"})

	segmentWrites = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cowboy_localstore_segments_written_total", Help: "Segment files written, by what wrote them: a seal of the records that waited in memory, or a merge of segments.",
	}, []string{"by"})

	segmentBytes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cowboy_localstore_segment_bytes_total", Help: "Bytes written to segment files, by what wrote them: a seal or a merge.",
	}, []string{"by"})
)

// RegisterMetrics registers the metrics of the store with reg, once.
func RegisterMetrics(reg prometheus.Registerer) {
	reg.MustRegister(appended, segmentWrites, segmentBytes)
}
