package distributor

import "github.com/prometheus/client_golang/prometheus"

// The metrics of the Distributor, which show where a push spends its time: finding the IDs of its streams (the cache, and the IdService
// when the cache has not got them), waiting in the buffer, and the cut that holds it (building, writing and registering the objects).
var (
	streamCache = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cowboy_distributor_stream_cache_total", Help: "Streams of pushes by whether the cache of stream IDs had them (result hit or miss).",
	}, []string{"result"})

	idServiceSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "cowboy_distributor_idservice_seconds", Help: "Calls of the Distributor to the IdService by call (lookup or resolve).",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 16),
	}, []string{"call"})

	streamsResolved = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cowboy_distributor_streams_resolved_total", Help: "Streams a resolve call returned, by status (created or exists, which another Distributor made first).",
	}, []string{"status"})

	pushStageSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "cowboy_distributor_push_stage_seconds", Help: "Time a push spends in a stage: resolve (the IDs of its streams) and wait (from the buffer to its acknowledgement).",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 16),
	}, []string{"stage"})

	cutSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "cowboy_distributor_cut_seconds", Help: "Time of a cut of the buffer by stage: build (the builders), encode (one object), put (one object), register and total.",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 16),
	}, []string{"stage"})

	cutBytes = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "cowboy_distributor_cut_bytes", Help: "Bytes of lines in a cut of the buffer.",
		Buckets: prometheus.ExponentialBuckets(1<<16, 2, 14),
	})

	cutPushes = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "cowboy_distributor_cut_pushes", Help: "Pushes in a cut of the buffer.",
		Buckets: prometheus.ExponentialBuckets(1, 2, 16),
	})

	bufferBytes = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cowboy_distributor_buffer_bytes", Help: "Bytes of lines in the buffer, not yet cut.",
	})

	cutsInFlight = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cowboy_distributor_cuts_in_flight", Help: "Cuts that are being written (at most MaxInFlight).",
	})

	pushesInFlight = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cowboy_distributor_pushes_in_flight", Help: "Pushes that are in the Distributor: resolving their streams, in the buffer or in a cut.",
	})

	cacheEntries = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "cowboy_distributor_cache_entries", Help: "Streams in the cache of stream IDs.",
	})

	cacheRemoved = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cowboy_distributor_cache_removed_total", Help: "Streams taken out of the cache, by reason: forgotten (the IdService did not know it when touched) or expired (idle).",
	}, []string{"reason"})

	lookupResults = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "cowboy_distributor_lookup_results_total", Help: "Streams a lookup call returned, by status (exists or unknown).",
	}, []string{"status"})

	backpressure = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "cowboy_distributor_backpressure_total", Help: "Pushes refused because the buffer was full.",
	})
)

// RegisterMetrics registers the Distributor's metrics. Call it once per process.
func RegisterMetrics(r prometheus.Registerer) {
	r.MustRegister(streamCache, idServiceSeconds, streamsResolved, pushStageSeconds, cutSeconds, cutBytes, cutPushes, bufferBytes, cutsInFlight, pushesInFlight, backpressure,
		cacheEntries, cacheRemoved, lookupResults)
}
