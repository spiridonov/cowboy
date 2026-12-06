package loki

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/spiridonov/cowboy/pkg/distributor"
	"github.com/spiridonov/cowboy/pkg/querier"
	"github.com/spiridonov/cowboy/pkg/structmeta"
)

// Handler orchestrates the Distributor and the Querier for the HTTP layer.
type Handler struct {
	Distributor *distributor.Distributor
	Querier     *querier.Querier
	Now         func() time.Time
}

func (h *Handler) now() time.Time {
	if h.Now != nil {
		return h.Now()
	}
	return time.Now()
}

// Push stores the streams of a tenant and returns once they are acknowledged.
func (h *Handler) Push(ctx context.Context, tenant string, streams []distributor.Stream) error {
	var lines, lineBytes, metaBytes int
	for _, s := range streams {
		lines += len(s.Entries)
		for _, e := range s.Entries {
			lineBytes += len(e.Line)
			if e.Meta != "" {
				metaBytes += structmeta.PackedSize(e.Meta)
			}
		}
	}
	pushedBytes.WithLabelValues("lines").Add(float64(lineBytes))
	pushedBytes.WithLabelValues("meta").Add(float64(metaBytes))
	pushedLines.Add(float64(lines))
	return h.Distributor.Push(ctx, tenant, streams)
}

// QueryRange parses the LogQL of the request and runs it.
func (h *Handler) QueryRange(ctx context.Context, tenant string, r *QueryRangeRequest) ([]querier.Stream, error) {
	ms, fs, err := querier.ParseQuery(r.Query)
	if err != nil {
		return nil, validationError{err}
	}
	return h.Querier.Select(ctx, querier.Query{
		Tenant: tenant, Matchers: ms, Filters: fs, Start: r.Start, End: r.End, Limit: r.Limit, Backward: r.Backward,
	})
}

// statusOf maps an error to an HTTP status code.
func statusOf(err error) int {
	var inv *distributor.InvalidError
	var lim *distributor.LimitError
	switch {
	case err == nil:
		return http.StatusOK
	case isValidation(err), errors.As(err, &inv):
		return http.StatusBadRequest
	case errors.As(err, &lim), errors.Is(err, distributor.ErrBackpressure):
		return http.StatusTooManyRequests
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}
