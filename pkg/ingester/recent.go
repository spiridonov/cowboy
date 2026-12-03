package ingester

import (
	"context"
	"log/slog"
	"time"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

// recentTimeout bounds a recent read: a core read method has no context of its own, so a scan that
// the caller has given up on would otherwise run to the end.
const recentTimeout = 10 * time.Second

// Replica is the replica-local state next to a core: the lines this replica has downloaded, which are
// not in the replicated state. The core answers QueryRecent from it. It is closed with the core, so
// its life follows the replica's.
type Replica interface {
	// QueryRecent answers one page of a recent read from the replica's local store.
	QueryRecent(ctx context.Context, req *corepb.QueryRecentRequest) (*corepb.QueryRecentResponse, error)
	// Close stops the replica-local work.
	Close()
}

// replicaRef is what a core holds of its replica-local state.
type replicaRef struct{ r Replica }

// Attach hands the core the replica-local state it answers QueryRecent from. It may be called once
// the worker exists, which can be after the core serves its first request: until then a recent read
// finds nothing.
func (c *Core) Attach(r Replica) { c.replica.Store(&replicaRef{r}) }

// QueryRecent is a read of the replica-local store, not of the replicated state (DESIGN.md, 5.5).
// It changes nothing and promises nothing about freshness: the replica answers with the slices it
// has downloaded so far, so any replica may serve it, a follower included. A core with no replica
// attached, or whose worker has not started, finds nothing.
func (c *Core) QueryRecent(req *coreapis.QueryRecentRequest, log *slog.Logger) (*coreapis.QueryRecentResponse, error) {
	ref := c.replica.Load()
	if ref == nil || ref.r == nil {
		return &coreapis.QueryRecentResponse{Payload: &corepb.QueryRecentResponse{}}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), recentTimeout)
	defer cancel()
	resp, err := ref.r.QueryRecent(ctx, req.Payload)
	if err != nil {
		return nil, err
	}
	return &coreapis.QueryRecentResponse{Payload: resp}, nil
}
