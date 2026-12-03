package workers

import (
	"context"

	mrpc "github.com/evrblk/monstera/rpc"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

// ShardCore is the Ingester API that the leader's parts of an IngesterWorker use for the shard they run for (RunLeader), built from
// the env Monstera gives a shard worker: the updates are proposed through the shard's own Raft group, under the term the worker
// started in, so a leader that has lost its place cannot write; the outbox is read from the core next to the worker. A call that
// names another shard, and every method the leader does not use, goes to client.
func ShardCore(client coreapis.IngesterClientApi, env *coreapis.CowboyIngesterWorkerEnv) coreapis.IngesterClientApi {
	return &shardCore{IngesterClientApi: client, env: env}
}

type shardCore struct {
	coreapis.IngesterClientApi
	env *coreapis.CowboyIngesterWorkerEnv
}

// own says whether a call is for the shard this worker runs for.
func (c *shardCore) own(shardID string) bool { return c.env.Shard != nil && c.env.Shard.Id == shardID }

func (c *shardCore) AdoptSlices(ctx context.Context, req *corepb.AdoptSlicesRequest, shardID string, opts ...mrpc.CallOption) (*corepb.AdoptSlicesResponse, error) {
	if !c.own(shardID) {
		return c.IngesterClientApi.AdoptSlices(ctx, req, shardID, opts...)
	}
	return c.env.Updater.AdoptSlices(ctx, req, opts...)
}

func (c *shardCore) RunGC(ctx context.Context, req *corepb.RunGCRequest, shardID string, opts ...mrpc.CallOption) (*corepb.RunGCResponse, error) {
	if !c.own(shardID) {
		return c.IngesterClientApi.RunGC(ctx, req, shardID, opts...)
	}
	return c.env.Updater.RunGC(ctx, req, opts...)
}

func (c *shardCore) AckReports(ctx context.Context, req *corepb.AckReportsRequest, shardID string, opts ...mrpc.CallOption) (*corepb.AckReportsResponse, error) {
	if !c.own(shardID) {
		return c.IngesterClientApi.AckReports(ctx, req, shardID, opts...)
	}
	return c.env.Updater.AckReports(ctx, req, opts...)
}

func (c *shardCore) FinalizeThrough(ctx context.Context, req *corepb.FinalizeThroughRequest, shardID string, opts ...mrpc.CallOption) (*corepb.FinalizeThroughResponse, error) {
	if !c.own(shardID) {
		return c.IngesterClientApi.FinalizeThrough(ctx, req, shardID, opts...)
	}
	return c.env.Updater.FinalizeThrough(ctx, req, opts...)
}

func (c *shardCore) Tick(ctx context.Context, req *corepb.TickRequest, shardID string, opts ...mrpc.CallOption) (*corepb.TickResponse, error) {
	if !c.own(shardID) {
		return c.IngesterClientApi.Tick(ctx, req, shardID, opts...)
	}
	return c.env.Updater.Tick(ctx, req, opts...)
}

func (c *shardCore) AdvanceStreams(ctx context.Context, req *corepb.AdvanceStreamsRequest, shardID string, opts ...mrpc.CallOption) (*corepb.AdvanceStreamsResponse, error) {
	if !c.own(shardID) {
		return c.IngesterClientApi.AdvanceStreams(ctx, req, shardID, opts...)
	}
	return c.env.Updater.AdvanceStreams(ctx, req, opts...)
}

func (c *shardCore) ListReports(ctx context.Context, req *corepb.ListReportsRequest, shardID string, opts ...mrpc.CallOption) (*corepb.ListReportsResponse, error) {
	if !c.own(shardID) {
		return c.IngesterClientApi.ListReports(ctx, req, shardID, opts...)
	}
	return c.env.Reader.ListReports(ctx, req)
}

// ShardReader is the Ingester API that the replica's part of an IngesterWorker (RunReplica) uses to follow the core of its own replica,
// built from the env Monstera gives a shard worker that runs on every replica: the slices and the progress of the streams are read from
// the core next to the worker, in the process, so they are as current as the replica is. A follower's core trails the leader's, which is
// what a replica's part wants: it downloads what its own core lists, and the progress it reads is not older than that listing, because
// both come from the same core and the core only goes forward. A call that names another shard, and every method the replica's part does
// not use, goes to client.
func ShardReader(client coreapis.IngesterClientApi, env *coreapis.CowboyIngesterWorkerEnv) coreapis.IngesterClientApi {
	return &shardReader{IngesterClientApi: client, env: env}
}

// readerCore is the Ingester API of the shard's own core that the replica's part uses.
type readerCore struct{ coreapis.IngesterClientApi }

type shardReader struct {
	coreapis.IngesterClientApi
	env *coreapis.CowboyIngesterWorkerEnv
}

func (c *shardReader) own(shardID string) bool {
	return c.env.Shard != nil && c.env.Shard.Id == shardID
}

func (c *shardReader) ListSlices(ctx context.Context, req *corepb.ListSlicesRequest, shardID string, opts ...mrpc.CallOption) (*corepb.ListSlicesResponse, error) {
	if !c.own(shardID) {
		return c.IngesterClientApi.ListSlices(ctx, req, shardID, opts...)
	}
	return c.env.Reader.ListSlices(ctx, req)
}

func (c *shardReader) GetProgress(ctx context.Context, req *corepb.GetProgressRequest, shardID string, opts ...mrpc.CallOption) (*corepb.GetProgressResponse, error) {
	if !c.own(shardID) {
		return c.IngesterClientApi.GetProgress(ctx, req, shardID, opts...)
	}
	return c.env.Reader.GetProgress(ctx, req)
}

func (c *shardReader) GetStreamProgress(ctx context.Context, req *corepb.GetStreamProgressRequest, shardID string, opts ...mrpc.CallOption) (*corepb.GetStreamProgressResponse, error) {
	if !c.own(shardID) {
		return c.IngesterClientApi.GetStreamProgress(ctx, req, shardID, opts...)
	}
	return c.env.Reader.GetStreamProgress(ctx, req)
}
