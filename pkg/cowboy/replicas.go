package cowboy

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/evrblk/monstera"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/topology"
	"github.com/spiridonov/cowboy/pkg/workers"
)

// WorkerClients are what a replica worker calls: the four applications and the layout of the StagingService, which the worker
// walks to poll and to report (DESIGN.md 5.4).
type WorkerClients struct {
	IdService     coreapis.IdServiceClientApi
	Staging       coreapis.StagingServiceClientApi
	StagingLayout topology.Layout
	Ingester      coreapis.IngesterClientApi
	Indexer       coreapis.IndexerClientApi
	IndexerLayout topology.Layout // the Indexer layout, which a flush groups its units by
}

// MonsteraWorkerClients reaches the four applications through a Monstera client, and reads the StagingService layout from it, so
// the layout follows the cluster config.
func MonsteraWorkerClients(c *monstera.Client) WorkerClients {
	return WorkerClients{
		IdService: coreapis.NewIdServiceMonsteraStub(c), Staging: coreapis.NewStagingServiceMonsteraStub(c),
		StagingLayout: topology.ClientLayout{Client: c, App: StagingServiceApp},
		Ingester:      coreapis.NewIngesterMonsteraStub(c), Indexer: coreapis.NewIndexerMonsteraStub(c),
		IndexerLayout: topology.ClientLayout{Client: c, App: IndexerApp},
	}
}

// IngesterLeaderWorker is the name of the shard worker of the Ingester core that runs on the leader of the shard: the leader's parts of
// its replicas' workers. IngesterReplicaWorker is the one that runs on every replica: the replica's part, which follows the core and
// downloads its slices.
const (
	IngesterLeaderWorker  = "leader"
	IngesterReplicaWorker = "replica"
)

// ReplicaWorkers hosts one IngesterWorker next to every Ingester replica this process hosts. Every replica of a
// shard downloads the shard's slices into a local store of its own, so any replica can answer a recent read (the
// core's QueryRecent method): that is the shard worker of the core that runs on every replica (IngesterReplicaWorker). The poll, the
// tick, the flush, the reports and the GC belong to the shard leader only (DESIGN.md, 5.5): they are the one that runs on the leader
// (IngesterLeaderWorker), for as long as it leads. Monstera starts both (DESIGN.md 9.2). A worker needs the clients of the four applications,
// which exist only once the cluster is up, so a replica is registered when its core is built and gets its worker at Bind, and the shard
// workers wait for it and for Start. A worker lives and dies with its core: the core closes it.
type ReplicaWorkers struct {
	template workers.IngesterWorkerConfig
	baseDir  string

	mu      sync.Mutex
	clients *WorkerClients
	ctx     context.Context // set by Start, done at Stop
	stop    context.CancelFunc
	all     []*replica
}

// replica is the replica-local state of one Ingester core: its worker, once it has one.
type replica struct {
	host    *ReplicaWorkers
	shard   topology.Shard
	id      string
	worker  *workers.IngesterWorker
	removed bool
}

// QueryRecent answers from the worker, or finds nothing while there is none.
func (r *replica) QueryRecent(ctx context.Context, req *corepb.QueryRecentRequest) (*corepb.QueryRecentResponse, error) {
	r.host.mu.Lock()
	w := r.worker
	r.host.mu.Unlock()
	if w == nil {
		return &corepb.QueryRecentResponse{}, nil
	}
	return w.QueryRecent(ctx, req)
}

// leaderWorker builds the shard worker of the replica's core, for Monstera to run while the replica leads its shard (DESIGN.md 9.2). It runs the
// leader's parts of the replica's worker, once the worker is bound to the clients and the host is started.
func (r *replica) leaderWorker(env *coreapis.CowboyIngesterWorkerEnv) monstera.ShardWorker {
	return &leaderRun{r: r, env: env}
}

// replicaWorker builds the shard worker of the replica's core that Monstera runs on every replica (DESIGN.md 9.2), the leader's included, once the
// replica has caught up. It runs the replica's part of the replica's worker, which reads the replica's own core, and changes nothing.
func (r *replica) replicaWorker(env *coreapis.CowboyIngesterWorkerEnv) monstera.ShardWorker {
	return &replicaRun{r: r, env: env}
}

// replicaRun is the shard worker of an Ingester replica that runs on every replica.
type replicaRun struct {
	r   *replica
	env *coreapis.CowboyIngesterWorkerEnv
}

// Run blocks until ctx is done, which is when the shard stops being active, the replica is removed or the node stops. While the replica
// has a worker and the host is started it runs the replica's part of the worker; before that, and after the host stops, it waits.
func (l *replicaRun) Run(ctx context.Context) error {
	h := l.r.host
	w, hostCtx, clients := h.await(ctx, l.r)
	if w == nil {
		<-ctx.Done()
		return nil
	}
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(hostCtx, cancel)()
	if err := w.RunReplica(run, workers.ShardReader(clients.Ingester, l.env)); err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}

// leaderRun is the shard worker of an Ingester replica that runs on the leader.
type leaderRun struct {
	r   *replica
	env *coreapis.CowboyIngesterWorkerEnv
}

// Run blocks until ctx is done, which is when the replica stops leading, the shard splits, the replica is removed or the node
// stops. While the replica has a worker and the host is started it runs the leader's parts of the worker; before that, and after
// the host stops, it waits.
func (l *leaderRun) Run(ctx context.Context) error {
	h := l.r.host
	w, hostCtx, clients := h.await(ctx, l.r)
	if w == nil {
		<-ctx.Done()
		return nil
	}
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(hostCtx, cancel)()
	if err := w.RunLeader(run, workers.ShardCore(clients.Ingester, l.env)); err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}

// await waits until the replica has a worker and the host is started, and returns the worker, the context of the host and the
// clients; the worker is nil if ctx is done first or the replica is gone.
func (h *ReplicaWorkers) await(ctx context.Context, r *replica) (*workers.IngesterWorker, context.Context, WorkerClients) {
	t := time.NewTicker(20 * time.Millisecond)
	defer t.Stop()
	for {
		h.mu.Lock()
		w, hostCtx, clients, removed := r.worker, h.ctx, h.clients, r.removed
		h.mu.Unlock()
		if removed {
			return nil, nil, WorkerClients{}
		}
		if w != nil && hostCtx != nil && clients != nil {
			return w, hostCtx, *clients
		}
		select {
		case <-ctx.Done():
			return nil, nil, WorkerClients{}
		case <-t.C:
		}
	}
}

// shardWorkers are the registrations of the nonclustered stub of the Ingester: it has one replica for each shard, which a worker
// finds by the ID of its shard.
func (h *ReplicaWorkers) shardWorkers() []coreapis.CowboyIngesterWorkerRegistration {
	find := func(env *coreapis.CowboyIngesterWorkerEnv, build func(*replica) monstera.ShardWorker) monstera.ShardWorker {
		h.mu.Lock()
		defer h.mu.Unlock()
		for _, r := range h.all {
			if r.shard.ID == env.Shard.Id && !r.removed {
				return build(r)
			}
		}
		return noWorker{}
	}
	return []coreapis.CowboyIngesterWorkerRegistration{
		{Name: IngesterLeaderWorker, New: func(env *coreapis.CowboyIngesterWorkerEnv) monstera.ShardWorker {
			return find(env, func(r *replica) monstera.ShardWorker { return &leaderRun{r: r, env: env} })
		}},
		{Name: IngesterReplicaWorker, Placement: monstera.PlacementEveryReplica, New: func(env *coreapis.CowboyIngesterWorkerEnv) monstera.ShardWorker {
			return find(env, func(r *replica) monstera.ShardWorker { return &replicaRun{r: r, env: env} })
		}},
	}
}

// noWorker is the shard worker of a shard that has no replica here.
type noWorker struct{}

func (noWorker) Run(ctx context.Context) error { <-ctx.Done(); return nil }

// Close stops the replica's worker and forgets the replica.
func (r *replica) Close() {
	h := r.host
	h.mu.Lock()
	r.removed = true
	w := r.worker
	r.worker = nil
	for i, o := range h.all {
		if o == r {
			h.all = append(h.all[:i], h.all[i+1:]...)
			break
		}
	}
	h.mu.Unlock()
	if w != nil {
		w.Stop()
	}
}

// newReplicaWorkers returns the workers of a process, built from the configuration.
func newReplicaWorkers(cfg Config) *ReplicaWorkers {
	t := cfg.Worker
	t.Bucket, t.Logger, t.Limits = cfg.Bucket, cfg.Logger, cfg.limits()
	base := t.Dir
	if base == "" && cfg.DataDir != "" {
		base = filepath.Join(cfg.DataDir, "ingester")
	}
	t.Dir = ""
	return &ReplicaWorkers{template: t, baseDir: base}
}

// add registers the replica of a core. If the clients are known already it gets its worker now.
func (h *ReplicaWorkers) add(shard topology.Shard, replicaID string) *replica {
	r := &replica{host: h, shard: shard, id: replicaID}
	h.mu.Lock()
	h.all = append(h.all, r)
	if h.clients != nil {
		h.build(r)
	}
	h.mu.Unlock()
	return r
}

// build makes the worker of a replica. The caller holds the lock.
func (h *ReplicaWorkers) build(r *replica) *workers.IngesterWorker {
	cfg := h.template
	cfg.Shard = r.shard
	cfg.Ingester, cfg.Indexer, cfg.Staging, cfg.IdService = h.clients.Ingester, h.clients.Indexer, h.clients.Staging, h.clients.IdService
	cfg.StagingLayout, cfg.IndexerLayout = h.clients.StagingLayout, h.clients.IndexerLayout
	if h.baseDir != "" {
		cfg.Dir = filepath.Join(h.baseDir, r.id) // a directory of its own for every replica
	}
	r.worker = workers.NewIngesterWorker(cfg)
	return r.worker
}

// Bind gives the workers their clients: the replicas registered so far get workers now, and the ones that register later
// get theirs when they do.
func (h *ReplicaWorkers) Bind(c WorkerClients) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.clients = &c
	for _, r := range h.all {
		if r.worker == nil && !r.removed {
			h.build(r)
		}
	}
}

// Start lets the shard workers of the cores run: the replica's part of every worker, and the leader's part of the one whose replica leads
// its shard, until Stop. Until then they wait, so that a process that drives its workers by hand (a test) is not run behind its back.
func (h *ReplicaWorkers) Start(ctx context.Context) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ctx, h.stop = context.WithCancel(ctx)
}

// Stop stops every worker. The replicas stay registered: a core that closes later finds its worker gone.
func (h *ReplicaWorkers) Stop() {
	h.mu.Lock()
	if h.stop != nil {
		h.stop() // ends the leader's parts of every worker
	}
	ws := h.workerList()
	h.mu.Unlock()
	for _, w := range ws {
		w.Stop()
	}
}

// workerList lists the workers; the caller holds the lock.
func (h *ReplicaWorkers) workerList() []*workers.IngesterWorker {
	out := make([]*workers.IngesterWorker, 0, len(h.all))
	rs := append([]*replica(nil), h.all...)
	sort.Slice(rs, func(i, j int) bool {
		if rs[i].shard.Lower != rs[j].shard.Lower {
			return rs[i].shard.Lower < rs[j].shard.Lower
		}
		return rs[i].id < rs[j].id
	})
	for _, r := range rs {
		if r.worker != nil {
			out = append(out, r.worker)
		}
	}
	return out
}

// Workers returns the workers of this process, ordered by shard range and replica.
func (h *ReplicaWorkers) Workers() []*workers.IngesterWorker {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.workerList()
}

// WorkerOf returns the worker of the replica with this ID, nil if this process hosts no such replica or it has no worker yet.
func (h *ReplicaWorkers) WorkerOf(replicaID string) *workers.IngesterWorker {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.all {
		if r.id == replicaID {
			return r.worker
		}
	}
	return nil
}

// flushRounds bounds how long FlushAll waits for the clock of the cores to close the runs that are open.
const flushRounds = 400

// FlushAll makes every worker tick, sync, flush and report, round after round, until no worker has a run that is not flushed, for
// tools and tests. It flushes what the cores' clocks have closed, as a worker does: a run closes when the clock passes its end, which
// is FlushMaxAge after the first moment its stream was seen or the end of its 12 h window, whichever is first, so a configuration with
// a FlushMaxAge of hours leaves runs open for hours, and FlushAll gives up. Configure tests with a FlushMaxAge of a few milliseconds. The report is part of a round because the poll lists an object until the `adopted` mark
// of the shard reaches the StagingService (DESIGN.md 5.4): a sync that ran after a slice was finalized and purged, with its mark
// still in the outbox, would adopt the object again.
//
// The loops of a worker do not wait for each other, and neither does a round: a sync or a report that fails, because a StagingService
// shard cannot be reached, does not stop the flush. The marks it owes stay in the cores' outboxes, and the errors of the last round are
// returned once everything is flushed. A failed tick or flush ends the call at once.
func (h *ReplicaWorkers) FlushAll(ctx context.Context) error {
	pause := min(h.template.FlushMaxAge/2, 20*time.Millisecond)
	for round := 0; round < flushRounds; round++ {
		open := false
		var errs []error
		for _, w := range h.Workers() {
			if err := w.TickOnce(ctx); err != nil {
				return err
			}
			if err := w.SyncOnce(ctx); err != nil {
				errs = append(errs, err)
			}
			if _, err := w.FlushOnce(ctx); err != nil {
				return err
			}
			if err := w.ReportSlicesOnce(ctx); err != nil {
				errs = append(errs, err)
			}
			open = open || w.Unflushed()
		}
		if !open {
			return errors.Join(errs...)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
		}
	}
	return fmt.Errorf("flush: runs are still open after %d rounds: the run of a stream has not ended on the core's clock", flushRounds)
}
