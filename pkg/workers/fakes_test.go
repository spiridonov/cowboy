package workers

import (
	"context"
	"encoding/binary"
	"sync"

	mrpc "github.com/evrblk/monstera/rpc"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/topology"
)

// ---- clients that record what a worker sends, and fail on request ----

// stagingSpy is a StagingService client that records every call. It fails a call when a hook says so, before the call reaches the
// service. With no service behind it (a nil embedded client) it answers from what the test gave it: the slices a shard lists, and
// empty answers for the rest, so a test can drive a worker with objects that are not registered anywhere.
type stagingSpy struct {
	coreapis.StagingServiceClientApi

	mu            sync.Mutex
	listPending   []pendingCall
	reports       []reportCall
	listDeletable []deletableCall
	drops         []dropCall

	// pending is what each shard lists, by shard ID, in order; it is used only when there is no service behind the spy
	pending map[string][]*corepb.StagedSlice

	failListPending   func(shard string, req *corepb.ListPendingRequest) error
	failReport        func(shard string, req *corepb.ReportSlicesRequest) error
	failListDeletable func(shard string, req *corepb.ListDeletableObjectsRequest) error
	failDrop          func(shard string, req *corepb.DropObjectsRequest) error
	// dropReply, if set, answers a DropObjects instead of the service
	dropReply func(shard string, req *corepb.DropObjectsRequest) *corepb.DropObjectsResponse
}

type pendingCall struct {
	shard string
	req   *corepb.ListPendingRequest
}

type reportCall struct {
	shard string
	req   *corepb.ReportSlicesRequest
}

type deletableCall struct {
	shard string
	req   *corepb.ListDeletableObjectsRequest
}

type dropCall struct {
	shard string
	req   *corepb.DropObjectsRequest
}

func (s *stagingSpy) ListPending(ctx context.Context, req *corepb.ListPendingRequest, shardID string, opts ...mrpc.CallOption) (*corepb.ListPendingResponse, error) {
	s.mu.Lock()
	s.listPending = append(s.listPending, pendingCall{shardID, req})
	fail := s.failListPending
	s.mu.Unlock()
	if fail != nil {
		if err := fail(shardID, req); err != nil {
			return nil, err
		}
	}
	if s.StagingServiceClientApi != nil {
		return s.StagingServiceClientApi.ListPending(ctx, req, shardID, opts...)
	}
	// a page is the rows from the token on; the token is the index of the first row of the next page
	rows := s.pending[shardID]
	from := 0
	if len(req.After) > 0 {
		from = int(binary.BigEndian.Uint64(req.After))
	}
	limit := int(req.Limit)
	if limit <= 0 {
		limit = 100
	}
	resp := &corepb.ListPendingResponse{}
	end := min(from+limit, len(rows))
	resp.Slices = rows[from:end]
	if end < len(rows) {
		resp.Next = binary.BigEndian.AppendUint64(nil, uint64(end))
	}
	return resp, nil
}

func (s *stagingSpy) ReportSlices(ctx context.Context, req *corepb.ReportSlicesRequest, shardID string, opts ...mrpc.CallOption) (*corepb.ReportSlicesResponse, error) {
	s.mu.Lock()
	s.reports = append(s.reports, reportCall{shardID, req})
	fail := s.failReport
	s.mu.Unlock()
	if fail != nil {
		if err := fail(shardID, req); err != nil {
			return nil, err
		}
	}
	if s.StagingServiceClientApi == nil {
		return &corepb.ReportSlicesResponse{}, nil
	}
	return s.StagingServiceClientApi.ReportSlices(ctx, req, shardID, opts...)
}

func (s *stagingSpy) ListDeletableObjects(ctx context.Context, req *corepb.ListDeletableObjectsRequest, shardID string, opts ...mrpc.CallOption) (*corepb.ListDeletableObjectsResponse, error) {
	s.mu.Lock()
	s.listDeletable = append(s.listDeletable, deletableCall{shardID, req})
	fail := s.failListDeletable
	s.mu.Unlock()
	if fail != nil {
		if err := fail(shardID, req); err != nil {
			return nil, err
		}
	}
	return s.StagingServiceClientApi.ListDeletableObjects(ctx, req, shardID, opts...)
}

func (s *stagingSpy) DropObjects(ctx context.Context, req *corepb.DropObjectsRequest, shardID string, opts ...mrpc.CallOption) (*corepb.DropObjectsResponse, error) {
	s.mu.Lock()
	s.drops = append(s.drops, dropCall{shardID, req})
	fail := s.failDrop
	s.mu.Unlock()
	if fail != nil {
		if err := fail(shardID, req); err != nil {
			return nil, err
		}
	}
	if s.dropReply != nil {
		return s.dropReply(shardID, req), nil
	}
	return s.StagingServiceClientApi.DropObjects(ctx, req, shardID, opts...)
}

// reportCalls are the ReportSlices calls so far, and forget them.
func (s *stagingSpy) takeReports() []reportCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.reports
	s.reports = nil
	return out
}

func (s *stagingSpy) takeListPending() []pendingCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.listPending
	s.listPending = nil
	return out
}

// ingesterSpy is an Ingester client that records the updates a worker sends the core, and fails some on request. With no core behind
// it, it plays the outbox of one: it lists the reports it was given, in order, after an id, and forgets those that are
// acknowledged.
type ingesterSpy struct {
	coreapis.IngesterClientApi

	mu          sync.Mutex
	adopts      []*corepb.AdoptSlicesRequest
	listReports []*corepb.ListReportsRequest
	acks        [][]uint64

	// owed is the outbox when there is no core behind the spy
	owed []*corepb.Report

	failAdopt func(req *corepb.AdoptSlicesRequest) error
	failAck   func(ids []uint64) error
}

func (s *ingesterSpy) AdoptSlices(ctx context.Context, req *corepb.AdoptSlicesRequest, shardID string, opts ...mrpc.CallOption) (*corepb.AdoptSlicesResponse, error) {
	s.mu.Lock()
	s.adopts = append(s.adopts, req)
	fail := s.failAdopt
	s.mu.Unlock()
	if fail != nil {
		if err := fail(req); err != nil {
			return nil, err
		}
	}
	if s.IngesterClientApi == nil {
		return &corepb.AdoptSlicesResponse{Adopted: int32(len(req.Slices))}, nil
	}
	return s.IngesterClientApi.AdoptSlices(ctx, req, shardID, opts...)
}

func (s *ingesterSpy) ListReports(ctx context.Context, req *corepb.ListReportsRequest, shardID string, opts ...mrpc.CallOption) (*corepb.ListReportsResponse, error) {
	s.mu.Lock()
	s.listReports = append(s.listReports, req)
	owed := s.owed
	s.mu.Unlock()
	if s.IngesterClientApi != nil {
		return s.IngesterClientApi.ListReports(ctx, req, shardID, opts...)
	}
	limit := int(req.Limit)
	if limit <= 0 {
		limit = 1000
	}
	resp := &corepb.ListReportsResponse{}
	for _, r := range owed {
		if r.Id > req.AfterId && len(resp.Reports) < limit {
			resp.Reports = append(resp.Reports, r)
		}
	}
	return resp, nil
}

func (s *ingesterSpy) AckReports(ctx context.Context, req *corepb.AckReportsRequest, shardID string, opts ...mrpc.CallOption) (*corepb.AckReportsResponse, error) {
	s.mu.Lock()
	s.acks = append(s.acks, req.Ids)
	fail := s.failAck
	s.mu.Unlock()
	if fail != nil {
		if err := fail(req.Ids); err != nil {
			return nil, err
		}
	}
	if s.IngesterClientApi != nil {
		return s.IngesterClientApi.AckReports(ctx, req, shardID, opts...)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	gone := map[uint64]bool{}
	for _, id := range req.Ids {
		gone[id] = true
	}
	var left []*corepb.Report
	for _, r := range s.owed {
		if !gone[r.Id] {
			left = append(left, r)
		}
	}
	s.owed = left
	return &corepb.AckReportsResponse{}, nil
}

// ackedIDs is every id acknowledged so far, in order.
func (s *ingesterSpy) ackedIDs() []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []uint64
	for _, a := range s.acks {
		out = append(out, a...)
	}
	return out
}

// owedIDs are the ids still in the outbox of a spy with no core behind it.
func (s *ingesterSpy) owedIDs() []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []uint64
	for _, r := range s.owed {
		out = append(out, r.Id)
	}
	return out
}

// adoptedPaths are the paths of the slices of every AdoptSlices so far, in order.
func (s *ingesterSpy) adoptedPaths() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for _, req := range s.adopts {
		for _, sl := range req.Slices {
			out = append(out, sl.Path)
		}
	}
	return out
}

// ---- layouts ----

// switchLayout is a layout that a test changes while the workers are running: a stale one, and then the right one.
type switchLayout struct {
	mu     sync.Mutex
	shards []topology.Shard
	asked  int
}

func (l *switchLayout) set(shards []topology.Shard) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.shards = shards
}

// Shards returns the current layout, and counts the times it was asked.
func (l *switchLayout) Shards() ([]topology.Shard, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.asked++
	return l.shards, nil
}

func (l *switchLayout) timesAsked() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.asked
}

// misnamed is the layout with the IDs of the shards at the given indexes swapped: it has the right ranges and the wrong owners, as a
// layout does that is older than a split or a move. A mark sent to the shard it names is for a path that the shard does not own.
func misnamed(shards []topology.Shard, a, b int) []topology.Shard {
	out := append([]topology.Shard(nil), shards...)
	out[a].ID, out[b].ID = shards[b].ID, shards[a].ID
	return out
}
