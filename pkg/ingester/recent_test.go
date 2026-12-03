package ingester

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
)

// fakeReplica is the replica-local state of a core in these tests.
type fakeReplica struct {
	calls  atomic.Int32
	closed atomic.Int32
	resp   *corepb.QueryRecentResponse
	err    error
	last   *corepb.QueryRecentRequest
}

func (f *fakeReplica) QueryRecent(_ context.Context, req *corepb.QueryRecentRequest) (*corepb.QueryRecentResponse, error) {
	f.calls.Add(1)
	f.last = req
	return f.resp, f.err
}

func (f *fakeReplica) Close() { f.closed.Add(1) }

func recentReq(tenant string) *coreapis.QueryRecentRequest {
	return &coreapis.QueryRecentRequest{Payload: &corepb.QueryRecentRequest{Tenant: tenant, EndNs: 1}}
}

// A core with no replica attached finds nothing, which is what a read of a replica whose worker has not started yet gets.
func TestQueryRecentWithNoReplicaFindsNothing(t *testing.T) {
	c := newCore(t)
	r, err := c.QueryRecent(recentReq("t"), nil)
	require.NoError(t, err)
	require.Nil(t, r.ApplicationError)
	require.Empty(t, r.Payload.Streams)
	require.Empty(t, r.Payload.NextCursor)
}

// The read goes to the replica-local state and changes nothing in the replicated one.
func TestQueryRecentIsAnsweredByTheReplicaAndChangesNothing(t *testing.T) {
	c := newCore(t)
	rep := &fakeReplica{resp: &corepb.QueryRecentResponse{
		Streams:    []*corepb.RecentStream{{Id: 7, Labels: `{a="b"}`, Entries: []*corepb.RecentEntry{{Ts: 1, Line: "x"}}}},
		NextCursor: []byte{1},
	}}
	c.Attach(rep)
	before := snapshotBytes(t, c)

	r, err := c.QueryRecent(&coreapis.QueryRecentRequest{Payload: &corepb.QueryRecentRequest{Tenant: "t", StartNs: 3, EndNs: 9, Cursor: []byte{5}, MaxBytes: 11}}, nil)
	require.NoError(t, err)
	require.Equal(t, rep.resp, r.Payload)
	require.EqualValues(t, 1, rep.calls.Load())
	require.Equal(t, "t", rep.last.Tenant)
	require.EqualValues(t, 3, rep.last.StartNs)
	require.Equal(t, []byte{5}, rep.last.Cursor, "the request reaches the replica as it was")
	require.Equal(t, before, snapshotBytes(t, c), "a recent read does not touch the state")
}

func TestQueryRecentReportsAReplicaFailureAsAnInternalError(t *testing.T) {
	c := newCore(t)
	c.Attach(&fakeReplica{err: errors.New("disk")})
	_, err := c.QueryRecent(recentReq("t"), nil)
	require.ErrorContains(t, err, "disk")
}

// The replica lives and dies with its core.
func TestClosingTheCoreClosesItsReplica(t *testing.T) {
	c := newCore(t)
	rep := &fakeReplica{resp: &corepb.QueryRecentResponse{}}
	c.Attach(rep)
	c.Close()
	require.EqualValues(t, 1, rep.closed.Load())
	c.Close()
	require.EqualValues(t, 1, rep.closed.Load(), "once")
	r, err := c.QueryRecent(recentReq("t"), nil)
	require.NoError(t, err)
	require.Empty(t, r.Payload.Streams, "and a closed core finds nothing")
	require.EqualValues(t, 0, rep.calls.Load())
}

func TestQueryRecentRequestsAreValidated(t *testing.T) {
	ok := &corepb.QueryRecentRequest{Tenant: "t", Matchers: []*corepb.Matcher{{Name: "a", Type: corepb.MatchType_MATCH_TYPE_EQUAL, Value: "b"}}, StartNs: 1, EndNs: 2}
	require.NoError(t, ok.Validate())
	for name, mut := range map[string]func(r *corepb.QueryRecentRequest){
		"no tenant":   func(r *corepb.QueryRecentRequest) { r.Tenant = "" },
		"no matchers": func(r *corepb.QueryRecentRequest) { r.Matchers = nil },
		"no matcher name": func(r *corepb.QueryRecentRequest) {
			r.Matchers = []*corepb.Matcher{{Type: corepb.MatchType_MATCH_TYPE_EQUAL}}
		},
		"end before start": func(r *corepb.QueryRecentRequest) { r.EndNs = 0 },
		"negative size":    func(r *corepb.QueryRecentRequest) { r.MaxBytes = -1 },
		"huge page":        func(r *corepb.QueryRecentRequest) { r.MaxBytes = corepb.MaxRecentBytes + 1 },
	} {
		r := &corepb.QueryRecentRequest{Tenant: ok.Tenant, Matchers: ok.Matchers, StartNs: ok.StartNs, EndNs: ok.EndNs}
		mut(r)
		require.Error(t, r.Validate(), name)
	}
}
