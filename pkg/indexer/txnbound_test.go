package indexer

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"strings"
	"testing"

	mrpc "github.com/evrblk/monstera/rpc"
	"github.com/evrblk/monstera/store"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/internal/txnlimit"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// An update is one transaction of the store, and a core must not fail: see corepb's bounds and pkg/internal/txnlimit. AddChunks has a bound that
// fits whatever the state, and these tests run it at its worst on a store whose limits are 1/2.5 of Badger's. AddStreams and AddUnits do not: a new
// stream is added to the bitmaps of the postings of its labels, and a bitmap is as large as the unit makes it, so they add up what they write
// before they write it (corepb.Budget) and answer a request that is more than an update takes with the reason too_big, changing nothing. The tests
// run them on the same store with requests that are over the budget, and with units of many streams, and say that they never fail otherwise.
// TXNLIMIT_REPORT=1 go test says how much of a transaction each of them does use.

var longTenant = strings.Repeat("t", corepb.MaxTenantLen)

func unitOf(tenant string) *corepb.UnitRef {
	return &corepb.UnitRef{Tenant: tenant, Window: 1, Bucket: 0, Key: uint32(sharding.ByUnit(tenant, 1, 0))}
}

// manyLabels is the definition of stream n: 15 labels, five that few values go in (8, spread at random over the streams), five of 1000 values and
// five with a value of their own, so that the unit's bitmaps are of every kind.
func manyLabels(rng *rand.Rand, n int) *corepb.StreamDef {
	m := map[string]string{}
	for k := 0; k < 5; k++ {
		m[fmt.Sprintf("few%d", k)] = fmt.Sprintf("v%d", rng.Intn(8))
		m[fmt.Sprintf("mid%d", k)] = fmt.Sprintf("v%d", rng.Intn(1000))
		m[fmt.Sprintf("own%d", k)] = fmt.Sprintf("value-%d-%d", n, k)
	}
	_, c := ids.Canonical(m)
	return &corepb.StreamDef{Id: uint64(n+1) * 0x9e3779b97f4a7c15, Labels: c}
}

func definitions(rng *rand.Rand, from, n int) []*corepb.StreamDef {
	out := make([]*corepb.StreamDef, n)
	for i := range out {
		out[i] = manyLabels(rng, from+i)
	}
	return out
}

// tooBigReason is whether an application error is the refusal of an update that is over its budget.
func tooBigReason(e *mrpc.Error) bool {
	if e == nil {
		return false
	}
	for _, c := range e.Context {
		if c.Key == "reason" && c.Value == corepb.ReasonTooBig {
			return true
		}
	}
	return false
}

// addStreamsAll adds the streams the way the flush does: a request, and if it is too big two halves of it, and so on. It returns how many requests
// that took, and an error for a request that is not too big and fails, or for one stream that is too big alone.
func addStreamsAll(c coreapis.CowboyIndexerCoreApi, unit *corepb.UnitRef, defs []*corepb.StreamDef) (requests int, err error) {
	r, err := c.AddStreams(&coreapis.AddStreamsRequest{Payload: &corepb.AddStreamsRequest{Unit: unit, Streams: defs}}, nil)
	if err != nil {
		return 1, err
	}
	switch {
	case r.ApplicationError == nil:
		return 1, nil
	case !tooBigReason(r.ApplicationError):
		return 1, fmt.Errorf("refused: %v", r.ApplicationError)
	case len(defs) == 1:
		return 1, errors.New("one stream is too big alone")
	}
	a, err := addStreamsAll(c, unit, defs[:len(defs)/2])
	if err != nil {
		return 1 + a, err
	}
	b, err := addStreamsAll(c, unit, defs[len(defs)/2:])
	return 1 + a + b, err
}

func TestAddChunksAtItsBoundFitsATransaction(t *testing.T) {
	txnlimit.Check(t, "add chunks", func(s *store.BadgerStore) error {
		c := NewCore(s, []byte{0x1d, 0x36, 0x00, 0x00}, 0, 0xffffffff)
		unit := unitOf(longTenant)
		if _, err := addStreamsAll(c, unit, []*corepb.StreamDef{{Id: 1, Labels: `{a="b"}`}}); err != nil {
			return err
		}
		// the most chunks, each of its own key and the longest numbers
		chunks := make([]*corepb.ChunkRef, corepb.MaxAddChunks)
		for i := range chunks {
			chunks[i] = &corepb.ChunkRef{From: int64(i) * 1_000_000_000_000, Through: int64(i)*1_000_000_000_000 + 999, Entries: 1 << 40, Size: 1 << 40, Checksum: uint32(i) * 2654435761}
		}
		r, err := coreapis.NewCowboyIndexerValidatingCore(c).AddChunks(&coreapis.AddChunksRequest{Index: 9, Payload: &corepb.AddChunksRequest{Unit: unit, Streams: []*corepb.StreamChunks{{Id: 1, Chunks: chunks}}}}, nil)
		if err != nil {
			return err
		}
		if r.ApplicationError != nil || r.Payload.Added != corepb.MaxAddChunks {
			return fmt.Errorf("added %v: %v", r.Payload, r.ApplicationError)
		}
		return nil
	})
}

// A request over the budget is refused, changes nothing, and is what the flush cuts in two: the halves, and their halves, go in.
func TestAddStreamsOverTheBudgetIsRefusedAndChangesNothingAndHalvesGoIn(t *testing.T) {
	s := txnlimit.Store(t, txnlimit.Margin)
	c := NewCore(s, []byte{0x1d, 0x36, 0x00, 0x00}, 0, 0xffffffff)
	unit := unitOf(longTenant)
	rng := rand.New(rand.NewSource(1))
	_, err := addStreamsAll(c, unit, definitions(rng, 0, 100))
	require.NoError(t, err)

	// 15 labels and a row for each of them: 3,000 streams are 45,000 posting rows, more than the budget has entries
	defs := definitions(rng, 100, 3000)
	before := dumpRows(t, c, false)
	r, err := coreapis.NewCowboyIndexerValidatingCore(c).AddStreams(&coreapis.AddStreamsRequest{Index: 9, Payload: &corepb.AddStreamsRequest{Unit: unit, Streams: defs}}, nil)
	require.NoError(t, err, "a request that is too big is answered, it does not fail")
	require.NotNil(t, r.ApplicationError)
	require.True(t, tooBigReason(r.ApplicationError), "%v", r.ApplicationError)
	require.Equal(t, before, dumpRows(t, c, false), "nothing was written")

	n, err := addStreamsAll(c, unit, defs)
	require.NoError(t, err)
	require.Greater(t, n, 3, "the request was cut")
	ids := make([]uint64, len(defs))
	for i, d := range defs {
		ids[i] = d.Id
	}
	for _, k := range knownStreams(t, c, unit, ids...) {
		require.True(t, k)
	}
}

// One request of the budget's size does not go in whatever the unit, and several units in one request share it.
func TestAddUnitsAddsUpTheUnitsOfARequest(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	unitBatch := func(tenant string, from, n int) *corepb.UnitBatch {
		return &corepb.UnitBatch{Unit: unitOf(tenant), Streams: definitions(rng, from, n)}
	}
	addUnits := func(c *Core, batches ...*corepb.UnitBatch) *coreapis.AddUnitsResponse {
		r, err := coreapis.NewCowboyIndexerValidatingCore(c).AddUnits(&coreapis.AddUnitsRequest{Index: 9, Payload: &corepb.AddUnitsRequest{Units: batches}}, nil)
		require.NoError(t, err, "a request that is too big is answered, it does not fail")
		return r
	}
	one := func() *Core {
		return NewCore(txnlimit.Store(t, txnlimit.Margin), []byte{0x1d, 0x36, 0x00, 0x00}, 0, 0xffffffff)
	}

	// a unit of 200 streams is a small part of the budget, so a few of them in a request go in...
	c := one()
	r := addUnits(c, unitBatch(longTenant, 0, 200))
	require.Nil(t, r.ApplicationError, "%v", r.ApplicationError)
	r = addUnits(c, unitBatch("a", 0, 200), unitBatch("b", 200, 200))
	require.Nil(t, r.ApplicationError, "%v", r.ApplicationError)
	require.EqualValues(t, 400, r.Payload.StreamsAdded)

	// ... and 40 of them are 8,000 streams, more than any one of them would be: refused, and not one of the units is written
	var many []*corepb.UnitBatch
	for i := 0; i < 40; i++ {
		many = append(many, unitBatch(fmt.Sprintf("tenant-%d", i), 1000+200*i, 200))
	}
	before := dumpRows(t, c, false)
	r = addUnits(c, many...)
	require.NotNil(t, r.ApplicationError)
	require.True(t, tooBigReason(r.ApplicationError), "%v", r.ApplicationError)
	require.Equal(t, before, dumpRows(t, c, false), "not one unit was written, the early ones of the request included")
}

// Units of many streams: a request goes in whole or is refused as too big, whatever the unit holds, and never fails.
func TestAddStreamsToAUnitOfManyStreamsNeverFailsOnItsSize(t *testing.T) {
	existing := 60_000
	if testing.Short() {
		existing = 10_000
	}
	s := txnlimit.Store(t, txnlimit.Margin)
	c := NewCore(s, []byte{0x1d, 0x36, 0x00, 0x00}, 0, 0xffffffff)
	unit := unitOf(longTenant)
	rng := rand.New(rand.NewSource(3))
	for lo := 0; lo < existing; lo += 400 {
		_, err := addStreamsAll(c, unit, definitions(rng, lo, min(400, existing-lo)))
		require.NoError(t, err)
	}
	at := existing
	refused := 0
	for _, n := range []int{1, 20, 100, 300, 600, 1200, 2400} {
		defs := definitions(rng, at, n)
		at += n
		r, err := c.AddStreams(&coreapis.AddStreamsRequest{Index: uint64(at), Payload: &corepb.AddStreamsRequest{Unit: unit, Streams: defs}}, nil)
		require.NoError(t, err, "%d streams to a unit of %d: the update failed", n, at-n)
		if r.ApplicationError != nil {
			require.True(t, tooBigReason(r.ApplicationError), "%v", r.ApplicationError)
			refused++
			_, err = addStreamsAll(c, unit, defs)
			require.NoError(t, err, "the halves go in")
			continue
		}
		require.EqualValues(t, n, r.Payload.Added)
	}
	require.NotZero(t, refused, "the largest requests are over the budget of a unit of this size")
}

// A restore adds the streams of a snapshot one at a time through the write path that rewrites the postings of a stream's labels, each as large as the unit
// makes it: 512 of them are far more than a transaction of a store whose limits are 1/2.5 of Badger's takes, and the restore commits in smaller ones when
// the store says so.
func TestRestoreOfAUnitOfManyStreamsFitsTransactions(t *testing.T) {
	n := 6000
	if testing.Short() {
		n = 1500
	}
	source := NewCore(txnlimit.Store(t, 1), []byte{0x1d, 0x36, 0x00, 0x00}, 0, 0xffffffff)
	unit := unitOf(longTenant)
	rng := rand.New(rand.NewSource(4))
	defs := definitions(rng, 0, n)
	for lo := 0; lo < n; lo += 300 {
		_, err := addStreamsAll(source, unit, defs[lo:min(lo+300, n)])
		require.NoError(t, err)
	}
	snapshot := snapshotBytes(t, source)

	restored := NewCore(txnlimit.Store(t, txnlimit.Margin), []byte{0x1d, 0x36, 0x00, 0x00}, 0, 0xffffffff)
	require.NoError(t, restored.Restore(io.NopCloser(bytes.NewReader(snapshot))))
	require.Equal(t, dumpRows(t, source, false), dumpRows(t, restored, false), "the restored core has every row the source has: the streams, the id index and the postings")
}
