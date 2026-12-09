package stagingservice

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/evrblk/monstera/store"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/internal/txnlimit"
)

// An update is one transaction of the store, and a core must not fail: see corepb's bounds and pkg/internal/txnlimit. These tests run the worst update
// that the validators let in, with the longest paths and the objects with the most and the most scattered buckets, on a store whose limits are 1/2.5 of
// Badger's. TXNLIMIT_REPORT=1 go test says how much of a transaction each of them does use.

// boundRoute is a route as long as a path of it may be, with room for the number of the object: staging/<route>/NNNNN.cpb is MaxPathLen bytes.
var boundRoute = strings.Repeat("r", corepb.MaxPathLen-len("staging//00000.cpb"))

// boundPath is the path of the object j of the route, MaxPathLen bytes long.
func boundPath(j int) string { return fmt.Sprintf("staging/%s/%05d.cpb", boundRoute, j) }

// scattered is n buckets of an object of bits bits that are as far apart as the key space lets them be, so that no two are next to each other and the
// needed keys of the object are n spans.
func scattered(bits, n int) []uint32 {
	step := max(2, (1<<bits)/n)
	out := make([]uint32, n)
	for i := range out {
		out[i] = uint32(i * step)
	}
	return out
}

func registerOK(c coreapis.CowboyStagingServiceCoreApi, now int64, regs ...*corepb.ObjectRegistration) error {
	r, err := c.RegisterObjects(&coreapis.RegisterObjectsRequest{Now: now, Index: uint64(now), Payload: &corepb.RegisterObjectsRequest{Objects: regs}}, nil)
	if err != nil {
		return err
	}
	if r.ApplicationError != nil {
		return fmt.Errorf("the request was refused: %v", r.ApplicationError)
	}
	for i, d := range r.Payload.Duplicate {
		if d {
			return fmt.Errorf("object %d is a duplicate", i)
		}
	}
	return nil
}

func TestRegisterObjectsAtItsBoundsFitsATransaction(t *testing.T) {
	for name, c := range map[string]struct{ bits, objects, buckets int }{
		"the most buckets in a cut, each object with scattered ones": {16, corepb.MaxObjectsPerRegistration, corepb.MaxRegisterBuckets / corepb.MaxObjectsPerRegistration},
		"the most buckets in an object":                              {16, corepb.MaxRegisterBuckets / corepb.MaxObjectBuckets, corepb.MaxObjectBuckets},
	} {
		t.Run(name, func(t *testing.T) {
			txnlimit.Check(t, "register", func(s *store.BadgerStore) error {
				v := coreapis.NewCowboyStagingServiceValidatingCore(NewCore(s, replicaPrefix, 0, full))
				regs := make([]*corepb.ObjectRegistration, c.objects)
				for j := range regs {
					regs[j] = synthetic(c.bits, scattered(c.bits, c.buckets)...).request(boundPath(j))
				}
				return registerOK(v, 1, regs...)
			})
		})
	}
}

// reportable registers n objects of the longest paths, each with 4096 scattered buckets of 16 bits: the most that the marks row of an object holds.
func reportable(c *Core, n int) ([]string, error) {
	paths := make([]string, n)
	for j := range paths {
		paths[j] = boundPath(j)
		if err := registerOK(c, int64(j+1), synthetic(16, scattered(16, corepb.MaxObjectBuckets)...).request(paths[j])); err != nil {
			return nil, err
		}
	}
	return paths, nil
}

func TestReportSlicesAtItsBoundsFitsATransaction(t *testing.T) {
	report := func(s *store.BadgerStore, prepare func(c *Core, paths []string) error, marks func(paths []string) (adopted, flushed []*corepb.SliceMark), completed int32) error {
		c := NewCore(s, replicaPrefix, 0, full)
		paths, err := reportable(c, corepb.MaxReportObjects)
		if err != nil {
			return err
		}
		if prepare != nil {
			if err := prepare(c, paths); err != nil {
				return err
			}
		}
		adopted, flushed := marks(paths)
		r, err := coreapis.NewCowboyStagingServiceValidatingCore(c).ReportSlices(&coreapis.ReportSlicesRequest{Now: 1000, Index: 9, Payload: &corepb.ReportSlicesRequest{Adopted: adopted, Flushed: flushed}}, nil)
		if err != nil {
			return err
		}
		if r.ApplicationError != nil {
			return fmt.Errorf("the request was refused: %v", r.ApplicationError)
		}
		if r.Payload.Completed != completed {
			return fmt.Errorf("%d objects completed, want %d", r.Payload.Completed, completed)
		}
		return nil
	}
	whole := func(paths []string) []*corepb.SliceMark {
		var out []*corepb.SliceMark
		for _, p := range paths {
			out = append(out, mark(p, 0, 0xffffffff))
		}
		return out
	}
	t.Run("the most objects adopted: every pending row goes, and the bucket index with it", func(t *testing.T) {
		txnlimit.Check(t, "report", func(s *store.BadgerStore) error {
			return report(s, nil, func(paths []string) ([]*corepb.SliceMark, []*corepb.SliceMark) { return whole(paths), nil }, 0)
		})
	})
	t.Run("the most objects adopted in one half of the keys", func(t *testing.T) {
		txnlimit.Check(t, "report", func(s *store.BadgerStore) error {
			return report(s, nil, func(paths []string) ([]*corepb.SliceMark, []*corepb.SliceMark) {
				var out []*corepb.SliceMark
				for _, p := range paths {
					out = append(out, mark(p, 0, 0x7fffffff))
				}
				return out, nil
			}, 0)
		})
	})
	t.Run("the most objects completed: each is deleted with its pending rows, and a deletable row takes its place", func(t *testing.T) {
		txnlimit.Check(t, "report", func(s *store.BadgerStore) error {
			return report(s, nil, func(paths []string) ([]*corepb.SliceMark, []*corepb.SliceMark) { return nil, whole(paths) }, corepb.MaxReportObjects)
		})
	})
	t.Run("the most objects, adopted, then flushed through", func(t *testing.T) {
		txnlimit.Check(t, "report", func(s *store.BadgerStore) error {
			prepare := func(c *Core, paths []string) error {
				r, err := c.ReportSlices(&coreapis.ReportSlicesRequest{Now: 500, Payload: &corepb.ReportSlicesRequest{Adopted: whole(paths)}}, nil)
				if err == nil && r.ApplicationError != nil {
					err = fmt.Errorf("adopt: %v", r.ApplicationError)
				}
				return err
			}
			return report(s, prepare, func(paths []string) ([]*corepb.SliceMark, []*corepb.SliceMark) { return nil, whole(paths) }, corepb.MaxReportObjects)
		})
	})
	t.Run("the most marks: many of each object, each of a narrow range", func(t *testing.T) {
		txnlimit.Check(t, "report", func(s *store.BadgerStore) error {
			return report(s, nil, func(paths []string) ([]*corepb.SliceMark, []*corepb.SliceMark) {
				var adopted, flushed []*corepb.SliceMark
				for i := 0; len(adopted)+len(flushed) < corepb.MaxReportMarks; i++ {
					p := paths[i%len(paths)]
					lo := uint32(i/len(paths)) * 4
					if i%2 == 0 {
						adopted = append(adopted, mark(p, lo, lo+1))
					} else {
						flushed = append(flushed, mark(p, lo+2, lo+3))
					}
				}
				return adopted, flushed
			}, 0)
		})
	})
}

func TestDropObjectsAtItsBoundFitsATransaction(t *testing.T) {
	txnlimit.Check(t, "drop", func(s *store.BadgerStore) error {
		c := NewCore(s, replicaPrefix, 0, full)
		// the most objects, complete: small ones (a bucket each), with the longest paths
		var paths []string
		for lo := 0; lo < corepb.MaxDropObjects; lo += corepb.MaxObjectsPerRegistration {
			var regs []*corepb.ObjectRegistration
			for j := lo; j < min(lo+corepb.MaxObjectsPerRegistration, corepb.MaxDropObjects); j++ {
				paths = append(paths, boundPath(j))
				regs = append(regs, synthetic(6, 1).request(boundPath(j)))
			}
			if err := registerOK(c, int64(lo+1), regs...); err != nil {
				return err
			}
		}
		for lo := 0; lo < len(paths); lo += corepb.MaxReportObjects {
			var marks []*corepb.SliceMark
			for _, p := range paths[lo:min(lo+corepb.MaxReportObjects, len(paths))] {
				marks = append(marks, mark(p, 0, 0xffffffff))
			}
			r, err := c.ReportSlices(&coreapis.ReportSlicesRequest{Now: 100, Payload: &corepb.ReportSlicesRequest{Flushed: marks}}, nil)
			if err != nil {
				return err
			}
			if r.ApplicationError != nil {
				return fmt.Errorf("report: %v", r.ApplicationError)
			}
		}
		r, err := coreapis.NewCowboyStagingServiceValidatingCore(c).DropObjects(&coreapis.DropObjectsRequest{Now: 200, Index: 9, Payload: &corepb.DropObjectsRequest{Paths: paths}}, nil)
		if err != nil {
			return err
		}
		if r.ApplicationError != nil || r.Payload.Dropped != corepb.MaxDropObjects {
			return fmt.Errorf("dropped %v: %v", r.Payload, r.ApplicationError)
		}
		return nil
	})
}

// A restore inserts the rows of a snapshot in transactions of its own, a few hundred entities to each and fewer where they take more: the objects of
// a snapshot that have the most buckets, and the marks of them with a pending row for each block, are far more than a transaction of a store whose limits
// are 1/2.5 of Badger's takes in 512 of them.
func TestRestoreOfManyLargeObjectsFitsTransactions(t *testing.T) {
	source := NewCore(txnlimit.Store(t, 1), replicaPrefix, 0, full)
	const n = 700
	for j := 0; j < n; j++ {
		require.NoError(t, registerOK(source, int64(j+1), synthetic(16, scattered(16, corepb.MaxObjectBuckets)...).request(boundPath(j))))
	}
	snapshot := snapshotBytes(t, source)

	restored := NewCore(txnlimit.Store(t, txnlimit.Margin), replicaPrefix, 0, full)
	require.NoError(t, restored.Restore(io.NopCloser(bytes.NewReader(snapshot))), "which also checks every row against the others")
	txn := restored.badgerStore.View()
	defer txn.Discard()
	objects, err := restored.objects.ListAll(txn)
	require.NoError(t, err)
	require.Len(t, objects, n)
	pending := 0
	require.NoError(t, restored.marks.EachPendingKey(txn, func([]byte) (bool, error) { pending++; return true, nil }))
	require.Equal(t, n*pendingBlks, pending, "a pending row of each object in each block")
}
