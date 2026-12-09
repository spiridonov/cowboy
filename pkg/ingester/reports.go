package ingester

import (
	"errors"
	"fmt"
	"math"

	"github.com/evrblk/monstera/store"
	"github.com/evrblk/monstera/utils"
	"github.com/evrblk/yellowstone-common/honey"

	"github.com/spiridonov/cowboy/pkg/corepb"
)

// reportsTable is the outbox of the shard: the marks it owes the StagingService, two for each
// slice. An `adopted` mark says "the shard holds this part of the object, and nobody has to
// list it for this range again"; it is owed from the moment the slice is adopted. A `flushed`
// mark says "its data is in chunks the Indexer knows"; it is owed from the moment the slice is
// finalized. The StagingService deletes a staging object when flushed marks cover all its data
// buckets, so a mark that is lost means an object that is never deleted, or listed again and
// again. The marks therefore live in the replicated state until a worker has delivered them
// and acknowledged: a worker that restarts, or a leader that changes, loses none.
//
// The id of a report is 2 * the slice's number for the adopted mark and 2 * the number + 1
// for the flushed one, so the two kinds never share an id, and the reports are listed in the
// order the slices were adopted in, the adopted mark of a slice before its flushed one. A row
// exists until AckReports deletes it, so the table holds exactly what is owed. A slice is
// adopted and finalized once, so a mark is owed at most once. The path and the key range are
// the slice's own, as adopted: the worker narrows the range to its own before it reports.
//
// The table is independent of the slices table. A slice is purged by GC some time after it
// is finalized, and its marks may still be unacknowledged then; purging touches nothing here.
// What a mark that outlives its slice does keep is the object's entry in the path index: while
// a mark of a slice is owed, so is the knowledge that the object was adopted (see slicesTable),
// and the last acknowledgement of a slice that is purged lets the object go.
//
// Table Primary Key:
// 1. report id (8 bytes, big endian)
type reportsTable struct {
	table *honey.BinaryTable[*corepb.Report, corepb.Report]
}

// newReportsTable scopes the table under the replica-unique prefix; see newCountersTable.
func newReportsTable(replicaPrefix []byte) *reportsTable {
	return &reportsTable{
		table: honey.NewBinaryTable[*corepb.Report, corepb.Report](
			utils.ConcatBytes(replicaPrefix, tablePrefixReports),
		),
	}
}

// Clear deletes every report row.
func (t *reportsTable) Clear(badgerStore *store.BadgerStore) error {
	return badgerStore.DeletePrefix(t.table.TableId())
}

// EachEntity streams every report as (canonical key, stored value).
func (t *reportsTable) EachEntity(txn *store.Txn, fn func(key []byte, value []byte) (bool, error)) error {
	return t.table.EachEntry(txn, fn)
}

// RestoreEntity decodes one streamed report and, if the key range it covers intersects
// bounds, stores it as it is, unclipped: the mark is for the slice's whole range, and the
// worker narrows it to the range of the shard it works for. A report that straddles the
// edge of the shard is kept by every shard it touches, as its slice is. A row that
// contradicts itself or its key is refused, because a report with a bad range would be sent
// to the StagingService.
//
// A merge seed can stream a report of the same slice twice (both halves of a slice that
// straddled the split kept one). The row is the same in both, and the mark is owed if it was
// owed in either half, so it is stored once: a mark must not be lost, because the
// StagingService then never deletes the object, or lists it again and again. Two different
// reports under one id are two slices under one number, and refused. See reconcile for the
// opposite danger.
func (t *reportsTable) RestoreEntity(txn *store.Txn, key []byte, value []byte, bounds honey.ShardRange) (bool, error) {
	report := &corepb.Report{}
	if err := report.UnmarshalBinary(value); err != nil {
		return false, err
	}
	if len(key) != 8 || utils.BytesToUint64(key) != report.Id {
		return false, fmt.Errorf("ingester report key does not match report %d", report.Id)
	}
	if err := checkReportRow(report); err != nil {
		return false, err
	}
	if !rangeIntersects(report.KeyLo, report.KeyHi, bounds) {
		return false, nil
	}
	previous, err := t.Get(txn, report.Id)
	switch {
	case err == nil:
		if !sameReport(previous, report) {
			return false, fmt.Errorf("ingester report %d is two different marks: of %q and of %q", report.Id, previous.Path, report.Path)
		}
	case !errors.Is(err, store.ErrNotFound):
		return false, err
	}
	return true, t.save(txn, report)
}

// sameReport reports whether two rows are the same mark: for the same part of the same object.
func sameReport(a, b *corepb.Report) bool {
	return a.Id == b.Id && a.Kind == b.Kind && a.Path == b.Path && a.KeyLo == b.KeyLo && a.KeyHi == b.KeyHi
}

// checkReportRow refuses a streamed report that has no business being stored: an id that is
// no slice's (slices start at 1, so the lowest is 2), a kind that is not the one the id says,
// no object path, or a key range upside down.
func checkReportRow(report *corepb.Report) error {
	switch {
	case report.Id < 2:
		return fmt.Errorf("ingester report id %d is no slice's", report.Id)
	case report.Kind != corepb.ReportKind_REPORT_KIND_ADOPTED && report.Kind != corepb.ReportKind_REPORT_KIND_FLUSHED:
		return fmt.Errorf("ingester report %d has no kind", report.Id)
	case report.Id != reportID(reportSeq(report.Id), report.Kind):
		return fmt.Errorf("ingester report %d is not the id of a %s mark", report.Id, report.Kind)
	case report.Path == "":
		return fmt.Errorf("ingester report %d has no object path", report.Id)
	case report.KeyLo > report.KeyHi:
		return fmt.Errorf("ingester report %d has key_lo above key_hi", report.Id)
	}
	return nil
}

// reportID is the id of the mark of a kind for the slice with this number.
func reportID(seq uint64, kind corepb.ReportKind) uint64 {
	if kind == corepb.ReportKind_REPORT_KIND_FLUSHED {
		return flushedReportID(seq)
	}
	return adoptedReportID(seq)
}

// AnyOwed reports whether a mark is owed for the slice with this number, of either kind.
func (t *reportsTable) AnyOwed(txn *store.Txn, seq uint64) (bool, error) {
	for _, id := range []uint64{adoptedReportID(seq), flushedReportID(seq)} {
		_, err := t.Get(txn, id)
		if err == nil {
			return true, nil
		}
		if !errors.Is(err, store.ErrNotFound) {
			return false, err
		}
	}
	return false, nil
}

// Get returns a report by id, or store.ErrNotFound.
func (t *reportsTable) Get(txn *store.Txn, id uint64) (*corepb.Report, error) {
	return t.table.Get(txn, reportKey(id))
}

// OweAdopted records that the adopted mark is owed for a slice.
func (t *reportsTable) OweAdopted(txn *store.Txn, slice *corepb.Slice) error {
	return t.save(txn, &corepb.Report{
		Id:    adoptedReportID(slice.Seq),
		Kind:  corepb.ReportKind_REPORT_KIND_ADOPTED,
		Path:  slice.ObjectPath,
		KeyLo: slice.KeyLo,
		KeyHi: slice.KeyHi,
	})
}

// OweFlushed records that the flushed mark is owed for a slice.
func (t *reportsTable) OweFlushed(txn *store.Txn, slice *corepb.Slice) error {
	return t.save(txn, &corepb.Report{
		Id:    flushedReportID(slice.Seq),
		Kind:  corepb.ReportKind_REPORT_KIND_FLUSHED,
		Path:  slice.ObjectPath,
		KeyLo: slice.KeyLo,
		KeyHi: slice.KeyHi,
	})
}

// Ack deletes a report. An id that has no report is ignored.
func (t *reportsTable) Ack(txn *store.Txn, id uint64) error {
	return t.table.Delete(txn, reportKey(id))
}

// ListAfter returns up to limit reports with an id above afterID, in ascending order of id (afterID 0
// is the whole table). It starts its scan at the key after afterID, so a page costs what it
// returns, however many marks are owed before it.
func (t *reportsTable) ListAfter(txn *store.Txn, afterID uint64, limit int) ([]*corepb.Report, error) {
	var out []*corepb.Report
	if afterID == math.MaxUint64 || limit <= 0 {
		return out, nil
	}
	err := t.table.ListInRange(txn, reportKey(afterID+1), nil, false, func(report *corepb.Report) (bool, error) {
		out = append(out, report)
		return len(out) < limit, nil
	})
	return out, err
}

// reconcile checks the reports restored against the slices restored, and drops the marks that
// the slices do not support.
//
// When two snapshots both hold a slice (it straddled the split) the later one replaced the
// earlier, so a report united from both can claim a state that the slice that is left is not
// in: a flushed mark whose slice is not finalized would tell the StagingService that data is
// flushed that is not, and it would delete the object before the shard flushed it. In a merge
// such a mark is dropped: the slice is flushed again by this shard, and the mark is owed then.
// In a single snapshot it cannot happen, and the snapshot is refused. An adopted mark is
// supported by a slice in any state, and so is a mark of a slice that is gone: it was purged,
// which only a finalized slice is, and purging does not wait for the marks, so they stay.
//
// The reports of slices that are gone are what the path index is rebuilt from, for those
// slices: the object of a purged slice stays known while a mark for it is owed, and the
// report carries its path.
//
// What is refused, merge or not, is a report that contradicts its slice: another object path
// or key range under the same number, or a number the numbering has not got to; and an object
// that a purged slice's report names and another slice holds or another purged slice's report
// names. That is a snapshot of another design, or the halves of a split that numbered their
// slices on their own and are now merged, which is not designed (DESIGN.md, Q16).
//
// It writes a row for each report that is of a slice that is gone (the path of its object), and a thousand reports may be
// owed, so it goes by reconcileChunk reports at a time, each of them in a transaction of its own: the rows it writes are the same
// whatever the places where it commits.
func (t *reportsTable) reconcile(s *store.BadgerStore, slices *slicesTable, next uint64, merge bool) error {
	view := s.View()
	reports, err := t.table.ListAll(view, []byte{})
	view.Discard()
	if err != nil {
		return err
	}
	for lo := 0; lo < len(reports); lo += reconcileChunk {
		if err := t.reconcileChunk(s, slices, next, merge, reports[lo:min(lo+reconcileChunk, len(reports))]); err != nil {
			return err
		}
	}
	return nil
}

// reconcileChunk is how many reports one transaction of a restore reconciles: each writes a path of at most corepb.MaxPathLen bytes.
const reconcileChunk = 2000

func (t *reportsTable) reconcileChunk(s *store.BadgerStore, slices *slicesTable, next uint64, merge bool, reports []*corepb.Report) error {
	txn := s.Update()
	defer txn.Discard()
	for _, report := range reports {
		seq := reportSeq(report.Id)
		if seq >= next {
			return fmt.Errorf("ingester report %d is for slice %d, which is not below the next number, %d", report.Id, seq, next)
		}
		slice, err := slices.Get(txn, seq)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				if err := t.rememberPurged(txn, slices, report); err != nil {
					return err
				}
				continue
			}
			return err
		}
		if report.Path != slice.ObjectPath || report.KeyLo != slice.KeyLo || report.KeyHi != slice.KeyHi {
			return fmt.Errorf("ingester report %d is for %q, but slice %d is of %q", report.Id, report.Path, seq, slice.ObjectPath)
		}
		if report.Kind == corepb.ReportKind_REPORT_KIND_FLUSHED && slice.FinalizedAt == 0 {
			if !merge {
				return fmt.Errorf("ingester report %d owes the flushed mark of slice %d, which is not finalized", report.Id, seq)
			}
			if err := t.Ack(txn, report.Id); err != nil {
				return err
			}
		}
	}
	return txn.Commit()
}

// rememberPurged makes the object of a report of a slice that is gone known again, as it was
// while the mark was owed. Two reports of one slice must be of one object, and the object must
// not be another slice's.
func (t *reportsTable) rememberPurged(txn *store.Txn, slices *slicesTable, report *corepb.Report) error {
	seq := reportSeq(report.Id)
	held, found, err := slices.SeqByPath(txn, report.Path)
	if err != nil {
		return err
	}
	if found && held != seq {
		return fmt.Errorf("ingester report %d is of the object %q, which is slice %d's", report.Id, report.Path, held)
	}
	partner, err := t.Get(txn, report.Id^1)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return err
	}
	if err == nil && (partner.Path != report.Path || partner.KeyLo != report.KeyLo || partner.KeyHi != report.KeyHi) {
		return fmt.Errorf("ingester reports %d and %d are of slice %d, and of different objects", report.Id, partner.Id, seq)
	}
	return slices.RememberPath(txn, report.Path, seq)
}

// save writes the report row.
func (t *reportsTable) save(txn *store.Txn, report *corepb.Report) error {
	return t.table.Set(txn, reportKey(report.Id), report)
}
