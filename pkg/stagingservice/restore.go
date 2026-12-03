package stagingservice

import (
	"fmt"
	"slices"

	"github.com/spiridonov/cowboy/pkg/corepb"
)

// verifyRestored checks, after a restore, what the rows of the tables cannot check one by one,
// because it is about the snapshot as a whole. A snapshot that contradicts itself is refused with
// an error naming the first path at fault:
//
//   - an object without a marks row, or a marks row without an object;
//   - an object whose bucket index does not describe the keys its marks say are needed, or that has
//     no index although a needed key is not adopted, or still has it although every needed key is
//     adopted (the index is dropped at that moment, and only then);
//   - a deletable row whose path is also a live object;
//   - a pending index that is not what the marks say: a row for a block in which every needed key
//     is adopted, a block without a row where one is not, or a row of no object. (The index is built
//     from the marks while they are inserted, so this is a check of the building.)
//
// A core whose bounds hold none of the snapshot's paths restored nothing, and passes.
func (c *Core) verifyRestored() error {
	txn := c.badgerStore.View()
	defer txn.Discard()

	if err := c.objects.Each(txn, func(object *corepb.StagedObject) (bool, error) {
		marks, err := c.marks.Find(txn, object.Path)
		if err != nil {
			return false, err
		}
		if marks == nil {
			return false, fmt.Errorf("staging snapshot: object %q has no marks", object.Path)
		}
		if len(object.Buckets) > 0 {
			if want := neededSpans(int(object.Bits), object.Buckets); !spansEqual(want, marks.Needed) {
				return false, fmt.Errorf("staging snapshot: object %q does not have the keys its marks need", object.Path)
			}
		}
		if indexDropped, adopted := len(object.Buckets) == 0, covers(marks.Adopted, marks.Needed); indexDropped != adopted {
			return false, fmt.Errorf("staging snapshot: object %q has its bucket index dropped: %v, every needed key adopted: %v", object.Path, indexDropped, adopted)
		}
		return true, nil
	}); err != nil {
		return err
	}

	rows := 0
	if err := c.marks.Each(txn, func(marks *corepb.ObjectMarks) (bool, error) {
		object, err := c.objects.Find(txn, marks.Path)
		if err != nil {
			return false, err
		}
		if object == nil {
			return false, fmt.Errorf("staging snapshot: the marks of %q have no object", marks.Path)
		}
		for _, block := range pendingBlocks(marks) {
			has, err := c.marks.HasPending(txn, block, marks.Path)
			if err != nil {
				return false, err
			}
			if !has {
				return false, fmt.Errorf("staging snapshot: object %q has no pending row for block %d", marks.Path, block)
			}
			rows++
		}
		return true, nil
	}); err != nil {
		return err
	}
	have := 0
	if err := c.marks.EachPendingKey(txn, func(key []byte) (bool, error) {
		have++
		return true, nil
	}); err != nil {
		return err
	}
	if have != rows {
		return fmt.Errorf("staging snapshot: the pending index has %d rows, the marks need %d", have, rows)
	}

	return c.deletable.Each(txn, func(row *corepb.DeletableObject) (bool, error) {
		object, err := c.objects.Find(txn, row.Path)
		if err != nil {
			return false, err
		}
		if object != nil {
			return false, fmt.Errorf("staging snapshot: object %q is both live and deletable", row.Path)
		}
		return true, nil
	})
}

// spansEqual says whether two span lists have the same spans.
func spansEqual(a, b []*corepb.KeySpan) bool {
	return slices.EqualFunc(a, b, func(x, y *corepb.KeySpan) bool { return x.Lo == y.Lo && x.Hi == y.Hi })
}
