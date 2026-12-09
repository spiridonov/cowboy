package idservice

import (
	"bytes"
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/evrblk/monstera/store"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/coreapis"
	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/internal/txnlimit"
	"github.com/spiridonov/cowboy/pkg/sharding"
)

// An update is one transaction of the store, and a core must not fail: see corepb's bounds and pkg/internal/txnlimit. These tests run the worst update
// that the validators and the core's own bounds let in, with the longest tenant and the largest label sets, on a store whose limits are 1/2.5 of
// Badger's. TXNLIMIT_REPORT=1 go test says how much of a transaction each of them does use.

// longTenant is the longest tenant there is: it is in six keys of every stream.
var longTenant = strings.Repeat("t", corepb.MaxTenantLen)

// labelsOfSize is the labels of stream i, size bytes of them.
func labelsOfSize(i, size int) string {
	head := fmt.Sprintf(`{n="%d",pad="`, i)
	tail := `"}`
	return head + strings.Repeat("x", max(0, size-len(head)-len(tail))) + tail
}

// numberOf is the n of labelsOfSize(n, ...).
func numberOf(labels string) int {
	n, _ := strconv.Atoi(strings.TrimPrefix(labels[:strings.Index(labels, `",`)], `{n="`))
	return n
}

// chained makes a core on the store whose streams are displaced: eight of them have one home slot, so a stream takes the slot of its chain.
func chained(s *store.BadgerStore, cfg Config) *Core {
	c := NewCore(s, replicaPrefix, 0, full, cfg)
	c.hash = func(labels string) uint64 { return uint64(numberOf(labels)/maxSlots+1) * 0x9e3779b97f4a7c15 }
	return c
}

// resolveAll resolves the streams in steps of step, which fit, the way a state is made; it fails the test on anything but an application error
// of a request that the core refused.
func resolveAll(c coreapis.CowboyIdServiceCoreApi, tenant string, partition, partitions uint32, now int64, labels []string, step int) error {
	for lo := 0; lo < len(labels); lo += step {
		regs := make([]*corepb.StreamReg, 0, step)
		for _, l := range labels[lo:min(lo+step, len(labels))] {
			regs = append(regs, &corepb.StreamReg{Labels: l})
		}
		r, err := c.ResolveStreams(&coreapis.ResolveStreamsRequest{Now: now, Payload: &corepb.ResolveStreamsRequest{Tenant: tenant, Streams: regs, Partition: partition, Partitions: partitions}}, nil)
		if err != nil {
			return err
		}
		if r.ApplicationError != nil {
			return fmt.Errorf("resolve: %v", r.ApplicationError)
		}
	}
	return nil
}

// demoteAll makes every active stream inactive.
func demoteAll(c *Core, now int64) error {
	for {
		r, err := c.EvictStreams(&coreapis.EvictStreamsRequest{Now: now, Payload: &corepb.EvictStreamsRequest{EvictAfterNanos: 1 << 60, ActiveAfterNanos: 1, Limit: corepb.MaxEvictLimit}}, nil)
		if err != nil {
			return err
		}
		if !r.Payload.More {
			return nil
		}
	}
}

// fourPartitions is the core of a tenant of four partitions, on the store a core of one partition made.
func fourPartitions(s *store.BadgerStore) *Core {
	return NewCore(s, replicaPrefix, 0, full, Config{TenantLimits: map[string]int{longTenant: 400_000}, PartitionStreams: 100_000})
}

// inPartition is n labels of size bytes, the first ones that fall in partition 0 of 4.
func inPartition(n, size int) []string {
	var out []string
	for i := 0; len(out) < n; i++ {
		l := labelsOfSize(i, size)
		if sharding.PartitionOf(ids.Hash(l), 4) == 0 {
			out = append(out, l)
		}
	}
	return out
}

func TestResolveStreamsAtItsBoundFitsATransaction(t *testing.T) {
	resolve := func(c *Core, partition, partitions uint32, now int64, labels []string, want corepb.StreamStatus) error {
		v := coreapis.NewCowboyIdServiceValidatingCore(c)
		regs := make([]*corepb.StreamReg, len(labels))
		for i, l := range labels {
			regs[i] = &corepb.StreamReg{Labels: l}
		}
		r, err := v.ResolveStreams(&coreapis.ResolveStreamsRequest{Now: now, Index: 9000, Payload: &corepb.ResolveStreamsRequest{Tenant: longTenant, Streams: regs, Partition: partition, Partitions: partitions}}, nil)
		if err != nil {
			return err
		}
		if r.ApplicationError != nil {
			return fmt.Errorf("the request was refused: %v", r.ApplicationError)
		}
		for i, res := range r.Payload.Results {
			if res.Status != want {
				return fmt.Errorf("stream %d is %v, want %v", i, res.Status, want)
			}
		}
		return nil
	}
	many := func(i int) string { return labelsOfSize(i, corepb.MaxResolveLabelBytes/corepb.MaxResolveStreams-16) }
	var manyLabels, longLabels []string
	for i := 0; i < corepb.MaxResolveStreams; i++ {
		manyLabels = append(manyLabels, many(i))
	}
	for i := 0; i < corepb.MaxResolveLabelBytes/corepb.MaxLabelsLen; i++ {
		longLabels = append(longLabels, labelsOfSize(i, corepb.MaxLabelsLen))
	}

	for name, labels := range map[string][]string{"the most streams": manyLabels, "the most label bytes, labels of the longest": longLabels} {
		t.Run(name+", created, displaced", func(t *testing.T) {
			txnlimit.Check(t, "resolve", func(s *store.BadgerStore) error {
				return resolve(chained(s, Config{}), 0, 0, 1, labels, corepb.StreamStatus_STREAM_STATUS_CREATED)
			})
		})
		t.Run(name+", all there and active", func(t *testing.T) {
			txnlimit.Check(t, "resolve", func(s *store.BadgerStore) error {
				c := chained(s, Config{})
				if err := resolveAll(c, longTenant, 0, 0, 1, labels, 20); err != nil {
					return err
				}
				return resolve(c, 0, 0, 2, labels, corepb.StreamStatus_STREAM_STATUS_EXISTS)
			})
		})
	}
	t.Run("the most streams, inactive, in another partition than the row says", func(t *testing.T) {
		labels := inPartition(corepb.MaxResolveStreams, corepb.MaxResolveLabelBytes/corepb.MaxResolveStreams-16)
		txnlimit.Check(t, "resolve", func(s *store.BadgerStore) error {
			one := NewCore(s, replicaPrefix, 0, full, Config{})
			if err := resolveAll(one, longTenant, 0, 0, 1, labels, 50); err != nil {
				return err
			}
			if err := demoteAll(one, 1<<40); err != nil {
				return err
			}
			// they come back (exists), each in the partition it is in now, which is not the one its row has
			return resolve(fourPartitions(s), 0, 4, 1<<41, labels, corepb.StreamStatus_STREAM_STATUS_EXISTS)
		})
	})
}

func TestTouchStreamsAtItsBoundFitsATransaction(t *testing.T) {
	labels := inPartition(corepb.MaxTouchStreams, corepb.MaxLabelsLen)
	touchOf := func(c *Core, now int64) error {
		v := coreapis.NewCowboyIdServiceValidatingCore(c)
		ts := make([]*corepb.TouchedStream, len(labels))
		for i, l := range labels {
			ts[i] = &corepb.TouchedStream{Tenant: longTenant, Id: uint64(ids.Hash(l)), LastSeen: now}
		}
		r, err := v.TouchStreams(&coreapis.TouchStreamsRequest{Now: now, Index: 9000, Payload: &corepb.TouchStreamsRequest{Streams: ts}}, nil)
		if err != nil {
			return err
		}
		if r.ApplicationError != nil {
			return fmt.Errorf("the request was refused: %v", r.ApplicationError)
		}
		for i, k := range r.Payload.Known {
			if !k {
				return fmt.Errorf("stream %d is not known", i)
			}
		}
		return nil
	}
	t.Run("active streams of labels of the longest", func(t *testing.T) {
		txnlimit.Check(t, "touch", func(s *store.BadgerStore) error {
			c := NewCore(s, replicaPrefix, 0, full, Config{})
			if err := resolveAll(c, longTenant, 0, 0, 1, labels, 20); err != nil {
				return err
			}
			return touchOf(c, 1<<30)
		})
	})
	t.Run("inactive streams that come back in another partition", func(t *testing.T) {
		txnlimit.Check(t, "touch", func(s *store.BadgerStore) error {
			one := NewCore(s, replicaPrefix, 0, full, Config{})
			if err := resolveAll(one, longTenant, 0, 0, 1, labels, 20); err != nil {
				return err
			}
			if err := demoteAll(one, 1<<40); err != nil {
				return err
			}
			return touchOf(fourPartitions(s), 1<<41)
		})
	})
}

func TestEvictStreamsDoesAtMostItsBoundWhateverTheLimit(t *testing.T) {
	n := corepb.MaxEvictLimit
	for _, limit := range []int32{0, corepb.MaxEvictLimit, 3 * corepb.MaxEvictLimit, 1 << 30} {
		t.Run(fmt.Sprintf("limit %d", limit), func(t *testing.T) {
			txnlimit.Check(t, "evict", func(s *store.BadgerStore) error {
				c := NewCore(s, replicaPrefix, 0, full, Config{})
				// 3 bounds of streams that are old enough to be evicted and 3 that are to be demoted, of labels of the longest
				var old, idle []string
				for i := 0; i < 3*n; i++ {
					old = append(old, labelsOfSize(i, corepb.MaxLabelsLen))
					idle = append(idle, labelsOfSize(3*n+i, corepb.MaxLabelsLen))
				}
				if err := resolveAll(c, longTenant, 0, 0, 10, old, 20); err != nil {
					return err
				}
				if err := resolveAll(c, longTenant, 0, 0, 1000, idle, 20); err != nil {
					return err
				}
				r, err := c.EvictStreams(&coreapis.EvictStreamsRequest{Now: 100_000, Index: 9000, Payload: &corepb.EvictStreamsRequest{EvictAfterNanos: 99_000, ActiveAfterNanos: 50_000, Limit: limit}}, nil)
				if err != nil {
					return err
				}
				if r.Payload.Evicted != int32(n) || r.Payload.Demoted != int32(n) || !r.Payload.More {
					return fmt.Errorf("a call did %d evictions and %d demotions, more %v: want %d, %d and more", r.Payload.Evicted, r.Payload.Demoted, r.Payload.More, n, n)
				}
				return nil
			})
		})
	}
}

// The evictor asks again while the core says there is more, and everything that is due goes in the end.
func TestEvictStreamsGoesOnWhileThereIsMore(t *testing.T) {
	c := newCore(t, Config{})
	const n = 3*corepb.MaxEvictLimit + 7
	var labels []string
	for i := 0; i < n; i++ {
		labels = append(labels, lab(i))
	}
	require.NoError(t, resolveAll(c, "t", 0, 0, 10, labels, 100))
	calls, evicted := 0, 0
	for {
		r, err := c.EvictStreams(&coreapis.EvictStreamsRequest{Now: 100_000, Payload: &corepb.EvictStreamsRequest{EvictAfterNanos: 99_000}}, nil)
		require.NoError(t, err)
		calls++
		evicted += int(r.Payload.Evicted)
		require.LessOrEqual(t, int(r.Payload.Evicted), corepb.MaxEvictLimit)
		if !r.Payload.More {
			break
		}
	}
	require.Equal(t, n, evicted)
	require.Equal(t, 4, calls)
}

// A restore inserts the streams of a snapshot in transactions of its own, a few hundred to each and fewer where they take more: 512 streams of labels
// of the longest are more than a transaction of a store whose limits are 1/2.5 of Badger's takes.
func TestRestoreOfManyStreamsOfLongLabelsFitsTransactions(t *testing.T) {
	source := NewCore(txnlimit.Store(t, 1), replicaPrefix, 0, full, Config{})
	const n = 700
	var labels []string
	for i := 0; i < n; i++ {
		labels = append(labels, labelsOfSize(i, corepb.MaxLabelsLen))
	}
	require.NoError(t, resolveAll(source, longTenant, 0, 0, 1, labels, 20))
	snapshot := snapshotBytes(t, source)

	restored := NewCore(txnlimit.Store(t, txnlimit.Margin), replicaPrefix, 0, full, Config{})
	require.NoError(t, restored.Restore(io.NopCloser(bytes.NewReader(snapshot))))
	for _, r := range lookup(t, restored, longTenant, labels...) {
		require.Equal(t, exists, r.Status)
	}
	require.Equal(t, n, activeCount(t, restored, longTenant))
}
