package workers

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
	"github.com/spiridonov/cowboy/pkg/ids"
	"github.com/spiridonov/cowboy/pkg/localstore"
	"github.com/spiridonov/cowboy/pkg/sharding"
	"github.com/spiridonov/cowboy/pkg/staging"
)

// shardCfg: a shard has 1000 bytes of lines a second at the most, the rate is the average of the last 2 buckets of 10 s, a stream gets fewer shards
// when 3 buckets have needed fewer, and no stream has more than 8.
var shardCfg = StreamShardConfig{Rate: 1000, Bucket: 10 * time.Second, Window: 2, LowerAfter: 3, Max: 8}

func TestShardsForFollowsTheRateOfTheLastBuckets(t *testing.T) {
	// a bucket of 10 s of a stream of r bytes a second has 10 r bytes
	per := func(rates ...int64) []int64 {
		out := make([]int64, len(rates))
		for i, r := range rates {
			out[i] = r * 10
		}
		return out
	}
	for _, tc := range []struct {
		name string
		have int
		hist []int64
		want int
	}{
		{"a stream that is slower than a shard is one", 1, per(300, 400, 500), 1},
		{"no history is no reason", 1, nil, 1},
		{"twice the rate of a shard is two", 1, per(2000, 2000), 2},
		{"a rate a little over is two, not one", 1, per(1001, 1001), 2},
		{"the average of the last two buckets, not of one", 1, per(0, 0, 1000, 2000), 2},
		{"as many as the rate needs", 1, per(5000, 5000), 5},
		{"no more than the most", 1, per(100000, 100000), 8},
		{"a burst of the newest bucket alone is not waited out", 2, per(0, 0, 0, 9000), 9 - 1},
		{"a burst of less than twice what there is waits for the average", 4, per(0, 0, 0, 7000), 4},
		{"a stream does not lose shards at a pause of one bucket", 4, per(4000, 4000, 4000, 0), 4},
		{"or of two", 4, per(4000, 4000, 4000, 0, 0), 4},
		{"it loses them when every bucket of the look back needs fewer", 4, per(1500, 1000, 800), 2},
		{"and goes down to what the busiest of them needs", 4, per(2500, 100, 100), 3},
		{"history shorter than the look back is not enough: the missing buckets are quiet", 4, per(500), 1},
		{"it stays at what it has when the rate is that", 3, per(2500, 2500, 2500), 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, shardsFor(tc.have, tc.hist, shardCfg))
		})
	}
	require.Equal(t, 1, shardsFor(5, per(9999, 9999), StreamShardConfig{Bucket: time.Second, Window: 1, LowerAfter: 1, Max: 4}), "no rate, no sharding")
}

func TestARunGoesToTheSameShardWhoeverCutsIt(t *testing.T) {
	k := localstore.Key{Tenant: "t", ID: 12345}
	seen := map[uint32]int{}
	for first := uint64(1); first <= 4000; first++ {
		i := shardOfRun(k, first, 4)
		require.Equal(t, i, shardOfRun(k, first, 4), "a function of the stream and the slice")
		require.Less(t, i, uint32(4))
		seen[i]++
	}
	for i := uint32(0); i < 4; i++ {
		require.InDelta(t, 1000, seen[i], 150, "the runs are spread evenly over the shards (shard %d)", i)
	}
	other := 0
	for first := uint64(1); first <= 100; first++ {
		if shardOfRun(localstore.Key{Tenant: "t", ID: 999}, first, 4) != shardOfRun(k, first, 4) {
			other++
		}
	}
	require.Greater(t, other, 40, "two streams do not put their runs in the same order of shards")
}

func TestShardLabelsAreTheLabelsOfTheStreamAndOneMore(t *testing.T) {
	parsed, err := ids.ParseCanonical(`{app="web", env="prod"}`)
	require.NoError(t, err)
	require.Equal(t, `{__stream_shard__="3", app="web", env="prod"}`, shardLabels(parsed, 3))
	again, err := ids.ParseCanonical(shardLabels(parsed, 3))
	require.NoError(t, err)
	require.Equal(t, `{__stream_shard__="0", app="web", env="prod"}`, shardLabels(again, 0), "a label set that has the label has it once")
}

// A stream that is faster than a shard is split: its runs are flushed as streams of their own with the label of the shard, which are the Indexer's and
// the IdService's, and the IdService counts none of them. Every line is in one chunk, and the lines of the stream are what they were.
func TestAHotStreamIsFlushedAsShardsThatAreStreamsOfTheirOwn(t *testing.T) {
	ctx := context.Background()
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.StreamShards = shardCfg })
	w := r.workers[0]
	hot := map[string]string{"app": "hot"}
	cold := map[string]string{"app": "cold"}
	push := func(sec int64, bytes int, tag string) {
		r.at(time.Duration(sec) * time.Second)
		r.push(item{"t", hot, []staging.Entry{se(sec, noise(bytes, tag))}}, item{"t", cold, []staging.Entry{se(sec, "cold "+tag)}})
		r.syncAll()
	}
	want := map[string][]string{}
	add := func(sec int64, bytes int, tag string) {
		push(sec, bytes, tag)
		want["hot"] = append(want["hot"], fmt.Sprintf("%d:%s", ts(sec), noise(bytes, tag)))
		want["cold"] = append(want["cold"], fmt.Sprintf("%d:cold %s", ts(sec), tag))
	}

	// 39 kB in each of three buckets of 10 s: 3.9 kB a second, which is four shards of 1 kB a second
	for i := int64(0); i < 3; i++ {
		add(10*i, 39000, fmt.Sprint("a", i))
	}
	r.at(30 * time.Second)
	r.syncAll()
	require.NoError(t, w.ShardOnce(ctx))
	counts, since := progressShards(t, r, "hot", "cold")
	require.Equal(t, []uint32{4, 0}, counts, "the hot stream is four shards, the cold one is not split")
	require.Greater(t, since[0], uint64(0))

	// the runs that start from now on are cut into shards, one run to one shard
	for i := int64(4); i < 20; i++ {
		add(10*i, 5000, fmt.Sprint("b", i))
	}
	r.settle()

	stored := r.stored("t", []*corepb.Matcher{{Name: "app", Type: corepb.MatchType_MATCH_TYPE_REGEXP, Value: ".+"}}, 0, 1<<62)
	got := map[string][]string{"hot": nil, "cold": nil}
	shards := map[string]int{}
	for labels, es := range stored {
		app := "hot"
		if strings.Contains(labels, `app="cold"`) {
			app = "cold"
		}
		if strings.Contains(labels, ids.StreamShardLabel) {
			shards[labels]++
			require.Equal(t, "hot", app, "only the hot stream is split: %s", labels)
		}
		for _, e := range es {
			got[app] = append(got[app], fmt.Sprintf("%d:%s", e.Ts, e.Line))
		}
	}
	for _, app := range []string{"hot", "cold"} {
		sort.Strings(got[app])
		sort.Strings(want[app])
		require.Equal(t, want[app], got[app], "every line of %s is in one chunk, once", app)
	}
	require.GreaterOrEqual(t, len(shards), 2, "the later runs are spread over the shards: %v", shards)
	require.Contains(t, stored, `{app="hot"}`, "the runs from before the split are the stream's whole")
	for labels := range shards {
		require.Regexp(t, `^\{__stream_shard__="[0-3]", app="hot"\}$`, labels)
	}

	// the IdService holds the shards but does not count them: they are not active, so a lookup does not know them
	for labels := range shards {
		part := sharding.PartitionOf(ids.Hash(labels), 1)
		lr, err := r.ids.LookupStreams(ctx, &corepb.LookupStreamsRequest{Tenant: "t", Streams: []*corepb.StreamReg{{Labels: labels}}, Partition: part, Partitions: 1})
		require.NoError(t, err)
		require.Equal(t, corepb.StreamStatus_STREAM_STATUS_UNKNOWN, lr.Results[0].Status, "a shard is stored inactive: %s", labels)
	}
}

// progressShards is what the core says of the shards of two streams of the tenant t, which are named by their app.
func progressShards(t *testing.T, r *rig, apps ...string) ([]uint32, []uint64) {
	t.Helper()
	req := &corepb.GetStreamProgressRequest{}
	for _, app := range apps {
		_, canon := ids.Canonical(map[string]string{"app": app})
		req.Streams = append(req.Streams, &corepb.TenantStream{Tenant: "t", Id: uint64(ids.Hash(canon))})
	}
	resp, err := r.ing.GetStreamProgress(context.Background(), req, r.shards[0].ID)
	require.NoError(t, err)
	return resp.Shards, resp.ShardsSince
}

// A stream is split from the slice the core says, and a run that started before it is flushed whole: the same lines are the same chunks on
// every replica, because the rule is the core's.
func TestAStreamThatIsNotFastIsNeverSplit(t *testing.T) {
	r := newRig(t, 1, func(c *IngesterWorkerConfig) { c.StreamShards = shardCfg })
	for i := int64(0); i < 6; i++ {
		r.at(time.Duration(10*i) * time.Second)
		r.push(item{"t", map[string]string{"app": "slow"}, []staging.Entry{se(10*i, noise(500, fmt.Sprint(i)))}})
		r.syncAll()
	}
	r.at(60 * time.Second)
	r.syncAll()
	require.NoError(t, r.workers[0].ShardOnce(context.Background()))
	counts, _ := progressShards(t, r, "slow")
	require.Equal(t, []uint32{0}, counts, "50 bytes a second is no reason")
	r.settle()
	for labels := range r.stored("t", eqm("app", "slow"), 0, 1<<62) {
		require.NotContains(t, labels, ids.StreamShardLabel)
	}
}
