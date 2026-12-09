package cowboy

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/evrblk/monstera/cluster"
	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/corepb"
)

// ingesterReplicas maps the ID of each Ingester replica of the cluster to its shard and its node.
func ingesterReplicas(t *testing.T, sys *System) (shardOf, nodeOf map[string]string) {
	t.Helper()
	shardOf, nodeOf = map[string]string{}, map[string]string{}
	for _, a := range sys.Cluster.Config.Applications {
		if a.Name != IngesterApp {
			continue
		}
		for _, sh := range a.Shards {
			for _, r := range sh.Replicas {
				shardOf[r.Id], nodeOf[r.Id] = sh.Id, r.NodeId
			}
		}
	}
	require.NotEmpty(t, shardOf)
	return shardOf, nodeOf
}

// leadingByShard says, for each Ingester shard, which of its replicas run the leader's parts of their workers.
func leadingByShard(t *testing.T, sys *System) map[string][]string {
	t.Helper()
	shardOf, _ := ingesterReplicas(t, sys)
	out := map[string][]string{}
	for id, shard := range shardOf {
		if w := sys.replicas.WorkerOf(id); w != nil && w.Leading() {
			out[shard] = append(out[shard], id)
		}
	}
	return out
}

// oneLeaderEach is the state of a cluster in which every Ingester shard has exactly one replica that runs the leader's parts.
func oneLeaderEach(t *testing.T, sys *System, shards int) bool {
	l := leadingByShard(t, sys)
	if len(l) != shards {
		return false
	}
	for _, ids := range l {
		if len(ids) != 1 {
			return false
		}
	}
	return true
}

func runningLoops(c *Config) {
	c.Worker.SyncInterval, c.Worker.TickInterval, c.Worker.FlushInterval = 5*time.Millisecond, 20*time.Millisecond, 20*time.Millisecond
	c.Worker.GCInterval, c.Worker.ReportInterval = 50*time.Millisecond, 20*time.Millisecond
}

// The leader's parts of the worker, the poll, the tick, the flush, the reports and the GC, run on the replica that leads the shard
// and on no other (DESIGN.md 9.2 and 5.5). Every replica of every shard goes on downloading and holding the lines.
func TestOnlyTheLeaderOfAShardRunsTheLeadersParts(t *testing.T) {
	h := buildWith(t, true, nil, runningLoops)
	require.NoError(t, h.sys.Start(context.Background()))

	require.Eventually(t, func() bool { return oneLeaderEach(t, h.sys, 4) }, 60*time.Second, 50*time.Millisecond,
		"each of the 4 Ingester shards has one replica that leads it")
	require.Never(t, func() bool {
		for _, ids := range leadingByShard(t, h.sys) {
			if len(ids) > 1 {
				return true
			}
		}
		return false
	}, time.Second, 20*time.Millisecond, "and never two")

	// the data goes through it: adopted by the leader, downloaded by every replica, and read back
	h.mustPush("", many(12)...)
	require.Eventually(t, func() bool { return len(h.queryNoRequire(`{app=~"svc-.*"}`)) == 12 }, 20*time.Second, 10*time.Millisecond)
	shardOf, _ := ingesterReplicas(t, h.sys)
	require.Eventually(t, func() bool {
		held := map[string][]int{}
		for id, shard := range shardOf {
			held[shard] = append(held[shard], h.sys.replicas.WorkerOf(id).LocalSlices())
		}
		total := 0
		for _, n := range held {
			if len(n) != 3 || n[0] != n[1] || n[1] != n[2] {
				return false
			}
			total += n[0]
		}
		return total > 0
	}, 20*time.Second, 20*time.Millisecond, "every replica of a shard holds the slices, the followers too")
}

// Every replica of every Ingester shard, the leader and the followers, runs the replica's part of its worker (DESIGN.md 9.2): it follows the core of
// its own replica, in the process, and downloads its slices; and the data a push brings is on all of them.
func TestEveryReplicaFollowsItsOwnCoreAndHoldsTheSlices(t *testing.T) {
	h := buildWith(t, true, nil, runningLoops)
	require.NoError(t, h.sys.Start(context.Background()))
	shardOf, _ := ingesterReplicas(t, h.sys)
	follows := func() bool {
		for id := range shardOf {
			w := h.sys.replicas.WorkerOf(id)
			if w == nil || !w.Following() || !w.ReadsOwnCore() {
				return false
			}
		}
		return true
	}
	require.Eventually(t, follows, 60*time.Second, 50*time.Millisecond, "all 12 replicas follow their own core")
	require.Eventually(t, func() bool { return oneLeaderEach(t, h.sys, 4) }, 60*time.Second, 50*time.Millisecond, "and one of each shard also leads it")

	h.mustPush("", many(24)...)
	require.Eventually(t, func() bool {
		held := map[string][]int{}
		for id, shard := range shardOf {
			held[shard] = append(held[shard], h.sys.replicas.WorkerOf(id).LocalSlices())
		}
		total := 0
		for _, n := range held {
			if len(n) != 3 || n[0] == 0 || n[0] != n[1] || n[1] != n[2] {
				return false
			}
			total += n[0]
		}
		return total > 0
	}, 20*time.Second, 20*time.Millisecond, "every replica of a shard holds the same slices, the followers too")
	require.Eventually(t, func() bool { return len(h.queryNoRequire(`{app=~"svc-.*"}`)) == 24 }, 20*time.Second, 20*time.Millisecond)
}

// When the node of a shard's leader goes away, Monstera stops the leader's parts there and starts them on the replica that
// leads next, and the shard goes on flushing: a line pushed after the change reaches a chunk.
func TestAnotherReplicaTakesTheLeadersPartsWhenTheLeaderGoes(t *testing.T) {
	h := buildWith(t, true, nil, func(c *Config) {
		runningLoops(c)
		c.Worker.FlushMaxAge = 100 * time.Millisecond
	})
	ctx := context.Background()
	require.NoError(t, h.sys.Start(ctx))
	require.Eventually(t, func() bool { return oneLeaderEach(t, h.sys, 4) }, 60*time.Second, 50*time.Millisecond)

	// stop the node that leads the first shard
	shardOf, nodeOf := ingesterReplicas(t, h.sys)
	before := leadingByShard(t, h.sys)
	var shard, gone string
	for sh, ids := range before {
		if shard == "" || sh < shard {
			shard, gone = sh, ids[0]
		}
	}
	node := nodeOf[gone]
	survivors := []string{}
	for id, sh := range shardOf {
		if nodeOf[id] != node {
			survivors = append(survivors, id)
			_ = sh
		}
	}
	idx := -1
	for i := range h.sys.Cluster.Nodes {
		if fmt.Sprintf("node-%d", i+1) == node {
			idx = i
		}
	}
	require.GreaterOrEqual(t, idx, 0)
	h.sys.Cluster.Nodes[idx].Stop()

	require.Eventually(t, func() bool {
		l := leadingByShard(t, h.sys)
		for sh, ids := range l {
			if len(ids) > 1 {
				return false
			}
			for _, id := range ids {
				if nodeOf[id] == node {
					return false // the stopped node's worker still runs
				}
			}
			_ = sh
		}
		ids := l[shard]
		return len(ids) == 1 && ids[0] != gone && shardOf[ids[0]] == shard
	}, 60*time.Second, 50*time.Millisecond, "another replica of the shard leads it now, and the one that went does nothing")

	// the replicas on the other nodes went on following their cores through the change: a failover starts and stops no replica worker
	for _, id := range survivors {
		w := h.sys.replicas.WorkerOf(id)
		require.NotNil(t, w, id)
		require.True(t, w.Following(), "%s still follows its core", id)
	}

	// a push after the change is flushed by the new leader
	chunks := func() int {
		keys, err := h.sys.Bucket.List(ctx, "chunks/")
		require.NoError(t, err)
		return len(keys)
	}
	n := chunks()
	var last string
	require.Eventuallyf(t, func() bool {
		resp := h.push("", many(24)...)
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		last = fmt.Sprintf("%d %s", resp.StatusCode, body)
		return resp.StatusCode/100 == 2
	}, 60*time.Second, 100*time.Millisecond, "a push is acknowledged (last answer: %s)", &last)
	require.Eventually(t, func() bool { return chunks() > n }, 60*time.Second, 50*time.Millisecond, "the shards flush: chunks are in the object store")
	require.Eventually(t, func() bool { return len(h.queryNoRequire(`{app=~"svc-.*"}`)) >= 24 }, 30*time.Second, 50*time.Millisecond)
}

// A replica whose node has a zone label and a client that has a zone: the recent reads, which any replica of a shard can answer,
// go to the replica in the client's zone (DESIGN.md 9.1), and to the others only when it cannot answer.
func TestRecentReadsGoToTheReplicasInTheZoneOfTheClient(t *testing.T) {
	h := buildWith(t, true, func(c *ClusterConfig) {
		c.Zones, c.ClientZone = []string{"zone-a", "zone-b", "zone-c"}, "zone-b"
	}, nil)
	ctx := context.Background()
	shardOf, nodeOf := ingesterReplicas(t, h.sys)
	zoneOf := func(id string) string {
		n, err := h.sys.Cluster.Config.GetNode(nodeOf[id])
		require.NoError(t, err)
		return n.Zone()
	}
	for id, shard := range shardOf {
		z := map[string]bool{}
		for other, sh := range shardOf {
			if sh == shard {
				z[zoneOf(other)] = true
			}
		}
		require.Len(t, z, 3, "the replicas of %s are in three zones (%s)", shard, zoneOf(id))
	}

	layout, err := h.sys.Layout.Shards()
	require.NoError(t, err)
	require.Len(t, layout, 4)
	read := func(times int) {
		t.Helper()
		for _, sh := range layout {
			for i := 0; i < times; i++ {
				_, err := h.sys.Ingester.QueryRecent(ctx, &corepb.QueryRecentRequest{
					Tenant: "t", Matchers: []*corepb.Matcher{{Name: "app", Type: corepb.MatchType_MATCH_TYPE_EQUAL, Value: "x"}},
				}, sh.ID)
				require.NoError(t, err)
			}
		}
	}
	served := func() map[string]int64 {
		out := map[string]int64{}
		for id := range shardOf {
			if w := h.sys.replicas.WorkerOf(id); w != nil {
				out[zoneOf(id)] += w.RecentReads()
			}
		}
		return out
	}

	read(30)
	require.Equal(t, map[string]int64{"zone-a": 0, "zone-b": 4 * 30, "zone-c": 0}, served(), "every read was answered in the client's zone")

	// the replicas in the client's zone go away: the reads are answered elsewhere
	h.sys.Cluster.Nodes[1].Stop() // node-2, in zone-b
	before := served()
	read(30)
	after := served()
	require.Equal(t, int64(4*30), after["zone-a"]-before["zone-a"]+after["zone-c"]-before["zone-c"], "the reads were answered by the other zones")
}

// A cluster whose shards have two replicas in one zone is refused: a client that prefers its zone would read from one replica
// only, and a zone going down would take two of the three.
func TestAClusterWithTwoReplicasOfAShardInOneZoneIsRefused(t *testing.T) {
	_, err := NewClustered(ClusterConfig{
		Config: Config{Bucket: nil, DataDir: t.TempDir()}, Nodes: 3, ReplicationFactor: 3, Zones: []string{"a", "b"},
	})
	require.Error(t, err)
	require.True(t, strings.Contains(err.Error(), "different zones"), err.Error())

	// four nodes in three zones: the fourth node shares the zone of the first
	_, err = NewClustered(ClusterConfig{
		Config: Config{DataDir: t.TempDir()}, Nodes: 4, ReplicationFactor: 3, Zones: []string{"a", "b", "c"},
	})
	require.Error(t, err)

	c := cluster.CreateEmptyConfig()
	_, err = c.CreateNode("n1", "n1")
	require.NoError(t, err)
	_, err = c.CreateNode("n2", "n2")
	require.NoError(t, err)
	require.NoError(t, CheckReplicaZones(c), "an empty cluster, and nodes with no zone, pass")
}
