package main

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func nodesOf(t *testing.T, n int) []Node {
	t.Helper()
	zones := []string{"zone-a", "zone-b", "zone-c"}
	var nodes []Node
	for i := 0; i < n; i++ {
		id := "cowboy-node-" + string(rune('0'+i))
		nodes = append(nodes, Node{ID: id, Address: id + ".cowboy-nodes:9000", Zone: zones[i%3]})
	}
	return nodes
}

var apps = []App{{"CowboyIdService", 2}, {"CowboyStagingService", 8}, {"CowboyIngester", 32}, {"CowboyIndexer", 4}}

// Every node holds the same number of replicas of an application, give or take one, however many nodes there are, and the three replicas of
// a shard are on three different nodes: the point of not placing them at random.
func TestMake_SpreadsTheReplicasEvenly(t *testing.T) {
	for _, n := range []int{3, 4, 5, 6, 7, 9} {
		config, err := Make(nodesOf(t, n), apps, 3)
		require.NoError(t, err, "%d nodes", n)
		require.Len(t, config.Nodes, n)

		for _, app := range config.Applications {
			perNode := map[string]int{}
			for _, shard := range app.Shards {
				require.Len(t, shard.Replicas, 3)
				seen := map[string]bool{}
				for _, r := range shard.Replicas {
					require.False(t, seen[r.NodeId], "%d nodes, %s: two replicas of %s on %s", n, app.Name, shard.Id, r.NodeId)
					seen[r.NodeId] = true
					perNode[r.NodeId]++
				}
			}
			lo, hi := len(app.Shards)*3, 0
			for _, node := range config.Nodes {
				lo, hi = min(lo, perNode[node.Id]), max(hi, perNode[node.Id])
			}
			require.LessOrEqual(t, hi-lo, 1, "%d nodes, %s: replicas per node %v", n, app.Name, perNode)
		}
	}
}

// On three nodes every shard is on all three, as the compose cluster has it.
func TestMake_ThreeNodesHoldEverything(t *testing.T) {
	config, err := Make(nodesOf(t, 3), apps, 3)
	require.NoError(t, err)
	for _, app := range config.Applications {
		for _, shard := range app.Shards {
			require.Len(t, shard.Replicas, 3)
		}
	}
}

func TestMake_Refuses(t *testing.T) {
	_, err := Make(nodesOf(t, 6), []App{{"CowboyIngester", 6}}, 3)
	require.ErrorContains(t, err, "power of 2")
	_, err = Make(nodesOf(t, 3), apps, 4)
	require.ErrorContains(t, err, "replication factor")
	_, err = Make(nodesOf(t, 2), apps, 3)
	require.Error(t, err, "Monstera needs three nodes at least")
	_, err = ParseNodes("a=b")
	require.Error(t, err)
}

// The leader of a shard is its first replica, so the first replicas go round the nodes: no node is the first of many more shards than
// another, however many nodes there are (it was the lowest node of every three, and one node in three led everything).
func TestMake_TheFirstReplicasGoRoundTheNodes(t *testing.T) {
	for _, n := range []int{3, 4, 6, 9, 12} {
		config, err := Make(nodesOf(t, n), apps, 3)
		require.NoError(t, err)
		for _, app := range config.Applications {
			if len(app.Shards) < 2*n {
				continue // a handful of shards cannot be spread over more nodes than they have
			}
			first := map[string]int{}
			for _, shard := range app.Shards {
				first[shard.Replicas[0].NodeId]++
			}
			lo, hi := len(app.Shards), 0
			for _, node := range config.Nodes {
				lo, hi = min(lo, first[node.Id]), max(hi, first[node.Id])
			}
			require.LessOrEqual(t, hi-lo, 3, "%d nodes, %s: shards that each node is first of %v", n, app.Name, first)
		}
	}
}
