// Command cowboy-cluster-config writes the Monstera cluster config of a Cowboy cluster, with the replicas of the shards spread evenly
// over the nodes. `monstera config add-application` puts the replicas of each shard on nodes chosen at random, which with more than three
// nodes leaves some with twice the shards of others, and so twice the lines to write to their volumes. Here the replicas of all the
// shards, in the order given, go round the nodes one after another (the first shard on nodes 0, 1 and 2, the next on 3, 4 and 5, and so
// on), so that every node holds the same number of replicas of every application, give or take one, and the three replicas of a shard are
// on three different nodes, in three zones when the zones go a, b, c along the nodes.
//
// The first replica of a shard is the one that bootstraps its Raft group (Monstera's node.go: only the shard's first replica does), and so
// the leader of it, which runs the poll, the flush and the reports of an Ingester shard. If the first were always the lowest node of the
// three, one node in each three would lead everything, and the others would only follow: two of six nodes led all 16 Ingester shards. So the
// replicas of a shard are listed starting at a different one of its three each time the triples of nodes have gone through all their
// combinations, so that the position of the first goes round the three while the triples go round the nodes, and the leaders go round all
// of them.
//
//	cowboy-cluster-config -nodes "n0=n0:9000=zone-a n1=n1:9000=zone-b n2=n2:9000=zone-c" -app CowboyIngester=16 -app CowboyIndexer=4 -o config.json
//
// The config it writes is the one the nodes are bootstrapped with (`monstera cluster bootstrap-nodes`); the replica ids in it are random, so
// a config is made once for a cluster and kept (tools/dev/k8s keeps it in a ConfigMap).
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"

	"github.com/evrblk/monstera/cluster"
)

// App is an application of the cluster and the number of its shards.
type App struct {
	Name   string
	Shards int
}

// Node is a node of the cluster: its id, the address it listens on and its zone.
type Node struct {
	ID, Address, Zone string
}

// ParseNodes reads nodes written as id=host:port=zone, separated by white space (the NODES of tools/dev/k8s/config.yaml).
func ParseNodes(s string) ([]Node, error) {
	var nodes []Node
	for _, spec := range strings.Fields(s) {
		parts := strings.Split(spec, "=")
		if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
			return nil, fmt.Errorf("node %q: want id=host:port=zone", spec)
		}
		nodes = append(nodes, Node{ID: parts[0], Address: parts[1], Zone: parts[2]})
	}
	return nodes, nil
}

// Make returns the cluster config of the nodes and the applications, each shard with replicationFactor replicas, going round the nodes.
func Make(nodes []Node, apps []App, replicationFactor int) (*cluster.Config, error) {
	if replicationFactor < 1 || replicationFactor > len(nodes) {
		return nil, fmt.Errorf("replication factor %d: it must be between 1 and the number of nodes (%d)", replicationFactor, len(nodes))
	}
	config := cluster.CreateEmptyConfig()
	for _, n := range nodes {
		if _, err := config.CreateNode(n.ID, n.Address); err != nil {
			return nil, err
		}
		if err := config.SetNodeZone(n.ID, n.Zone); err != nil {
			return nil, err
		}
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}

	next := 0   // the node of the next replica, over all the shards
	shards := 0 // the shards made so far, over all the applications
	// the triples of nodes that the shards go through repeat after this many shards: nodes / gcd(nodes, replicationFactor)
	cycle := len(nodes) / gcd(len(nodes), replicationFactor)
	for _, app := range apps {
		if app.Shards < 1 || app.Shards&(app.Shards-1) != 0 {
			return nil, fmt.Errorf("application %s: the number of shards must be a power of 2, got %d", app.Name, app.Shards)
		}
		if _, err := config.CreateApplication(app.Name, app.Name, int32(replicationFactor)); err != nil {
			return nil, err
		}
		size := int64(cluster.KeyspacePerApplication) / int64(app.Shards)
		for i := 0; i < app.Shards; i++ {
			shard, err := config.CreateShard(app.Name, cluster.ShardKey(int64(i)*size), cluster.ShardKey(int64(i+1)*size-1), "")
			if err != nil {
				return nil, err
			}
			// the replicas are the next replicationFactor nodes, listed from the (cycle modulo replicationFactor)th of them, a cycle being
			// the shards it takes the triples to repeat: the first is the leader
			lap := (shards / cycle) % replicationFactor
			for j := 0; j < replicationFactor; j++ {
				if _, err := config.CreateReplica(app.Name, shard.Id, nodes[(next+(lap+j)%replicationFactor)%len(nodes)].ID); err != nil {
					return nil, err
				}
			}
			next += replicationFactor
			shards++
		}
		config.IncrementVersion()
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	return config, nil
}

type appFlags []App

func (a *appFlags) String() string { return fmt.Sprint(*a) }

func (a *appFlags) Set(s string) error {
	name, count, ok := strings.Cut(s, "=")
	n, err := strconv.Atoi(count)
	if !ok || name == "" || err != nil {
		return fmt.Errorf("want name=shards, got %q", s)
	}
	*a = append(*a, App{Name: name, Shards: n})
	return nil
}

func main() {
	var apps appFlags
	nodesFlag := flag.String("nodes", "", "the nodes, id=host:port=zone separated by spaces (three at least)")
	replication := flag.Int("replication-factor", 3, "the replicas of each shard")
	output := flag.String("o", "", "where to write the config")
	flag.Var(&apps, "app", "an application and its number of shards, name=shards (a power of 2); repeat it, in the order of the config")
	flag.Parse()

	nodes, err := ParseNodes(*nodesFlag)
	if err != nil {
		log.Fatal(err)
	}
	if len(apps) == 0 || *output == "" {
		fmt.Fprintln(os.Stderr, "usage: cowboy-cluster-config -nodes '...' -app Name=shards [-app ...] -o file")
		os.Exit(2)
	}
	config, err := Make(nodes, apps, *replication)
	if err != nil {
		log.Fatal(err)
	}
	if err := cluster.WriteConfigToFile(config, *output); err != nil {
		log.Fatal(err)
	}
}

func gcd(a, b int) int {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}
