// Package topology describes the shard layout of an application. The layout is
// live: in a cluster it follows Monstera's cluster config, which changes when shards
// split or move, so callers ask a Layout every time they need it instead of keeping
// a copy.
package topology

import (
	"fmt"
	"math"
	"sort"
	"sync"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
)

// Shard is one shard of an application.
type Shard struct {
	ID    string
	Lower cluster.ShardKey
	Upper cluster.ShardKey
}

// Contains reports whether the shard owns the key.
func (s Shard) Contains(k cluster.ShardKey) bool { return k >= s.Lower && k <= s.Upper }

// Layout lists the shards that currently serve an application, ordered by key range.
type Layout interface {
	Shards() ([]Shard, error)
}

// Find returns the shard that owns the key.
func Find(shards []Shard, k cluster.ShardKey) (Shard, bool) {
	for _, s := range shards {
		if s.Contains(k) {
			return s, true
		}
	}
	return Shard{}, false
}

// IdServiceApp is the name of the IdService application in the Monstera cluster config.
const IdServiceApp = "CowboyIdService"

// IndexerApp is the name of the Indexer application in the Monstera cluster config.
const IndexerApp = "CowboyIndexer"

// Sole is the layout of an application that has one shard, whose ID the client can list: that shard owns the whole keyspace. A caller that
// was not given a layout uses it, and it is an error if the application turns out to have several shards: a caller that routes by shard needs
// their ranges.
func Sole(list func(application string) ([]string, error), application string) Layout {
	return sole{list: list, application: application}
}

type sole struct {
	list        func(string) ([]string, error)
	application string
}

func (s sole) Shards() ([]Shard, error) {
	shardIDs, err := s.list(s.application)
	if err != nil {
		return nil, err
	}
	if len(shardIDs) != 1 {
		return nil, fmt.Errorf("topology: %s has %d shards and no layout was given, which is only valid for one", s.application, len(shardIDs))
	}
	return []Shard{{ID: shardIDs[0], Lower: 0, Upper: cluster.ShardKey(math.MaxUint32)}}, nil
}

// Static is a fixed layout.
type Static []Shard

// Shards returns the shards.
func (s Static) Shards() ([]Shard, error) { return s, nil }

// Capture records the shards a nonclustered stub creates. Pass Add from the stub's
// core factory; once the stub is built, the Capture is its Layout. This replaces
// recomputing the stub's shard ranges and names.
type Capture struct {
	mu     sync.Mutex
	shards []Shard
}

// Add records one shard.
func (c *Capture) Add(id string, lower, upper cluster.ShardKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.shards = append(c.shards, Shard{ID: id, Lower: lower, Upper: upper})
}

// Shards returns the recorded shards ordered by key range.
func (c *Capture) Shards() ([]Shard, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := append([]Shard(nil), c.shards...)
	sort.Slice(out, func(i, j int) bool { return out[i].Lower < out[j].Lower })
	return out, nil
}

// ClientLayout reads the layout from a Monstera client, which keeps its copy of the
// cluster config up to date. Splits, moves and retired shards are reflected the next
// time Shards is called; only routable (active or splitting) shards are listed.
type ClientLayout struct {
	Client *monstera.Client
	App    string
}

// Shards returns the application's routable shards.
func (l ClientLayout) Shards() ([]Shard, error) {
	cs, err := l.Client.ListShards(l.App)
	if err != nil {
		return nil, err
	}
	out := make([]Shard, len(cs))
	for i, s := range cs {
		out[i] = Shard{ID: s.Id, Lower: s.LowerKey(), Upper: s.UpperKey()}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Lower < out[j].Lower })
	return out, nil
}
