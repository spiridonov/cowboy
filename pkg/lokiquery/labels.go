package lokiquery

import (
	"sync"

	"github.com/prometheus/prometheus/model/labels"
)

// labelCache remembers the labels of the streams that the Indexer has named, by tenant and stream ID. A chunk object holds only lines (the labels
// of a stream are in the Indexer, DESIGN.md Q19), and Loki's chunk fetcher has only the reference of a chunk, so the labels that the chunk's
// iterator needs are the ones the index reader saw a moment ago when it answered with the reference. A stream's labels never change: its ID is
// the hash of them.
type labelCache struct {
	mu  sync.RWMutex
	m   map[labelKey]labels.Labels
	max int
}

type labelKey struct {
	tenant string
	id     uint64
}

func newLabelCache(max int) *labelCache {
	return &labelCache{m: map[labelKey]labels.Labels{}, max: max}
}

func (c *labelCache) get(tenant string, id uint64) (labels.Labels, bool) {
	c.mu.RLock()
	l, ok := c.m[labelKey{tenant, id}]
	c.mu.RUnlock()
	return l, ok
}

// put remembers the labels of a stream. A cache that is full is emptied, which a query notices only as labels that it must ask for again.
func (c *labelCache) put(tenant string, id uint64, l labels.Labels) {
	c.mu.Lock()
	if len(c.m) >= c.max {
		clear(c.m)
	}
	c.m[labelKey{tenant, id}] = l
	c.mu.Unlock()
}
