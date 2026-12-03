package cowboy

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/spiridonov/cowboy/pkg/distributor"
	"github.com/spiridonov/cowboy/pkg/objstore"
	"github.com/spiridonov/cowboy/pkg/workers"
)

func configWith(flushAge, evictAfter, cacheTTL time.Duration) Config {
	return Config{
		Bucket:      objstore.NewMemory(),
		Worker:      workers.IngesterWorkerConfig{FlushMaxAge: flushAge},
		IdGC:        workers.IdServiceGCConfig{EvictAfter: evictAfter},
		Distributor: distributor.Config{CacheIdleTTL: cacheTTL},
	}
}

// Streams are forgotten two days after they were last seen by default, far later than the
// 12 h that data may wait to be flushed: the labels are there when a flush needs them.
func TestEvictionOutlastsTheFlushAgeByDefault(t *testing.T) {
	for _, flushAge := range []time.Duration{0, 2 * time.Hour, 12 * time.Hour} {
		cfg := configWith(flushAge, 0, 0)
		require.NoError(t, cfg.defaults(), "flush age %s", flushAge)
		require.Equal(t, 48*time.Hour, cfg.IdGC.EvictAfter)
		require.Equal(t, 2*time.Hour, cfg.IdGC.ActiveAfter, "and a stream counts against the limit for 2 h")
	}
}

func TestEvictionSettingsThatLoseLabelsAreRefused(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg Config
		err string
	}{
		"flush age beyond eviction":        {configWith(72*time.Hour, 48*time.Hour, 0), "labels would be gone"},
		"eviction inside flush age":        {configWith(12*time.Hour, 6*time.Hour, 0), "labels would be gone"},
		"cache outlives eviction":          {configWith(2*time.Hour, 24*time.Hour, 24*time.Hour), "distributor cache"},
		"cache outlives the active window": {configWith(12*time.Hour, 48*time.Hour, 6*time.Hour), "distributor cache"},
		"active outlives eviction": {func() Config {
			c := configWith(2*time.Hour, 6*time.Hour, 0)
			c.IdGC.ActiveAfter = 12 * time.Hour
			return c
		}(), "still counted"},
	} {
		err := tc.cfg.defaults()
		require.Error(t, err, name)
		require.Contains(t, err.Error(), tc.err, name)
	}
	// nobody has to say so when data waits longer than two days: eviction follows it
	long := configWith(72*time.Hour, 0, 0)
	require.NoError(t, long.defaults())
	require.Equal(t, 73*time.Hour+distributor.DefaultTouchGranularity, long.IdGC.EvictAfter)

	ok := configWith(12*time.Hour, 48*time.Hour, time.Hour)
	require.NoError(t, ok.defaults(), "a flush age of 12 h, eviction of 2 days and a 1 h cache fit together")
}

// The Distributor keeps a stream in its cache for the idle time after its last push, and the IdService last heard of the stream up to the
// touch granularity and the touch interval before that. All of it must be shorter than the active window: a cache that outlives it would
// go on pushing a stream the IdService has stopped counting, with no check of the limit. The default settings leave half an hour.
func TestTheDistributorCachePlusTheTouchDelayIsShorterThanTheActiveWindow(t *testing.T) {
	cfg := configWith(0, 0, 0)
	require.NoError(t, cfg.defaults())
	require.Equal(t, 30*time.Minute, distributor.DefaultTouchGranularity)

	for name, tc := range map[string]struct {
		cache, gran, every, active time.Duration
		ok                         bool
	}{
		"the defaults":                           {0, 0, 0, 0, true},
		"the longest granularity of a 1 h cache": {0, 58 * time.Minute, 0, 0, true},  // 60 + 58 + 1 < 120
		"a minute more":                          {0, 59 * time.Minute, 0, 0, false}, // 60 + 59 + 1 is not
		"a longer cache needs less granularity":  {90 * time.Minute, 28 * time.Minute, 0, 0, true},
		"and one minute more is too much":        {90 * time.Minute, 29 * time.Minute, 0, 0, false},
		"a slower touch loop counts too":         {0, 30 * time.Minute, 29 * time.Minute, 0, true},
		"and one minute more is too slow":        {0, 30 * time.Minute, 30 * time.Minute, 0, false},
		"a cache of 6 h":                         {6 * time.Hour, 0, 0, 0, false},
		"a cache of 6 h and a window of 12 h":    {6 * time.Hour, 0, 0, 12 * time.Hour, true},
	} {
		cfg := configWith(2*time.Hour, 48*time.Hour, tc.cache)
		cfg.Distributor.TouchGranularity, cfg.Distributor.TouchInterval, cfg.IdGC.ActiveAfter = tc.gran, tc.every, tc.active
		err := cfg.defaults()
		if tc.ok {
			require.NoError(t, err, name)
			continue
		}
		require.Error(t, err, name)
		require.Contains(t, err.Error(), "distributor cache", name)
		require.Contains(t, err.Error(), "stops counting as active", name)
	}
}

// The configuration decides how many StagingService shards there are, and the layout the workers and the collector walk says the same.
func TestStagingShardsOfTheConfiguration(t *testing.T) {
	for _, tc := range []struct{ set, want int }{{0, 2}, {1, 1}, {2, 2}, {4, 4}} {
		cfg := configWith(0, 0, 0)
		cfg.StagingShards = tc.set
		sys, err := NewNonclustered(cfg)
		require.NoError(t, err, "StagingShards %d", tc.set)
		shards, err := sys.StagingLayout.Shards()
		require.NoError(t, err)
		require.Len(t, shards, tc.want, "StagingShards %d", tc.set)
		require.EqualValues(t, 0, shards[0].Lower)
		require.EqualValues(t, uint64(0xffffffff), uint64(shards[len(shards)-1].Upper))
		sys.Stop()

		cfg = configWith(0, 0, 0)
		cfg.StagingShards = tc.set
		require.NoError(t, cfg.defaults())
		cc, err := clusterConfig(ClusterConfig{Config: cfg, Nodes: 3, ReplicationFactor: 3})
		require.NoError(t, err)
		listed, err := cc.ListShards(StagingServiceApp)
		require.NoError(t, err)
		require.Len(t, listed, tc.want, "the cluster config of StagingShards %d", tc.set)
	}
}

func TestBadShardAndBucketSettingsAreRefused(t *testing.T) {
	for _, n := range []int{-1, 3, 6, MaxStagingShards * 2} {
		cfg := configWith(0, 0, 0)
		cfg.StagingShards = n
		err := cfg.defaults()
		require.Error(t, err, "StagingShards %d", n)
		require.Contains(t, err.Error(), "StagingService shards")
		_, err = NewNonclustered(cfg)
		require.Error(t, err)
	}
	for _, bits := range []int{-1, 1, 5, 17, 32} {
		cfg := configWith(0, 0, 0)
		cfg.Distributor.BucketBits = bits
		err := cfg.defaults()
		require.Error(t, err, "BucketBits %d", bits)
		require.Contains(t, err.Error(), "key bucket bits")
		_, err = NewNonclustered(cfg)
		require.Error(t, err)
	}
	for _, bits := range []int{0, 6, 10, 16} {
		cfg := configWith(0, 0, 0)
		cfg.Distributor.BucketBits = bits
		require.NoError(t, cfg.defaults(), "BucketBits %d", bits)
	}
}
