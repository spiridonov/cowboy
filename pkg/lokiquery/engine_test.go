package lokiquery

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func writeConfig(t *testing.T, text string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "query.yaml")
	require.NoError(t, os.WriteFile(p, []byte(text), 0o600))
	return p
}

// The file has the sections and the keys of Loki's own, with its notations (sizes like 1MB, durations like 15m), and what it does not set is
// Loki's default.
func TestLoadConfigReadsLokisSectionsOverLokisDefaults(t *testing.T) {
	c, err := LoadConfig(writeConfig(t, `
limits_config:
  tsdb_max_bytes_per_shard: 1MB
  split_queries_by_interval: 15m
query_range:
  parallelise_shardable_queries: false
store:
  max_chunk_batch_size: 7
`))
	require.NoError(t, err)
	require.EqualValues(t, 1<<20, c.Limits.TSDBMaxBytesPerShard)
	require.Equal(t, 15*time.Minute, time.Duration(c.Limits.QuerySplitDuration))
	require.False(t, c.Frontend.ShardedQueries)
	require.Equal(t, 7, c.Store.MaxChunkBatchSize)

	d := DefaultConfig()
	require.Equal(t, d.Limits.MaxQueryParallelism, c.Limits.MaxQueryParallelism, "what is not set is Loki's default")
	require.True(t, c.Querier.QueryStoreOnly, "the Ingesters are in the store")
}

func TestLoadConfigRefusesWhatItDoesNotKnow(t *testing.T) {
	_, err := LoadConfig(writeConfig(t, "no_such_section:\n  a: 1\n"))
	require.Error(t, err)
	_, err = LoadConfig(writeConfig(t, "store:\n  no_such_key: 1\n"))
	require.Error(t, err)
	_, err = LoadConfig(writeConfig(t, "# only comments\n"))
	require.NoError(t, err, "a file of comments is the defaults")
	_, err = LoadConfig(filepath.Join(t.TempDir(), "missing.yaml"))
	require.Error(t, err)
}
