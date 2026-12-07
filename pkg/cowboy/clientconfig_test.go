package cowboy

import (
	"testing"
	"time"

	"github.com/evrblk/monstera"
	"github.com/stretchr/testify/require"
)

// The client waits as long as it did for a replica whose shard has no leader (an election), and looks again sooner.
func TestClientConfigWaitsAsLongAsTheDefaultForAnElectionAndLooksSooner(t *testing.T) {
	def := monstera.DefaultClientConfig()
	cfg := ClientConfig("zone-a")
	require.Equal(t, "zone-a", cfg.Zone)
	require.Equal(t, time.Duration(def.MaxRetriesOnSingleReplica)*def.UpdateRetryDelay, time.Duration(cfg.MaxRetriesOnSingleReplica)*cfg.UpdateRetryDelay, "an update waits 5 s on a replica")
	require.Equal(t, time.Duration(def.MaxRetriesOnSingleReplica)*def.ReadRetryDelay, time.Duration(cfg.MaxRetriesOnSingleReplica)*cfg.ReadRetryDelay, "a read waits 1 s")
	require.Less(t, cfg.UpdateRetryDelay, def.UpdateRetryDelay)
	require.Less(t, cfg.ReadRetryDelay, def.ReadRetryDelay)
	require.Less(t, cfg.RefreshIntervalBase+cfg.RefreshIntervalJitter, def.RefreshIntervalBase, "the leaders are looked for sooner")
}
