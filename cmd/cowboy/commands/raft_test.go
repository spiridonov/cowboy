package commands

import (
	"testing"
	"time"

	"github.com/evrblk/monstera"
	"github.com/stretchr/testify/require"
)

func TestTheRaftStoreIsChosenByName(t *testing.T) {
	for name, want := range map[string]monstera.RaftStoreType{
		"":                   monstera.RaftStoreBadgerPerNode,
		"badger-per-node":    monstera.RaftStoreBadgerPerNode,
		"badger-per-replica": monstera.RaftStoreBadgerPerReplica,
		"raft-wal":           monstera.RaftStoreRaftWal,
		" Raft-WAL ":         monstera.RaftStoreRaftWal,
		"in-memory":          monstera.RaftStoreInMemory,
	} {
		got, err := storeType(name)
		require.NoError(t, err, name)
		require.Equal(t, want, got, name)
	}
	_, err := storeType("rocksdb")
	require.ErrorContains(t, err, "--raft-store")
}

func TestTheRaftFlagsOverrideOnlyWhatIsSet(t *testing.T) {
	cfg := monstera.DefaultMonsteraNodeConfig
	require.NoError(t, raftFlags{store: "raft-wal", commitTimeout: 100 * time.Millisecond}.apply(&cfg))
	require.Equal(t, monstera.RaftStoreRaftWal, cfg.RaftStore)
	require.Equal(t, 100*time.Millisecond, cfg.RaftCommitTimeout)
	require.Equal(t, monstera.DefaultMonsteraNodeConfig.RaftHeartbeatTimeout, cfg.RaftHeartbeatTimeout, "left at Monstera's default")
	require.Equal(t, monstera.DefaultMonsteraNodeConfig.RaftElectionTimeout, cfg.RaftElectionTimeout)

	cfg = monstera.DefaultMonsteraNodeConfig
	require.NoError(t, raftFlags{heartbeatTimeout: 5 * time.Second, electionTimeout: 6 * time.Second}.apply(&cfg))
	require.Equal(t, monstera.RaftStoreBadgerPerNode, cfg.RaftStore, "the default store")
	require.Equal(t, 5*time.Second, cfg.RaftHeartbeatTimeout)
	require.Equal(t, 6*time.Second, cfg.RaftElectionTimeout)

	cfg = monstera.DefaultMonsteraNodeConfig
	require.NoError(t, raftFlags{leaderLease: 2 * time.Second}.apply(&cfg))
	require.Equal(t, 2*time.Second, cfg.RaftLeaderLeaseTimeout)
	cfg = monstera.DefaultMonsteraNodeConfig
	require.NoError(t, raftFlags{}.apply(&cfg))
	require.Equal(t, monstera.DefaultMonsteraNodeConfig.RaftLeaderLeaseTimeout, cfg.RaftLeaderLeaseTimeout, "left at Monstera's default")

	require.Error(t, raftFlags{store: "nope"}.apply(&cfg))
}
