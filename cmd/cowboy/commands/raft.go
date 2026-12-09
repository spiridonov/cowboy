package commands

import (
	"fmt"
	"strings"
	"time"

	"github.com/evrblk/monstera"
	"github.com/spf13/cobra"
)

// raftFlags are the settings of how a node runs Raft that Monstera's NodeConfig has (docs/raft-tuning.md of Monstera). A zero value is Monstera's
// default.
type raftFlags struct {
	store            string
	commitTimeout    time.Duration
	heartbeatTimeout time.Duration
	electionTimeout  time.Duration
	leaderLease      time.Duration
}

func addRaftFlags(cmd *cobra.Command, f *raftFlags) {
	cmd.PersistentFlags().StringVar(&f.store, "raft-store", "badger-per-node", "Where the node keeps the Raft log and stable state of its replicas, in <data-dir>/raft: badger-per-node (one Badger store for all the replicas, whose syncs queue one behind another), badger-per-replica (a store each, about 90 MiB of heap each), raft-wal (a write-ahead log each: syncs are independent, an append costs a fifth of the CPU; hashicorp/raft-wal calls itself experimental and does not survive a power loss at one moment of a segment's sealing), in-memory (tests only). A node refuses to start over the data of another type: wipe it and let the replicas catch up")
	cmd.PersistentFlags().DurationVar(&f.commitTimeout, "raft-commit-timeout", 0, "How often a leader with nothing to replicate sends each follower an AppendEntries so that it learns the commit index (0 = Monstera's default, 250ms). The idle message rate of the cluster is every shard's followers over this: longer is less CPU for a cluster of many shards, and followers' reads are up to twice it stale")
	cmd.PersistentFlags().DurationVar(&f.heartbeatTimeout, "raft-heartbeat-timeout", 0, "How long a follower goes without contact with its leader before it considers it lost (0 = 2s)")
	cmd.PersistentFlags().DurationVar(&f.leaderLease, "raft-leader-lease-timeout", 0, "How long a leader may go without contact with a quorum of its followers before it steps down (0 = 500ms, or the heartbeat timeout if that is shorter; at most the heartbeat timeout). A process that does not run for longer than this loses every shard it leads at once, and each is a few seconds without a leader and a flush that starts again (DESIGN.md 11.3)")
	cmd.PersistentFlags().DurationVar(&f.electionTimeout, "raft-election-timeout", 0, "How long a follower waits without hearing from a leader before it starts an election (0 = 2s); not smaller than the heartbeat timeout")
}

// storeType is the Monstera store the name says.
func storeType(name string) (monstera.RaftStoreType, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "", "badger-per-node":
		return monstera.RaftStoreBadgerPerNode, nil
	case "badger-per-replica":
		return monstera.RaftStoreBadgerPerReplica, nil
	case "raft-wal", "wal":
		return monstera.RaftStoreRaftWal, nil
	case "in-memory":
		return monstera.RaftStoreInMemory, nil
	}
	return 0, fmt.Errorf("--raft-store %q is not badger-per-node, badger-per-replica, raft-wal or in-memory", name)
}

// apply sets the node configuration's Raft fields: those that are left at zero stay at Monstera's defaults.
func (f raftFlags) apply(cfg *monstera.NodeConfig) error {
	st, err := storeType(f.store)
	if err != nil {
		return err
	}
	cfg.RaftStore = st
	if f.commitTimeout > 0 {
		cfg.RaftCommitTimeout = f.commitTimeout
	}
	if f.heartbeatTimeout > 0 {
		cfg.RaftHeartbeatTimeout = f.heartbeatTimeout
	}
	if f.electionTimeout > 0 {
		cfg.RaftElectionTimeout = f.electionTimeout
	}
	if f.leaderLease > 0 {
		cfg.RaftLeaderLeaseTimeout = f.leaderLease
	}
	return nil
}
