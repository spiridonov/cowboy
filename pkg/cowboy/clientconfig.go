package cowboy

import (
	"time"

	"github.com/evrblk/monstera"
)

// ClientConfig is the Monstera client's configuration for a process of the cluster (a node, a gateway) in the given zone ("" for none).
//
// It is Monstera's default with the clock of a change of leader sped up, which is what a flush, a poll or a push that meets one waits on:
//   - The client learns which replica leads a shard from the states it reads from every node, every RefreshIntervalBase (5 s by default, and up to a
//     second more): it tries the leader it knows first, and a leader it has not heard has changed costs a call that fails or is forwarded. 1 s, and up
//     to half a second more, finds the new one within a second or two of its election instead of five or six.
//   - A call that finds a replica whose shard has no leader yet ("leader is unknown", for the seconds of an election) tries again after
//     UpdateRetryDelay (500 ms) or ReadRetryDelay (100 ms), at most MaxRetriesOnSingleReplica (10) times on that replica before the next. Here the
//     delays are 100 ms and 20 ms and the count 50, so that each replica is still tried for 5 s (updates) and 1 s (reads), as long as an election
//     takes, but a call that waited for the election is on its way within a tenth of a second of it, not half a second.
//
// The cost is a state read from every node by every client each second and a retry rate five times higher for the calls that wait for a leader.
func ClientConfig(zone string) monstera.ClientConfig {
	cfg := monstera.DefaultClientConfig()
	cfg.Zone = zone
	cfg.RefreshIntervalBase = time.Second
	cfg.RefreshIntervalJitter = 500 * time.Millisecond
	cfg.UpdateRetryDelay = 100 * time.Millisecond
	cfg.ReadRetryDelay = 20 * time.Millisecond
	cfg.MaxRetriesOnSingleReplica = 50
	return cfg
}
