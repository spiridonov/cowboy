// Package nodestore is the Badger store of one Monstera node, shared by all the cores on
// that node, with the registry that gives each replica its own key prefix inside it.
package nodestore

import (
	"fmt"
	"os"

	"github.com/evrblk/monstera/store"
	"github.com/evrblk/yellowstone-common/honey"
)

// Store is a node's Badger store and its replica prefix registry.
type Store struct {
	DB       *store.BadgerStore
	registry *honey.ReplicaPrefixRegistry
	tmp      string // a temporary directory to remove on Close
}

// Open opens the store in dir. With no dir it opens one in a temporary directory that Close removes: Monstera's in-memory
// store keeps Badger's conflict detection on, and the cores that share a store update it concurrently on key ranges that do not
// overlap, which Badger's key hashing turns into an occasional spurious "transaction conflict" (Monstera turns detection off for its
// persistent store for this reason). The temporary directory gets the persistent store's settings.
func Open(dir string) (*Store, error) {
	tmp := ""
	if dir == "" {
		var err error
		if tmp, err = os.MkdirTemp("", "cowboy-store-"); err != nil {
			return nil, err
		}
		dir = tmp
	}
	db, err := store.NewBadgerStore(store.DefaultOptions(dir))
	if err != nil {
		if tmp != "" {
			_ = os.RemoveAll(tmp)
		}
		return nil, fmt.Errorf("open store %q: %w", dir, err)
	}
	return &Store{DB: db, registry: honey.NewReplicaPrefixRegistry(db), tmp: tmp}, nil
}

// Close closes the store, and removes its directory if it was a temporary one.
func (s *Store) Close() {
	s.DB.Close()
	if s.tmp != "" {
		_ = os.RemoveAll(s.tmp)
	}
}

// Prefix returns the stable prefix of a replica (or, nonclustered, of a shard). It panics
// if the registry cannot assign one: a core factory has no way to report an error, and a
// node without a prefix cannot serve.
func (s *Store) Prefix(replicaID string) []byte {
	p, err := s.registry.GetOrAssignPrefix(replicaID)
	if err != nil {
		panic(fmt.Sprintf("nodestore: assign replica prefix for %s: %v", replicaID, err))
	}
	return p
}
