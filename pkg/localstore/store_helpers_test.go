package localstore

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// streamBytes is the records of a stream as the store holds them, one after another: the blocks, then what is being sealed, then what
// waits. It is what the stream's file held when a stream had a file.
func streamBytes(t *testing.T, s *Store, k Key) []byte {
	t.Helper()
	d, done, ok := s.snapshot(k)
	defer done()
	if !ok {
		return nil
	}
	var out []byte
	for _, b := range d.blocks {
		buf := make([]byte, b.n)
		_, err := b.seg.f.ReadAt(buf, b.off)
		require.NoError(t, err)
		out = append(out, buf...)
	}
	for _, list := range [2][]waiting{d.sealing, d.pend} {
		for _, w := range list {
			out = append(out, wrap(w.seq, w.rec)...)
		}
	}
	return out
}

func fileBytes(t *testing.T, s *Store, k Key) []byte { return streamBytes(t, s, k) }

// diskBytes is the bytes of the records of all the streams, counted from what the store holds, not from its own total.
func diskBytes(t *testing.T, s *Store) int64 {
	t.Helper()
	s.mu.RLock()
	var keys []Key
	for tenant, m := range s.index {
		for id := range m {
			keys = append(keys, Key{tenant, id})
		}
	}
	s.mu.RUnlock()
	var n int64
	for _, k := range keys {
		n += int64(len(streamBytes(t, s, k)))
	}
	return n
}

// hasData says whether the store holds any record of the stream.
func hasData(s *Store, k Key) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	fi := s.index[k.Tenant][k.ID]
	return fi != nil && (len(fi.blocks) > 0 || len(fi.sealing) > 0 || len(fi.pend) > 0)
}

// sealAndMerge seals what waits and merges until nothing is due.
func sealAndMerge(t *testing.T, s *Store) {
	t.Helper()
	_, err := s.Seal()
	require.NoError(t, err)
	for {
		did, err := s.Merge()
		require.NoError(t, err)
		if !did {
			return
		}
	}
}

func recSize(k Key, seq uint64, n int) int64 { return recordSize(seq, lines(k, seq, n)) }

func exists(t *testing.T, p string) bool {
	t.Helper()
	_, err := os.Stat(p)
	if err == nil {
		return true
	}
	require.True(t, os.IsNotExist(err), err)
	return false
}
